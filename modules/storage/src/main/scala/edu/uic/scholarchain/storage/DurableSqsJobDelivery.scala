package edu.uic.scholarchain.storage

import java.net.{URI, URLEncoder}
import java.nio.charset.StandardCharsets
import javax.xml.XMLConstants
import javax.xml.parsers.DocumentBuilderFactory
import org.w3c.dom.Element
import scala.util.control.NonFatal
import ujson.*

final case class DurableSqsQueueBinding(
    region: String,
    accountId: String,
    queueName: String,
    queueUrl: URI,
    sourceId: String,
    runId: String,
    allowLoopbackForTests: Boolean = false,
    maxBatchSize: Int = 5,
    waitTimeSeconds: Int = 5,
    visibilityTimeoutSeconds: Int = 180,
    maxRequestBytes: Int = 64 * 1024,
    maxResponseBytes: Int = 512 * 1024,
    requestTimeoutMillis: Long = 10000L,
    operationTimeoutMillis: Long = 15000L,
    acceptSemanticChunks: Boolean = false
) {
  require(region.matches("[a-z]{2}(-[a-z]+)+-[0-9]+"))
  require(accountId.matches("[0-9]{12}"))
  require(queueName.matches("[A-Za-z0-9_-]{1,75}\\.fifo"))
  require(
    sourceId.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}") && runId.matches(
      "[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
    )
  )
  require(maxBatchSize >= 1 && maxBatchSize <= 10 && waitTimeSeconds >= 0 && waitTimeSeconds <= 20)
  require(requestTimeoutMillis >= waitTimeSeconds.toLong * 1000L + 1000L)
  require(visibilityTimeoutSeconds >= 1 && visibilityTimeoutSeconds <= 180)
  require(
    maxRequestBytes > 0 && maxResponseBytes > 0 && requestTimeoutMillis > 0 && operationTimeoutMillis >= requestTimeoutMillis
  )
  private val loopback = Set("127.0.0.1", "::1").contains(
    Option(queueUrl.getHost).getOrElse("").toLowerCase(java.util.Locale.ROOT)
  )
  require(
    queueUrl.isAbsolute && (if (allowLoopbackForTests) loopback && queueUrl.getScheme == "http"
                            else
                              queueUrl.getHost == s"sqs.$region.amazonaws.com" && queueUrl.getScheme == "https")
  )
  require(
    queueUrl.getUserInfo == null && queueUrl.getRawQuery == null && queueUrl.getFragment == null
  )
  require(
    queueUrl.getRawPath == s"/$accountId/$queueName" && (if (allowLoopbackForTests)
                                                           queueUrl.getPort > 0
                                                         else
                                                           queueUrl.getPort == -1 || queueUrl.getPort == 443)
  )
  override def toString: String =
    s"DurableSqsQueueBinding(region=$region,queue=<redacted>,sourceId=$sourceId,runId=$runId)"
}

final class DurableJobDelivery private[storage] (
    val businessId: String,
    val jobId: String,
    val callerId: String,
    val requestDigest: String,
    val sourceId: String,
    val runId: String,
    private val receiptHandle: String
) {
  private[storage] def receipt: String = receiptHandle
  override def toString: String =
    s"DurableJobDelivery(jobId=$jobId,businessId=<redacted>,receipt=<redacted>)"
}
final class SemanticChunkDelivery private[scholarchain] (
    val sourceId: String,
    val runId: String,
    val chunkId: String,
    val manifestSha256: String,
    val manifest: SemanticManifest,
    private val receiptHandle: String
) {
  private[storage] def receipt: String = receiptHandle
  override def toString: String =
    s"SemanticChunkDelivery(sourceId=$sourceId,runId=$runId,chunkId=$chunkId,receipt=<redacted>)"
}
enum DurableMixedDeliveryPoll {
  case Empty
  case Batch(
      queryDeliveries: Vector[DurableJobDelivery],
      semanticDeliveries: Vector[SemanticChunkDelivery],
      poisonCount: Int
  )
  case Uncertain
  case Failed(code: String)
}
enum DurableDeliveryPoll {
  case Empty
  case Batch(deliveries: Vector[DurableJobDelivery], poisonCount: Int)
  case Uncertain
  case Failed(code: String)
}
final case class DurableQueueAttributes(
    visible: Long,
    inFlight: Long,
    delayed: Long,
    visibilityTimeoutSeconds: Int,
    fifo: Boolean
)
enum DurableDeliveryMutation {
  case Applied
  case Uncertain
  case Rejected(code: String)
}
trait DurableJobDeliveryPort {

  /** A delivery is only a notification. Workers must read the permanent fenced head before any
    * provider work, and must not replay provider work after an uncertain prior outcome.
    */
  def receive(): DurableDeliveryPoll

  /** Mixed polling is opt-in at the queue binding; legacy implementations remain query-only. */
  def receiveMixed(): DurableMixedDeliveryPoll = receive() match {
    case DurableDeliveryPoll.Empty             => DurableMixedDeliveryPoll.Empty
    case DurableDeliveryPoll.Batch(ds, poison) =>
      DurableMixedDeliveryPoll.Batch(ds, Vector.empty, poison)
    case DurableDeliveryPoll.Uncertain    => DurableMixedDeliveryPoll.Uncertain
    case DurableDeliveryPoll.Failed(code) => DurableMixedDeliveryPoll.Failed(code)
  }
  def extendVisibility(
      delivery: DurableJobDelivery,
      visibilityTimeoutSeconds: Int
  ): DurableDeliveryMutation

  /** Call only after terminal state and required audit have durable exact readback. */
  def acknowledge(delivery: DurableJobDelivery): DurableDeliveryMutation
  def acknowledge(delivery: SemanticChunkDelivery): DurableDeliveryMutation =
    DurableDeliveryMutation.Rejected("SemanticChunkAckUnsupported")
  def queueAttributes(): Either[StorageFailure, DurableQueueAttributes]
}

/** Bounded SQS Query API adapter. It uses only ReceiveMessage, ChangeMessageVisibility,
  * DeleteMessage and GetQueueAttributes; sends/provisioning are deliberately absent.
  */
final class ProductionSqsJobDeliveryTransport(
    binding: DurableSqsQueueBinding,
    signer: Option[StorageHttpSigner],
    exchangeFactory: () => StorageHttpExchange,
    clockMillis: () => Long = () => System.currentTimeMillis()
) extends DurableJobDeliveryPort
    with AutoCloseable {
  require(binding != null && exchangeFactory != null)
  private val testLoopback = binding.allowLoopbackForTests
  require(testLoopback || signer.nonEmpty, "production SQS signing is required")
  private val closed = new java.util.concurrent.atomic.AtomicBoolean(false)

  private def form(fields: Vector[(String, String)]): Array[Byte] =
    fields
      .map { case (k, v) => enc(k) + "=" + enc(v) }
      .mkString("&")
      .getBytes(StandardCharsets.UTF_8)
  private def enc(v: String): String = URLEncoder.encode(v, StandardCharsets.UTF_8)
  private def request(
      operation: StorageHttpOperation,
      action: String,
      extra: Vector[(String, String)]
  ): StorageHttpRequest = {
    val body = form(Vector("Action" -> action, "Version" -> "2012-11-05") ++ extra)
    require(body.length <= binding.maxRequestBytes, "SQS request exceeds byte cap")
    StorageHttpRequest(
      operation,
      binding.queueUrl,
      binding.queueName,
      Map("Content-Type" -> "application/x-www-form-urlencoded; charset=utf-8"),
      body
    )
  }
  private def invoke(r: StorageHttpRequest): StorageHttpResponse = {
    if (closed.get()) throw StorageFailure("SqsTransportClosed", "queue transport is closed", false)
    require(
      r.uri == binding.queueUrl && r.resource == binding.queueName && r.operation.service == "sqs"
    )
    val deadline = Math.addExact(clockMillis(), binding.operationTimeoutMillis)
    val guard = new StorageCallGuard(
      1,
      binding.maxRequestBytes.toLong + binding.maxResponseBytes.toLong,
      deadline,
      binding.requestTimeoutMillis,
      clockMillis
    )
    try {
      guard.addBytes(r.body.length.toLong)
      guard.request { permit =>
        permit.checkActive()
        val signed = signer match {
          case Some(s)              => s.sign(r)
          case None if testLoopback => r
          case None                 =>
            throw StorageFailure("SignerRequired", "SQS request signing is required", false)
        }
        require(
          signed.operation == r.operation && signed.uri == r.uri && signed.method == "POST" &&
            signed.resource == r.resource && java.util.Arrays.equals(signed.body, r.body),
          "signer changed SQS request"
        )
        if (!testLoopback)
          require(
            signed.headers.keys.exists(_.equalsIgnoreCase("authorization")) && signed.headers.keys
              .exists(_.equalsIgnoreCase("x-amz-date"))
          )
        val exchange = exchangeFactory()
        val response = try
          exchange.send(signed, binding.requestTimeoutMillis, binding.maxResponseBytes.toLong)
        catch {
          case e: StorageFailure =>
            throw StorageFailure(
              if (r.operation == StorageHttpOperation.SqsGetQueueAttributes) e.code
              else "SqsOutcomeUncertain",
              "SQS request failed after dispatch",
              r.operation == StorageHttpOperation.SqsGetQueueAttributes,
              outcomeUncertain = r.operation != StorageHttpOperation.SqsGetQueueAttributes
            )
          case NonFatal(_) =>
            throw StorageFailure(
              if (r.operation == StorageHttpOperation.SqsGetQueueAttributes) "SqsReadFailed"
              else "SqsOutcomeUncertain",
              "SQS request failed after dispatch",
              r.operation == StorageHttpOperation.SqsGetQueueAttributes,
              outcomeUncertain = r.operation != StorageHttpOperation.SqsGetQueueAttributes
            )
        } finally {
          exchange match { case closeable: AutoCloseable => closeable.close(); case _ => () }
        }
        require(response.body.length <= binding.maxResponseBytes, "SQS response exceeds byte cap")
        guard.addBytes(response.body.length.toLong)
        if (response.status >= 300 && response.status < 400)
          throw StorageFailure(
            "SqsRedirectRejected",
            "SQS redirects are disabled",
            false,
            outcomeUncertain = true
          )
        response
      }
    } finally guard.close()
  }

  private def xml(response: StorageHttpResponse): Element = {
    if (response.status < 200 || response.status >= 300) {
      val uncertain = response.status >= 500 || response.status == 408
      throw StorageFailure(
        if (uncertain) "SqsOutcomeUncertain" else "SqsRejected",
        "SQS service rejected request",
        false,
        outcomeUncertain = uncertain
      )
    }
    val factory = DocumentBuilderFactory.newInstance()
    factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true)
    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
    factory.setFeature("http://xml.org/sax/features/external-general-entities", false)
    factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false)
    factory.setXIncludeAware(false)
    factory.setExpandEntityReferences(false)
    factory
      .newDocumentBuilder()
      .parse(new java.io.ByteArrayInputStream(response.body))
      .getDocumentElement
  }
  private def child(e: Element, name: String): Option[String] = {
    val list = e.getElementsByTagName(name)
    if (list.getLength == 0) None else Some(list.item(0).getTextContent)
  }
  private val jobPattern = "job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-a[0-9a-f]{3}-[0-9a-f]{12}".r
  private def parseDelivery(body: String, receipt: String): Option[DurableJobDelivery] = try {
    require(
      body
        .getBytes(StandardCharsets.UTF_8)
        .length <= 64 * 1024 && receipt.nonEmpty && receipt.length <= 64 * 1024 && !receipt.exists(
        _.isControl
      )
    )
    val json = ujson.read(body)
    require(
      json.isInstanceOf[Obj] && json.obj.keySet == Set(
        "businessId",
        "jobId",
        "callerId",
        "requestDigest",
        "sourceId",
        "runId",
        "infraGate"
      )
    )
    require(
      json("infraGate").isInstanceOf[Obj] && json("infraGate").obj.keySet == Set(
        "productionReady"
      ) &&
        json("infraGate")("productionReady") == Bool(true),
      "workflow production gate is not open"
    )
    def str(key: String): String = json(key) match {
      case Str(v) if v.nonEmpty && v.length <= 512 && !v.exists(_.isControl) => v;
      case _ => throw new IllegalArgumentException
    }
    val business = str("businessId")
    val job = str("jobId")
    val caller = str("callerId")
    val digest = str("requestDigest")
    val source = str("sourceId")
    val run = str("runId")
    require(
      jobPattern.matches(job) && digest.matches(
        "[0-9a-f]{64}"
      ) && source == binding.sourceId && run == binding.runId
    )
    require(
      caller.matches("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}") && business.matches(
        "[A-Za-z0-9][A-Za-z0-9._:-]{0,255}"
      )
    )
    Some(new DurableJobDelivery(business, job, caller, digest, source, run, receipt))
  } catch { case NonFatal(_) => None }

  private def parseSemanticDelivery(body: String, receipt: String): Option[SemanticChunkDelivery] =
    if (!binding.acceptSemanticChunks) None
    else
      try {
        val bodyBytes = body.getBytes(StandardCharsets.UTF_8)
        require(bodyBytes.length <= math.min(binding.maxRequestBytes, 64 * 1024))
        require(receipt.nonEmpty && receipt.length <= 64 * 1024 && !receipt.exists(_.isControl))
        val json = ujson.read(body)
        require(
          json.isInstanceOf[Obj] && json.obj.keySet == Set(
            "schema",
            "sourceId",
            "runId",
            "chunkId",
            "manifestSha256",
            "manifest",
            "infraGate"
          )
        )
        require(json("schema") == Str("scholarchain.semantic-chunk.v1"))
        require(
          json("infraGate")
            .isInstanceOf[Obj] && json("infraGate").obj.keySet == Set("productionReady") &&
            json("infraGate")("productionReady") == Bool(true)
        )
        def field(key: String): String = json(key) match {
          case Str(v) if v.nonEmpty && v.length <= 64 * 1024 && !v.exists(_.isControl) => v
          case _ => throw new IllegalArgumentException
        }
        val source = field("sourceId")
        val run = field("runId")
        val chunk = field("chunkId")
        val digest = field("manifestSha256")
        val manifestText = json("manifest") match {
          case Str(v) if v.nonEmpty => v
          case _                    => throw new IllegalArgumentException
        }
        require(source == binding.sourceId && run == binding.runId)
        require(chunk.matches("chunk:[0-9a-f]{64}") && digest.matches("[0-9a-f]{64}"))
        val manifestBuffer = StandardCharsets.UTF_8
          .newEncoder()
          .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
          .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
          .encode(java.nio.CharBuffer.wrap(manifestText))
        val manifestBytes = new Array[Byte](manifestBuffer.remaining())
        manifestBuffer.get(manifestBytes)
        require(manifestBytes.length <= 48 * 1024)
        require(Hashing.sha256(manifestBytes) == digest)
        val manifest = SemanticManifestCodec.decode(manifestBytes, 48 * 1024)
        require(manifest.documents.size == 1 && manifest.run.runId == run)
        require(manifest.documents.head.run.runId == run)
        require(chunk == s"chunk:${manifest.documents.head.documentIdentity}")
        val bounds = manifest.bounds
        require(bounds.maxDocuments == 1 && bounds.maxBatchDocuments == 1)
        require(bounds.maxTextBytes <= 48 * 1024 && bounds.maxBatchBytes <= 48 * 1024)
        require(bounds.maxAttempts <= 5 && bounds.maxStageCalls <= 256)
        require(bounds.perCallTimeoutMillis <= 30000L)
        val now = clockMillis()
        require(
          bounds.deadlineEpochMillis > now && bounds.deadlineEpochMillis - now <= 15L * 60L * 1000L
        )
        Some(new SemanticChunkDelivery(source, run, chunk, digest, manifest, receipt))
      } catch { case NonFatal(_) => None }

  /** Receives once and classifies both protocols. Semantic acceptance requires explicit binding
    * opt-in.
    */
  override def receiveMixed(): DurableMixedDeliveryPoll = try {
    val response = invoke(
      request(
        StorageHttpOperation.SqsReceiveMessage,
        "ReceiveMessage",
        Vector(
          "MaxNumberOfMessages" -> "1",
          "WaitTimeSeconds" -> binding.waitTimeSeconds.toString,
          "VisibilityTimeout" -> binding.visibilityTimeoutSeconds.toString
        )
      )
    )
    val messages = xml(response).getElementsByTagName("Message")
    val queries = Vector.newBuilder[DurableJobDelivery]
    val chunks = Vector.newBuilder[SemanticChunkDelivery]
    var poison = 0
    var i = 0
    while (i < messages.getLength) {
      val element = messages.item(i).asInstanceOf[Element]
      val body = child(element, "Body")
      val receipt = child(element, "ReceiptHandle")
      val parsed: Option[Either[DurableJobDelivery, SemanticChunkDelivery]] = for {
        b <- body; r <- receipt
        value <- parseDelivery(b, r).map(Left(_)).orElse(parseSemanticDelivery(b, r).map(Right(_)))
      } yield value
      parsed match {
        case Some(Left(query))  => queries += query
        case Some(Right(chunk)) => chunks += chunk
        case None               => poison += 1
      }
      i += 1
    }
    val qs = queries.result()
    val rawChunks = chunks.result()
    val duplicates =
      rawChunks.groupBy(_.chunkId).collect { case (id, values) if values.size > 1 => id }.toSet
    val accepted = rawChunks.filterNot(d => duplicates(d.chunkId))
    poison += rawChunks.size - accepted.size
    if (qs.isEmpty && accepted.isEmpty && poison == 0) DurableMixedDeliveryPoll.Empty
    else DurableMixedDeliveryPoll.Batch(qs, accepted, poison)
  } catch {
    case e: StorageFailure if e.outcomeUncertain => DurableMixedDeliveryPoll.Uncertain
    case e: StorageFailure                       => DurableMixedDeliveryPoll.Failed(e.code)
    case NonFatal(_)                             => DurableMixedDeliveryPoll.Uncertain
  }

  def receive(): DurableDeliveryPoll = try {
    val response = invoke(
      request(
        StorageHttpOperation.SqsReceiveMessage,
        "ReceiveMessage",
        Vector(
          "MaxNumberOfMessages" -> binding.maxBatchSize.toString,
          "WaitTimeSeconds" -> binding.waitTimeSeconds.toString,
          "VisibilityTimeout" -> binding.visibilityTimeoutSeconds.toString
        )
      )
    )
    val root = xml(response)
    val messages = root.getElementsByTagName("Message")
    val out = Vector.newBuilder[DurableJobDelivery]
    var poison = 0
    var i = 0
    while (i < messages.getLength) {
      val element = messages.item(i).asInstanceOf[Element]
      val parsed = for {
        body <- child(element, "Body"); receipt <- child(element, "ReceiptHandle");
        delivery <- parseDelivery(body, receipt)
      } yield delivery
      parsed match { case Some(value) => out += value; case None => poison += 1 }
      i += 1
    }
    val found = out.result()
    if (found.isEmpty && poison == 0) DurableDeliveryPoll.Empty
    else DurableDeliveryPoll.Batch(found, poison)
  } catch {
    case e: StorageFailure if e.outcomeUncertain => DurableDeliveryPoll.Uncertain
    case e: StorageFailure                       => DurableDeliveryPoll.Failed(e.code)
    case NonFatal(_)                             => DurableDeliveryPoll.Uncertain
  }

  private def mutate(
      delivery: DurableJobDelivery,
      op: StorageHttpOperation,
      action: String,
      fields: Vector[(String, String)]
  ): DurableDeliveryMutation = {
    if (delivery.sourceId != binding.sourceId || delivery.runId != binding.runId)
      return DurableDeliveryMutation.Rejected("DeliveryBindingMismatch")
    try {
      val response = invoke(request(op, action, fields))
      xml(response)
      DurableDeliveryMutation.Applied
    } catch {
      case e: StorageFailure if e.outcomeUncertain => DurableDeliveryMutation.Uncertain
      case e: StorageFailure                       => DurableDeliveryMutation.Rejected(e.code)
      case NonFatal(_)                             => DurableDeliveryMutation.Uncertain
    }
  }
  def extendVisibility(
      delivery: DurableJobDelivery,
      visibilityTimeoutSeconds: Int
  ): DurableDeliveryMutation = {
    require(visibilityTimeoutSeconds >= 1 && visibilityTimeoutSeconds <= 180)
    mutate(
      delivery,
      StorageHttpOperation.SqsChangeMessageVisibility,
      "ChangeMessageVisibility",
      Vector(
        "ReceiptHandle" -> delivery.receipt,
        "VisibilityTimeout" -> visibilityTimeoutSeconds.toString
      )
    )
  }
  def acknowledge(delivery: DurableJobDelivery): DurableDeliveryMutation =
    mutate(
      delivery,
      StorageHttpOperation.SqsDeleteMessage,
      "DeleteMessage",
      Vector("ReceiptHandle" -> delivery.receipt)
    )

  override def acknowledge(delivery: SemanticChunkDelivery): DurableDeliveryMutation = {
    if (
      delivery.sourceId != binding.sourceId || delivery.runId != binding.runId || !binding.acceptSemanticChunks
    )
      return DurableDeliveryMutation.Rejected("DeliveryBindingMismatch")
    mutateReceipt(delivery.receipt)
  }
  private def mutateReceipt(receipt: String): DurableDeliveryMutation = try {
    val response = invoke(
      request(
        StorageHttpOperation.SqsDeleteMessage,
        "DeleteMessage",
        Vector("ReceiptHandle" -> receipt)
      )
    )
    xml(response)
    DurableDeliveryMutation.Applied
  } catch {
    case e: StorageFailure if e.outcomeUncertain => DurableDeliveryMutation.Uncertain
    case e: StorageFailure                       => DurableDeliveryMutation.Rejected(e.code)
    case NonFatal(_)                             => DurableDeliveryMutation.Uncertain
  }

  def queueAttributes(): Either[StorageFailure, DurableQueueAttributes] = try {
    val response = invoke(
      request(
        StorageHttpOperation.SqsGetQueueAttributes,
        "GetQueueAttributes",
        Vector(
          "AttributeName.1" -> "ApproximateNumberOfMessages",
          "AttributeName.2" -> "ApproximateNumberOfMessagesNotVisible",
          "AttributeName.3" -> "ApproximateNumberOfMessagesDelayed",
          "AttributeName.4" -> "VisibilityTimeout",
          "AttributeName.5" -> "FifoQueue"
        )
      )
    )
    val root = xml(response)
    val attrs = root.getElementsByTagName("Attribute")
    val values = (0 until attrs.getLength).map { i =>
      val attr = attrs.item(i).asInstanceOf[Element]
      val name = child(attr, "Name").getOrElse(throw new IllegalArgumentException)
      val value = child(attr, "Value").getOrElse(throw new IllegalArgumentException)
      name -> value
    }.toMap
    def long(name: String): Long =
      values.get(name).map(_.toLong).getOrElse(throw new IllegalArgumentException)
    val result = DurableQueueAttributes(
      long("ApproximateNumberOfMessages"),
      long("ApproximateNumberOfMessagesNotVisible"),
      long("ApproximateNumberOfMessagesDelayed"),
      long("VisibilityTimeout").toInt,
      values.get("FifoQueue").contains("true")
    )
    require(
      result.visible >= 0 && result.inFlight >= 0 && result.delayed >= 0 && result.visibilityTimeoutSeconds == binding.visibilityTimeoutSeconds && result.fifo
    )
    Right(result)
  } catch {
    case NonFatal(_) =>
      Left(
        StorageFailure("SqsQueueAttributesFailed", "queue attributes could not be verified", true)
      )
  }
  def close(): Unit = closed.set(true)
}
