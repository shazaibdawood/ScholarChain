package edu.uic.scholarchain.storage

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import edu.uic.scholarchain.core.*
import java.net.{InetSocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import ujson.*

/** Exercises the decoded Dynamo transport contract through the real local HTTP boundary. */
final class ProductionDynamoAuditHttpSuite extends FunSuite {
  test("runtime audit uses physical Dynamo table mapping and exact decoded strong readback") {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val rows = scala.collection.mutable.Map.empty[(String, String, String), Value]
    // Each append performs PutItem plus exact readback: 2 + 2 + 2 + 1 read + 2 replay.
    val auditRequestBudget = 9
    def canonical(value: Value): Value = value match {
      case obj: Obj =>
        Obj.from(obj.obj.toVector.sortBy(_._1).map { case (key, child) => key -> canonical(child) })
      case array: Arr => Arr.from(array.arr.map(canonical))
      case other      => other
    }
    server.createContext(
      "/",
      (exchange: HttpExchange) => {
        val request =
          ujson.read(new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8))
        val table = request("TableName").str
        val operation = exchange.getRequestHeaders.getFirst("X-Amz-Target")
        val response = if (operation.endsWith("PutItem")) {
          assertEquals(
            request("ConditionExpression").str,
            "attribute_not_exists(#pk) AND attribute_not_exists(#sk)"
          )
          assertEquals(
            request("ExpressionAttributeNames"),
            Obj("#pk" -> "artifact_id", "#sk" -> "version#run_id")
          )
          val wire = request("Item")
          val pk = wire("artifact_id")("S").str
          val sk = wire("version#run_id")("S").str
          val key = (table, pk, sk)
          if (rows.contains(key))
            Obj(
              "__type" -> "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
              "message" -> "conditional conflict"
            )
          else { rows(key) = canonical(wire); Obj() }
        } else {
          val keyJson = request("Key")
          val key = (table, keyJson("artifact_id")("S").str, keyJson("version#run_id")("S").str)
          rows.get(key).map(row => Obj("Item" -> row)).getOrElse(Obj())
        }
        val bytes = response.render().getBytes(StandardCharsets.UTF_8)
        val status =
          if (operation.endsWith("PutItem") && response.obj.contains("__type")) 400 else 200
        exchange.sendResponseHeaders(status, bytes.length.toLong)
        exchange.getResponseBody.write(bytes)
        exchange.close()
      }
    )
    server.start()
    val endpoint = URI.create(s"http://127.0.0.1:${server.getAddress.getPort}")
    val endpoints = ProductionStorageHttpEndpoints.loopbackForTests("us-east-2", endpoint)
    val client = new HttpClientExchange
    val http = new ProductionBoundedStorageHttpClient(
      endpoints,
      None,
      client,
      512 * 1024,
      512 * 1024,
      auditRequestBudget,
      System.currentTimeMillis() + 10000,
      3000
    )
    val physical = Map(
      "RunLedger" -> "phase13-RunLedger",
      "EntityLinkCache" -> "phase13-EntityLinkCache",
      "QuerySession" -> "phase13-QuerySession",
      "EvidenceBundle" -> "phase13-EvidenceBundle",
      "ArtifactRegistry" -> "phase13-ArtifactRegistry"
    )
    try {
      val run = RunProvenance(
        "run-00000000-0000-4000-8000-000000000000",
        "snapshot-v1",
        "policy-v1",
        None,
        None,
        None,
        "a" * 64,
        "b" * 64,
        "c" * 64,
        "d" * 64,
        "e" * 64
      )
      val provenance = Provenance(
        SourceType.ScholarChain,
        "test",
        "audit",
        "fixture-v1",
        None,
        Schema.Current,
        run.runId,
        "test",
        "policy-v1",
        Vector("source-fixture"),
        "2026-11-16T12:00:00Z"
      )
      val record = RuntimeAuditRecord(
        "request-http",
        "trace-http",
        "query:phase9:" + ("a" * 64),
        None,
        Vector.empty,
        Vector.empty,
        Vector.empty,
        None,
        Vector("prompt-v1"),
        Vector("model-v1"),
        None,
        1L,
        Vector(RuntimeStageOutcome("audit", RuntimeStageStatus.Succeeded)),
        None,
        None,
        AnswerDisposition.Abstained,
        provenance
      )
      val port = new DynamoRuntimeAuditPort(
        new ProductionDynamoHttpTransport(http, endpoints, physical),
        run
      )
      val receipt = port.append(record).toOption.get
      assertEquals(port.append(record).toOption.get, receipt)
      val retainedBeforeConflict = rows.values.head.render()
      val conflict = port.append(record.copy(answerHash = Some("f" * 64)))
      assert(conflict.isLeft)
      assertEquals(conflict.swap.toOption.get.code, "AuditWriteUncertain")
      assertEquals(port.read(receipt).toOption.get, record)
      assertEquals(port.append(record).toOption.get, receipt)
      assertEquals(rows.values.head.render(), retainedBeforeConflict)
      assertEquals(rows.keys.map(_._1).toSet, Set("phase13-ArtifactRegistry"))
      val retained = rows.values.head
      assert(retained("payload").isInstanceOf[Obj])
      assertEquals(retained("payload")("M")("recordType")("S").str, "runtime-audit")
    } finally { http.close(); server.stop(0) }
  }

  private final class HttpClientExchange extends StorageHttpExchange {
    private val client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build()
    def send(
        request: StorageHttpRequest,
        timeoutMillis: Long,
        maxResponseBodyBytes: Long
    ): StorageHttpResponse = {
      val builder =
        HttpRequest.newBuilder(request.uri).timeout(java.time.Duration.ofMillis(timeoutMillis))
      request.headers.foreach { case (key, value) => builder.header(key, value) }
      val response = client.send(
        builder.POST(HttpRequest.BodyPublishers.ofByteArray(request.body)).build(),
        HttpResponse.BodyHandlers.ofByteArray()
      )
      require(response.body().length.toLong <= maxResponseBodyBytes)
      StorageHttpResponse(
        response.statusCode(),
        response
          .headers()
          .map()
          .asScala
          .iterator
          .map { case (k, v) => k.toLowerCase(java.util.Locale.ROOT) -> v.asScala.mkString(",") }
          .toMap,
        response.body()
      )
    }
  }
}
