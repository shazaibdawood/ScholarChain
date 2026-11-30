package edu.uic.scholarchain.storage

import edu.uic.scholarchain.core.*
import java.time.Instant
import munit.FunSuite
import ujson.*

final class DynamoRuntimeAuditPortSuite extends FunSuite {
  private val run = RunProvenance(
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
  private val auditProvenance = Provenance(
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
  private val record = RuntimeAuditRecord(
    "request-a",
    "trace-a",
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
    auditProvenance
  )

  private final class FakeDynamo extends DynamoTransport {
    private var rows = Map.empty[(String, String, String), Value]
    var timeoutAfterWrite = false
    var corruptRead = false
    var failRead = false
    var putCount = 0
    var interruptedPut = false
    private def decode(v: Value): Value = v match {
      case o: Obj if o.obj.size == 1 && o.obj.contains("S")    => o("S")
      case o: Obj if o.obj.size == 1 && o.obj.contains("N")    => Num(o("N").str.toDouble)
      case o: Obj if o.obj.size == 1 && o.obj.contains("NULL") => Null
      case o: Obj if o.obj.size == 1 && o.obj.contains("BOOL") => o("BOOL")
      case o: Obj if o.obj.size == 1 && o.obj.contains("M")    =>
        Obj.from(o("M").obj.toVector.map((k, x) => k -> decode(x)))
      case o: Obj if o.obj.size == 1 && o.obj.contains("L") => Arr.from(o("L").arr.map(decode))
      case o: Obj => Obj.from(o.obj.toVector.map((k, x) => k -> decode(x)))
      case x      => x
    }
    def putItem(request: Value): Unit = synchronized {
      putCount += 1
      if (interruptedPut) throw new InterruptedException("synthetic interruption")
      require(
        request.obj
          .get("ConditionExpression")
          .contains(
            Str("attribute_not_exists(#pk) AND attribute_not_exists(#sk)")
          ),
        "audit mutation must be create-only"
      )
      val table = request("TableName").str
      val item = decode(request("Item"))
      val key = (table, item("artifact_id").str, item("version#run_id").str)
      if (rows.contains(key))
        throw StorageFailure("ConditionalCheckFailedException", "conditional conflict", false)
      rows += key -> request("Item")
      if (timeoutAfterWrite) throw StorageFailure("HttpOutcomeUncertain", "uncertain", false, true)
    }
    def getItem(request: Value): Option[Value] = synchronized {
      if (failRead) throw StorageFailure("ReadUnavailable", "synthetic read failure", false)
      val table = request("TableName").str
      val key =
        (table, request("Key")("artifact_id")("S").str, request("Key")("version#run_id")("S").str)
      rows.get(key).map { wire =>
        val decoded = decode(wire)
        if (corruptRead)
          Obj.from(decoded.obj.toSeq.map { case (k, v) => k -> v } :+ ("payload" -> Obj()))
        else decoded
      }
    }
  }

  test("durable append has exact strong readback and replays idempotently") {
    val transport = new FakeDynamo
    val port = new DynamoRuntimeAuditPort(transport, run)
    val receipt = port.append(record).toOption.get
    assertEquals(port.read(receipt).toOption.get, record)
    assertEquals(port.append(record).toOption.get, receipt)
  }

  test("same audit identity with different content preserves the first immutable receipt") {
    val transport = new FakeDynamo
    val port = new DynamoRuntimeAuditPort(transport, run)
    val originalReceipt = port.append(record).toOption.get
    val conflicting = record.copy(answerHash = Some("f" * 64))

    val conflict = port.append(conflicting)

    assert(conflict.isLeft)
    assertEquals(conflict.swap.toOption.get.code, "AuditWriteUncertain")
    assertEquals(port.read(originalReceipt).toOption.get, record)
    assertEquals(port.append(record).toOption.get, originalReceipt)
    assertEquals(transport.putCount, 3)
  }

  test("concurrent same-identity appends retain one exact record without overwriting") {
    val transport = new FakeDynamo
    val firstPort = new DynamoRuntimeAuditPort(transport, run)
    val secondPort = new DynamoRuntimeAuditPort(transport, run)
    val conflicting = record.copy(answerHash = Some("e" * 64))
    val start = new java.util.concurrent.CountDownLatch(1)
    val pool = java.util.concurrent.Executors.newFixedThreadPool(2)
    try {
      val first = pool.submit(
        new java.util.concurrent.Callable[Either[StorageFailure, AuditReceipt]] {
          def call(): Either[StorageFailure, AuditReceipt] = {
            start.await()
            firstPort.append(record)
          }
        }
      )
      val second = pool.submit(
        new java.util.concurrent.Callable[Either[StorageFailure, AuditReceipt]] {
          def call(): Either[StorageFailure, AuditReceipt] = {
            start.await()
            secondPort.append(conflicting)
          }
        }
      )
      start.countDown()
      val results = Vector(first.get(), second.get())
      assertEquals(results.count(_.isRight), 1)
      assertEquals(results.count(_.isLeft), 1)
      assertEquals(transport.putCount, 2)
      val receipt = results.flatMap(_.toOption).head
      val retained = firstPort.read(receipt).toOption.get
      assert(Set(record, conflicting).contains(retained))
    } finally pool.shutdownNow()
  }

  test("timeout after durable write is resolved by exact readback") {
    val transport = new FakeDynamo
    transport.timeoutAfterWrite = true
    val result = new DynamoRuntimeAuditPort(transport, run).append(record)
    assert(result.isRight)
  }

  test("unresolved readback after uncertain write returns uncertain without retrying mutation") {
    val transport = new FakeDynamo
    transport.timeoutAfterWrite = true
    transport.failRead = true
    val result = new DynamoRuntimeAuditPort(transport, run).append(record)
    assert(result.isLeft)
    assertEquals(result.swap.toOption.get.code, "AuditWriteUncertain")
    assertEquals(transport.putCount, 1)
  }

  test("interrupted mutation preserves cancellation and is never retried") {
    val transport = new FakeDynamo
    transport.interruptedPut = true
    try {
      var interrupted = false
      try new DynamoRuntimeAuditPort(transport, run).append(record)
      catch { case _: InterruptedException => interrupted = true }
      assert(interrupted)
      assert(Thread.currentThread().isInterrupted)
      assertEquals(transport.putCount, 1)
    } finally Thread.interrupted()
  }

  test("wrong run binding and unreadable retained records fail closed") {
    val transport = new FakeDynamo
    val port = new DynamoRuntimeAuditPort(transport, run)
    val other = record.copy(provenance =
      record.provenance.copy(runId = "run-11111111-1111-4111-8111-111111111111")
    )
    assert(port.append(other).isLeft)
    val receipt = port.append(record).toOption.get
    transport.corruptRead = true
    assert(port.read(receipt).isLeft)
  }
}
