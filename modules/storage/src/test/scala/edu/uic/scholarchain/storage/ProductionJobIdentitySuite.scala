package edu.uic.scholarchain.storage

import munit.FunSuite

final class ProductionJobIdentitySuite extends FunSuite {
  test("idempotency identity is deterministic and preserves accepted wire shapes") {
    val first = ProductionJobIdentity.from("caller-a", "team", "key-1")
    val replay = ProductionJobIdentity.from("caller-a", "team", "key-1")
    assertEquals(first, replay)
    assert(
      first.jobId.matches("job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-a[0-9a-f]{3}-[0-9a-f]{12}")
    )
    assert(first.queryId.matches("query:production:[0-9a-f]{64}"))
    assertEquals(ProductionJobIdentity.fromDigest(first.keyDigest).jobId, first.jobId)
    assertEquals(ProductionJobIdentity.fromDigest(first.keyDigest).queryId, first.queryId)
    assertEquals(first.keyDigest.length, 64)
  }

  test("caller, operation, and key are all bound into the reservation identity") {
    val base = ProductionJobIdentity.from("caller-a", "team", "key-1")
    assertNotEquals(base, ProductionJobIdentity.from("caller-b", "team", "key-1"))
    assertNotEquals(base, ProductionJobIdentity.from("caller-a", "paper", "key-1"))
    assertNotEquals(base, ProductionJobIdentity.from("caller-a", "team", "key-2"))
  }

  test("invalid identity components fail before any adapter call") {
    intercept[IllegalArgumentException](ProductionJobIdentity.from("caller", "team", "bad\nkey"))
    intercept[IllegalArgumentException](ProductionJobIdentity.from("", "team", "key"))
  }

  test("canonical retained requests are byte bounded and hashed") {
    val request = ujson.Obj("b" -> 2, "a" -> 1)
    assertEquals(
      RetainedHeadEncoding.requestDigest(request),
      RetainedHeadEncoding.requestDigest(ujson.Obj("a" -> 1, "b" -> 2))
    )
    intercept[IllegalArgumentException](
      RetainedHeadEncoding.requestDigest(
        ujson.Str("x" * (RetainedHeadEncoding.maxRequestBytes + 1))
      )
    )
  }
}
