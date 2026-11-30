package edu.uic.scholarchain.storage

import munit.FunSuite
import scala.concurrent.duration.*

/** Only discovered in storageAwsContract. Build gating requires every explicit bound and resource.
  */
final class StorageAwsContractSuite extends FunSuite {
  private val prefix = AwsContractScope.propertyPrefix
  private val remainingProfileMillis = sys.props
    .get(prefix + "deadlineEpochMillis")
    .flatMap(_.toLongOption)
    .map(_ - System.currentTimeMillis())
    .getOrElse(AwsContractScope.maxTimeoutMillis)
  override val munitTimeout = math.max(1L, remainingProfileMillis + 10000L).millis

  test("explicit bounded profile performs repository-owned synthetic roundtrip contract") {
    val properties = sys.props.iterator.collect {
      case (key, value) if key.startsWith(prefix) => key -> value
    }.toMap
    val config = AwsContractRuntimeConfig.fromProperties(properties)
    val receipt = AwsContractEntrypoint.run(
      properties,
      System.currentTimeMillis(),
      () => System.currentTimeMillis()
    )
    assert(
      receipt.objects >= 1,
      "profile must write and read back at least one versioned S3 object"
    )
    assert(receipt.dynamoItems >= 1, "profile must exercise conditional DynamoDB persistence")
    assert(
      receipt.vertices >= 1 && receipt.edges >= 1,
      "profile must load and verify graph endpoints/evidence"
    )
    assert(receipt.vectors >= 1, "profile must write, query and read vector metadata")
    assert(
      receipt.verification.complete,
      "profile did not verify all roundtrip and provenance assertions"
    )
    assert(receipt.requests > 0 && receipt.requests <= config.scope.maxRequests)
  }
}
