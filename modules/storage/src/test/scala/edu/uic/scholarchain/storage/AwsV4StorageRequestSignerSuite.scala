package edu.uic.scholarchain.storage

import java.net.URI
import munit.FunSuite

/** Real AWS SDK signer with public dummy credentials only; no network or credential provider. */
final class AwsV4StorageRequestSignerSuite extends FunSuite {
  private val signer = new AwsV4StorageRequestSigner(
    AwsStaticSessionCredentials.fromExplicitValues(
      "TESTACCESSKEY",
      "test-only-not-a-secret-key",
      "test-only-session-token"
    ),
    "us-east-2"
  )

  private def signedScope(operation: StorageHttpOperation, uri: URI): String = {
    val (headers, body) =
      if (operation.method == "GET") Map("Accept" -> "application/json") -> Array.emptyByteArray
      else
        Map("Content-Type" -> "application/json") ->
          "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8)
    val request = StorageHttpRequest(operation, uri, "test-resource", headers, body)
    val signed = signer.sign(request)
    assertEquals(signed.uri, uri)
    signed.headers
      .collectFirst { case (name, value) if name.equalsIgnoreCase("authorization") => value }
      .getOrElse(fail("AWS SDK signer did not return an Authorization header"))
  }

  private def assertScope(authorization: String, service: String): Unit = {
    assert(
      authorization.matches(
        s"AWS4-HMAC-SHA256 Credential=TESTACCESSKEY/[0-9]{8}/us-east-2/${service}/aws4_request,.*"
      ),
      s"Authorization header has an unexpected credential scope for $service"
    )
  }

  test("Converse and InvokeModel keep runtime endpoint routing and sign exact bedrock scope") {
    val cases = Vector(
      StorageHttpOperation.BedrockConverse -> "https://bedrock-runtime.us-east-2.amazonaws.com/model/amazon.nova-lite-v1%3A0/converse",
      StorageHttpOperation.BedrockInvokeModel -> "https://bedrock-runtime.us-east-2.amazonaws.com/model/amazon.titan-embed-text-v2%3A0/invoke"
    )
    cases.foreach { case (operation, address) =>
      assertEquals(operation.service, "bedrock-runtime")
      val authorization = signedScope(operation, URI.create(address))
      assertScope(authorization, "bedrock")
      assert(!authorization.contains("/us-east-2/bedrock-runtime/aws4_request"))
    }
  }

  test("metadata and DynamoDB retain their existing exact signing names") {
    val metadata = signedScope(
      StorageHttpOperation.BedrockGetFoundationModelAvailability,
      URI.create(
        "https://bedrock.us-east-2.amazonaws.com/foundation-model-availability/amazon.nova-lite-v1%3A0"
      )
    )
    assertScope(metadata, "bedrock")

    val dynamo = signedScope(
      StorageHttpOperation.DynamoGetItem,
      URI.create("https://dynamodb.us-east-2.amazonaws.com/")
    )
    assertScope(dynamo, "dynamodb")
  }
}
