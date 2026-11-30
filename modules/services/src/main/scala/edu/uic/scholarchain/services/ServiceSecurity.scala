package edu.uic.scholarchain.services

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

final case class Caller(principalId: String, scopes: Set[String]) {
  require(principalId.matches("[A-Za-z0-9._:-]{1,128}"))
  require(scopes.forall(s => s == "*" || s.matches("[a-z][a-z0-9:._-]{0,63}")))
  def permits(scope: String): Boolean = scopes.contains(scope) || scopes.contains("*")
}

trait CallerAuthenticator {
  def authenticate(authorization: Option[String]): Either[ApiError, Caller]

  /** Identifies a bounded correlation value containing this authenticator's private credential. */
  def containsConfiguredCredential(candidate: String): Boolean = false
}

/** In-memory reflection guard for already injected runtime credentials; never renders values. */
final class RuntimeSecretReflectionGuard private (private val secrets: Vector[Array[Byte]]) {
  def contains(candidate: String): Boolean = {
    val bytes = Option(candidate).fold(Array.emptyByteArray)(_.getBytes(StandardCharsets.UTF_8))
    secrets.exists { secret =>
      if (secret.isEmpty || secret.length > bytes.length) false
      else
        (0 to bytes.length - secret.length).exists { offset =>
          MessageDigest.isEqual(
            secret,
            java.util.Arrays.copyOfRange(bytes, offset, offset + secret.length)
          )
        }
    }
  }
  override def toString: String = "RuntimeSecretReflectionGuard(<redacted>)"
}

object RuntimeSecretReflectionGuard {
  val empty: RuntimeSecretReflectionGuard = new RuntimeSecretReflectionGuard(Vector.empty)
  def fromInjected(values: Iterable[String]): RuntimeSecretReflectionGuard = {
    val source = Option(values).map(_.iterator).getOrElse(Iterator.empty)
    val encoded = Vector.newBuilder[Array[Byte]]
    var count = 0
    var totalBytes = 0L
    while (source.hasNext) {
      val value = source.next()
      if (value == null) throw IllegalArgumentException("injected runtime secret is invalid")
      val bytes = value.getBytes(StandardCharsets.UTF_8)
      if (bytes.isEmpty || bytes.length > 16384 || count >= 16)
        throw IllegalArgumentException("injected runtime secret set exceeds its bound")
      totalBytes = Math.addExact(totalBytes, bytes.length.toLong)
      if (totalBytes > 65536L)
        throw IllegalArgumentException("injected runtime secret set exceeds its bound")
      encoded += bytes
      count += 1
    }
    new RuntimeSecretReflectionGuard(encoded.result())
  }
}

/** Single-principal local profile. Token bytes are never rendered or logged. */
final class LocalBearerAuthenticator private (
    tokenBytes: Array[Byte],
    principal: Caller
) extends CallerAuthenticator {
  override def containsConfiguredCredential(candidate: String): Boolean = {
    val bytes = Option(candidate).fold(Array.emptyByteArray)(_.getBytes(StandardCharsets.UTF_8))
    if (bytes.isEmpty || bytes.length > 128 || tokenBytes.length > bytes.length) false
    else {
      var matched = false
      var offset = 0
      val lastOffset = bytes.length - tokenBytes.length
      while (offset <= lastOffset) {
        val window = java.util.Arrays.copyOfRange(bytes, offset, offset + tokenBytes.length)
        matched = MessageDigest.isEqual(tokenBytes, window) | matched
        offset += 1
      }
      matched
    }
  }

  def authenticate(authorization: Option[String]): Either[ApiError, Caller] = {
    val supplied = authorization.flatMap { value =>
      if (value.length > 4096 || !value.startsWith("Bearer ")) None
      else Some(value.substring(7).getBytes(StandardCharsets.UTF_8))
    }
    supplied match {
      case Some(bytes) if MessageDigest.isEqual(tokenBytes, bytes) => Right(principal)
      case _ => Left(ApiError(401, "UNAUTHENTICATED", "A valid bearer token is required."))
    }
  }
}

object LocalBearerAuthenticator {
  def fromEnvironment(
      variable: String,
      principalId: String,
      scopes: Set[String]
  ): Either[String, LocalBearerAuthenticator] =
    sys.env
      .get(variable)
      .toRight(s"$variable must contain a bearer token of at least 32 bytes")
      .flatMap(token =>
        fromToken(token, principalId, scopes).left
          .map(_ => s"$variable must contain a bearer token of at least 32 bytes")
      )

  def fromToken(
      token: String,
      principalId: String,
      scopes: Set[String]
  ): Either[String, LocalBearerAuthenticator] = {
    val bytes = Option(token).fold(Array.emptyByteArray)(_.getBytes(StandardCharsets.UTF_8))
    if (
      bytes.length < 32 || bytes.length > 4089 ||
      !token.matches("[A-Za-z0-9._~+/=-]{32,4089}")
    )
      Left("bearer token must contain 32 to 4089 safe ASCII characters")
    else
      try Right(new LocalBearerAuthenticator(bytes, Caller(principalId, scopes)))
      catch { case _: IllegalArgumentException => Left("local principal configuration is invalid") }
  }
}

/** Missing adapter keeps the service unready and rejects every protected route. */
object UnconfiguredAuthenticator extends CallerAuthenticator {
  def authenticate(authorization: Option[String]): Either[ApiError, Caller] =
    Left(
      ApiError(
        503,
        "AUTHENTICATION_UNAVAILABLE",
        "Authentication is not configured.",
        retryable = true
      )
    )
}
