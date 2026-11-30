package edu.uic.scholarchain.services

import java.nio.file.{Files, LinkOption, Path}
import java.io.ByteArrayInputStream
import java.security.KeyStore
import java.security.cert.X509Certificate
import javax.net.ssl.{KeyManagerFactory, SSLContext}
import javax.net.ssl.TrustManagerFactory
import scala.util.control.NonFatal

/** Loads only an explicitly bound PKCS12 server key. Passwords are supplied by the caller and
  * cleared from the mutable buffer on every exit; no default credential or key-store discovery.
  */
object ProductionTlsContext {
  private val MaxKeyStoreBytes = 2 * 1024 * 1024
  private val MaxInjectedKeyStoreBytes = 48 * 1024
  private val MaxInjectedBase64Chars = 64 * 1024

  private[services] def decodeInjectedPkcs12(encoded: String): Either[String, Array[Byte]] = {
    if (encoded == null || encoded.isEmpty || encoded.length > MaxInjectedBase64Chars)
      return Left("runtime TLS injection exceeds its bound")
    try {
      val decoded = java.util.Base64.getDecoder.decode(encoded)
      if (
        decoded.isEmpty || decoded.length > MaxInjectedKeyStoreBytes ||
        java.util.Base64.getEncoder.encodeToString(decoded) != encoded
      ) {
        java.util.Arrays.fill(decoded, 0.toByte)
        Left("runtime TLS injection exceeds its bound")
      } else Right(decoded)
    } catch { case NonFatal(_) => Left("runtime TLS injection is invalid") }
  }

  /** Initializes from explicitly injected in-memory PKCS12 bytes; caller clears the byte array. */
  def loadPkcs12(bytes: Array[Byte], password: Array[Char]): Either[String, SSLContext] = {
    if (
      bytes == null || bytes.isEmpty || bytes.length > MaxInjectedKeyStoreBytes || password == null || password.isEmpty
    )
      return Left("explicit TLS key material is unavailable")
    try {
      val store = KeyStore.getInstance("PKCS12")
      val stream = new ByteArrayInputStream(bytes)
      try store.load(stream, password)
      finally stream.close()
      val aliases = store.aliases()
      var hasServerKey = false
      while (aliases.hasMoreElements) {
        val alias = aliases.nextElement()
        if (store.isKeyEntry(alias)) store.getCertificate(alias) match {
          case x509: X509Certificate =>
            x509.checkValidity()
            val accepted = x509.getPublicKey.getAlgorithm match {
              case "RSA" =>
                x509.getPublicKey
                  .asInstanceOf[java.security.interfaces.RSAPublicKey]
                  .getModulus
                  .bitLength >= 2048
              case "EC" =>
                x509.getPublicKey
                  .asInstanceOf[java.security.interfaces.ECPublicKey]
                  .getParams
                  .getOrder
                  .bitLength >= 256
              case _ => false
            }
            if (accepted) hasServerKey = true
          case _ => ()
        }
      }
      if (!hasServerKey) return Left("TLS key store has no acceptable server key")
      val managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
      managers.init(store, password)
      val context = SSLContext.getInstance("TLS")
      context.init(managers.getKeyManagers, null, new java.security.SecureRandom())
      Right(context)
    } catch { case NonFatal(_) => Left("TLS key store is invalid") }
    finally java.util.Arrays.fill(password, '\u0000')
  }

  /** Initializes a trust-only client context from explicitly injected in-memory PKCS12 bytes. */
  def loadTrustPkcs12(bytes: Array[Byte], password: Array[Char]): Either[String, SSLContext] = {
    if (
      bytes == null || bytes.isEmpty || bytes.length > MaxInjectedKeyStoreBytes || password == null || password.isEmpty
    )
      return Left("explicit TLS trust material is unavailable")
    try {
      val store = KeyStore.getInstance("PKCS12")
      val stream = new ByteArrayInputStream(bytes)
      try store.load(stream, password)
      finally stream.close()
      val aliases = store.aliases()
      var certificates = 0
      while (aliases.hasMoreElements) store.getCertificate(aliases.nextElement()) match {
        case x509: X509Certificate => x509.checkValidity(); certificates += 1
        case _                     => ()
      }
      if (certificates == 0) return Left("TLS trust store has no valid certificate")
      val managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
      managers.init(store)
      val context = SSLContext.getInstance("TLS")
      context.init(null, managers.getTrustManagers, new java.security.SecureRandom())
      Right(context)
    } catch { case NonFatal(_) => Left("TLS trust store is invalid") }
    finally java.util.Arrays.fill(password, '\u0000')
  }

  def loadPkcs12(path: Path, password: Array[Char]): Either[String, SSLContext] = {
    if (path == null || !path.isAbsolute || password == null || password.isEmpty)
      return Left("explicit TLS key material is unavailable")
    try {
      if (Files.isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
        return Left("explicit TLS key material is unavailable")
      val real = path.toRealPath(LinkOption.NOFOLLOW_LINKS)
      val size = Files.size(real)
      if (size <= 0 || size > MaxKeyStoreBytes)
        return Left("TLS key store exceeds its configured bound")
      val store = KeyStore.getInstance("PKCS12")
      val stream = Files.newInputStream(real)
      try store.load(stream, password)
      finally stream.close()
      val aliases = store.aliases()
      var hasServerKey = false
      while (aliases.hasMoreElements) {
        val alias = aliases.nextElement()
        if (store.isKeyEntry(alias)) {
          val cert = store.getCertificate(alias)
          cert match {
            case x509: X509Certificate =>
              x509.checkValidity()
              val keyAlgorithm = Option(x509.getPublicKey.getAlgorithm).getOrElse("")
              val keyBitsOk = keyAlgorithm match {
                case "RSA" =>
                  x509.getPublicKey
                    .asInstanceOf[java.security.interfaces.RSAPublicKey]
                    .getModulus
                    .bitLength >= 2048
                case "EC" =>
                  x509.getPublicKey
                    .asInstanceOf[java.security.interfaces.ECPublicKey]
                    .getParams
                    .getOrder
                    .bitLength >= 256
                case _ => false
              }
              if (keyBitsOk) hasServerKey = true
            case _ => ()
          }
        }
      }
      if (!hasServerKey) return Left("TLS key store has no acceptable server key")
      val managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
      managers.init(store, password)
      val context = SSLContext.getInstance("TLS")
      context.init(managers.getKeyManagers, null, new java.security.SecureRandom())
      Right(context)
    } catch { case NonFatal(_) => Left("TLS key store is invalid") }
    finally java.util.Arrays.fill(password, '\u0000')
  }

  /** Client context trusts only certificates explicitly present in this bounded PKCS12 store. */
  def loadTrustPkcs12(path: Path, password: Array[Char]): Either[String, SSLContext] = {
    if (path == null || !path.isAbsolute || password == null || password.isEmpty)
      return Left("explicit TLS trust material is unavailable")
    try {
      if (Files.isSymbolicLink(path) || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
        return Left("explicit TLS trust material is unavailable")
      val real = path.toRealPath(LinkOption.NOFOLLOW_LINKS)
      val size = Files.size(real)
      if (size <= 0 || size > MaxKeyStoreBytes)
        return Left("TLS trust store exceeds its configured bound")
      val store = KeyStore.getInstance("PKCS12")
      val stream = Files.newInputStream(real)
      try store.load(stream, password)
      finally stream.close()
      val aliases = store.aliases()
      var certificates = 0
      while (aliases.hasMoreElements) {
        val cert = store.getCertificate(aliases.nextElement())
        cert match {
          case x509: X509Certificate => x509.checkValidity(); certificates += 1
          case _                     => ()
        }
      }
      if (certificates == 0) return Left("TLS trust store has no valid certificate")
      val managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
      managers.init(store)
      val context = SSLContext.getInstance("TLS")
      context.init(null, managers.getTrustManagers, new java.security.SecureRandom())
      Right(context)
    } catch { case NonFatal(_) => Left("TLS trust store is invalid") }
    finally java.util.Arrays.fill(password, '\u0000')
  }
}
