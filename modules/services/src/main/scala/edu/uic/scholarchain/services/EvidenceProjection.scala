package edu.uic.scholarchain.services

import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.regex.Matcher
import scala.util.control.NonFatal
import ujson.*

/** Redacts credential fields and URI secrets at the API boundary without changing audited bytes. */
private[services] object EvidenceProjection {
  private val MaxEvidenceTextBytes = 4 * 1024 * 1024
  private val MaxEmbeddedJsonBytes = 32 * 1024
  private val MaxEmbeddedJsonBudgetBytes = 64 * 1024
  private val MaxEmbeddedDepth = 16
  private val UnsafeEmbeddedText = "[redacted:unsafe-json]"
  private val SourceProofMarker = "\nSOURCE PROOF: "
  private val DescriptiveTextPrefix = "UNTRUSTED DESCRIPTIVE TEXT: "
  private val TextUriPattern = "(?i)(?:https?|s3)://[^\\s<>\"']+".r
  private val SensitiveFields = Set(
    "authorization",
    "proxyauthorization",
    "cookie",
    "setcookie",
    "token",
    "accesstoken",
    "refreshtoken",
    "idtoken",
    "apikey",
    "xapikey",
    "password",
    "passwd",
    "secret",
    "clientsecret",
    "credential",
    "credentials",
    "bearer",
    "sessiontoken",
    "privatekey",
    "secretkey",
    "csrftoken"
  )
  private val UriFields = Set(
    "sourceuri",
    "uri",
    "url",
    "sourceurl",
    "repositoryurl",
    "permalink",
    "canonicalurl",
    "landingpageurl"
  )
  private val EvidenceItemFields = Set(
    "evidenceId",
    "evidenceType",
    "provenance",
    "schemaVersion"
  )

  def safe(value: Value): Value = value match {
    case obj: Obj =>
      Obj.from(obj.value.toVector.flatMap { case (key, child) =>
        val normalized = key.toLowerCase(java.util.Locale.ROOT).filter(_.isLetterOrDigit)
        if (isEvidenceItem(obj) && key == "score") Vector.empty[(String, Value)]
        else if (SensitiveFields.contains(normalized)) Vector(key -> Str("[redacted]"))
        else if (isEvidenceItem(obj) && key == "text")
          Vector(
            key -> (child match {
              case Str(raw) => Str(safeEvidenceText(raw))
              case other    => safe(other)
            })
          )
        else if (UriFields.contains(normalized))
          Vector(key -> (child match {
            case Str(raw) => Str(safeUri(raw))
            case Null     => Null
            case _        => Null
          }))
        else Vector(key -> safe(child))
      })
    case array: Arr => Arr.from(array.value.map(safe))
    case Str(raw)   => Str(sanitizePublicJsonString(raw))
    case other      => other
  }

  private def isEvidenceItem(obj: Obj): Boolean = {
    val fields = obj.value.keySet
    EvidenceItemFields.subsetOf(fields) &&
    obj.value.get("evidenceId").exists(_.isInstanceOf[Str]) &&
    obj.value.get("evidenceType").exists(_.isInstanceOf[Str]) &&
    obj.value.get("score").forall(_.isInstanceOf[Num]) &&
    obj.value.get("provenance").exists(_.isInstanceOf[Obj])
  }

  private final class EmbeddedJsonBudget(var remainingBytes: Int)

  /** Applies structured redaction to JSON-looking public strings without rewriting clean values. */
  private def sanitizePublicJsonString(raw: String): String =
    if (looksLikeStructuredJson(raw) || hasLeadingQuote(raw))
      sanitizeEmbeddedJson(raw, new EmbeddedJsonBudget(MaxEmbeddedJsonBudgetBytes), depth = 0)
    else raw

  private def safeEvidenceText(raw: String): String = {
    sanitizeEvidenceText(raw, new EmbeddedJsonBudget(MaxEmbeddedJsonBudgetBytes), depth = 0)
  }

  private def sanitizeEvidenceText(
      raw: String,
      budget: EmbeddedJsonBudget,
      depth: Int
  ): String = {
    if (raw.length > MaxEvidenceTextBytes) UnsafeEmbeddedText
    else {
      val bytes = raw.getBytes(StandardCharsets.UTF_8)
      if (bytes.length > MaxEvidenceTextBytes) UnsafeEmbeddedText
      else {
        val marker = raw.lastIndexOf(SourceProofMarker)
        if (marker >= 0) {
          val prose = raw.substring(0, marker)
          val proof = raw.substring(marker + SourceProofMarker.length)
          sanitizeDescriptiveProse(prose, budget, depth) + SourceProofMarker +
            sanitizeEmbeddedJson(proof, budget, depth)
        } else sanitizeDescriptiveProse(raw, budget, depth)
      }
    }
  }

  private def sanitizeDescriptiveProse(
      raw: String,
      budget: EmbeddedJsonBudget,
      depth: Int
  ): String =
    if (raw.startsWith(DescriptiveTextPrefix))
      DescriptiveTextPrefix +
        sanitizeEmbeddedText(raw.substring(DescriptiveTextPrefix.length), budget, depth)
    else sanitizeEmbeddedText(raw, budget, depth)

  private def sanitizeEmbeddedText(
      raw: String,
      budget: EmbeddedJsonBudget,
      depth: Int
  ): String =
    if (looksLikeStructuredJson(raw) || hasLeadingQuote(raw))
      sanitizeEmbeddedJson(raw, budget, depth)
    else sanitizeTextUris(raw)

  private def sanitizeEmbeddedJson(
      raw: String,
      budget: EmbeddedJsonBudget,
      depth: Int
  ): String = {
    if (!looksLikeStructuredJson(raw) && !hasLeadingQuote(raw)) UnsafeEmbeddedText
    else if (depth >= MaxEmbeddedDepth || raw.length > MaxEmbeddedJsonBytes)
      UnsafeEmbeddedText
    else {
      val bytes = raw.getBytes(StandardCharsets.UTF_8)
      if (bytes.length > MaxEmbeddedJsonBytes || bytes.length > budget.remainingBytes)
        UnsafeEmbeddedText
      else {
        budget.remainingBytes -= bytes.length
        if (!hasBoundedJsonDepth(raw, MaxEmbeddedDepth)) UnsafeEmbeddedText
        else
          try {
            val parsed = ujson.read(raw)
            val sanitized = sanitizeEmbeddedValue(parsed, budget, depth + 1)
            if (sanitized == parsed) raw else ujson.write(sanitized)
          } catch { case NonFatal(_) => UnsafeEmbeddedText }
      }
    }
  }

  private def sanitizeEmbeddedValue(
      value: Value,
      budget: EmbeddedJsonBudget,
      depth: Int
  ): Value = {
    if (depth > MaxEmbeddedDepth) Str(UnsafeEmbeddedText)
    else
      value match {
        case obj: Obj =>
          Obj.from(obj.value.toVector.flatMap { case (key, child) =>
            val normalized = key.toLowerCase(java.util.Locale.ROOT).filter(_.isLetterOrDigit)
            if (isEvidenceItem(obj) && key == "score") Vector.empty[(String, Value)]
            else if (SensitiveFields.contains(normalized)) Vector(key -> Str("[redacted]"))
            else if (isEvidenceItem(obj) && key == "text")
              Vector(
                key -> (child match {
                  case Str(raw) => Str(sanitizeEvidenceText(raw, budget, depth + 1))
                  case other    => sanitizeEmbeddedValue(other, budget, depth + 1)
                })
              )
            else if (UriFields.contains(normalized))
              Vector(key -> (child match {
                case Str(raw) => Str(safeUri(raw))
                case Null     => Null
                case _        => Null
              }))
            else Vector(key -> sanitizeEmbeddedValue(child, budget, depth + 1))
          })
        case array: Arr =>
          Arr.from(array.value.map(child => sanitizeEmbeddedValue(child, budget, depth + 1)))
        case Str(raw) => Str(sanitizeEmbeddedText(raw, budget, depth))
        case other    => other
      }
  }

  private def looksLikeStructuredJson(raw: String): Boolean = {
    var index = 0
    while (index < raw.length && raw.charAt(index).isWhitespace) index += 1
    index < raw.length && (raw.charAt(index) == '{' || raw.charAt(index) == '[')
  }

  private def hasLeadingQuote(raw: String): Boolean = {
    var index = 0
    while (index < raw.length && raw.charAt(index).isWhitespace) index += 1
    index < raw.length && raw.charAt(index) == '"'
  }

  /** Preflights nesting before invoking the recursive JSON parser. */
  private def hasBoundedJsonDepth(raw: String, maxDepth: Int): Boolean = {
    var depth = 0
    var inString = false
    var escaped = false
    var index = 0
    var valid = true
    while (index < raw.length && valid) {
      val current = raw.charAt(index)
      if (inString) {
        if (escaped) escaped = false
        else if (current == '\\') escaped = true
        else if (current == '"') inString = false
      } else if (current == '"') inString = true
      else if (current == '{' || current == '[') {
        depth += 1
        if (depth > maxDepth) valid = false
      } else if (current == '}' || current == ']') {
        depth -= 1
        if (depth < 0) valid = false
      }
      index += 1
    }
    valid && !inString && depth == 0
  }

  private def sanitizeTextUris(raw: String): String =
    TextUriPattern.replaceAllIn(
      raw,
      matched => {
        val value = matched.matched
        var end = value.length
        while (end > 0 && ".,;:!?)]}".contains(value.charAt(end - 1))) end -= 1
        val uri = value.substring(0, end)
        val punctuation = value.substring(end)
        Matcher.quoteReplacement(safeUri(uri) + punctuation)
      }
    )

  private def safeUri(raw: String): String = try {
    val uri = URI.create(raw)
    if (uri.getRawUserInfo == null && uri.getRawQuery == null && uri.getRawFragment == null) raw
    else if (uri.isOpaque) "[redacted]"
    else new URI(uri.getScheme, null, uri.getHost, uri.getPort, uri.getPath, null, null).toString
  } catch { case NonFatal(_) => "[redacted]" }
}
