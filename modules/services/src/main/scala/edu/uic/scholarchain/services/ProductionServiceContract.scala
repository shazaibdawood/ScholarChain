package edu.uic.scholarchain.services

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import scala.util.control.NonFatal
import scala.jdk.CollectionConverters.*
import com.typesafe.config.{Config, ConfigValueType}
import edu.uic.scholarchain.storage.RequiredVectorIndexes

/** The independently deployable production roles named by the project runtime contract. */
enum ProductionServiceRole(val wireName: String) {
  case Query extends ProductionServiceRole("query")
  case Graph extends ProductionServiceRole("graph")
  case Vector extends ProductionServiceRole("vector")
  case Ranking extends ProductionServiceRole("ranking")
  case Synthesis extends ProductionServiceRole("synthesis")
  case Verification extends ProductionServiceRole("verification")
  case Worker extends ProductionServiceRole("worker")
}

object ProductionServiceRole {
  val all: Set[ProductionServiceRole] = values.toSet
  def parse(value: String): Either[String, ProductionServiceRole] =
    all.find(_.wireName == value).toRight("unsupported production service role")
}

final case class ProductionCredentialBinding(
    envName: String,
    principalId: String,
    scopes: Set[String]
) {
  require(envName.matches("SCHOLARCHAIN_[A-Z0-9_]{1,64}"))
  require(principalId.matches("[A-Za-z0-9._:-]{1,128}"))
  require(
    scopes.nonEmpty && scopes.size <= 64 && scopes.forall(_.matches("[a-z][a-z0-9:._-]{0,63}")) &&
      !scopes.contains("*")
  )
}

/** Opaque injected credentials. The credential value is never included in rendering. */
final class OpaqueBearerCredentials private (
    private val entries: Vector[(Array[Byte], Caller)]
) extends CallerAuthenticator {
  override def toString: String = "OpaqueBearerCredentials([REDACTED])"

  override def containsConfiguredCredential(candidate: String): Boolean = {
    val bytes = Option(candidate).fold(Array.emptyByteArray)(_.getBytes(StandardCharsets.UTF_8))
    if (bytes.isEmpty || bytes.length > 8192) false
    else
      entries.foldLeft(false) { case (found, (token, _)) =>
        var offset = 0
        var matched = false
        while (offset + token.length <= bytes.length) {
          matched = MessageDigest.isEqual(
            token,
            java.util.Arrays.copyOfRange(bytes, offset, offset + token.length)
          ) | matched
          offset += 1
        }
        found | matched
      }
  }

  override def authenticate(authorization: Option[String]): Either[ApiError, Caller] = {
    val supplied = authorization
      .filter(_.length <= 4096)
      .filter(_.startsWith("Bearer "))
      .map(_.substring(7).getBytes(StandardCharsets.UTF_8))
      .getOrElse(Array.emptyByteArray)
    val matches = entries.map { case (expected, caller) =>
      (MessageDigest.isEqual(expected, supplied), caller)
    }
    matches
      .collectFirst { case (true, caller) => caller }
      .toRight(ApiError(401, "UNAUTHENTICATED", "A valid bearer token is required."))
  }

  /** Select only a configured service principal for peer calls, never the authenticated user token.
    */
  private[services] def serviceTokenFor(
      localRole: ProductionServiceRole,
      targetRole: ProductionServiceRole
  ): Option[String] = entries.collectFirst {
    case (token, caller)
        if caller.principalId == "service:" + localRole.wireName &&
          caller.scopes.contains("internal:" + targetRole.wireName) &&
          (localRole != ProductionServiceRole.Query && localRole != ProductionServiceRole.Worker ||
            caller.scopes.contains("rpc:delegate:" + localRole.wireName)) =>
      new String(token, StandardCharsets.UTF_8)
  }
}

object OpaqueBearerCredentials {

  /** Values must be supplied by the caller at runtime; no environment or credential store is read.
    */
  def fromInjected(
      values: Vector[(String, String, Set[String])]
  ): Either[String, OpaqueBearerCredentials] =
    try {
      if (values.isEmpty || values.size > 256) Left("invalid credential bindings")
      else {
        val parsed = values.map { case (token, principal, scopes) =>
          val bytes = Option(token).fold(Array.emptyByteArray)(_.getBytes(StandardCharsets.UTF_8))
          if (
            bytes.length < 32 || bytes.length > 4089 || !token.matches(
              "[A-Za-z0-9._~+/=-]{32,4089}"
            )
          )
            throw IllegalArgumentException("invalid credential binding")
          val caller = Caller(principal, scopes)
          if (scopes.isEmpty || scopes.size > 64 || scopes.contains("*"))
            throw IllegalArgumentException("invalid credential binding")
          bytes -> caller
        }
        val tokens = parsed.map(_._1)
        val duplicateToken = tokens.indices.exists(i =>
          tokens.indices.exists(j => i < j && MessageDigest.isEqual(tokens(i), tokens(j)))
        )
        val duplicatePrincipal = parsed.map(_._2.principalId).distinct.size != parsed.size
        if (duplicateToken || duplicatePrincipal) Left("invalid credential bindings")
        else Right(new OpaqueBearerCredentials(parsed))
      }
    } catch { case NonFatal(_) => Left("invalid credential bindings") }

  /** Reads only explicitly named environment injections; tests can supply a synthetic lookup. */
  def fromNamedEnvironment(
      bindings: Vector[ProductionCredentialBinding],
      lookup: String => Option[String]
  ): Either[String, OpaqueBearerCredentials] =
    try {
      if (bindings.isEmpty || bindings.size > 256 || lookup == null)
        Left("invalid credential bindings")
      else {
        val resolved = bindings.map(binding =>
          lookup(binding.envName).map(token => (token, binding.principalId, binding.scopes))
        )
        if (resolved.exists(_.isEmpty)) Left("injected bearer credential is unavailable")
        else fromInjected(resolved.flatten)
      }
    } catch { case NonFatal(_) => Left("invalid credential bindings") }
}

/** Strict production service settings. Secret references are names only; secret values are injected
  * separately.
  */
final case class ProductionServiceConfig(
    role: ProductionServiceRole,
    bindHost: String,
    port: Int,
    allowNonLoopback: Boolean,
    rpcTargets: Map[ProductionServiceRole, String],
    rpcTargetHosts: Set[String],
    credentialBindings: Vector[ProductionCredentialBinding],
    region: String,
    physicalTables: Map[String, String],
    indexes: Map[String, String],
    embeddingModelId: String,
    embeddingModelRevision: String,
    embeddingArtifactSha256: String,
    embeddingLicenseId: String,
    embeddingDimension: Int,
    embeddingSettings: Map[String, String],
    runtime: Option[ProductionServiceRuntimeConfig] = None,
    embeddingProfile: String = "local-minilm-v1",
    embeddingArtifactKind: String = "weights"
) {
  require(port >= 1 && port <= 65535)
  require(
    allowNonLoopback || ServiceConfig.isLoopback(bindHost),
    "non-loopback bind requires explicit opt-in"
  )
  require(rpcTargetHosts.size <= 32 && rpcTargetHosts.forall(ProductionServiceConfig.validHost))
  require(rpcTargets.size <= 6 && rpcTargets.forall { case (_, target) =>
    ProductionServiceConfig.validRpcTarget(target, rpcTargetHosts)
  })
  require(
    rpcTargetHosts.map(_.toLowerCase(java.util.Locale.ROOT)) ==
      rpcTargets.values.flatMap(ProductionServiceConfig.rpcHost).toSet
  )
  require(credentialBindings.nonEmpty && credentialBindings.size <= 256)
  require(credentialBindings.map(_.envName).distinct.size == credentialBindings.size)
  require(credentialBindings.map(_.principalId).distinct.size == credentialBindings.size)
  require(region == "us-east-2")
  require(
    physicalTables.keySet == Set(
      "RunLedger",
      "EntityLinkCache",
      "QuerySession",
      "EvidenceBundle",
      "ArtifactRegistry"
    )
  )
  require(
    physicalTables.values.forall(value =>
      value.matches("[A-Za-z0-9_.-]{3,255}") && !value.contains("..")
    ) &&
      physicalTables.values.toSet.size == physicalTables.size
  )
  require(indexes.keySet == RequiredVectorIndexes.names.toSet)
  require(
    indexes.values.forall(
      _.matches("[a-z0-9.-]{3,63}")
    ) && indexes.values.toSet.size == indexes.size
  )
  require(
    ProductionServiceConfig.embeddingProfileIsValid(
      embeddingProfile,
      embeddingArtifactKind,
      embeddingModelId,
      embeddingModelRevision,
      embeddingArtifactSha256,
      embeddingLicenseId,
      embeddingDimension,
      embeddingSettings
    )
  )
  require(
    runtime.forall(binding =>
      binding.serviceRole == role && binding.embeddingProfile == embeddingProfile
    ),
    "service role/profile must match its runtime binding"
  )
  def embeddingModelIdentity: edu.uic.scholarchain.storage.EmbeddingModelIdentity =
    edu.uic.scholarchain.storage.EmbeddingModelIdentity(
      if (embeddingProfile == ProductionServiceConfig.bedrockTitanV2Profile) "amazon-bedrock"
      else "onnxruntime-cpu",
      embeddingModelId,
      embeddingModelRevision,
      embeddingArtifactSha256,
      embeddingLicenseId,
      embeddingDimension,
      embeddingArtifactKind
    )
  def embeddingSettingsIdentity: edu.uic.scholarchain.storage.EmbeddingSettingsIdentity =
    edu.uic.scholarchain.storage.EmbeddingSettingsIdentity(
      embeddingSettings("normalization"),
      embeddingSettings("pooling"),
      embeddingSettings("inputLimitTokens").toInt,
      embeddingSettings("chunkerVersion"),
      embeddingSettings("templateVersion"),
      embeddingSettings("settingsHash")
    )
}

object ProductionServiceConfig {
  def load(config: Config): Either[String, ProductionServiceConfig] = try {
    val root = config.getConfig("scholarchain.production")
    val allowed = Set(
      "role",
      "bindHost",
      "port",
      "allowNonLoopback",
      "rpcTargets",
      "rpcTargetHosts",
      "credentialBindings",
      "region",
      "physicalTables",
      "indexes",
      "embeddingModelId",
      "embeddingModelRevision",
      "embeddingArtifactSha256",
      "embeddingLicenseId",
      "embeddingDimension",
      "embeddingSettings"
    )
    val nativeProfileKeys = allowed ++ Set("embeddingProfile", "embeddingArtifactKind")
    val suppliedKeys = root.root().keySet().asScala.toSet
    if (
      !Set(allowed, allowed + "runtime", nativeProfileKeys, nativeProfileKeys + "runtime").contains(
        suppliedKeys
      )
    )
      return Left("invalid production service configuration")
    val role = ProductionServiceRole.parse(root.getString("role"))
    role.flatMap { parsed =>
      val rawTargets = stringMap(root, "rpcTargets")
      val targets = rawTargets.map { case (name, value) =>
        ProductionServiceRole.parse(name).map(_ -> value)
      }
      if (targets.exists(_.isLeft)) Left("invalid production service configuration")
      else {
        val hosts = root.getStringList("rpcTargetHosts").asScala.toSet
        val credentials = root.getConfigList("credentialBindings").asScala.toVector.map { entry =>
          val fields = entry.root().keySet().asScala.toSet
          if (fields != Set("envName", "principalId", "scopes"))
            throw IllegalArgumentException("credential binding fields differ")
          val scopes = entry.getStringList("scopes").asScala.toSet
          ProductionCredentialBinding(
            entry.getString("envName"),
            entry.getString("principalId"),
            scopes
          )
        }
        val base = ProductionServiceConfig(
          parsed,
          root.getString("bindHost"),
          root.getInt("port"),
          root.getBoolean("allowNonLoopback"),
          targets.collect { case Right(v) => v }.toMap,
          hosts,
          credentials,
          root.getString("region"),
          stringMap(root, "physicalTables"),
          stringMap(root, "indexes"),
          root.getString("embeddingModelId"),
          root.getString("embeddingModelRevision"),
          root.getString("embeddingArtifactSha256"),
          root.getString("embeddingLicenseId"),
          root.getInt("embeddingDimension"),
          stringMap(root, "embeddingSettings"),
          embeddingProfile =
            if (root.hasPath("embeddingProfile")) root.getString("embeddingProfile")
            else "local-minilm-v1",
          embeddingArtifactKind =
            if (root.hasPath("embeddingArtifactKind")) root.getString("embeddingArtifactKind")
            else "weights"
        )
        if (root.hasPath("runtime"))
          ProductionServiceRuntimeConfig
            .load(root, parsed, base.embeddingProfile)
            .map(runtime => base.copy(runtime = Some(runtime)))
        else Right(base)
      }
    }
  } catch { case NonFatal(_) => Left("invalid production service configuration") }

  private def stringMap(root: Config, key: String): Map[String, String] =
    root
      .getConfig(key)
      .root()
      .asScala
      .iterator
      .map { case (k, v) =>
        if (v.valueType() != ConfigValueType.STRING)
          throw IllegalArgumentException("string value required")
        k -> v.unwrapped().asInstanceOf[String]
      }
      .toMap

  private[services] val legacyEmbeddingProfile = "local-minilm-v1"
  private[services] val bedrockTitanV2Profile = "bedrock-titan-v2-512"
  private[services] def runtimeEmbeddingProfileIsValid(
      role: ProductionServiceRole,
      enableSemanticChunkIngestion: Boolean,
      profile: String,
      hasMiniLmBinding: Boolean
  ): Boolean = {
    val supported = Set(legacyEmbeddingProfile, bedrockTitanV2Profile).contains(profile)
    val requiresNative = role == ProductionServiceRole.Vector ||
      (role == ProductionServiceRole.Worker && enableSemanticChunkIngestion)
    supported && !(profile == bedrockTitanV2Profile && hasMiniLmBinding) &&
    (!requiresNative || profile == bedrockTitanV2Profile)
  }

  private[services] val bedrockDescriptorSha256 =
    "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
  private[services] val bedrockEmbeddingSettings = Map(
    "normalization" -> "l2",
    "pooling" -> "provider-titan-v2",
    "inputLimitTokens" -> "8192",
    "chunkerVersion" -> "unicode-utf8-codepoint-v1",
    "templateVersion" -> "phase8-template-v1",
    "settingsHash" -> bedrockDescriptorSha256
  )

  private[services] def embeddingProfileIsValid(
      profile: String,
      artifactKind: String,
      modelId: String,
      revision: String,
      descriptorSha256: String,
      licenseId: String,
      dimension: Int,
      settings: Map[String, String]
  ): Boolean = profile match {
    case `legacyEmbeddingProfile` =>
      artifactKind == "weights" &&
      modelId == "sentence-transformers/all-MiniLM-L6-v2" &&
      revision == "1110a243fdf4706b3f48f1d95db1a4f5529b4d41" &&
      descriptorSha256 == "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452" &&
      licenseId == "Apache-2.0" && dimension == 384 && settings == acceptedEmbeddingSettings
    case `bedrockTitanV2Profile` =>
      artifactKind == "descriptor" &&
      modelId == "amazon.titan-embed-text-v2:0" && revision == "provider-managed" &&
      descriptorSha256 == bedrockDescriptorSha256 && licenseId == "aws-bedrock-provider-managed" &&
      dimension == 512 && settings == bedrockEmbeddingSettings
    case _ => false
  }

  private[services] val acceptedEmbeddingSettings = Map(
    "normalization" -> "l2",
    "pooling" -> "attention-mask-mean",
    "inputLimitTokens" -> "256",
    "chunkerVersion" -> "unicode-utf8-codepoint-v1",
    "templateVersion" -> "phase8-template-v1",
    "settingsHash" -> "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
  )
  private[services] def validHost(value: String): Boolean =
    value != null && value.length <= 253 && value
      .split("\\.", -1)
      .forall(label => label.length <= 63 && label.matches("(?i)[a-z0-9](?:[a-z0-9-]*[a-z0-9])?"))

  private[services] def validRpcTarget(value: String, allowedHosts: Set[String]): Boolean = try {
    val uri = java.net.URI.create(value)
    val host = Option(uri.getHost).getOrElse("")
    val literalLoopback = ServiceConfig.isLoopback(host) && !host.equalsIgnoreCase("localhost")
    val validScheme = (literalLoopback && uri.getScheme.equalsIgnoreCase("http")) ||
      (!literalLoopback && uri.getScheme.equalsIgnoreCase("https"))
    val port = uri.getPort
    val validPort =
      port == -1 && uri.getScheme.equalsIgnoreCase("https") || port >= 1 && port <= 65535
    validScheme && host.nonEmpty && validHost(host) &&
    allowedHosts.exists(_.equalsIgnoreCase(host)) && uri.getUserInfo == null &&
    uri.getRawQuery == null && uri.getRawFragment == null && validPort &&
    Option(uri.getRawPath).forall(path => path.isEmpty || path == "/")
  } catch { case NonFatal(_) => false }

  private[services] def rpcHost(value: String): Option[String] = try {
    Option(java.net.URI.create(value).getHost).map(_.toLowerCase(java.util.Locale.ROOT))
  } catch { case NonFatal(_) => None }
}
