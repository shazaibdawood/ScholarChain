"""Bounded runtime secret material generator/publisher. No action without an exact future human approval."""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import time
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from typing import Any, Callable

ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
TLS_KINDS = {
    "tls_server_pkcs12_b64": "serverKeyStoreBase64EnvironmentName",
    "tls_server_password": "serverPasswordEnvironmentName",
    "tls_peer_pkcs12_b64": "peerTrustStoreBase64EnvironmentName",
    "tls_peer_password": "peerTrustPasswordEnvironmentName",
}
ALLOWED_KINDS = frozenset((*TLS_KINDS, "bearer"))
MAX_SECRETS = 40
MAX_VALUE_BYTES = 64 * 1024
MAX_TOTAL_BYTES = 10 * 1024 * 1024
MAX_APPROVAL_AGE_HOURS = 4
MAX_RUNTIME_SECONDS = 900


@dataclass
class MaterialBatch:
    secret_values: dict[str, str]
    public_ca_pem: bytes
    certificate_expires_at: str


class GateError(Exception):
    """Safe, sanitized refusal code; never include secret material in the message."""


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical_json(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def _valid_sha(value: Any) -> bool:
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _secret_arn(arn: Any, account: str, region: str) -> bool:
    return type(arn) is str and re.fullmatch(
        rf"arn:aws:secretsmanager:{re.escape(region)}:{re.escape(account)}:secret:[A-Za-z0-9/_+=.@-]{{1,256}}", arn
    ) is not None


def _name(environment: str, role: str, env_name: str) -> str:
    return f"scholarchain/{environment}/{role}/{env_name}"


def validate_scope(scope: dict[str, Any]) -> list[dict[str, Any]]:
    if type(scope) is not dict or scope.get("schema") != "scholarchain.runtime-secret-scope.v3":
        raise GateError("scope_schema_invalid")
    account, region, environment = scope.get("accountId"), scope.get("region"), scope.get("environment")
    if type(account) is not str or not re.fullmatch(r"[0-9]{12}", account):
        raise GateError("scope_account_invalid")
    if type(region) is not str or not re.fullmatch(r"[a-z]{2}(?:-gov)?-[a-z]+-[0-9]", region):
        raise GateError("scope_region_invalid")
    if type(environment) is not str or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,31}", environment):
        raise GateError("scope_environment_invalid")
    if scope.get("cloudMapNamespace") != "scholarchain.internal":
        raise GateError("scope_cloudmap_namespace_invalid")
    if not _valid_sha(scope.get("applicationSourceSha256")) or not _valid_sha(scope.get("runtimeSourceSha256")):
        raise GateError("scope_source_binding_invalid")
    if type(scope.get("applicationGitSha")) is not str or re.fullmatch(r"[0-9a-f]{40}", scope["applicationGitSha"]) is None:
        raise GateError("scope_application_git_binding_invalid")
    if type(scope.get("applicationArtifactSha256")) is not str or not _valid_sha(scope["applicationArtifactSha256"]):
        raise GateError("scope_application_artifact_binding_invalid")
    if type(scope.get("runtimeImageDigest")) is not str or re.fullmatch(r"sha256:[0-9a-f]{64}", scope["runtimeImageDigest"]) is None:
        raise GateError("scope_runtime_image_binding_invalid")
    if (not _valid_sha(scope.get("privateOperatorSourceSha256"))
            or type(scope.get("privateOperatorImageDigest")) is not str
            or re.fullmatch(r"sha256:[0-9a-f]{64}", scope["privateOperatorImageDigest"]) is None):
        raise GateError("scope_private_operator_source_or_image_binding_invalid")
    roles = scope.get("roles")
    if type(roles) is not dict or set(roles) != set(ROLES):
        raise GateError("scope_roles_incomplete")
    role_config_bindings = scope.get("roleConfigBindings")
    if type(role_config_bindings) is not dict or set(role_config_bindings) != set(ROLES):
        raise GateError("scope_role_config_bindings_incomplete")
    bindings: list[dict[str, Any]] = []
    seen_arns: dict[str, dict[str, Any]] = {}
    contract_refs: dict[tuple[str, str], dict[str, Any]] = {}
    for role in ROLES:
        row = roles[role]
        config_binding = role_config_bindings[role]
        config_bytes = config_binding.get("tlsConfigCanonicalJson") if type(config_binding) is dict else None
        try:
            tls_config_names = json.loads(config_bytes) if type(config_bytes) is str else None
        except json.JSONDecodeError:
            tls_config_names = None
        if (type(config_binding) is not dict or set(config_binding) != {"tlsConfigSha256", "tlsConfigCanonicalJson"}
                or type(tls_config_names) is not dict
                or set(tls_config_names) != set(TLS_KINDS.values())
                or canonical_json(tls_config_names).decode("utf-8") != config_bytes
                or not _valid_sha(config_binding.get("tlsConfigSha256"))
                or sha256_bytes(config_bytes.encode("utf-8")) != config_binding["tlsConfigSha256"]):
            raise GateError("scope_role_config_binding_invalid")
        if any(type(name) is not str or re.fullmatch(r"SCHOLARCHAIN_[A-Z0-9_]{1,64}", name) is None
               for name in tls_config_names.values()):
            raise GateError("scope_role_tls_config_env_invalid")
        expected_host = f"{role}.scholarchain.internal"
        if type(row) is not dict or row.get("cloudMapHost") != expected_host:
            raise GateError("scope_cloudmap_host_mismatch")
        items = row.get("secrets")
        if type(items) is not list or not items:
            raise GateError("scope_role_secrets_missing")
        contract = row.get("credentialBindings")
        if type(contract) is not list:
            raise GateError("scope_role_credential_contract_missing")
        for credential in contract:
            if (type(credential) is not dict or set(credential) != {"envName", "principalId", "scopes"}
                    or type(credential["envName"]) is not str
                    or not re.fullmatch(r"SCHOLARCHAIN_[A-Z0-9_]{1,64}", credential["envName"])
                    or type(credential["principalId"]) is not str
                    or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", credential["principalId"])
                    or type(credential["scopes"]) is not list or not credential["scopes"]
                    or len(set(credential["scopes"])) != len(credential["scopes"])
                    or any(type(s) is not str or not re.fullmatch(r"[a-z][a-z0-9:._-]{0,63}", s) or s == "*" for s in credential["scopes"])):
                raise GateError("scope_role_credential_contract_invalid")
            ref = (role, credential["envName"])
            if ref in contract_refs:
                raise GateError("scope_role_credential_env_duplicate")
            contract_refs[ref] = credential
        seen_kinds: set[str] = set()
        env_names: set[str] = set()
        for item in items:
            if type(item) is not dict:
                raise GateError("scope_binding_shape_invalid")
            env_name, kind, arn = item.get("envName"), item.get("kind"), item.get("secretArn")
            if type(env_name) is not str or re.fullmatch(r"SCHOLARCHAIN_[A-Z0-9_]{1,64}", env_name) is None:
                raise GateError("scope_env_name_invalid")
            if env_name in env_names:
                raise GateError("scope_env_name_duplicate")
            env_names.add(env_name)
            if kind not in TLS_KINDS:
                raise GateError("scope_secret_kind_invalid")
            if tls_config_names.get(TLS_KINDS[kind]) != env_name:
                raise GateError("scope_tls_env_does_not_match_role_config")
            if not _secret_arn(arn, account, region) or arn in seen_arns:
                raise GateError("scope_tls_secret_arn_invalid_or_duplicate")
            expected_kms = item.get("expectedKmsKeyId")
            if expected_kms is not None and (type(expected_kms) is not str or not expected_kms):
                raise GateError("scope_kms_binding_invalid")
            if kind in seen_kinds:
                raise GateError("scope_tls_binding_duplicate")
            seen_kinds.add(kind)
            expected_name = _name(environment, role, env_name)
            if item.get("expectedSecretName") != expected_name:
                raise GateError("scope_secret_name_mismatch")
            bindings.append({
                "role": role, "envName": env_name, "kind": kind, "secretArn": arn,
                "expectedSecretName": expected_name, "expectedKmsKeyId": expected_kms,
                "consumerRefs": [{"role": role, "envName": env_name}],
            })
            seen_arns[arn] = bindings[-1]
        if seen_kinds != set(TLS_KINDS):
            raise GateError("scope_role_tls_bindings_incomplete")
    credentials = scope.get("logicalCredentials")
    if type(credentials) is not list or not credentials:
        raise GateError("scope_logical_credentials_missing")
    seen_ids: set[str] = set()
    seen_principals: set[str] = set()
    credential_refs: set[tuple[str, str]] = set()
    expected_operators = 0
    for credential in credentials:
        if (type(credential) is not dict or set(credential) != {"id", "principalId", "secretArn", "expectedSecretName", "expectedKmsKeyId", "consumers"}
                or type(credential["id"]) is not str or not re.fullmatch(r"[a-z][a-z0-9-]{1,63}", credential["id"])
                or credential["id"] in seen_ids):
            raise GateError("scope_logical_credential_invalid")
        logical_id, principal = credential["id"], credential["principalId"]
        if type(principal) is not str or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", principal) or principal in seen_principals:
            raise GateError("scope_principal_must_have_one_logical_credential")
        seen_ids.add(logical_id); seen_principals.add(principal)
        arn = credential["secretArn"]
        if not _secret_arn(arn, account, region) or arn in seen_arns:
            raise GateError("scope_credential_secret_arn_invalid_or_duplicate")
        expected_kms = credential["expectedKmsKeyId"]
        if expected_kms is not None and (type(expected_kms) is not str or not expected_kms):
            raise GateError("scope_kms_binding_invalid")
        expected_name = f"scholarchain/{environment}/credentials/{logical_id}"
        if credential["expectedSecretName"] != expected_name:
            raise GateError("scope_logical_credential_secret_name_mismatch")
        consumers = credential["consumers"]
        if type(consumers) is not list or not consumers:
            raise GateError("scope_logical_credential_consumers_missing")
        checked_consumers = []
        for consumer in consumers:
            if type(consumer) is not dict or set(consumer) != {"role", "envName"}:
                raise GateError("scope_credential_consumer_invalid")
            consumer_role, env_name = consumer["role"], consumer["envName"]
            if type(consumer_role) is not str or consumer_role not in (*ROLES, "private_operator") or type(env_name) is not str or not re.fullmatch(r"SCHOLARCHAIN_[A-Z0-9_]{1,64}", env_name):
                raise GateError("scope_credential_consumer_invalid")
            ref = (consumer_role, env_name)
            if ref in credential_refs:
                raise GateError("scope_credential_consumer_duplicate")
            credential_refs.add(ref); checked_consumers.append({"role": consumer_role, "envName": env_name})
            if consumer_role == "private_operator":
                expected_operators += 1
                if logical_id != "private-operator" or principal != "phase15:operator" or env_name != "SCHOLARCHAIN_METRICS_TOKEN":
                    raise GateError("scope_private_operator_credential_identity_invalid")
            else:
                contract_row = contract_refs.get(ref)
                if contract_row is None or contract_row["principalId"] != principal:
                    raise GateError("scope_credential_consumer_contract_mismatch")
        bindings.append({"role": "credentials", "envName": logical_id, "kind": "bearer", "secretArn": arn,
            "expectedSecretName": expected_name, "expectedKmsKeyId": expected_kms,
            "logicalCredentialId": logical_id, "principalId": principal, "consumerRefs": checked_consumers})
        seen_arns[arn] = bindings[-1]
    if expected_operators != 1:
        raise GateError("scope_exactly_one_private_operator_credential_required")
    if credential_refs != set(contract_refs) | {("private_operator", "SCHOLARCHAIN_METRICS_TOKEN")}:
        raise GateError("scope_credential_contract_reference_matrix_mismatch")
    # Keep a dedicated least-privilege private-operator identity; role-side aliases
    # are exactly the explicit reviewed production config bindings above.
    operator = next(row for row in credentials if row["id"] == "private-operator")
    if operator["principalId"] != "phase15:operator":
        raise GateError("scope_private_operator_identity_invalid")
    for role, env_name in [(role, env) for (role, env), row in contract_refs.items() if row["principalId"] == "phase15:operator"]:
        operator_refs = [row for row in contract_refs.items() if row[0] == (role, env_name)]
        if len(operator_refs) != 1 or set(operator_refs[0][1]["scopes"]) != ({"metrics:read", "query:write", "query:read"} if role == "query" else {"metrics:read"}):
            raise GateError("scope_private_operator_privilege_not_minimal")
    if len(bindings) > MAX_SECRETS:
        raise GateError("scope_secret_count_exceeds_cap")
    return bindings


def expected_publisher_role_arn(scope: dict[str, Any]) -> str:
    account_id = scope.get("accountId") if type(scope) is dict else None
    environment = scope.get("environment") if type(scope) is dict else None
    if type(account_id) is not str or not re.fullmatch(r"[0-9]{12}", account_id):
        raise GateError("publisher_role_scope_account_invalid")
    if type(environment) is not str or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,31}", environment):
        raise GateError("publisher_role_scope_environment_invalid")
    # The reviewed Native TF role is `${project}-${environment}-deployment`, with no path.
    return f"arn:aws:iam::{account_id}:role/scholarchain-{environment}-deployment"


def validate_publisher_identity(scope: dict[str, Any], expected_role_arn: str, identity: Any) -> dict[str, str]:
    expected = expected_publisher_role_arn(scope)
    if expected_role_arn != expected:
        raise GateError("approval_publisher_role_binding_mismatch")
    if type(identity) is not dict:
        raise GateError("caller_identity_invalid")
    if identity.get("Account") != scope["accountId"]:
        raise GateError("caller_account_mismatch")
    caller_arn = identity.get("Arn")
    if type(caller_arn) is not str:
        raise GateError("caller_identity_arn_invalid")
    match = re.fullmatch(
        r"arn:aws:sts::([0-9]{12}):assumed-role/([A-Za-z0-9+=,.@_-]{1,64})/([A-Za-z0-9+=,.@_-]{2,64})",
        caller_arn,
    )
    if match is None:
        account_match = re.match(r"^arn:aws:sts::([0-9]{12}):", caller_arn)
        if account_match is not None and account_match.group(1) != scope["accountId"]:
            raise GateError("caller_account_mismatch")
        raise GateError("caller_identity_arn_invalid")
    if match.group(1) != scope["accountId"]:
        raise GateError("caller_account_mismatch")
    expected_role_name = expected.rsplit("/", 1)[1]
    if match.group(2) != expected_role_name:
        raise GateError("caller_role_mismatch")
    return {
        "canonicalRoleArn": expected,
        "callerArnPattern": f"arn:aws:sts::{scope['accountId']}:assumed-role/{expected_role_name}/<session-redacted>",
        "callerArnSha256": sha256_bytes(caller_arn.encode("utf-8")),
    }


def validate_approval(approval: dict[str, Any], approval_bytes: bytes, scope: dict[str, Any], scope_bytes: bytes,
                      approval_digest: str, now: datetime | None = None) -> None:
    if not _valid_sha(approval_digest) or sha256_bytes(approval_bytes) != approval_digest:
        raise GateError("approval_digest_mismatch")
    if type(approval) is not dict or approval.get("schema") != "scholarchain.runtime-secret-publication-approval.v4":
        raise GateError("approval_schema_invalid")
    if approval.get("approvalState") != "HUMAN_APPROVED":
        raise GateError("human_approval_missing")
    if approval.get("stage") != "publish-and-readback":
        raise GateError("approval_stage_mismatch")
    if approval.get("accountId") != scope.get("accountId") or approval.get("region") != scope.get("region"):
        raise GateError("approval_account_region_mismatch")
    if approval.get("expectedCanonicalPublisherRoleArn") != expected_publisher_role_arn(scope):
        raise GateError("approval_publisher_role_binding_mismatch")
    if approval.get("scopeSha256") != sha256_bytes(scope_bytes):
        raise GateError("approval_scope_digest_mismatch")
    if any(approval.get(key) != scope.get(key) for key in (
        "applicationSourceSha256", "runtimeSourceSha256", "applicationGitSha",
        "applicationArtifactSha256", "runtimeImageDigest",
        "privateOperatorSourceSha256", "privateOperatorImageDigest",
    )):
        raise GateError("approval_source_binding_mismatch")
    if approval.get("actions") != ["GetCallerIdentity", "DescribeSecret", "PutSecretValue", "GetSecretValue"]:
        raise GateError("approval_action_set_invalid")
    if type(approval.get("approvalId")) is not str or not re.fullmatch(r"[A-Za-z0-9._:-]{8,128}", approval["approvalId"]):
        raise GateError("approval_id_invalid")
    if type(approval.get("profileName")) is not str or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", approval["profileName"]):
        raise GateError("approval_profile_invalid")
    if type(approval.get("terraformMetadataPlanSha256")) is not str or not _valid_sha(approval["terraformMetadataPlanSha256"]):
        raise GateError("approval_metadata_plan_binding_missing")
    if type(approval.get("maxApiCalls")) is not int or approval["maxApiCalls"] != 1 + len(validate_scope(scope)) * 4:
        raise GateError("approval_api_call_cap_mismatch")
    if approval.get("maxSecretCount") != len(validate_scope(scope)) or approval.get("maxRuntimeSeconds") != MAX_RUNTIME_SECONDS:
        raise GateError("approval_secret_or_time_cap_mismatch")
    if approval.get("certificateValidityDays") != 30 or approval.get("maxValueBytes") != MAX_VALUE_BYTES:
        raise GateError("approval_certificate_or_value_cap_mismatch")
    if type(approval.get("maxTotalBytes")) is not int or not 1 <= approval["maxTotalBytes"] <= MAX_TOTAL_BYTES:
        raise GateError("approval_byte_cap_invalid")
    if not all(type(approval.get(key)) is str and Path(approval[key]).is_absolute()
               for key in ("publicCaOutputPath", "journalOutputPath")):
        raise GateError("approval_output_paths_invalid")
    issued, expires = approval.get("issuedAt"), approval.get("expiresAt")
    try:
        issued_at = datetime.fromisoformat(issued.replace("Z", "+00:00"))
        expires_at = datetime.fromisoformat(expires.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        raise GateError("approval_time_invalid") from None
    current = now or datetime.now(timezone.utc)
    if issued_at.tzinfo is None or expires_at.tzinfo is None or issued_at > current or expires_at <= current:
        raise GateError("approval_expired_or_not_yet_valid")
    if expires_at - issued_at > timedelta(hours=MAX_APPROVAL_AGE_HOURS):
        raise GateError("approval_validity_exceeds_cap")


def _make_material(scope: dict[str, Any], bindings: list[dict[str, Any]], *, now: datetime | None = None,
                   deadline: float | None = None) -> MaterialBatch:
    """Generate in memory only; never writes private material to disk or stdout."""
    try:
        import secrets
        from cryptography import __version__ as crypto_version
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
    except Exception:
        raise GateError("pinned_cryptography_dependency_unavailable") from None
    if crypto_version != "46.0.5":
        raise GateError("cryptography_dependency_pin_mismatch")
    deadline = deadline if deadline is not None else time.monotonic() + MAX_RUNTIME_SECONDS
    if time.monotonic() >= deadline:
        raise GateError("absolute_runtime_deadline_exceeded")
    current = now or datetime.now(timezone.utc)
    validity_days = 30
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "ScholarChain Runtime Ephemeral CA")])
    ca_cert = (
        x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name)
        .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(current - timedelta(minutes=2)).not_valid_after(current + timedelta(days=validity_days))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(x509.KeyUsage(digital_signature=True, content_commitment=False, key_encipherment=False,
             data_encipherment=False, key_agreement=False, key_cert_sign=True, crl_sign=True,
             encipher_only=None, decipher_only=None), critical=True)
        .sign(ca_key, hashes.SHA384())
    )
    passwords: dict[tuple[str, str], bytes] = {}
    for item in bindings:
        if item["kind"] in {"tls_server_password", "tls_peer_password"}:
            passwords[(item["role"], item["kind"])] = secrets.token_urlsafe(32).encode("ascii")
    material: dict[str, str] = {}
    for item in bindings:
        if item["kind"] == "bearer":
            material[item["secretArn"]] = secrets.token_urlsafe(32)
    encoded_by_kind: dict[tuple[str, str], str] = {}
    for role in ROLES:
        if time.monotonic() >= deadline:
            raise GateError("absolute_runtime_deadline_exceeded")
        leaf_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
        leaf_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, f"{role}.scholarchain.internal")])
        leaf_cert = (
            x509.CertificateBuilder().subject_name(leaf_name).issuer_name(ca_cert.subject)
            .public_key(leaf_key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(current - timedelta(minutes=2)).not_valid_after(current + timedelta(days=validity_days))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(f"{role}.scholarchain.internal")]), critical=False)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .sign(ca_key, hashes.SHA384())
        )
        server_pw = passwords[(role, "tls_server_password")]
        trust_pw = passwords[(role, "tls_peer_password")]
        server_p12 = _serialize_server_pkcs12(role, leaf_key, leaf_cert, ca_cert, server_pw)
        trust_p12 = _serialize_java_peer_truststore(ca_cert, trust_pw)
        encoded_by_kind[(role, "tls_server_pkcs12_b64")] = base64.b64encode(server_p12).decode("ascii")
        encoded_by_kind[(role, "tls_peer_pkcs12_b64")] = base64.b64encode(trust_p12).decode("ascii")
        # TLS values are unique per role. Logical bearer credentials are generated once
        # per principal above, then referenced by all explicitly approved consumers.
        for item in bindings:
            if item["role"] == role:
                if item["kind"] in TLS_KINDS:
                    value = encoded_by_kind.get((role, item["kind"]))
                    if value is None:
                        value = passwords[(role, item["kind"])] .decode("ascii")
                    material[item["secretArn"]] = value
        del leaf_key, leaf_cert, server_p12, trust_p12
    public_ca_pem = ca_cert.public_bytes(serialization.Encoding.PEM)
    del ca_key, ca_cert, encoded_by_kind, passwords
    return MaterialBatch(material, public_ca_pem,
                         (current + timedelta(days=validity_days)).isoformat().replace("+00:00", "Z"))


def _serialize_server_pkcs12(role: str, private_key: Any, certificate: Any, ca_certificate: Any, password: bytes) -> bytes:
    """Use the production server-key PKCS#12 serialization primitive."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.serialization import pkcs12
    return pkcs12.serialize_key_and_certificates(
        name=(role + "-server").encode("ascii"), key=private_key, cert=certificate, cas=[ca_certificate],
        encryption_algorithm=serialization.BestAvailableEncryption(password))


def _serialize_java_peer_truststore(ca_certificate: Any, password: bytes) -> bytes:
    """Emit a Java-compatible trustedCertEntry-only PKCS#12 peer truststore."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.serialization import pkcs12
    wrapped = pkcs12.PKCS12Certificate(ca_certificate, friendly_name=b"scholarchain-runtime-ca")
    return pkcs12.serialize_java_truststore(
        [wrapped], encryption_algorithm=serialization.BestAvailableEncryption(password))


def _validate_generated_material(bindings: list[dict[str, Any]], material: dict[str, str], max_total_bytes: int) -> int:
    if type(material) is not dict or set(material) != {item["secretArn"] for item in bindings}:
        raise GateError("generated_material_binding_mismatch")
    total_bytes = 0
    for binding in bindings:
        value = material.get(binding["secretArn"])
        if type(value) is not str or not value:
            raise GateError("generated_value_empty_or_invalid")
        size = len(value.encode("utf-8"))
        if size > MAX_VALUE_BYTES:
            raise GateError("generated_payload_exceeds_service_64k_limit")
        total_bytes += size
        if total_bytes > max_total_bytes:
            raise GateError("generated_payload_exceeds_approved_byte_cap")
    return total_bytes


def _call(client: Any, method: str, deadline: float, **kwargs: Any) -> Any:
    if time.monotonic() >= deadline:
        raise GateError("absolute_runtime_deadline_exceeded")
    try:
        return getattr(client, method)(**kwargs)
    except Exception:
        raise GateError("aws_operation_failed_no_retry") from None


def _check_metadata(client: Any, binding: dict[str, Any], deadline: float) -> dict[str, Any]:
    try:
        meta = _call(client, "describe_secret", deadline, SecretId=binding["secretArn"])
    except GateError:
        raise GateError("metadata_describe_failed") from None
    if type(meta) is not dict or meta.get("ARN") != binding["secretArn"] or meta.get("Name") != binding["expectedSecretName"]:
        raise GateError("metadata_identity_mismatch")
    if meta.get("DeletedDate") is not None:
        raise GateError("metadata_pending_deletion")
    if meta.get("KmsKeyId") != binding["expectedKmsKeyId"]:
        raise GateError("metadata_kms_mismatch")
    versions = meta.get("VersionIdsToStages", {})
    if type(versions) is not dict or versions:
        raise GateError("metadata_not_empty_or_unknown")
    return {"secretArn": binding["secretArn"], "secretName": binding["expectedSecretName"], "kmsKeyId": meta.get("KmsKeyId")}


def publish_and_verify(client: Any, scope: dict[str, Any], bindings: list[dict[str, Any]], material: dict[str, str],
                       *, max_total_bytes: int, now: datetime | None = None,
                       deadline: float | None = None,
                       metadata_cache: dict[str, dict[str, Any]] | None = None,
                       journal: Callable[[dict[str, Any]], None] | None = None) -> dict[str, Any]:
    total_bytes = _validate_generated_material(bindings, material, max_total_bytes)
    records: list[dict[str, Any]] = []
    deadline = deadline if deadline is not None else time.monotonic() + MAX_RUNTIME_SECONDS
    # Validate every metadata object before the first irreversible version write.
    metadata_by_arn = metadata_cache or {
        item["secretArn"]: _check_metadata(client, item, deadline) for item in bindings
    }
    for binding in bindings:
        value = material[binding["secretArn"]]
        value_bytes = value.encode("utf-8")
        metadata = metadata_by_arn[binding["secretArn"]]
        value_sha = sha256_bytes(value_bytes)
        if journal:
            journal({"event": "write_started", "secretArn": binding["secretArn"],
                     "logicalCredentialId": binding.get("logicalCredentialId"),
                     "consumerCount": len(binding["consumerRefs"]), "valueSha256": value_sha, "bytes": len(value_bytes)})
        try:
            written = _call(client, "put_secret_value", deadline, SecretId=binding["secretArn"], SecretString=value)
        except GateError:
            # A timeout/error after a write may be ambiguous. Do not retry or continue.
            if journal:
                journal({"event": "write_outcome_unknown", "secretArn": binding["secretArn"], "valueSha256": value_sha})
            raise GateError("write_outcome_unknown_no_retry") from None
        version = written.get("VersionId") if type(written) is dict else None
        if type(version) is not str or not re.fullmatch(r"[A-Za-z0-9-]{8,128}", version):
            if journal:
                journal({"event": "write_version_unknown", "secretArn": binding["secretArn"], "valueSha256": value_sha})
            raise GateError("write_version_id_missing_or_invalid")
        if journal:
            journal({"event": "write_acknowledged", "secretArn": binding["secretArn"], "versionId": version, "valueSha256": value_sha})
        try:
            after = _call(client, "describe_secret", deadline, SecretId=binding["secretArn"])
            readback = _call(client, "get_secret_value", deadline, SecretId=binding["secretArn"], VersionId=version)
        except GateError:
            raise GateError("readback_outcome_unknown_no_retry") from None
        stages = after.get("VersionIdsToStages", {}).get(version, []) if type(after) is dict else []
        if (type(stages) is not list or "AWSCURRENT" not in stages or type(readback) is not dict
                or readback.get("ARN") != binding["secretArn"] or readback.get("VersionId") != version
                or type(readback.get("SecretString")) is not str
                or sha256_bytes(readback["SecretString"].encode("utf-8")) != value_sha):
            if journal:
                journal({"event": "readback_unverified", "secretArn": binding["secretArn"], "versionId": version, "valueSha256": value_sha})
            raise GateError("readback_hash_stage_or_identity_mismatch")
        record = {**metadata, "role": binding["role"], "envName": binding["envName"],
                  "kind": binding["kind"], "logicalCredentialId": binding.get("logicalCredentialId"),
                  "principalId": binding.get("principalId"), "consumerRefs": binding["consumerRefs"],
                  "versionId": version, "versionStages": sorted(stages),
                  "ecsValueFrom": f"{binding['secretArn']}:::{version}",
                  "valueSha256": value_sha, "bytes": len(value_bytes)}
        records.append(record)
        if journal:
            journal({"event": "readback_verified", "secretArn": binding["secretArn"],
                     "logicalCredentialId": binding.get("logicalCredentialId"),
                     "consumerCount": len(binding["consumerRefs"]), "versionId": version,
                     "versionStages": sorted(stages), "valueSha256": value_sha, "bytes": len(value_bytes)})
        # Best-effort clear mutable copies. Python immutable strings are dropped, not logged.
        value_bytes = b""
        value = ""
    return {
        "schema": "scholarchain.runtime-secret-readback-receipt.v2",
        "status": "PUBLISHED_READBACK_VERIFIED",
        "accountId": scope["accountId"], "region": scope["region"],
        "applicationSourceSha256": scope["applicationSourceSha256"],
        "runtimeSourceSha256": scope["runtimeSourceSha256"],
        "applicationGitSha": scope["applicationGitSha"],
        "applicationArtifactSha256": scope["applicationArtifactSha256"],
        "runtimeImageDigest": scope["runtimeImageDigest"],
        "privateOperatorSourceSha256": scope["privateOperatorSourceSha256"],
        "privateOperatorImageDigest": scope["privateOperatorImageDigest"],
        "scopeSha256": sha256_bytes(canonical_json(scope)),
        "cloudMapNamespace": scope["cloudMapNamespace"],
        "certificateSans": {role: f"{role}.scholarchain.internal" for role in ROLES},
        "certificateValidityDays": 30,
        "totalSecrets": len(records), "totalBytes": total_bytes,
        "apiCalls": 1 + 4 * len(records), "records": records,
        "completedAt": (now or datetime.now(timezone.utc)).isoformat().replace("+00:00", "Z"),
    }


class SanitizedJournal:
    """Append-only JSONL journal of identities and hashes; never accepts secret values."""
    def __init__(self, path: Path, header: dict[str, Any]):
        if not path.is_absolute() or path.exists() or path.is_symlink():
            raise GateError("journal_path_invalid_or_exists")
        self.path = path
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
            self.fd = fd
            self.append({"event": "run_started", **header})
        except Exception:
            raise GateError("journal_create_failed") from None

    def append(self, row: dict[str, Any]) -> None:
        allowed = {"event", "approvalId", "scopeSha256", "accountId", "region", "role", "envName", "secretArn", "logicalCredentialId", "consumerCount", "publisherCanonicalRoleArn", "callerArnPattern", "callerArnSha256",
                   "versionId", "versionStages", "valueSha256", "bytes", "reason"}
        if type(row) is not dict or not set(row).issubset(allowed):
            raise GateError("journal_field_rejected")
        try:
            data = canonical_json(row) + b"\n"
            os.write(self.fd, data)
            os.fsync(self.fd)
        except Exception:
            raise GateError("journal_write_failed") from None

    def close(self) -> None:
        try:
            os.close(self.fd)
        except Exception:
            pass


def _load_json(path: Path) -> tuple[dict[str, Any], bytes]:
    try:
        raw = path.read_bytes()
        value = json.loads(raw.decode("utf-8"))
    except Exception:
        raise GateError("input_json_invalid") from None
    if type(value) is not dict:
        raise GateError("input_json_not_object")
    return value, raw


def _boto_client(profile: str, region: str) -> tuple[Any, Any]:
    try:
        import boto3
        from botocore.config import Config
        session = boto3.Session(profile_name=profile, region_name=region)
        cfg = Config(connect_timeout=2, read_timeout=4, retries={"max_attempts": 0, "mode": "standard"})
        return session.client("sts", config=cfg), session.client("secretsmanager", config=cfg)
    except Exception:
        raise GateError("approved_aws_client_unavailable") from None


def _write_public_ca(path: Path, pem: bytes) -> str:
    if (not path.is_absolute() or path.exists() or path.is_symlink()
            or not pem.startswith(b"-----BEGIN CERTIFICATE-----") or b"PRIVATE KEY" in pem
            or len(pem) > 65536):
        raise GateError("public_ca_output_path_or_bytes_invalid")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags, 0o644)
        with os.fdopen(fd, "wb") as stream:
            stream.write(pem)
            stream.flush()
            os.fsync(stream.fileno())
        if path.read_bytes() != pem:
            raise GateError("public_ca_file_readback_mismatch")
    except GateError:
        raise
    except Exception:
        raise GateError("public_ca_file_write_failed") from None
    return sha256_bytes(pem)


def _run_aws(scope: dict[str, Any], bindings: list[dict[str, Any]], approval: dict[str, Any],
             public_ca_output: Path | None = None,
             journal_output: Path | None = None, approval_sha256: str | None = None,
             approval_bytes: bytes | None = None, scope_bytes: bytes | None = None,
             material_factory: Callable[..., Any] = _make_material,
             client_factory: Callable[[str, str], tuple[Any, Any]] = _boto_client) -> dict[str, Any]:
    if approval_bytes is None or scope_bytes is None or approval_sha256 is None:
        raise GateError("raw_approval_and_scope_bindings_required")
    if (not isinstance(approval_bytes, bytes) or not isinstance(scope_bytes, bytes)
            or sha256_bytes(approval_bytes) != approval_sha256):
        raise GateError("raw_approval_digest_mismatch")
    try:
        approval_from_bytes = json.loads(approval_bytes)
        scope_from_bytes = json.loads(scope_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise GateError("raw_approval_or_scope_invalid") from None
    if canonical_json(approval_from_bytes) != approval_bytes or canonical_json(scope_from_bytes) != scope_bytes:
        raise GateError("raw_approval_or_scope_not_canonical")
    validate_approval(approval_from_bytes, approval_bytes, scope_from_bytes, scope_bytes, approval_sha256)
    if approval_from_bytes != approval or scope_from_bytes != scope:
        raise GateError("raw_approval_or_scope_object_mismatch")
    if (public_ca_output is None or journal_output is None
            or str(public_ca_output) != approval_from_bytes["publicCaOutputPath"]
            or str(journal_output) != approval_from_bytes["journalOutputPath"]):
        raise GateError("approval_output_path_mismatch")
    bindings = validate_scope(scope_from_bytes)
    expected_role_arn = expected_publisher_role_arn(scope)
    if approval.get("expectedCanonicalPublisherRoleArn") != expected_role_arn:
        raise GateError("approval_publisher_role_binding_mismatch")
    deadline = time.monotonic() + MAX_RUNTIME_SECONDS
    sts, sm = client_factory(approval["profileName"], scope["region"])
    try:
        identity = _call(sts, "get_caller_identity", deadline)
    except GateError:
        raise GateError("identity_check_failed") from None
    publisher_identity = validate_publisher_identity(scope, expected_role_arn, identity)
    if journal_output is None or approval_sha256 is None:
        raise GateError("journal_or_approval_digest_missing")
    journal = SanitizedJournal(journal_output, {
        "approvalId": approval["approvalId"], "scopeSha256": sha256_bytes(canonical_json(scope)),
        "accountId": scope["accountId"], "region": scope["region"],
        "publisherCanonicalRoleArn": publisher_identity["canonicalRoleArn"],
        "callerArnPattern": publisher_identity["callerArnPattern"], "callerArnSha256": publisher_identity["callerArnSha256"],
    })
    material = None
    try:
        material = material_factory(scope, bindings, deadline=deadline)
        if not isinstance(material, MaterialBatch) or public_ca_output is None:
            raise GateError("material_or_public_ca_output_unavailable")
        if (str(public_ca_output) != approval["publicCaOutputPath"]
                or str(journal_output) != approval["journalOutputPath"]):
            raise GateError("approval_output_path_mismatch")
        try:
            metadata_cache = {
                item["secretArn"]: _check_metadata(sm, item, deadline) for item in bindings
            }
        except GateError as exc:
            journal.append({"event": "metadata_preflight_failed", "reason": str(exc)})
            raise
        ca_sha = _write_public_ca(public_ca_output, material.public_ca_pem)
        receipt = publish_and_verify(sm, scope, bindings, material.secret_values,
                                     max_total_bytes=approval["maxTotalBytes"],
                                     deadline=deadline, metadata_cache=metadata_cache,
                                     journal=journal.append)
        receipt["publicCaArtifact"] = {"sha256": ca_sha, "bytes": len(material.public_ca_pem),
                                       "format": "PEM_CERTIFICATE_ONLY", "uploadPending": True}
        receipt["certificateExpiresAt"] = material.certificate_expires_at
        receipt["approvalId"] = approval["approvalId"]
        receipt["publisherIdentity"] = publisher_identity
        receipt["approvalSha256"] = approval_sha256
        receipt["terraformMetadataPlanSha256"] = approval["terraformMetadataPlanSha256"]
        journal.append({"event": "run_complete", "approvalId": approval["approvalId"],
                        "scopeSha256": receipt["scopeSha256"], "accountId": scope["accountId"],
                        "region": scope["region"], "publisherCanonicalRoleArn": publisher_identity["canonicalRoleArn"],
                        "callerArnPattern": publisher_identity["callerArnPattern"],
                        "callerArnSha256": publisher_identity["callerArnSha256"]})
        return receipt
    except GateError as exc:
        journal.append({"event": "run_refused_or_uncertain", "approvalId": approval["approvalId"],
                        "scopeSha256": sha256_bytes(canonical_json(scope)), "accountId": scope["accountId"],
                        "region": scope["region"], "reason": str(exc)})
        raise
    finally:
        journal.close()
        if isinstance(material, MaterialBatch):
            material.secret_values.clear()
            material.public_ca_pem = b""
            material.certificate_expires_at = ""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--approval", required=True)
    parser.add_argument("--approval-sha256", required=True)
    parser.add_argument("--public-ca-output", help="future public CA PEM artifact path; contains no private key")
    parser.add_argument("--journal-output", help="new append-only sanitized future execution journal path")
    parser.add_argument("--execute", action="store_true", help="requires exact future human approval; omitted means validate-only")
    args = parser.parse_args(argv)
    try:
        scope, scope_bytes = _load_json(Path(args.scope))
        approval, approval_bytes = _load_json(Path(args.approval))
        bindings = validate_scope(scope)
        if not args.execute:
            print(json.dumps({"status": "VALIDATION_ONLY", "scopeSha256": sha256_bytes(scope_bytes),
                              "bindings": len(bindings), "apiCalls": 0}, sort_keys=True, separators=(",", ":")))
            return 0
        validate_approval(approval, approval_bytes, scope, scope_bytes, args.approval_sha256)
        if not args.public_ca_output or not args.journal_output:
            raise GateError("public_ca_or_journal_output_required")
        receipt = _run_aws(scope, bindings, approval, Path(args.public_ca_output),
                           Path(args.journal_output), args.approval_sha256,
                           approval_bytes=approval_bytes, scope_bytes=scope_bytes)
        print(json.dumps(receipt, sort_keys=True, separators=(",", ":")))
        return 0
    except GateError as exc:
        # GateError messages are fixed error codes and never contain values or SDK text.
        print(json.dumps({"status": "REFUSED_OR_UNCERTAIN", "reason": str(exc)}, separators=(",", ":")))
        return 2
    except Exception:
        print(json.dumps({"status": "REFUSED_OR_UNCERTAIN", "reason": "unexpected_failure"}, separators=(",", ":")))
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
