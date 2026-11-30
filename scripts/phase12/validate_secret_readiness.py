"""Offline gate: refuse any Terraform plan with running tasks unless exact secrets are ready."""
from __future__ import annotations
import argparse
import hashlib
import json
import base64
from pathlib import Path
import re
import ssl
from typing import Any
from datetime import datetime, timezone

from secret_bootstrap import ROLES, TLS_KINDS, GateError, canonical_json, sha256_bytes, validate_scope


def _walk(module: dict[str, Any]):
    for resource in module.get("resources", []):
        yield resource
    for child in module.get("child_modules", []):
        yield from _walk(child)


def _planned_resources(plan: dict[str, Any]) -> list[dict[str, Any]]:
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise GateError("terraform_plan_root_module_missing")
    return list(_walk(root))


def _role_from_address(address: Any) -> str | None:
    if type(address) is not str:
        return None
    match = re.search(r'\["(query|graph|vector|ranking|synthesis|verification|worker)"\]', address)
    return match.group(1) if match else None


def _container_definition(raw: Any) -> list[dict[str, Any]]:
    if type(raw) is str:
        try:
            raw = json.loads(raw)
        except Exception:
            raise GateError("planned_container_definition_invalid") from None
    if type(raw) is not list or not raw or any(type(item) is not dict for item in raw):
        raise GateError("planned_container_definition_invalid")
    return raw


def validate_private_operator_request(request: dict[str, Any], request_bytes: bytes, receipt: dict[str, Any],
                                      expected_account: str, expected_region: str,
                                      approved_request_sha256: str) -> dict[str, Any]:
    if (not re.fullmatch(r"[0-9a-f]{64}", approved_request_sha256)
            or sha256_bytes(request_bytes) != approved_request_sha256):
        raise GateError("private_operator_request_hash_mismatch")
    if type(request) is not dict or request.get("identity", {}).get("account") != expected_account or request.get("identity", {}).get("region") != expected_region:
        raise GateError("private_operator_request_identity_mismatch")
    try:
        resources = request["deployment"]["resources"]
        encoded = resources["serviceMetricsCaPemBase64"]
        ca_digest = resources["serviceMetricsCaSha256"]
        run_id = request["runId"]
        ca_path = resources["serviceMetricsCaFile"]
        operator_credential = next(row for row in receipt["records"] if row.get("logicalCredentialId") == "private-operator")
        pem = base64.b64decode(encoded, validate=True)
        expected_path = "/tmp/scholarchain-private-operator-ca/" + hashlib.sha256(run_id.encode("utf-8")).hexdigest() + "/service-ca.pem"
        if (not 1 <= len(pem) <= 65536 or b"PRIVATE KEY" in pem or ca_path != expected_path
                or hashlib.sha256(pem).hexdigest() != ca_digest
                or ca_digest != receipt["publicCaArtifact"]["sha256"]
                or not pem.startswith(b"-----BEGIN CERTIFICATE-----")
                or pem.count(b"-----BEGIN CERTIFICATE-----") != 1
                or pem.count(b"-----END CERTIFICATE-----") != 1
                or not ssl.PEM_cert_to_DER_cert(pem.decode("ascii"))
                or resources["privateOperatorAuthSecretArn"] != operator_credential["secretArn"]):
            raise ValueError("binding")
    except Exception:
        raise GateError("private_operator_request_ca_or_secret_binding_mismatch") from None
    return {"requestSha256": approved_request_sha256, "caSha256": ca_digest,
            "privateOperatorSecretArn": operator_credential["secretArn"]}


def validate_plan(plan: dict[str, Any], scope: dict[str, Any], receipt: dict[str, Any],
                  receipt_bytes: bytes, approved_receipt_sha256: str, *,
                  private_operator_request: dict[str, Any] | None = None,
                  private_operator_request_bytes: bytes | None = None,
                  approved_private_operator_request_sha256: str | None = None) -> dict[str, Any]:
    bindings = validate_scope(scope)
    if type(plan) is not dict:
        raise GateError("terraform_plan_invalid")
    if not re.fullmatch(r"[0-9a-f]{64}", approved_receipt_sha256) or sha256_bytes(receipt_bytes) != approved_receipt_sha256:
        raise GateError("approved_receipt_hash_mismatch")
    if type(receipt) is not dict or receipt.get("schema") != "scholarchain.runtime-secret-readback-receipt.v2" or receipt.get("status") != "PUBLISHED_READBACK_VERIFIED":
        raise GateError("secret_readback_receipt_not_verified")
    if receipt.get("accountId") != scope.get("accountId") or receipt.get("region") != scope.get("region"):
        raise GateError("receipt_account_region_mismatch")
    if receipt.get("scopeSha256") != sha256_bytes(canonical_json(scope)):
        raise GateError("receipt_scope_mismatch")
    if any(receipt.get(key) != scope.get(key) for key in (
        "applicationSourceSha256", "runtimeSourceSha256", "applicationGitSha",
        "applicationArtifactSha256", "runtimeImageDigest",
        "privateOperatorSourceSha256", "privateOperatorImageDigest",
    )):
        raise GateError("receipt_source_mismatch")
    publisher = receipt.get("publisherIdentity")
    expected_role = f"scholarchain-{scope['environment']}-deployment"
    if (type(publisher) is not dict
            or publisher.get("canonicalRoleArn") != f"arn:aws:iam::{scope['accountId']}:role/{expected_role}"
            or publisher.get("callerArnPattern") != f"arn:aws:sts::{scope['accountId']}:assumed-role/{expected_role}/<session-redacted>"
            or re.fullmatch(r"[0-9a-f]{64}", publisher.get("callerArnSha256", "")) is None):
        raise GateError("receipt_publisher_identity_mismatch")
    expected_sans = {role: f"{role}.scholarchain.internal" for role in ROLES}
    if receipt.get("certificateSans") != expected_sans or receipt.get("cloudMapNamespace") != "scholarchain.internal":
        raise GateError("receipt_san_or_cloudmap_mismatch")
    try:
        expires = datetime.fromisoformat(receipt["certificateExpiresAt"].replace("Z", "+00:00"))
    except Exception:
        raise GateError("receipt_certificate_expiry_invalid") from None
    if expires.tzinfo is None or expires <= datetime.now(timezone.utc):
        raise GateError("receipt_certificate_expired")
    rows = receipt.get("records")
    expected_by_arn = {row["secretArn"]: row for row in bindings}
    expected = { (ref["role"], ref["envName"]): binding
                 for binding in bindings for ref in binding["consumerRefs"] }
    if type(rows) is not list or len(rows) != len(expected_by_arn):
        raise GateError("receipt_secret_count_mismatch")
    actual: dict[tuple[str, str], dict[str, Any]] = {}
    seen_arns = set()
    for row in rows:
        if type(row) is not dict:
            raise GateError("receipt_secret_row_invalid")
        arn = row.get("secretArn")
        wanted = expected_by_arn.get(arn)
        if wanted is None or arn in seen_arns:
            raise GateError("receipt_secret_binding_unexpected_or_duplicate")
        seen_arns.add(arn)
        if (row.get("kind") != wanted["kind"] or row.get("secretArn") != wanted["secretArn"]
                or row.get("secretName") != wanted["expectedSecretName"] or row.get("kmsKeyId") != wanted["expectedKmsKeyId"]
                or row.get("consumerRefs") != wanted["consumerRefs"]
                or row.get("logicalCredentialId") != wanted.get("logicalCredentialId")
                or row.get("principalId") != wanted.get("principalId")
                or type(row.get("versionId")) is not str or not re.fullmatch(r"[A-Za-z0-9-]{8,128}", row["versionId"])
                or row.get("versionStages") != ["AWSCURRENT"] or not re.fullmatch(r"[0-9a-f]{64}", row.get("valueSha256", ""))):
            raise GateError("receipt_secret_version_or_identity_mismatch")
        want_value_from = f"{wanted['secretArn']}:::{row['versionId']}"
        if row.get("ecsValueFrom") != want_value_from:
            raise GateError("receipt_immutable_version_selector_mismatch")
        for ref in wanted["consumerRefs"]:
            key = (ref["role"], ref["envName"])
            if key in actual:
                raise GateError("receipt_consumer_reference_duplicate")
            actual[key] = row
    resources = _planned_resources(plan)
    active_roles: set[str] = set()
    for resource in resources:
        if resource.get("type") == "aws_ecs_service":
            role = _role_from_address(resource.get("address"))
            after = resource.get("values", {})
            count = after.get("desired_count") if type(after) is dict else None
            if type(count) is int and count > 0:
                if role not in ROLES:
                    raise GateError("running_service_role_unknown")
                active_roles.add(role)
    if not active_roles:
        return {"status": "NO_TASK_ACTIVATION", "activeRoles": [], "receiptSha256": approved_receipt_sha256}
    definitions: dict[str, list[dict[str, Any]]] = {}
    for resource in resources:
        if resource.get("type") == "aws_ecs_task_definition":
            role = _role_from_address(resource.get("address"))
            if role in active_roles:
                values = resource.get("values", {})
                definitions[role] = _container_definition(values.get("container_definitions"))
    if set(definitions) != active_roles:
        raise GateError("active_role_task_definition_missing")
    for role, containers in definitions.items():
        if len(containers) != 1:
            raise GateError("active_role_container_count_invalid")
        container = containers[0]
        image = container.get("image")
        if type(image) is not str or not image.endswith("@" + scope["runtimeImageDigest"]):
            raise GateError("active_role_image_digest_mismatch")
        env = container.get("environment")
        secret_rows = container.get("secrets")
        if type(env) is not list or type(secret_rows) is not list:
            raise GateError("active_role_environment_or_secret_bindings_missing")
        env_map = {x.get("name"): x.get("value") for x in env if type(x) is dict}
        config_raw = env_map.get("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON")
        if type(config_raw) is not str:
            raise GateError("active_role_nonsecret_config_missing")
        try:
            config = json.loads(config_raw)
            production = config["scholarchain"]["production"]
            runtime = production["runtime"]
            tls = runtime["tls"]
            credential_bindings = production["credentialBindings"]
        except Exception:
            raise GateError("active_role_config_binding_invalid") from None
        try:
            tls_names = {key: tls[key] for key in TLS_KINDS.values()}
            tls_bytes = canonical_json(tls_names)
            tls_binding = scope["roleConfigBindings"][role]
            if (tls_binding.get("tlsConfigCanonicalJson") != tls_bytes.decode("utf-8")
                    or tls_binding.get("tlsConfigSha256") != sha256_bytes(tls_bytes)):
                raise GateError("active_role_tls_config_scope_mismatch")
        except GateError:
            raise
        except Exception:
            raise GateError("active_role_tls_config_scope_missing_or_invalid") from None
        if (runtime.get("applicationSourceRevision") != scope["applicationGitSha"]
                or runtime.get("applicationArtifactSha256") != scope["applicationArtifactSha256"]
                or runtime.get("applicationCandidateContentSha256") != scope["applicationSourceSha256"]):
            raise GateError("active_role_source_receipt_binding_mismatch")
        required_envs = {
            tls.get("serverKeyStoreBase64EnvironmentName"),
            tls.get("serverPasswordEnvironmentName"),
            tls.get("peerTrustStoreBase64EnvironmentName"),
            tls.get("peerTrustPasswordEnvironmentName"),
        }
        bearer_envs = {item.get("envName") for item in credential_bindings if type(item) is dict}
        if None in required_envs or any(type(name) is not str for name in required_envs) or not bearer_envs:
            raise GateError("active_role_tls_or_bearer_config_incomplete")
        expected_contract = {row["envName"]: {"principalId": row["principalId"], "scopes": set(row["scopes"])}
                             for row in scope["roles"][role]["credentialBindings"]}
        try:
            plan_contract = {row["envName"]: {"principalId": row["principalId"], "scopes": set(row["scopes"])}
                             for row in credential_bindings}
        except Exception:
            raise GateError("active_role_credential_contract_invalid") from None
        if plan_contract != expected_contract:
            raise GateError("active_role_credential_contract_receipt_mismatch")
        expected_envs = required_envs | bearer_envs
        expected_kinds = {
            tls["serverKeyStoreBase64EnvironmentName"]: "tls_server_pkcs12_b64",
            tls["serverPasswordEnvironmentName"]: "tls_server_password",
            tls["peerTrustStoreBase64EnvironmentName"]: "tls_peer_pkcs12_b64",
            tls["peerTrustPasswordEnvironmentName"]: "tls_peer_password",
        }
        expected_kinds.update({name: "bearer" for name in bearer_envs})
        role_rows = {name: row for (bound_role, name), row in actual.items() if bound_role == role}
        if set(role_rows) != expected_envs:
            raise GateError("active_role_secret_env_set_mismatch")
        plan_secrets = {x.get("name"): x.get("valueFrom") for x in secret_rows if type(x) is dict}
        if plan_secrets != {name: role_rows[name]["ecsValueFrom"] for name in expected_envs}:
            raise GateError("active_role_secret_version_selector_mismatch")
        if any(expected_kinds[name] != role_rows[name]["kind"] for name in expected_envs):
            raise GateError("active_role_secret_kind_mismatch")
        targets = runtime.get("rpcTargets", {})
        if type(targets) is not dict:
            raise GateError("active_role_rpc_targets_invalid")
        for url in targets.values():
            if type(url) is not str or not url.startswith("https://"):
                raise GateError("active_role_rpc_tls_target_required")
            hostname = url.removeprefix("https://").split(":", 1)[0].split("/", 1)[0]
            if hostname not in expected_sans.values():
                raise GateError("active_role_rpc_host_not_in_san_set")
    if active_roles and not any(re.search(r"\.private_operator(?:\[|$)", r.get("address", ""))
                                and r.get("type") == "aws_ecs_task_definition" for r in resources):
        raise GateError("private_operator_task_definition_required_for_activation")
    for resource in resources:
        if resource.get("type") != "aws_ecs_task_definition" or not re.search(r"\.private_operator(?:\[|$)", resource.get("address", "")):
            continue
        containers = _container_definition(resource.get("values", {}).get("container_definitions"))
        if len(containers) != 1:
            raise GateError("private_operator_container_count_invalid")
        container = containers[0]
        image = container.get("image")
        if type(image) is not str or not image.endswith("@" + scope["privateOperatorImageDigest"]):
            raise GateError("private_operator_image_digest_mismatch")
        env = {row.get("name"): row.get("value") for row in container.get("environment", []) if type(row) is dict}
        secret_rows = container.get("secrets", [])
        operator_binding = expected[("private_operator", "SCHOLARCHAIN_METRICS_TOKEN")]
        operator_record = actual[("private_operator", "SCHOLARCHAIN_METRICS_TOKEN")]
        if (env.get("SC_OPERATOR_TOKEN_ENV_NAME") != "SCHOLARCHAIN_METRICS_TOKEN"
                or len(secret_rows) != 1 or secret_rows[0].get("name") != "SCHOLARCHAIN_METRICS_TOKEN"
                or secret_rows[0].get("valueFrom") != operator_record["ecsValueFrom"]
                or operator_record["secretArn"] != operator_binding["secretArn"]):
            raise GateError("private_operator_token_version_binding_mismatch")
        artifact = receipt.get("publicCaArtifact", {})
        if type(artifact) is not dict or not re.fullmatch(r"[0-9a-f]{64}", artifact.get("sha256", "")):
            raise GateError("private_operator_ca_receipt_missing")
        if (private_operator_request is None or private_operator_request_bytes is None
                or approved_private_operator_request_sha256 is None):
            raise GateError("approved_private_operator_request_binding_required")
        private_operator_binding = validate_private_operator_request(
            private_operator_request, private_operator_request_bytes, receipt,
            scope["accountId"], scope["region"], approved_private_operator_request_sha256)
    return {"status": "ACTIVATION_READY_FOR_HUMAN_PLAN_REVIEW", "activeRoles": sorted(active_roles),
            "receiptSha256": approved_receipt_sha256, "privateOperatorImageDigest": scope["privateOperatorImageDigest"],
            "privateOperatorCaSha256": receipt["publicCaArtifact"]["sha256"],
            "privateOperatorRequestSha256": private_operator_binding["requestSha256"]}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan-json", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--receipt", required=True)
    parser.add_argument("--approved-receipt-sha256", required=True)
    parser.add_argument("--private-operator-request")
    parser.add_argument("--approved-private-operator-request-sha256")
    args = parser.parse_args(argv)
    try:
        plan = json.loads(Path(args.plan_json).read_text("utf-8"))
        scope = json.loads(Path(args.scope).read_text("utf-8"))
        receipt_bytes = Path(args.receipt).read_bytes()
        receipt = json.loads(receipt_bytes.decode("utf-8"))
        request_bytes = Path(args.private_operator_request).read_bytes() if args.private_operator_request else None
        request = json.loads(request_bytes.decode("utf-8")) if request_bytes is not None else None
        result = validate_plan(plan, scope, receipt, receipt_bytes, args.approved_receipt_sha256,
            private_operator_request=request, private_operator_request_bytes=request_bytes,
            approved_private_operator_request_sha256=args.approved_private_operator_request_sha256)
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except GateError as exc:
        print(json.dumps({"status": "REFUSED", "reason": str(exc)}, separators=(",", ":")))
        return 2
    except Exception:
        print(json.dumps({"status": "REFUSED", "reason": "invalid_input"}, separators=(",", ":")))
        return 3

if __name__ == "__main__":
    raise SystemExit(main())
