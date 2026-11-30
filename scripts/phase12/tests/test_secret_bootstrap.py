import hashlib
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import secret_bootstrap as sb
import validate_secret_readiness as gate


def make_scope():
    roles = {}; logical = []
    tls_names = {
        "tls_server_pkcs12_b64": "SCHOLARCHAIN_SERVER_STORE_B64",
        "tls_server_password": "SCHOLARCHAIN_SERVER_PASSWORD",
        "tls_peer_pkcs12_b64": "SCHOLARCHAIN_PEER_TRUST_B64",
        "tls_peer_password": "SCHOLARCHAIN_PEER_PASSWORD",
    }
    for principal_role in ("query", "worker"):
        credential_id = "service-" + principal_role
        principal_id = "service:" + principal_role
        consumers = [{"role": consumer_role, "envName": "SCHOLARCHAIN_SERVICE_" + principal_role.upper() + "_TOKEN"}
                     for consumer_role in sb.ROLES]
        logical.append({"id": credential_id, "principalId": principal_id,
            "secretArn": f"arn:aws:secretsmanager:us-east-2:123456789012:secret:scholarchain/test/credentials/{credential_id}",
            "expectedSecretName": f"scholarchain/test/credentials/{credential_id}", "expectedKmsKeyId": None,
            "consumers": consumers})
    operator_refs = ([{"role": role, "envName": "SCHOLARCHAIN_OPERATOR_TOKEN"} for role in sb.ROLES]
                     + [{"role": "private_operator", "envName": "SCHOLARCHAIN_METRICS_TOKEN"}])
    logical.append({"id": "private-operator", "principalId": "phase15:operator",
        "secretArn": "arn:aws:secretsmanager:us-east-2:123456789012:secret:scholarchain/test/credentials/private-operator",
        "expectedSecretName": "scholarchain/test/credentials/private-operator", "expectedKmsKeyId": None,
        "consumers": operator_refs})
    for role in sb.ROLES:
        tls_rows = []
        for kind, env_name in tls_names.items():
            arn = f"arn:aws:secretsmanager:us-east-2:123456789012:secret:scholarchain/test/{role}/{env_name}"
            tls_rows.append({"envName": env_name, "kind": kind, "secretArn": arn,
                             "expectedSecretName": f"scholarchain/test/{role}/{env_name}", "expectedKmsKeyId": None})
        contracts = []
        for principal_role in ("query", "worker"):
            principal = "service:" + principal_role
            env_name = "SCHOLARCHAIN_SERVICE_" + principal_role.upper() + "_TOKEN"
            scopes = ["internal:" + role]
            if principal_role in ("query", "worker"):
                scopes.append("rpc:delegate:" + principal_role)
            contracts.append({"envName": env_name, "principalId": principal, "scopes": scopes})
        contracts.append({"envName": "SCHOLARCHAIN_OPERATOR_TOKEN", "principalId": "phase15:operator",
            "scopes": ["metrics:read", "query:read", "query:write"] if role == "query" else ["metrics:read"]})
        roles[role] = {"cloudMapHost": f"{role}.scholarchain.internal", "secrets": tls_rows,
                       "credentialBindings": contracts}
    return {"schema": "scholarchain.runtime-secret-scope.v3", "accountId": "123456789012",
            "region": "us-east-2", "environment": "test", "cloudMapNamespace": "scholarchain.internal",
            "applicationSourceSha256": "a" * 64, "runtimeSourceSha256": "b" * 64,
            "applicationGitSha": "c" * 40, "applicationArtifactSha256": "f" * 64,
            "runtimeImageDigest": "sha256:" + "e" * 64, "privateOperatorSourceSha256": "d" * 64,
            "privateOperatorImageDigest": "sha256:" + "9" * 64, "roles": roles, "logicalCredentials": logical, "roleConfigBindings": {role: {"tlsConfigCanonicalJson": sb.canonical_json({field: tls_names[kind] for kind, field in sb.TLS_KINDS.items()}).decode(), "tlsConfigSha256": sb.sha256_bytes(sb.canonical_json({field: tls_names[kind] for kind, field in sb.TLS_KINDS.items()}))} for role in sb.ROLES}}


class FakeSecretsManager:
    def __init__(self):
        self.calls = []
        self.state = {}
        self.fail_put = False
        self.bad_readback = False

    def add(self, binding):
        self.state[binding["secretArn"]] = {"ARN": binding["secretArn"], "Name": binding["expectedSecretName"],
            "KmsKeyId": binding["expectedKmsKeyId"], "VersionIdsToStages": {}, "values": {}}

    def describe_secret(self, SecretId):
        self.calls.append(("describe", SecretId))
        row = self.state[SecretId]
        return {key: value for key, value in row.items() if key != "values"}

    def put_secret_value(self, SecretId, SecretString):
        self.calls.append(("put", SecretId))
        if self.fail_put:
            raise RuntimeError("synthetic-secret-body-must-not-appear")
        row = self.state[SecretId]
        version = "version0001"
        row["VersionIdsToStages"] = {version: ["AWSCURRENT"]}
        row["values"][version] = SecretString
        return {"VersionId": version}

    def get_secret_value(self, SecretId, VersionId):
        self.calls.append(("get", SecretId))
        value = self.state[SecretId]["values"][VersionId]
        if self.bad_readback:
            value = value + "mismatch"
        return {"ARN": SecretId, "VersionId": VersionId, "SecretString": value}


class FakeSTS:
    def __init__(self, account="123456789012", arn=None):
        self.account = account
        self.arn = arn or f"arn:aws:sts::{account}:assumed-role/scholarchain-test-deployment/synthetic-session"
        self.calls = 0
    def get_caller_identity(self):
        self.calls += 1
        return {"Account": self.account, "Arn": self.arn}


class SecretBootstrapTests(unittest.TestCase):
    def setUp(self):
        self.scope = make_scope()
        self.bindings = sb.validate_scope(self.scope)
        self.client = FakeSecretsManager()
        for binding in self.bindings:
            self.client.add(binding)
        self.material = {binding["secretArn"]: "synthetic-payload-" + str(i)
                         for i, binding in enumerate(self.bindings)}

    def test_scope_has_all_seven_role_env_bindings_and_cloudmap_hosts(self):
        self.assertEqual(len(self.bindings), 31)
        self.assertEqual({row["principalId"] for row in self.scope["logicalCredentials"]},
                         {"service:query", "service:worker", "phase15:operator"})
        self.assertEqual(set(self.scope["roles"]), set(sb.ROLES))
        self.assertEqual(sum(len(row["consumerRefs"]) for row in self.bindings), 50)
        self.assertEqual(sum(row["kind"] == "bearer" for row in self.bindings), 3)
        operator = next(row for row in self.bindings if row.get("logicalCredentialId") == "private-operator")
        self.assertEqual(operator["principalId"], "phase15:operator")

    def test_one_logical_principal_cannot_be_provisioned_as_two_credentials(self):
        changed = json.loads(json.dumps(self.scope))
        changed["logicalCredentials"][1]["principalId"] = changed["logicalCredentials"][0]["principalId"]
        with self.assertRaisesRegex(sb.GateError, "scope_principal_must_have_one_logical_credential"):
            sb.validate_scope(changed)

    def test_rejects_cloudmap_san_mismatch_and_missing_tls_material(self):
        changed = make_scope(); changed["roles"]["query"]["cloudMapHost"] = "other.scholarchain.internal"
        with self.assertRaisesRegex(sb.GateError, "scope_cloudmap_host_mismatch"):
            sb.validate_scope(changed)
        changed = make_scope(); changed["roles"]["worker"]["secrets"] = changed["roles"]["worker"]["secrets"][:-1]
        with self.assertRaisesRegex(sb.GateError, "scope_role_tls_bindings_incomplete"):
            sb.validate_scope(changed)

    def test_all_metadata_is_checked_before_any_version_write(self):
        last = self.bindings[-1]
        self.client.state[last["secretArn"]]["Name"] = "unexpected"
        with self.assertRaisesRegex(sb.GateError, "metadata_identity_mismatch"):
            sb.publish_and_verify(self.client, self.scope, self.bindings, self.material, max_total_bytes=100000)
        self.assertFalse(any(call[0] == "put" for call in self.client.calls))

    def test_successful_publication_readback_is_hash_bound_and_version_pinned(self):
        receipt = sb.publish_and_verify(self.client, self.scope, self.bindings, self.material, max_total_bytes=100000)
        self.assertEqual(receipt["status"], "PUBLISHED_READBACK_VERIFIED")
        self.assertEqual(receipt["apiCalls"], 1 + 4 * len(self.bindings))
        row = receipt["records"][0]
        self.assertEqual(row["versionStages"], ["AWSCURRENT"])
        self.assertEqual(row["ecsValueFrom"], row["secretArn"] + ":::" + row["versionId"])
        self.assertEqual(row["valueSha256"], hashlib.sha256(self.material[row["secretArn"]].encode()).hexdigest())

    def test_sanitized_journal_records_progress_without_payloads(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "journal.jsonl"
            journal = sb.SanitizedJournal(path, {"approvalId": "approval-test-001", "scopeSha256": "a" * 64,
                                                 "accountId": self.scope["accountId"], "region": self.scope["region"]})
            try:
                receipt = sb.publish_and_verify(self.client, self.scope, self.bindings, self.material,
                                                max_total_bytes=100000, journal=journal.append)
            finally:
                journal.close()
            journal_text = path.read_text("utf-8")
            self.assertEqual(receipt["status"], "PUBLISHED_READBACK_VERIFIED")
            self.assertIn('"event":"readback_verified"', journal_text)
            self.assertNotIn("synthetic-payload-", journal_text)

    def test_write_failure_is_unknown_no_retry_and_does_not_echo_value(self):
        self.client.fail_put = True
        with self.assertRaisesRegex(sb.GateError, "write_outcome_unknown_no_retry") as caught:
            sb.publish_and_verify(self.client, self.scope, self.bindings, self.material, max_total_bytes=100000)
        self.assertEqual(sum(call[0] == "put" for call in self.client.calls), 1)
        self.assertNotIn("synthetic-secret-body-must-not-appear", str(caught.exception))

    def test_bad_readback_is_refused(self):
        self.client.bad_readback = True
        with self.assertRaisesRegex(sb.GateError, "readback_hash_stage_or_identity_mismatch"):
            sb.publish_and_verify(self.client, self.scope, self.bindings, self.material, max_total_bytes=100000)

    def test_oversize_secret_is_rejected_before_any_version_write(self):
        oversized = dict(self.material)
        oversized[self.bindings[-1]["secretArn"]] = "x" * (sb.MAX_VALUE_BYTES + 1)
        with self.assertRaisesRegex(sb.GateError, "generated_payload_exceeds_service_64k_limit"):
            sb.publish_and_verify(self.client, self.scope, self.bindings, oversized, max_total_bytes=sb.MAX_TOTAL_BYTES)
        self.assertFalse(any(call[0] == "put" for call in self.client.calls))
        self.assertEqual(sb._validate_generated_material([self.bindings[0]], {self.bindings[0]["secretArn"]: "x" * 65536}, 65536), 65536)

    def test_approval_requires_exact_scope_source_actions_and_bounds(self):
        scope_bytes = sb.canonical_json(self.scope)
        now = datetime.now(timezone.utc)
        approval = {"schema": "scholarchain.runtime-secret-publication-approval.v4", "approvalState": "HUMAN_APPROVED",
            "stage": "publish-and-readback", "approvalId": "approval-test-001", "accountId": self.scope["accountId"],
            "region": self.scope["region"], "expectedCanonicalPublisherRoleArn": sb.expected_publisher_role_arn(self.scope),
            "scopeSha256": sb.sha256_bytes(scope_bytes),
            "applicationSourceSha256": self.scope["applicationSourceSha256"], "runtimeSourceSha256": self.scope["runtimeSourceSha256"],
            "applicationGitSha": self.scope["applicationGitSha"], "applicationArtifactSha256": self.scope["applicationArtifactSha256"],
            "runtimeImageDigest": self.scope["runtimeImageDigest"],
            "privateOperatorSourceSha256": self.scope["privateOperatorSourceSha256"],
            "privateOperatorImageDigest": self.scope["privateOperatorImageDigest"],
            "privateOperatorSourceSha256": self.scope["privateOperatorSourceSha256"],
            "privateOperatorImageDigest": self.scope["privateOperatorImageDigest"],
            "actions": ["GetCallerIdentity", "DescribeSecret", "PutSecretValue", "GetSecretValue"],
            "profileName": "synthetic-profile", "terraformMetadataPlanSha256": "c" * 64,
            "publicCaOutputPath": str(Path(tempfile.gettempdir()) / "synthetic-public-ca.pem"), "journalOutputPath": str(Path(tempfile.gettempdir()) / "synthetic-journal.jsonl"),
            "maxApiCalls": 1 + 4 * len(self.bindings), "maxSecretCount": len(self.bindings),
            "maxRuntimeSeconds": 900, "certificateValidityDays": 30, "maxValueBytes": sb.MAX_VALUE_BYTES,
            "maxTotalBytes": sb.MAX_TOTAL_BYTES, "issuedAt": now.isoformat(),
            "expiresAt": (now + timedelta(hours=1)).isoformat()}
        raw = sb.canonical_json(approval)
        sb.validate_approval(approval, raw, self.scope, scope_bytes, sb.sha256_bytes(raw), now)
        wrong_role = dict(approval)
        wrong_role["expectedCanonicalPublisherRoleArn"] = "arn:aws:iam::123456789012:role/Admin"
        with self.assertRaisesRegex(sb.GateError, "approval_publisher_role_binding_mismatch"):
            wrong_raw = sb.canonical_json(wrong_role)
            sb.validate_approval(wrong_role, wrong_raw, self.scope, scope_bytes, sb.sha256_bytes(wrong_raw), now)
        approval["approvalState"] = "PENDING_HUMAN"
        bad_raw = sb.canonical_json(approval)
        with self.assertRaisesRegex(sb.GateError, "human_approval_missing"):
            sb.validate_approval(approval, bad_raw, self.scope, scope_bytes, sb.sha256_bytes(bad_raw), now)

    def test_tls_kind_is_derived_from_hashed_role_tls_config(self):
        changed = json.loads(json.dumps(self.scope))
        changed["roles"]["query"]["secrets"][0]["envName"] = "SCHOLARCHAIN_DIFFERENT_TLS_ENV"
        with self.assertRaisesRegex(sb.GateError, "scope_tls_env_does_not_match_role_config"):
            sb.validate_scope(changed)
        tampered = json.loads(json.dumps(self.scope))
        tampered["roleConfigBindings"]["query"]["tlsConfigCanonicalJson"] = "{}"
        with self.assertRaisesRegex(sb.GateError, "scope_role_config_binding_invalid"):
            sb.validate_scope(tampered)

    def test_direct_aws_seam_revalidates_approval_before_client_creation(self):
        called = []
        with self.assertRaisesRegex(sb.GateError, "raw_approval_and_scope_bindings_required"):
            sb._run_aws(self.scope, self.bindings, {}, Path("unused"), Path("unused-journal"),
                        client_factory=lambda *args: called.append(True))
        self.assertEqual(called, [])
        scope_bytes = sb.canonical_json(self.scope)
        pending = {"schema": "scholarchain.runtime-secret-publication-approval.v4", "approvalState": "PENDING_HUMAN"}
        approval_bytes = sb.canonical_json(pending)
        with self.assertRaisesRegex(sb.GateError, "human_approval_missing"):
            sb._run_aws(self.scope, self.bindings, pending, Path("unused"), Path("unused-journal"),
                        sb.sha256_bytes(approval_bytes), client_factory=lambda *args: called.append(True),
                        approval_bytes=approval_bytes, scope_bytes=scope_bytes)
        self.assertEqual(called, [])
        with self.assertRaisesRegex(sb.GateError, "raw_approval_digest_mismatch"):
            sb._run_aws(self.scope, self.bindings, pending, Path("unused"), Path("unused-journal"),
                        "0" * 64, client_factory=lambda *args: called.append(True),
                        approval_bytes=approval_bytes, scope_bytes=scope_bytes)
        self.assertEqual(called, [])

    def _run_approved_aws(self, scope, bindings, approval, public_ca_output=None, journal_output=None,
                          approval_sha256=None, material_factory=None, client_factory=None):
        ca_path = Path(public_ca_output or Path(tempfile.gettempdir()) / "v4-ca.pem").resolve()
        journal_path = Path(journal_output or Path(tempfile.gettempdir()) / "v4-journal.jsonl").resolve()
        now = datetime.now(timezone.utc)
        scope_bytes = sb.canonical_json(scope)
        approved = {"schema": "scholarchain.runtime-secret-publication-approval.v4", "approvalState": "HUMAN_APPROVED",
            "stage": "publish-and-readback", "approvalId": "approval-test-001", "accountId": scope["accountId"],
            "region": scope["region"], "expectedCanonicalPublisherRoleArn": sb.expected_publisher_role_arn(scope),
            "scopeSha256": sb.sha256_bytes(scope_bytes),
            "applicationSourceSha256": scope["applicationSourceSha256"], "runtimeSourceSha256": scope["runtimeSourceSha256"],
            "applicationGitSha": scope["applicationGitSha"], "applicationArtifactSha256": scope["applicationArtifactSha256"],
            "runtimeImageDigest": scope["runtimeImageDigest"], "privateOperatorSourceSha256": scope["privateOperatorSourceSha256"],
            "privateOperatorImageDigest": scope["privateOperatorImageDigest"],
            "actions": ["GetCallerIdentity", "DescribeSecret", "PutSecretValue", "GetSecretValue"],
            "profileName": "synthetic-profile", "terraformMetadataPlanSha256": "c" * 64,
            "publicCaOutputPath": str(ca_path), "journalOutputPath": str(journal_path),
            "maxApiCalls": 1 + 4 * len(bindings), "maxSecretCount": len(bindings), "maxRuntimeSeconds": 900,
            "certificateValidityDays": 30, "maxValueBytes": sb.MAX_VALUE_BYTES, "maxTotalBytes": sb.MAX_TOTAL_BYTES,
            "issuedAt": now.isoformat(), "expiresAt": (now + timedelta(hours=1)).isoformat()}
        raw = sb.canonical_json(approved)
        return sb._run_aws(scope, bindings, approved, ca_path, journal_path, sb.sha256_bytes(raw),
            material_factory=material_factory or (lambda sc, bs, deadline=None: sb.MaterialBatch(
                self.material.copy(), b"-----BEGIN CERTIFICATE-----\\nZmFrZQ==\\n-----END CERTIFICATE-----\\n", "2030-01-01T00:00:00Z")),
            client_factory=client_factory or (lambda profile, region: (FakeSTS(), self.client)),
            approval_bytes=raw, scope_bytes=scope_bytes)
    def test_caller_account_must_match_and_only_fake_clients_are_used(self):
        approval = {"profileName": "synthetic-profile", "maxTotalBytes": sb.MAX_TOTAL_BYTES,
                    "expectedCanonicalPublisherRoleArn": sb.expected_publisher_role_arn(self.scope)}
        material_factory = lambda scope, bindings, deadline=None: sb.MaterialBatch(self.material.copy(), b"-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n", "2030-01-01T00:00:00Z")
        sts = FakeSTS("999999999999")
        def clients(profile, region):
            self.assertEqual((profile, region), ("synthetic-profile", "us-east-2"))
            return sts, self.client
        with self.assertRaisesRegex(sb.GateError, "caller_account_mismatch"):
            self._run_approved_aws(self.scope, self.bindings, approval, public_ca_output=Path("unused"),
                        journal_output=Path("unused-journal"), approval_sha256="e" * 64,
                        material_factory=material_factory, client_factory=clients)
        self.assertEqual(sts.calls, 1)
        self.assertEqual(self.client.calls, [])

    def _assert_caller_identity_refused_before_generation(self, arn, error, account="123456789012"):
        factory_calls = []
        sts = FakeSTS(account, arn)
        journal_path = Path(tempfile.gettempdir()) / "v3-caller-identity-journal-must-not-exist.jsonl"
        ca_path = Path(tempfile.gettempdir()) / "v3-caller-identity-ca-must-not-exist.pem"
        journal_path.unlink(missing_ok=True)
        ca_path.unlink(missing_ok=True)
        approval = {"profileName": "synthetic-profile", "maxTotalBytes": sb.MAX_TOTAL_BYTES,
                    "expectedCanonicalPublisherRoleArn": sb.expected_publisher_role_arn(self.scope)}
        def material_factory(scope, bindings, deadline=None):
            factory_calls.append(True)
            raise AssertionError("material_factory_must_not_run")
        with self.assertRaisesRegex(sb.GateError, error):
            self._run_approved_aws(self.scope, self.bindings, approval, ca_path, journal_path, "e" * 64,
                        material_factory, lambda profile, region: (sts, self.client))
        self.assertEqual(sts.calls, 1)
        self.assertEqual(factory_calls, [])
        self.assertEqual(self.client.calls, [])
        self.assertFalse(journal_path.exists())
        self.assertFalse(ca_path.exists())

    def test_same_account_nonpublisher_and_admin_roles_fail_before_generation(self):
        for role in ("other-runtime-role", "Admin", "AdministratorAccess"):
            with self.subTest(role=role):
                arn = f"arn:aws:sts::123456789012:assumed-role/{role}/synthetic-session"
                self._assert_caller_identity_refused_before_generation(arn, "caller_role_mismatch")

    def test_foreign_account_caller_identity_fails_before_generation(self):
        foreign_arn = "arn:aws:sts::999999999999:assumed-role/scholarchain-test-deployment/synthetic-session"
        self._assert_caller_identity_refused_before_generation(foreign_arn, "caller_account_mismatch", account="999999999999")
        # Reject a malformed identity response whose Account field looks right but whose ARN is foreign.
        sts = FakeSTS("123456789012", foreign_arn)
        approval = {"profileName": "synthetic-profile", "maxTotalBytes": sb.MAX_TOTAL_BYTES,
                    "expectedCanonicalPublisherRoleArn": sb.expected_publisher_role_arn(self.scope)}
        called = []
        with self.assertRaisesRegex(sb.GateError, "caller_account_mismatch"):
            self._run_approved_aws(self.scope, self.bindings, approval, Path("unused"), Path("unused-journal"), "e" * 64,
                        lambda *args, **kwargs: called.append(True), lambda profile, region: (sts, self.client))
        self.assertEqual(called, [])
        self.assertEqual(self.client.calls, [])

    def test_malformed_user_role_path_and_session_arns_fail_before_generation(self):
        invalid_arns = (
            "arn:aws:iam::123456789012:user/synthetic-user",
            "arn:aws:iam::123456789012:role/scholarchain-test-deployment",
            "arn:aws:sts::123456789012:assumed-role/path/scholarchain-test-deployment/synthetic-session",
            "arn:aws:sts::123456789012:assumed-role/scholarchain-test-deployment",
            "arn:aws:sts::123456789012:assumed-role/scholarchain-test-deployment/bad/session",
            "arn:aws:sts::123456789012:assumed-role/scholarchain-test-deployment/x",
        )
        for arn in invalid_arns:
            with self.subTest(arn=arn):
                self._assert_caller_identity_refused_before_generation(arn, "caller_identity_arn_invalid")

    def test_fake_end_to_end_writes_only_public_ca_and_sanitized_receipt(self):
        pem = b"-----BEGIN CERTIFICATE-----\nZmFrZS1wdWJsaWMtY2E=\n-----END CERTIFICATE-----\n"
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            ca_path, journal_path = root / "public-ca.pem", root / "journal.jsonl"
            approval = {"approvalId": "approval-test-001", "profileName": "synthetic-profile",
                        "expectedCanonicalPublisherRoleArn": sb.expected_publisher_role_arn(self.scope),
                        "maxTotalBytes": 100000, "publicCaOutputPath": str(ca_path),
                        "journalOutputPath": str(journal_path), "terraformMetadataPlanSha256": "c" * 64}
            sts = FakeSTS()
            material_factory = lambda scope, bindings, deadline=None: sb.MaterialBatch(
                self.material.copy(), pem, "2030-01-01T00:00:00Z")
            receipt = self._run_approved_aws(self.scope, self.bindings, approval, ca_path, journal_path, "d" * 64,
                                  material_factory, lambda profile, region: (sts, self.client))
            self.assertEqual(receipt["status"], "PUBLISHED_READBACK_VERIFIED")
            self.assertEqual(receipt["publisherIdentity"]["canonicalRoleArn"], sb.expected_publisher_role_arn(self.scope))
            self.assertEqual(receipt["publisherIdentity"]["callerArnPattern"], "arn:aws:sts::123456789012:assumed-role/scholarchain-test-deployment/<session-redacted>")
            self.assertEqual(receipt["publisherIdentity"]["callerArnSha256"], hashlib.sha256(sts.arn.encode("utf-8")).hexdigest())
            self.assertEqual(sts.calls, 1)
            self.assertEqual(len(self.client.calls), 4 * len(self.bindings))
            self.assertEqual(hashlib.sha256(ca_path.read_bytes()).hexdigest(), receipt["publicCaArtifact"]["sha256"])
            self.assertNotIn(b"PRIVATE KEY", ca_path.read_bytes())
            journal_text = journal_path.read_text("utf-8")
            self.assertIn('"event":"run_complete"', journal_text)
            self.assertNotIn("synthetic-payload-", journal_text)
            self.assertNotIn("synthetic-session", journal_text)
            self.assertIn("<session-redacted>", journal_text)

    def test_readiness_gate_refuses_stale_or_unpinned_receipt(self):
        receipt = {"schema": "scholarchain.runtime-secret-readback-receipt.v2", "status": "PUBLISHED_READBACK_VERIFIED",
            "accountId": self.scope["accountId"], "region": self.scope["region"],
            "scopeSha256": sb.sha256_bytes(sb.canonical_json(self.scope)),
            "applicationSourceSha256": self.scope["applicationSourceSha256"], "runtimeSourceSha256": self.scope["runtimeSourceSha256"],
            "applicationGitSha": self.scope["applicationGitSha"], "applicationArtifactSha256": self.scope["applicationArtifactSha256"],
            "runtimeImageDigest": self.scope["runtimeImageDigest"],
            "privateOperatorSourceSha256": self.scope["privateOperatorSourceSha256"],
            "privateOperatorImageDigest": self.scope["privateOperatorImageDigest"],
            "cloudMapNamespace": "scholarchain.internal", "certificateSans": {r:f"{r}.scholarchain.internal" for r in sb.ROLES},
            "certificateExpiresAt": (datetime.now(timezone.utc)+timedelta(days=20)).isoformat(), "records": []}
        receipt["publisherIdentity"] = sb.validate_publisher_identity(self.scope, sb.expected_publisher_role_arn(self.scope),
            {"Account": self.scope["accountId"], "Arn": f"arn:aws:sts::{self.scope['accountId']}:assumed-role/scholarchain-{self.scope['environment']}-deployment/synthetic-session-01"})
        raw = sb.canonical_json(receipt)
        with self.assertRaisesRegex(sb.GateError, "receipt_secret_count_mismatch"):
            gate.validate_plan({"planned_values":{"root_module":{"resources":[]}}}, self.scope, receipt, raw, sb.sha256_bytes(raw))

    def _verified_receipt(self):
        receipt = sb.publish_and_verify(self.client, self.scope, self.bindings, self.material, max_total_bytes=100000)
        receipt["certificateExpiresAt"] = (datetime.now(timezone.utc) + timedelta(days=20)).isoformat()
        receipt["publisherIdentity"] = sb.validate_publisher_identity(self.scope, sb.expected_publisher_role_arn(self.scope),
            {"Account": self.scope["accountId"], "Arn": f"arn:aws:sts::{self.scope['accountId']}:assumed-role/scholarchain-{self.scope['environment']}-deployment/synthetic-session-01"})
        pem = b"-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n"
        receipt["publicCaArtifact"] = {"sha256": hashlib.sha256(pem).hexdigest(), "bytes": len(pem), "format": "PEM_CERTIFICATE_ONLY", "uploadPending": True}
        return receipt

    def _private_operator_request(self, receipt):
        pem = b"-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n"
        resource = next(row for row in receipt["records"] if row.get("logicalCredentialId") == "private-operator")
        request = {"runId": "synthetic-operator-run", "identity": {"account": self.scope["accountId"], "region": self.scope["region"]},
            "deployment": {"resources": {"privateOperatorAuthSecretArn": resource["secretArn"],
                "serviceMetricsCaPemBase64": __import__("base64").b64encode(pem).decode("ascii"),
                "serviceMetricsCaSha256": hashlib.sha256(pem).hexdigest(),
                "serviceMetricsCaFile": "/tmp/scholarchain-private-operator-ca/" + hashlib.sha256(b"synthetic-operator-run").hexdigest() + "/service-ca.pem"}}}
        raw = json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
        return request, raw

    def _positive_plan(self, receipt):
        rows = {}
        for record in receipt["records"]:
            for ref in record["consumerRefs"]:
                if ref["role"] == "query":
                    rows[ref["envName"]] = record
        tls = {"serverKeyStoreBase64EnvironmentName": "SCHOLARCHAIN_SERVER_STORE_B64",
               "serverPasswordEnvironmentName": "SCHOLARCHAIN_SERVER_PASSWORD",
               "peerTrustStoreBase64EnvironmentName": "SCHOLARCHAIN_PEER_TRUST_B64",
               "peerTrustPasswordEnvironmentName": "SCHOLARCHAIN_PEER_PASSWORD"}
        config = {"scholarchain": {"production": {"credentialBindings": self.scope["roles"]["query"]["credentialBindings"],
                    "runtime": {"tls": tls, "rpcTargets": {"worker": "https://worker.scholarchain.internal:8080"},
                                "applicationSourceRevision": self.scope["applicationGitSha"],
                                "applicationArtifactSha256": self.scope["applicationArtifactSha256"],
                                "applicationCandidateContentSha256": self.scope["applicationSourceSha256"]}}}}
        container = {"name": "query", "image": "demo@" + self.scope["runtimeImageDigest"],
                     "environment": [{"name": "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON", "value": json.dumps(config)}],
                     "secrets": [{"name": name, "valueFrom": row["ecsValueFrom"]} for name, row in rows.items()]}
        operator_record = next(row for row in receipt["records"] if row.get("logicalCredentialId") == "private-operator")
        operator_env = [{"name": "SC_OPERATOR_TOKEN_ENV_NAME", "value": "SCHOLARCHAIN_METRICS_TOKEN"}]
        operator_secrets = [{"name": "SCHOLARCHAIN_METRICS_TOKEN", "valueFrom": operator_record["ecsValueFrom"]}]
        return {"planned_values": {"root_module": {"resources": [
            {"address": 'aws_ecs_service.service["query"]', "type": "aws_ecs_service", "values": {"desired_count": 1}},
            {"address": 'aws_ecs_task_definition.service["query"]', "type": "aws_ecs_task_definition", "values": {"container_definitions": json.dumps([container])}},
            {"address": "aws_ecs_task_definition.private_operator[0]", "type": "aws_ecs_task_definition",
             "values": {"container_definitions": json.dumps([{"name": "private-operator", "image": "operator@" + self.scope["privateOperatorImageDigest"],
                 "environment": operator_env, "secrets": operator_secrets}])}},
        ]}}}

    def test_plan_gate_accepts_exact_secret_versions_and_real_role_config_binding(self):
        receipt = self._verified_receipt()
        raw = sb.canonical_json(receipt)
        request, request_raw = self._private_operator_request(receipt)
        result = gate.validate_plan(self._positive_plan(receipt), self.scope, receipt, raw, sb.sha256_bytes(raw),
            private_operator_request=request, private_operator_request_bytes=request_raw,
            approved_private_operator_request_sha256=sb.sha256_bytes(request_raw))
        self.assertEqual(result["status"], "ACTIVATION_READY_FOR_HUMAN_PLAN_REVIEW")
        self.assertEqual(result["activeRoles"], ["query"])

    def test_plan_gate_rejects_unpinned_task_secret_and_private_operator_ca_gap(self):
        receipt = self._verified_receipt()
        raw = sb.canonical_json(receipt)
        plan = self._positive_plan(receipt)
        td = plan["planned_values"]["root_module"]["resources"][1]
        containers = json.loads(td["values"]["container_definitions"])
        containers[0]["secrets"][0]["valueFrom"] = self.bindings[0]["secretArn"]
        td["values"]["container_definitions"] = json.dumps(containers)
        request, request_raw = self._private_operator_request(receipt)
        with self.assertRaisesRegex(sb.GateError, "active_role_secret_version_selector_mismatch"):
            gate.validate_plan(plan, self.scope, receipt, raw, sb.sha256_bytes(raw),
                private_operator_request=request, private_operator_request_bytes=request_raw,
                approved_private_operator_request_sha256=sb.sha256_bytes(request_raw))

        plan = self._positive_plan(receipt)
        op_td = plan["planned_values"]["root_module"]["resources"][2]
        operator_containers = json.loads(op_td["values"]["container_definitions"])
        operator_containers[0]["image"] = "operator@sha256:" + "0" * 64
        op_td["values"]["container_definitions"] = json.dumps(operator_containers)
        with self.assertRaisesRegex(sb.GateError, "private_operator_image_digest_mismatch"):
            gate.validate_plan(plan, self.scope, receipt, raw, sb.sha256_bytes(raw))

    def test_metadata_module_is_default_off_and_contains_no_secret_version_resource(self):
        source = (ROOT.parent.parent / "infra" / "terraform" / "phase12-local-20261118" / "modules" / "secret-metadata" / "main.tf").read_text("utf-8")
        self.assertIn('default     = false', source)
        self.assertIn('resource "aws_secretsmanager_secret" "metadata"', source)
        self.assertIn('secret_arns_by_physical_id', source)
        self.assertNotIn('aws_secretsmanager_secret_version', source)
        self.assertIn('prevent_destroy = true', source)


if __name__ == "__main__":
    unittest.main()




