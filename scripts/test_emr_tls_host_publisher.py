import datetime as dt
import hashlib
import importlib.util
import io
import json
import os
import sys
from pathlib import Path
import tempfile
import unittest
import zipfile
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "emr_tls_host_publisher.py"
COMPANION = Path(__file__).resolve().parents[1] / "scripts" / "emr_tls_publication.py"
companion_spec = importlib.util.spec_from_file_location("tls_publication_candidate", COMPANION)
legacy = importlib.util.module_from_spec(companion_spec)
companion_spec.loader.exec_module(legacy)
spec = importlib.util.spec_from_file_location("tls_publisher_candidate", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

NOW = dt.datetime(2026, 11, 26, 18, 0, tzinfo=dt.timezone.utc)
HOST = {"platform": "Windows", "pythonImplementation": "cpython", "pythonVersion": "3.14.0",
        "boto3Version": "1.43.36", "botocoreVersion": "1.43.36", "awscrtVersion": "0.32.2"}


def mkzip():
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_STORED) as zf:
        zf.writestr("privateKey.pem", b"TEST-ONLY PLACEHOLDER; NOT A KEY")
        zf.writestr("certificateChain.pem", b"TEST-ONLY PLACEHOLDER; NOT A CERTIFICATE")
    return stream.getvalue()


def approval_record(request_raw, schema="scholarchain.emr-tls-coordinator-authorization.v1"):
    human = schema == "scholarchain.emr-tls-human-approval.v1"
    refkey = "humanApprovalReference" if human else "coordinatorAuthorizationReference"
    return mod.canonical_json({
        "schema": schema,
        "decision": "APPROVE_EXACT_REQUEST" if human else "COORDINATOR_AUTHORIZE_EXACT_REQUEST",
        "requestSha256": mod.sha256(request_raw),
        refkey: "synthetic-test-only-reference",
        "issuedAtUtc": NOW.isoformat().replace("+00:00", "Z"),
        "expiresAtUtc": (NOW + dt.timedelta(minutes=10)).isoformat().replace("+00:00", "Z"),
        "limits": {"maxAwsCalls": mod.MAX_AWS_CALLS, "maxBundleBytes": mod.MAX_BUNDLE_BYTES,
                   "maxTotalBodyBytes": mod.MAX_TOTAL_DATA_BYTES,
                   "maxDurationSeconds": mod.MAX_DURATION_SECONDS,
                   "maxDockerSeconds": mod.MAX_DOCKER_SECONDS, "retryAttempts": 1},
    })


class FakeSTS:
    def __init__(self, role="AccountFullAccessRole"):
        self.role = role
        self.calls = 0
    def get_caller_identity(self):
        self.calls += 1
        return {"Account": mod.ACCOUNT,
                "Arn": f"arn:aws:sts::{mod.ACCOUNT}:assumed-role/{self.role}/synthetic-session"}


class FakeS3:
    def __init__(self, bundle):
        self.bundle = bundle
        self.calls = []
        self.version = "synthetic-version-1"
    def get_bucket_versioning(self, **kw):
        self.calls.append(("versioning", kw)); return {"Status": "Enabled"}
    def put_object(self, **kw):
        self.calls.append(("put", {k:v for k,v in kw.items() if k != "Body"}))
        assert kw["Body"] == self.bundle
        return {"VersionId": self.version, "ServerSideEncryption": "aws:kms", "SSEKMSKeyId": mod.KMS_ARN}
    def get_object(self, **kw):
        self.calls.append(("get", kw))
        return {"VersionId": self.version, "ServerSideEncryption": "aws:kms", "SSEKMSKeyId": mod.KMS_ARN,
                "Body": io.BytesIO(self.bundle)}


class PublisherCandidateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.generator = self.root / "generator.py"; self.generator.write_text("# synthetic test input\n")
        self.child = self.root / "child.py"; self.child.write_text("# synthetic test input\n")
        self.request_path = self.root / "request.json"
        self.bundle = mkzip()
        self.request = self.make_request()
        self.raw = mod.canonical_json(self.request)
        self.request_path.write_bytes(self.raw)
    def tearDown(self): self.temp.cleanup()
    def make_request(self, **overrides):
        args = dict(credential_profile=mod.PUBLISHER_PROFILE,
                    publisher_role_arn=mod.EXISTING_PUBLISHER_ROLE_ARN,
                    infra_source_commit="a"*40, runtime_source_commit="b"*40,
                    runtime_image_digest="sha256:"+"c"*64,
                    receipt_output_path=str(self.root / "receipt.json"),
                    generator_source=self.generator, child_source=self.child,
                    now=NOW, request_id="d"*32)
        args.update(overrides)
        with mock.patch.object(mod, "host_runtime_identity", return_value=HOST):
            return mod.make_request(**args)
    def validate(self, raw=None):
        with mock.patch.object(mod, "host_runtime_identity", return_value=HOST):
            return mod.validate_request(raw or self.raw, request_path=self.request_path,
                                        generator_source=self.generator, child_source=self.child,
                                        host_source=SCRIPT, now=NOW)
    def test_request_binds_existing_profile_role_without_policy_claim(self):
        req = self.request
        self.assertEqual(req["schema"], "scholarchain.emr-tls-publication-request.v3")
        self.assertEqual(req["credentialSource"]["profileName"], "scholarchain-readiness")
        self.assertEqual(req["publisherRoleArn"], "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole")
        self.assertEqual(req["publisherPrincipalBinding"]["kind"], "existing-account-role")
        self.assertIn("no dedicated least-privilege attachment is claimed",
                      req["publisherPrincipalBinding"]["permissionScopeClaim"])
        self.assertNotIn("publisherRoleBinding", req)
        self.assertNotIn("policySourcePath", json.dumps(req))
        self.assertEqual(self.validate()["requestId"], "d"*32)
    def test_wrong_profile_role_or_binding_fails_closed(self):
        for changes in (
            {"credentialSource": {"kind":"boto3-explicit-windows-profile", "profileName":"default"}},
            {"publisherRoleArn":"arn:aws:iam::001531385091:role/OtherRole"},
            {"publisherRoleArn":"arn:aws:iam::001531385091:role/other/AccountFullAccessRole"},
            {"publisherPrincipalBinding": {"kind":"existing-account-role", "profileName":"other"}},
        ):
            req=dict(self.request); req.update(changes)
            with self.assertRaises(mod.GateError): self.validate(mod.canonical_json(req))
        with self.assertRaises(mod.GateError): self.make_request(credential_profile="default")
        with self.assertRaises(mod.GateError):
            self.make_request(publisher_role_arn="arn:aws:iam::001531385091:role/AccountFullAccessRole")
    def test_source_binding_mismatch_fails_before_execution(self):
        req=dict(self.request); req["sourceBindings"]=dict(req["sourceBindings"])
        req["sourceBindings"]["hostPublisherSha256"]="0"*64
        with self.assertRaises(mod.GateError): self.validate(mod.canonical_json(req))
    def test_human_and_coordinator_exact_authorizations_and_hash_expiry_limits(self):
        for schema in ("scholarchain.emr-tls-human-approval.v1", "scholarchain.emr-tls-coordinator-authorization.v1"):
            raw=approval_record(self.raw, schema)
            parsed, _=mod.validate_approval(self.raw, raw, mod.sha256(raw), now=NOW)
            self.assertIn(parsed["_validatedAuthorizationKind"],
                          ("HUMAN_EXACT_REQUEST_APPROVAL", "COORDINATOR_EXACT_REQUEST_AUTHORIZATION"))
        raw=approval_record(self.raw)
        with self.assertRaises(mod.GateError): mod.validate_approval(self.raw, raw, "0"*64, now=NOW)
        wrong=approval_record(b"different request")
        with self.assertRaises(mod.GateError): mod.validate_approval(self.raw, wrong, mod.sha256(wrong), now=NOW)
        obj=json.loads(raw); obj["limits"]["maxAwsCalls"]=6; bad=mod.canonical_json(obj)
        with self.assertRaises(mod.GateError): mod.validate_approval(self.raw, bad, mod.sha256(bad), now=NOW)
        obj=json.loads(raw); obj["expiresAtUtc"]=(NOW-dt.timedelta(seconds=1)).isoformat().replace("+00:00","Z"); bad=mod.canonical_json(obj)
        with self.assertRaises(mod.GateError): mod.validate_approval(self.raw, bad, mod.sha256(bad), now=NOW)
        obj=json.loads(raw); obj["extraEffect"]="delete"; bad=mod.canonical_json(obj)
        with self.assertRaises(mod.GateError): mod.validate_approval(self.raw, bad, mod.sha256(bad), now=NOW)
    def test_prepare_request_cli_is_local_metadata_only(self):
        output=self.root/"cli-request.json"
        with mock.patch.object(mod, "verify_local_image", side_effect=AssertionError("image access forbidden")), \
             mock.patch.object(mod, "generate_in_pinned_child", side_effect=AssertionError("generation forbidden")), \
             mock.patch.object(mod, "_make_aws_session", side_effect=AssertionError("SDK forbidden")):
            # Invoke main in-process with a synthetic CLI argument list.
            import sys
            argv=["publisher", "prepare-request", "--credential-profile",mod.PUBLISHER_PROFILE,
                  "--publisher-role-arn",mod.EXISTING_PUBLISHER_ROLE_ARN,
                  "--infra-source-commit","a"*40,"--runtime-source-commit","b"*40,
                  "--runtime-image-digest","sha256:"+"c"*64,"--generator-source",str(self.generator),
                  "--child-source",str(self.child),"--receipt-output-path",str(self.root/"r.json"),
                  "--request-output",str(output)]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(mod, "host_runtime_identity", return_value=HOST), \
                 mock.patch("builtins.print") as printed:
                self.assertEqual(mod.main(),0)
                status=json.loads(printed.call_args.args[0])
        self.assertEqual(status["status"],"REQUEST_PREPARED_ONLY")
        self.assertEqual(status["awsCalls"],0); self.assertFalse(status["keyGeneration"]); self.assertFalse(status["publication"])
        self.assertEqual(json.loads(output.read_bytes())["schema"],"scholarchain.emr-tls-publication-request.v3")
    def test_fake_bounded_publication_has_five_calls_and_exact_readbacks(self):
        # The production host child loads this source dynamically as its generator.
        self.generator.write_bytes(COMPANION.read_bytes())
        self.request=self.make_request(); self.raw=mod.canonical_json(self.request); self.request_path.write_bytes(self.raw)
        self.assertEqual(self.request["sourceBindings"]["generatorSourceSha256"],mod.sha256(COMPANION.read_bytes()))
        auth=approval_record(self.raw)
        sts=FakeSTS(); s3=FakeS3(self.bundle); writes=[]
        with mock.patch.object(mod, "host_runtime_identity", return_value=HOST), \
             mock.patch.object(mod, "verify_local_image") as image, \
             mock.patch.object(mod, "generate_in_pinned_child", return_value=(self.bundle,{"testOnly":True})) as generator, \
             mock.patch.dict(os.environ, {}, clear=True):
            out=mod.execute_approved_request(self.raw, auth, mod.sha256(auth), self.request_path,
                self.root/"authorization.json", self.generator, self.child,
                aws_session_factory=lambda profile:(self.assertEqual(profile,mod.PUBLISHER_PROFILE) or (sts,s3)),
                now_fn=lambda:NOW, monotonic_fn=lambda:0.0, receipt_writer=lambda p,v:writes.append(dict(v)))
        self.assertEqual(sts.calls,1); self.assertEqual(len(s3.calls),4)
        self.assertEqual(out["awsCallCount"],5)
        self.assertEqual(out["authorizationKind"],"COORDINATOR_EXACT_REQUEST_AUTHORIZATION")
        self.assertEqual(out["publicationStatus"],"COMPLETE_VERSION_AND_CURRENT_OBJECT_READBACK")
        self.assertEqual(out["versionId"],"synthetic-version-1")
        self.assertEqual(image.call_count,1); self.assertEqual(generator.call_count,1)
        self.assertEqual(writes[-1]["readbackStatus"],"PASS")
        self.assertNotIn("bundle",writes[-1]); self.assertNotIn("TEST-ONLY PLACEHOLDER",json.dumps(writes[-1]))
    def test_legacy_companion_publication_entrypoints_fail_before_generation_or_aws(self):
        with mock.patch.object(legacy,"generate_pem_zip",side_effect=AssertionError("generation forbidden")) as gen, \
             mock.patch.object(legacy,"aws_json",side_effect=AssertionError("AWS forbidden")) as aws, \
             mock.patch.object(legacy.subprocess,"run",side_effect=AssertionError("process launch forbidden")) as proc:
            with self.assertRaises(legacy.GateError):
                legacy.generate_and_publish("001531385091","us-east-2","scholarchain-course-artifacts-001531385091",
                    "synthetic-id","arn:aws:kms:us-east-2:001531385091:key/"+"1"*36,
                    "arn:aws:iam::001531385091:role/SyntheticRole",7,self.root/"legacy-receipt.json")
            with self.assertRaises(legacy.GateError): legacy.execute_publication({},self.root/"unused.zip",self.root/"unused.json")
            import sys
            argv=["emr_tls_publication.py","--generate-and-publish","--execute","--human-approved",
                  "--bucket","scholarchain-course-artifacts-001531385091","--account","001531385091",
                  "--kms-key-arn","arn:aws:kms:us-east-2:001531385091:key/"+"1"*36,
                  "--publisher-role-arn","arn:aws:iam::001531385091:role/SyntheticRole",
                  "--request-id","synthetic-request","--receipt-output",str(self.root/"legacy-cli-receipt.json")]
            with mock.patch.object(sys,"argv",argv), mock.patch("builtins.print") as printed:
                self.assertEqual(legacy.main(),2)
                self.assertIn("legacy companion cloud paths are disabled",printed.call_args.args[0])
            gen.assert_not_called(); aws.assert_not_called(); proc.assert_not_called()
    def test_all_legacy_cloud_flag_combinations_refuse_before_any_cloud_read(self):
        from itertools import combinations
        receipt=self.root/"synthetic-current-receipt.json"
        receipt.write_text(json.dumps({"schema":"scholarchain.emr-pem-publication-receipt.v1",
                                      "expectedBucketOwner":"001531385091",
                                      "publisherRoleArn":"arn:aws:iam::001531385091:role/SyntheticRole"}))
        flags=("--verify-current-receipt","--generate-and-publish","--execute","--human-approved")
        for n in range(1,len(flags)+1):
            for selected in combinations(flags,n):
                argv=["emr_tls_publication.py","--bucket","scholarchain-course-artifacts-001531385091",
                      "--account","001531385091","--kms-key-arn","arn:aws:kms:us-east-2:001531385091:key/"+"1"*36,
                      "--publisher-role-arn","arn:aws:iam::001531385091:role/SyntheticRole",
                      "--request-id","synthetic-request","--receipt-output",str(self.root/"unused.json")]
                for flag in selected:
                    argv.append(flag)
                    if flag=="--verify-current-receipt": argv.append(str(receipt))
                with self.subTest(flags=selected), mock.patch.object(sys,"argv",argv), \
                     mock.patch.object(legacy,"require_publisher_identity") as identity, \
                     mock.patch.object(legacy,"current_version_matches") as current, \
                     mock.patch.object(legacy,"aws_json",side_effect=AssertionError("AWS forbidden")) as aws, \
                     mock.patch.object(legacy,"generate_pem_zip",side_effect=AssertionError("generation forbidden")) as gen, \
                     mock.patch.object(legacy.subprocess,"run",side_effect=AssertionError("process launch forbidden")) as proc, \
                     mock.patch("builtins.print") as printed:
                    self.assertEqual(legacy.main(),2)
                    identity.assert_not_called(); current.assert_not_called(); aws.assert_not_called()
                    gen.assert_not_called(); proc.assert_not_called()
                    self.assertIn("legacy companion cloud paths are disabled",printed.call_args.args[0])
    def test_direct_legacy_cloud_helpers_refuse_before_subprocess(self):
        with mock.patch.object(legacy.subprocess,"run",side_effect=AssertionError("process launch forbidden")) as proc:
            with self.assertRaises(legacy.GateError): legacy.aws_json("s3api","list-buckets")
            with self.assertRaises(legacy.GateError): legacy.require_publisher_identity("001531385091","arn:aws:iam::001531385091:role/SyntheticRole")
            with self.assertRaises(legacy.GateError): legacy.current_version_matches({})
            proc.assert_not_called()
    def test_companion_offline_request_mode_remains_local(self):
        bundle_path=self.root/"synthetic-bundle.zip"; bundle_path.write_bytes(self.bundle)
        meta=legacy.inspect_bundle(bundle_path)
        key=f"artifacts/emr-tls/synthetic-request/{meta['bundleSha256']}.zip"
        output=self.root/"offline-request.json"
        import sys
        argv=["emr_tls_publication.py","--bundle",str(bundle_path),"--bucket","scholarchain-course-artifacts-001531385091",
              "--key",key,"--account","001531385091","--region","us-east-2",
              "--kms-key-arn","arn:aws:kms:us-east-2:001531385091:key/"+"1"*36,
              "--publisher-role-arn","arn:aws:iam::001531385091:role/SyntheticRole",
              "--certificate-metadata-sha256","e"*64,"--request-output",str(output)]
        with mock.patch.object(sys,"argv",argv), mock.patch.object(legacy,"aws_json",side_effect=AssertionError("AWS forbidden")), \
             mock.patch.object(legacy.subprocess,"run",side_effect=AssertionError("process launch forbidden")), \
             mock.patch.object(legacy,"generate_pem_zip",side_effect=AssertionError("generation forbidden")), \
             mock.patch("builtins.print") as printed:
            self.assertEqual(legacy.main(),0)
            status=json.loads(printed.call_args.args[0])
        self.assertEqual(status["status"],"PREPARED_ONLY")
        self.assertFalse(status["versionPinInEmrConfig"])
        self.assertTrue(output.is_file())
    def test_wrong_live_role_stops_before_generation_or_s3(self):
        auth=approval_record(self.raw); sts=FakeSTS("OtherRole"); s3=FakeS3(self.bundle)
        with mock.patch.object(mod, "host_runtime_identity", return_value=HOST), \
             mock.patch.object(mod, "verify_local_image"), \
             mock.patch.object(mod, "generate_in_pinned_child") as generator, \
             mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(mod.GateError):
                mod.execute_approved_request(self.raw,auth,mod.sha256(auth),self.request_path,
                    self.root/"authorization.json",self.generator,self.child,
                    aws_session_factory=lambda profile:(sts,s3),now_fn=lambda:NOW,monotonic_fn=lambda:0.0,
                    receipt_writer=lambda p,v:None)
        self.assertEqual(sts.calls,1); self.assertEqual(s3.calls,[]); generator.assert_not_called()

if __name__ == "__main__":
    unittest.main(verbosity=2)
