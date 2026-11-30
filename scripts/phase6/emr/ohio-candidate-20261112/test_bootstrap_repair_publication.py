#!/usr/bin/env python3
"""Feature tests for the offline and fail-closed bootstrap repair publisher."""
from __future__ import annotations

import json
import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import bootstrap_repair_publication as pub


ROOT = Path(__file__).resolve().parents[4]
GIT = Path(r"C:\Program Files\Git\cmd\git.exe")
ACCEPTED_BASE = Path(r"C:\Users\shaza\AppData\Local\Temp\s6-emr-repair-source-20261113")
HISTORICAL_BINDING = Path(r"C:\Users\shaza\AppData\Local\ScholarChainReviewer-Phase6-20261112\emr-repair-proposal-20261113\complete-commit-path-binding.json")


class BootstrapRepairPublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inputs = pub.load_static_inputs(ROOT)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.work = Path(self.tmp.name)
        self.base_pub = self.work / "publication.json"
        self.base_receipt = self.work / "receipt.json"
        self.base_ledger = self.work / "ledger.json"
        self.base_pub.write_text("{}", encoding="utf-8")
        self.base_receipt.write_text("{}", encoding="utf-8")
        self.base_ledger.write_text(json.dumps({"Versions": []}), encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def _args(self, workroot: Path) -> object:
        return type("Args", (), {"source_root": str(ROOT), "workroot": str(workroot)})()

    def _paths(self) -> dict[str, Path]:
        return {"tool_aws": self.work / "aws.exe", "basePublication": self.base_pub,
                "baseReceipt": self.base_receipt, "baseLedger": self.base_ledger}

    def _run_transaction(self, *, get_version: str = "version-1", get_bytes: bytes | None = None,
                         policy_readback: dict | None = None, workroot: Path | None = None):
        workroot = workroot or (self.work / "fresh-workroot")
        paths = self._paths()
        calls: list[tuple[str, ...]] = []
        def fake_call(exe, env, *argv, timeout=120, deadline=None):
            calls.append(tuple(argv))
            if argv[:2] == ("s3api", "put-object"):
                return subprocess.CompletedProcess([], 0, '{"VersionId":"version-1","ETag":"fixture-etag"}', "")
            if argv[:2] == ("s3api", "get-object"):
                Path(argv[-1]).write_bytes(get_bytes if get_bytes is not None else self.inputs["sourceBytes"])
                return subprocess.CompletedProcess([], 0, json.dumps({"VersionId": get_version}), "")
            if argv[:2] == ("s3api", "put-bucket-policy"):
                return subprocess.CompletedProcess([], 0, "{}", "")
            self.fail(f"unexpected AWS mutation/read call: {argv}")
        after = policy_readback if policy_readback is not None else self.inputs["afterPolicy"]
        def fake_json(exe, env, *argv, deadline=None):
            self.assertEqual(argv[:2], ("s3api", "get-bucket-policy"))
            return {"Policy": pub.canonical_policy(after).decode()}
        def fake_prechecks(inputs, paths, env, policy_path, ledger):
            policy_path.write_bytes(inputs["afterPolicyBytes"])
            return {"fixture": True}
        source = {"sourceCommit": "a" * 40, "sourceTree": "b" * 40,
                  "commitManifestSha256": "c" * 64, "completeSourceBindingSha256": "d" * 64}
        with patch.object(pub, "prechecks", side_effect=fake_prechecks), \
             patch.object(pub, "aws_call", side_effect=fake_call), \
             patch.object(pub, "aws_json", side_effect=fake_json):
            result = pub.execute_transaction(self._args(workroot), self.inputs, {}, paths, source)
        return result, calls, workroot

    def test_offline_plan_pins_one_content_addressed_put_and_one_freeze_append(self):
        plan = pub.offline_plan(self.inputs)
        self.assertEqual(plan["status"], "PREPARED_NOT_EXECUTED")
        self.assertEqual([x["count"] for x in plan["plannedMutations"]], [1, 1])
        self.assertEqual(plan["object"]["key"], f"runs/{pub.RUN_ID}/repairs/bootstrap-{pub.OBJECT_SHA256}.sh")
        self.assertFalse(plan["limits"]["deleteOrCleanup"])

    def test_actual_entrypoint_accepts_exact_historical_and_synthetic_successor_git_proofs(self):
        """Exercise real pinned publisher and Git gates on a disposable synthetic child commit."""
        short_temp = Path(r"C:\SCtmp")
        short_temp.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="SC_", dir=short_temp) as temp:
            work = Path(temp)
            clone = work / "source"
            subprocess.run([str(GIT), "-c", "core.longpaths=true", "clone", "--quiet", "--no-hardlinks", str(ACCEPTED_BASE), str(clone)],
                           check=True, capture_output=True, text=True)
            (work / "hooks").mkdir()
            git_config = [str(GIT), "-c", "user.name=SYNTHETIC_TEST_ONLY", "-c",
                          "user.email=SYNTHETIC_TEST_ONLY@example.invalid", "-c",
                          "commit.gpgSign=false", "-c", "core.autocrlf=false", "-c",
                          "core.hooksPath=" + str(work / "hooks"), "-C", str(clone)]
            runenv = dict(os.environ)
            runenv.update({"GIT_OPTIONAL_LOCKS": "0", "PYTHONDONTWRITEBYTECODE": "1"})
            branch = "codex/phase6-publisher-provenance-prep"
            subprocess.run([*git_config, "switch", "--quiet", "-c", branch], check=True, env=runenv,
                           capture_output=True, text=True)
            payload_paths = sorted(pub.SUCCESSOR_PAYLOAD_PATHS)
            payload_rows = []
            for rel in payload_paths:
                target = clone / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                source_file = ROOT / rel
                if source_file.is_file():
                    raw = source_file.read_bytes()
                else:
                    raw = ("SYNTHETIC_TEST_ONLY placeholder for " + rel + "\n").encode("utf-8")
                target.write_bytes(raw)
                exists_at_base = subprocess.run([str(GIT), "-C", str(clone), "cat-file", "-e", f"{pub.BASE_COMMIT}:{rel}"],
                                                capture_output=True).returncode == 0
                base = subprocess.run([str(GIT), "-C", str(clone), "show", f"{pub.BASE_COMMIT}:{rel}"],
                                      check=True, capture_output=True).stdout if exists_at_base else None
                oid = hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
                payload_rows.append({"path": rel, "change": "modify" if exists_at_base else "add",
                                     "baseSha256": hashlib.sha256(base).hexdigest() if base is not None else None,
                                     "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                                     "gitObjectId": oid, "mode": "100644", "owner": pub.SUCCESSOR_FILE_OWNERS[rel]})
            manifest_obj = {"schemaVersion": 1, "baseCommit": pub.BASE_COMMIT, "branch": branch,
                            "commitMessage": pub.SUCCESSOR_MESSAGE, "changedPathCountIncludingManifest": len(payload_rows) + 1,
                            "files": payload_rows, "exclusions": ["disposable synthetic fixture metadata"]}
            manifest_path = clone / pub.SUCCESSOR_MANIFEST_REL
            manifest_path.parent.mkdir(parents=True, exist_ok=True)
            manifest_raw = (json.dumps(manifest_obj, sort_keys=True, indent=2) + "\n").encode("utf-8")
            manifest_path.write_bytes(manifest_raw)
            manifest_row = {"path": pub.SUCCESSOR_MANIFEST_REL, "change": "add", "baseSha256": None,
                            "bytes": len(manifest_raw), "sha256": hashlib.sha256(manifest_raw).hexdigest(),
                            "gitObjectId": hashlib.sha1(b"blob " + str(len(manifest_raw)).encode() + b"\0" + manifest_raw).hexdigest(),
                            "mode": "100644", "owner": "orchestrator"}
            binding = {"baseCommit": pub.BASE_COMMIT, "changedPathCount": len(payload_rows) + 1,
                       "files": payload_rows + [manifest_row]}
            binding_path = work / "SYNTHETIC_COMPLETE_BINDING.json"
            binding_path.write_text(json.dumps(binding, sort_keys=True, indent=2) + "\n", encoding="utf-8")
            subprocess.run([*git_config, "add", "--", *payload_paths, pub.SUCCESSOR_MANIFEST_REL], check=True,
                           env=runenv, capture_output=True, text=True)
            subprocess.run([*git_config, "commit", "--quiet", "-m", pub.SUCCESSOR_MESSAGE], check=True,
                           env=runenv, capture_output=True, text=True)
            head = subprocess.run([str(GIT), "-C", str(clone), "rev-parse", "HEAD"], check=True,
                                  capture_output=True, text=True).stdout.strip()
            tree = subprocess.run([str(GIT), "-C", str(clone), "rev-parse", "HEAD^{tree}"], check=True,
                                  capture_output=True, text=True).stdout.strip()
            command = [str(Path(pub.TOOL_PINS["python"][0])), "-B", str(clone / pub.PUBLISHER_REL),
                       "--source-root", str(clone), "--validate-source-only", "--source-commit", head,
                       "--source-tree", tree, "--commit-manifest", str(manifest_path),
                       "--commit-manifest-sha256", hashlib.sha256(manifest_raw).hexdigest(),
                       "--source-binding", str(binding_path), "--source-binding-sha256",
                       hashlib.sha256(binding_path.read_bytes()).hexdigest(), "--historical-binding", str(HISTORICAL_BINDING),
                       "--historical-binding-sha256", pub.HISTORICAL_BINDING_SHA256]
            proc = subprocess.run(command, capture_output=True, text=True, env=runenv)
            self.assertEqual(proc.returncode, 0, msg=proc.stderr + "\n" + proc.stdout)
            report = json.loads(proc.stdout)
            self.assertEqual(report["status"], "OFFLINE_SOURCE_VALIDATED_NOT_EXECUTION_APPROVAL")
            self.assertEqual(report["sourceCommit"], head)
            self.assertEqual(report["sourceTree"], tree)
            self.assertEqual(report["awsCalls"], 0)
            publisher_file = clone / pub.PUBLISHER_REL
            publisher_raw = publisher_file.read_bytes()
            for flag, clear_flag in (("--assume-unchanged", "--no-assume-unchanged"),
                                     ("--skip-worktree", "--no-skip-worktree")):
                with self.subTest(index_flag=flag):
                    subprocess.run([str(GIT), "-C", str(clone), "update-index", flag, "--", pub.PUBLISHER_REL],
                                   check=True, capture_output=True, text=True)
                    publisher_file.write_bytes(publisher_raw + b"\n")
                    dirty = subprocess.run([str(GIT), "-C", str(clone), "status", "--porcelain=v1", "--untracked-files=all"],
                                           check=True, capture_output=True, text=True).stdout
                    self.assertFalse(dirty, f"fixture did not hide dirt under {flag}: {dirty!r}")
                    hidden = subprocess.run(command, capture_output=True, text=True, env=runenv)
                    self.assertEqual(hidden.returncode, 2, hidden.stdout + hidden.stderr)
                    self.assertRegex(hidden.stderr, "assume-unchanged or skip-worktree")
                    publisher_file.write_bytes(publisher_raw)
                    subprocess.run([str(GIT), "-C", str(clone), "update-index", clear_flag, "--", pub.PUBLISHER_REL],
                                   check=True, capture_output=True, text=True)
            self.assertFalse(subprocess.run([str(GIT), "-C", str(clone), "status", "--porcelain=v1", "--untracked-files=all"],
                                            check=True, capture_output=True, text=True).stdout)

    def test_rejects_crlf_bytes_even_when_test_hash_matches_them(self):
        source = self.inputs["sourceBytes"]
        crlf = source.replace(b"\n", b"\r\n")
        with self.assertRaisesRegex(pub.GateError, "LF-only"):
            pub.validate_bootstrap_bytes(crlf, pub.sha256_bytes(crlf), len(crlf))

    def test_rejects_noncanonical_policy_source_bytes(self):
        for index, replacement in enumerate((b"\r\n", b"\n ")):
            with self.subTest(replacement=replacement):
                root = self.work / ("copy-" + str(index))
                proposal_dir = root / "docs/agent-runs/phase-06/emr-repair-20261113"
                source_dir = root / "scripts/phase6/emr/ohio-candidate-20261112"
                proposal_dir.mkdir(parents=True)
                source_dir.mkdir(parents=True)
                shutil.copyfile(ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json", proposal_dir / "bootstrap-publication-proposal.json")
                shutil.copyfile(ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/encryption-recipe.json", proposal_dir / "encryption-recipe.json")
                shutil.copyfile(ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/freeze-policy-after.json", proposal_dir / "freeze-policy-after.json")
                shutil.copyfile(ROOT / "scripts/phase6/emr/ohio-candidate-20261112/bootstrap_publication_complete.sh", source_dir / "bootstrap_publication_complete.sh")
                original = (ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/freeze-policy-before.json").read_bytes()
                changed = original.replace(b"\n", replacement, 1)
                (proposal_dir / "freeze-policy-before.json").write_bytes(changed)
                with self.assertRaisesRegex(pub.GateError, "canonical LF JSON"):
                    pub.load_static_inputs(root)

    def test_rejects_existing_workroot_without_overwriting_it(self):
        existing = self.work / "already-used"
        existing.mkdir()
        marker = existing / "receipt.json"
        marker.write_text("keep", encoding="utf-8")
        with self.assertRaisesRegex(pub.GateError, "fresh and absent"):
            pub.reserve_workroot(existing, ROOT)
        self.assertEqual(marker.read_text(encoding="utf-8"), "keep")

    def test_rejects_any_live_ledger_tuple_drift_or_delete_marker(self):
        rows = [{"Key": f"key-{i if i < 48 else i - 48}", "VersionId": f"v-{i}", "Size": i + 1,
                 "IsLatest": (i >= 48 or i >= 3)} for i in range(51)]
        ledger = {"Versions": [dict(row) for row in rows]}
        pub.assert_live_ledger(rows, [], ledger)
        changed = [dict(row) for row in rows]
        changed[-1]["VersionId"] = "wrong"
        with self.assertRaisesRegex(pub.GateError, "tuples differ"):
            pub.assert_live_ledger(changed, [], ledger)
        with self.assertRaisesRegex(pub.GateError, "no markers"):
            pub.assert_live_ledger(rows, [{"Key": "x"}], ledger)

    def test_single_put_exact_version_readback_and_policy_append_succeed(self):
        result, calls, workroot = self._run_transaction()
        self.assertEqual(result["object"]["versionId"], "version-1")
        self.assertEqual(result["readback"]["status"], "PASS")
        puts = [call for call in calls if call[:2] == ("s3api", "put-object")]
        policy_puts = [call for call in calls if call[:2] == ("s3api", "put-bucket-policy")]
        self.assertEqual(len(puts), 1)
        self.assertEqual(puts[0][puts[0].index("--if-none-match") + 1], "*")
        self.assertEqual(len(policy_puts), 1)
        get = next(call for call in calls if call[:2] == ("s3api", "get-object"))
        self.assertEqual(get[get.index("--version-id") + 1], "version-1")
        journal = json.loads((workroot / "receipt.json").read_text(encoding="utf-8"))
        self.assertEqual(journal["status"], "COMPLETE")
        self.assertTrue((workroot / "final-binding.json").is_file())

    def test_mismatched_readback_stops_before_freeze_without_retry(self):
        for version, data in (("wrong-version", None), ("version-1", b"present but wrong bytes")):
            with self.subTest(version=version, data=data is not None):
                workroot = self.work / f"bad-{version}-{data is not None}"
                paths = self._paths()
                calls: list[tuple[str, ...]] = []
                def fake_call(exe, env, *argv, timeout=120, deadline=None):
                    calls.append(tuple(argv))
                    if argv[:2] == ("s3api", "put-object"):
                        return subprocess.CompletedProcess([], 0, '{"VersionId":"version-1","ETag":"fixture-etag"}', "")
                    if argv[:2] == ("s3api", "get-object"):
                        Path(argv[-1]).write_bytes(data if data is not None else self.inputs["sourceBytes"])
                        return subprocess.CompletedProcess([], 0, json.dumps({"VersionId": version}), "")
                    self.fail(f"policy must not be installed after readback mismatch: {argv}")
                with patch.object(pub, "prechecks", side_effect=lambda inputs, paths, env, policy_path, ledger: policy_path.write_bytes(inputs["afterPolicyBytes"])), \
                     patch.object(pub, "aws_call", side_effect=fake_call):
                    with self.assertRaisesRegex(pub.GateError, "readback mismatch"):
                        pub.execute_transaction(self._args(workroot), self.inputs, {}, paths,
                            {"sourceCommit": "a"*40, "sourceTree": "b"*40, "commitManifestSha256": "c"*64, "completeSourceBindingSha256": "d"*64})
                self.assertEqual(len(calls), 2)
                receipt = json.loads((workroot / "receipt.json").read_text(encoding="utf-8"))
                self.assertEqual(receipt["status"], "READBACK_MISMATCH")

    def test_policy_readback_mismatch_does_not_retry_policy_put(self):
        bad = json.loads(json.dumps(self.inputs["beforePolicy"]))
        calls: list[tuple[str, ...]] = []
        def fake_call(exe, env, *argv, timeout=120, deadline=None):
            calls.append(tuple(argv))
            if argv[:2] == ("s3api", "put-object"):
                return subprocess.CompletedProcess([], 0, '{"VersionId":"version-1","ETag":"fixture-etag"}', "")
            if argv[:2] == ("s3api", "get-object"):
                Path(argv[-1]).write_bytes(self.inputs["sourceBytes"])
                return subprocess.CompletedProcess([], 0, '{"VersionId":"version-1","ETag":"fixture-etag"}', "")
            if argv[:2] == ("s3api", "put-bucket-policy"):
                return subprocess.CompletedProcess([], 0, "{}", "")
            self.fail(f"unexpected AWS call: {argv}")
        with patch.object(pub, "prechecks", side_effect=lambda inputs, paths, env, policy_path, ledger: policy_path.write_bytes(inputs["afterPolicyBytes"])), \
             patch.object(pub, "aws_call", side_effect=fake_call), \
             patch.object(pub, "aws_json", return_value={"Policy": pub.canonical_policy(bad).decode()}):
            with self.assertRaisesRegex(pub.GateError, "policy readback differs"):
                pub.execute_transaction(self._args(self.work / "policy-mismatch"), self.inputs, {}, self._paths(),
                    {"sourceCommit": "a"*40, "sourceTree": "b"*40, "commitManifestSha256": "c"*64, "completeSourceBindingSha256": "d"*64})
        self.assertEqual(len([x for x in calls if x[:2] == ("s3api", "put-bucket-policy")]), 1)

    def test_create_only_precondition_failure_stops_after_one_put(self):
        calls: list[tuple[str, ...]] = []
        def fake_call(exe, env, *argv, timeout=120, deadline=None):
            calls.append(tuple(argv))
            return subprocess.CompletedProcess([], 1, "", "An error occurred (PreconditionFailed) HTTP 412")
        def fake_prechecks(inputs, paths, env, policy_path, ledger):
            policy_path.write_bytes(inputs["afterPolicyBytes"])
            return {"fixture": True}
        with patch.object(pub, "prechecks", side_effect=fake_prechecks), patch.object(pub, "aws_call", side_effect=fake_call):
            with self.assertRaisesRegex(pub.GateError, "one conditional PUT failed/ambiguous"):
                pub.execute_transaction(self._args(self.work / "put-412"), self.inputs, {}, self._paths(),
                    {"sourceCommit": "a"*40, "sourceTree": "b"*40, "commitManifestSha256": "c"*64, "completeSourceBindingSha256": "d"*64})
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][:2], ("s3api", "put-object"))
        self.assertEqual(calls[0][calls[0].index("--if-none-match") + 1], "*")
        receipt = json.loads((self.work / "put-412/receipt.json").read_text(encoding="utf-8"))
        self.assertEqual(receipt["status"], "PUT_FAILED_OR_AMBIGUOUS")

    def test_expired_post_put_deadline_prevents_another_aws_process(self):
        with patch.object(pub.subprocess, "run") as run:
            with self.assertRaisesRegex(pub.GateError, "deadline expired"):
                pub.aws_call(Path("aws"), {}, "s3api", "get-object", deadline=0)
        run.assert_not_called()

    def test_aws_timeout_is_reported_as_ambiguous_without_retry(self):
        with patch.object(pub.subprocess, "run", side_effect=subprocess.TimeoutExpired(["aws"], 0.1, output=b"partial", stderr=b"timeout")) as run:
            response = pub.aws_call(Path("aws"), {}, "s3api", "put-object", timeout=0.1)
        self.assertEqual(response.returncode, 124)
        self.assertIn("partial", response.stdout)
        self.assertIn("ambiguous", response.stderr)
        run.assert_called_once()

    def test_prechecks_accept_only_exact_identity_bucket_settings_policy_and_ledger(self):
        versions = []
        for i in range(25):
            versions.append({"Key": f"runs/{pub.RUN_ID}/runtime/k{i}", "VersionId": f"v-r{i}", "Size": i + 1, "IsLatest": i >= 3})
        for i in range(23):
            versions.append({"Key": f"runs/{pub.RUN_ID}/input/k{i}", "VersionId": f"v-i{i}", "Size": i + 101, "IsLatest": True})
        for i in range(3):
            versions.append({"Key": f"runs/{pub.RUN_ID}/runtime/k{i}", "VersionId": f"v-r{i}-old", "Size": i + 201, "IsLatest": False})
            versions[i]["IsLatest"] = True
        ledger = {"Versions": [dict(row) for row in versions]}
        calls: list[tuple[str, ...]] = []
        role_id = "AROATEST"
        def fake_call(exe, env, *argv, timeout=120, deadline=None):
            calls.append(tuple(argv))
            service, operation = argv[:2]
            if (service, operation) == ("s3api", "get-bucket-lifecycle-configuration"):
                return subprocess.CompletedProcess([], 1, "", "An error occurred (NoSuchLifecycleConfiguration)")
            if (service, operation) == ("sts", "get-caller-identity"):
                value = {"Account": pub.ACCOUNT, "Arn": "arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/session", "UserId": role_id + ":session"}
            elif (service, operation) == ("iam", "get-role"):
                value = {"Role": {"Arn": pub.ROLE_ARN, "RoleId": role_id}}
            elif operation == "get-bucket-location": value = {"LocationConstraint": pub.REGION}
            elif operation == "get-bucket-versioning": value = {"Status": "Enabled"}
            elif operation == "get-bucket-encryption": value = {"ServerSideEncryptionConfiguration": {"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]}}
            elif operation == "get-public-access-block": value = {"PublicAccessBlockConfiguration": {"BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True}}
            elif operation == "get-bucket-policy": value = {"Policy": pub.canonical_policy(self.inputs["beforePolicy"]).decode()}
            elif operation == "list-object-versions":
                prefix = argv[argv.index("--prefix") + 1]
                selected = [row for row in versions if row["Key"].startswith(prefix)]
                value = {"IsTruncated": False, "Versions": selected, "DeleteMarkers": []}
            else: self.fail(f"unexpected precheck command {argv}")
            return subprocess.CompletedProcess([], 0, json.dumps(value), "")
        reserved_policy = self.work / "policy.json"
        reserved_policy.write_bytes(b"")
        with patch.object(pub, "aws_call", side_effect=fake_call):
            summary = pub.prechecks(self.inputs, {"tool_aws": self.work / "aws"}, {}, reserved_policy, ledger)
        self.assertTrue(summary["repairPrefixEmpty"])
        self.assertEqual(summary["baselineLedgerVersions"], 51)
        self.assertEqual(reserved_policy.read_bytes(), self.inputs["afterPolicyBytes"])
        self.assertEqual(sum(call[:2] == ("s3api", "list-object-versions") for call in calls), 3)
        self.assertFalse(any(call[:2] in (("s3api", "put-object"), ("s3api", "put-bucket-policy")) for call in calls))

    def test_prechecks_reject_nonempty_repair_prefix_before_upload(self):
        calls: list[tuple[str, ...]] = []
        def fake_call(exe, env, *argv, timeout=120, deadline=None):
            calls.append(tuple(argv))
            if argv[:2] == ("s3api", "get-bucket-lifecycle-configuration"):
                return subprocess.CompletedProcess([], 1, "", "NoSuchLifecycleConfiguration")
            return self.fail(f"unexpected direct AWS call after nonempty repair prefix: {argv}")
        def fake_json(exe, env, *argv):
            calls.append(tuple(argv))
            if argv[:2] == ("sts", "get-caller-identity"):
                return {"Account": pub.ACCOUNT, "Arn": "arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/session", "UserId": "AROATEST:session"}
            if argv[:2] == ("iam", "get-role"): return {"Role": {"Arn": pub.ROLE_ARN, "RoleId": "AROATEST"}}
            if argv[:2] == ("s3api", "get-bucket-location"): return {"LocationConstraint": pub.REGION}
            if argv[:2] == ("s3api", "get-bucket-versioning"): return {"Status": "Enabled"}
            if argv[:2] == ("s3api", "get-bucket-encryption"): return {"ServerSideEncryptionConfiguration": {"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]}}
            if argv[:2] == ("s3api", "get-public-access-block"): return {"PublicAccessBlockConfiguration": {"BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True}}
            if argv[:2] == ("s3api", "get-bucket-policy"): return {"Policy": pub.canonical_policy(self.inputs["beforePolicy"]).decode()}
            if argv[:2] == ("s3api", "list-object-versions"): return {"Versions": [{"Key": "unexpected"}], "DeleteMarkers": []}
            return self.fail(f"unexpected precheck command: {argv}")
        with patch.object(pub, "aws_call", side_effect=fake_call), patch.object(pub, "aws_json", side_effect=fake_json):
            with self.assertRaisesRegex(pub.GateError, "repair prefix is not provably empty"):
                pub.prechecks(self.inputs, {"tool_aws": self.work / "aws"}, {}, self.work / "policy", {"Versions": []})
        self.assertFalse(any(call[:2] == ("s3api", "put-object") for call in calls))


if __name__ == "__main__":
    unittest.main()
