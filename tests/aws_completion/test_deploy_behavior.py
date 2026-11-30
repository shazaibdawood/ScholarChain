"""Local behavioral probes for the guarded Phase 12 deploy candidate."""
import os
import shutil
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEPLOY = ROOT / "scripts/phase12/deploy.sh"
BOUNDED = ROOT / "scripts/phase12/bounded-command.py"


@unittest.skipUnless(os.name == "posix", "isolated Bash harness requires POSIX")
class DeployBehavior(unittest.TestCase):
    def setUp(self):
        if not shutil.which("bash"):
            self.skipTest("bash unavailable")

    def harness(self, mode="complete", overrides=""):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        (root / "bin").mkdir()
        (root / "out").mkdir()
        # Harmless executable stand-ins. The fake AWS CLI emits valid-shaped responses.
        aws = root / "bin/aws"
        aws.write_text("#!/bin/sh\ncase \"$2\" in\n describe-services) printf '%s\\n' '{}';;\n"
                       " list-tasks) printf '%s\\n' '{\"taskArns\":[\"arn:local:test\"]}';;\n"
                       " describe-tasks) printf '%s\\n' '{}';;\n"
                       " describe-task-definition) printf '%s\\n' '{}';;\nesac\n", encoding="utf-8")
        aws.chmod(0o755)
        git = root / "bin/git"
        git.write_text("#!/bin/sh\ncase \"$*\" in *status*) exit 0;; *rev-parse*) printf '%s\\n' '0123456789abcdef0123456789abcdef01234567';; *) exit 99;; esac\n", encoding="utf-8")
        git.chmod(0o755)
        tf = root / "bin/terraform"
        tf.write_text("#!/bin/sh\necho apply >>\"$CALLS\"\nexit \"${TF_EXIT:-0}\"\n", encoding="utf-8")
        tf.chmod(0o755)
        helper = root / "receipts.py"
        helper.write_text("""#!/usr/bin/env python3
import json,sys
cmd=sys.argv[1]
role=sys.argv[sys.argv.index('--role')+1] if '--role' in sys.argv else ''
if cmd in ('verify-plan','verify-manifest'): print('local')
elif cmd == 'role-fields':
 if __import__('os').environ.get('MODE') == 'malformed' and role == 'graph': print('\\t'.join(['']*6))
 else: print('arn:aws:ecs:us-east-1:123456789012:cluster/local\\t'+role+'\\tarn:aws:ecs:us-east-1:123456789012:task-definition/local-'+role+':1\\t123456789012.dkr.ecr.us-east-1.amazonaws.com/local/'+role+'\\tsha256:'+'a'*64+'\\t1')
elif cmd == 'verify-role':
 if __import__('os').environ.get('MODE') == 'pending' and role == 'query' and not __import__('os').path.exists(__import__('os').environ['PENDING_MARKER']):
  open(__import__('os').environ['PENDING_MARKER'],'w').close(); print('pending',file=sys.stderr); raise SystemExit(3)
 print('{}')
 raise SystemExit(0 if __import__('os').environ.get('MODE') in ('complete','pending','malformed') else 1)
""", encoding="utf-8")
        helper.chmod(0o755)
        for name in ("plan", "receipt", "signoff", "tfvars", "backend", "manifest", "lock"):
            (root / name).write_text("fixture", encoding="utf-8")
        calls = root / "calls"
        env = dict(os.environ, PATH=str(root / "bin") + os.pathsep + os.environ["PATH"],
                   MODE=mode, CALLS=str(calls), PHASE12_PLAN_FILE=str(root / "plan"),
                   PHASE12_PLAN_RECEIPT=str(root / "receipt"), PHASE12_DEPLOY_SIGNOFF=str(root / "signoff"),
                   PHASE12_TFVARS_FILE=str(root / "tfvars"), PHASE12_BACKEND_RECEIPT=str(root / "backend"),
                   PHASE12_DEPLOYMENT_MANIFEST=str(root / "manifest"), PHASE12_DEPLOY_EVIDENCE_DIR=str(root / "out/evidence"),
                   PHASE12_APPLY_TIMEOUT_SECONDS="5", PHASE12_STABILIZATION_TIMEOUT_SECONDS="30",
                   TF_ROOT=str(root), **{"TF_EXIT": "0", "PENDING_MARKER": str(root / "pending")})
        if overrides:
            env.update(dict(item.split("=", 1) for item in overrides.split()))
        # Extract only the candidate function. The real entrypoint and its unconditional guard
        # remain byte-for-byte untouched and are checked independently below.
        source = DEPLOY.read_text(encoding="utf-8")
        start = source.index("deploy_candidate() {")
        end = source.index("\n}\n\nrequire_cloud_authorization", start) + 2
        fn = source[start:end]
        script = f'''set -Eeuo pipefail
ROOT={str(ROOT)!r}; TF_ROOT={str(root)!r}
sha=0123456789abcdef0123456789abcdef01234567
step() {{ :; }}
die() {{ echo "$*" >&2; exit 2; }}
safe_file() {{ [[ -f "$1" && ! -L "$1" ]]; }}
{fn}
deploy_candidate
'''
        # Override repository-local paths after extraction to harmless fixtures.
        script = script.replace('"$ROOT/scripts/phase12/receipts.py"', f'"{helper}"')
        script = script.replace('"$ROOT/scripts/phase12/bounded-command.py"', f'"{BOUNDED}"')
        script = script.replace('"$TF_ROOT/.terraform.lock.hcl"', f'"{root / "lock"}"')
        # All seven roles run to completion using this local fixture manifest; no network exists.
        result = subprocess.run(["bash", "-c", script], env=env, text=True, capture_output=True, timeout=105 if mode == "pending" else 40)
        return result, root, calls

    def test_seven_role_complete_shape_passes_and_attempt_paths_are_unique(self):
        result, root, _ = self.harness()
        self.assertEqual(result.returncode, 0, result.stderr)
        evidence = root / "out/evidence"
        fields = (evidence / "local-role-query.stdout").read_text(encoding="utf-8").strip().split("\t")
        self.assertEqual(len(fields), 6)
        self.assertTrue(all(fields))
        self.assertEqual(len(list(evidence.glob("observations-*-attempt-1"))), 7)
        self.assertTrue(all((p / "verification.json").is_file() for p in evidence.glob("observations-*-attempt-1")))

    def test_bad_limits_refuse_before_fake_apply(self):
        for settings in ("PHASE12_APPLY_TIMEOUT_SECONDS=", "PHASE12_APPLY_TIMEOUT_SECONDS=1.5",
                         "PHASE12_STABILIZATION_TIMEOUT_SECONDS=0"):
            with self.subTest(settings=settings):
                result, root, calls = self.harness(overrides=settings)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(calls.exists())
                self.assertFalse((root / "out/evidence").exists())

    def test_failed_apply_is_not_retried_and_remains_uncertain(self):
        result, root, calls = self.harness(overrides="TF_EXIT=17")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls.read_text(encoding="utf-8").splitlines(), ["apply"])
        evidence = root / "out/evidence"
        self.assertIn("FAILED_OR_UNCERTAIN", (evidence / "apply-status-01-result.txt").read_text())

    def test_real_entrypoint_keeps_unconditional_guard_before_cloud_effects(self):
        source = DEPLOY.read_text(encoding="utf-8")
        self.assertIn("require_cloud_authorization\ndeploy_candidate", source)
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            fakebin = root / "bin"
            fakebin.mkdir()
            log = root / "effects"
            for name in ("aws", "terraform", "git"):
                exe = fakebin / name
                body = ("#!/bin/sh\ncase \"$*\" in *status*) exit 0;; *rev-parse*) printf '%s\\n' '0123456789abcdef0123456789abcdef01234567';; *) echo invoked >>\"$EFFECT_LOG\"; exit 99;; esac\n" if name == "git" else "#!/bin/sh\necho invoked >>\"$EFFECT_LOG\"\nexit 99\n")
                exe.write_text(body, encoding="utf-8")
                exe.chmod(0o755)
            env = dict(os.environ, PATH=str(fakebin) + os.pathsep + os.environ["PATH"], EFFECT_LOG=str(log), PHASE12_APPLY_TIMEOUT_SECONDS="5", PHASE12_STABILIZATION_TIMEOUT_SECONDS="5")
            result = subprocess.run(["bash", str(DEPLOY)], env=env, text=True, capture_output=True, timeout=5)
            self.assertFalse(log.exists(), "guard allowed an AWS/Terraform effect before temporary fixture cleanup")
        self.assertEqual(result.returncode, 2)
        self.assertIn("LOCAL_ONLY hard guard", result.stderr)

    def test_late_malformed_role_binding_fails_after_single_apply_without_more_role_mutation(self):
        result, root, calls = self.harness(mode="malformed")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls.read_text(encoding="utf-8").splitlines(), ["apply"])
        evidence = root / "out/evidence"
        self.assertTrue((evidence / "local-role-query.stdout").is_file())
        self.assertTrue((evidence / "observations-query-attempt-1" / "verification.json").is_file())
        self.assertTrue((evidence / "local-role-graph.stdout").is_file())
        self.assertEqual((evidence / "local-role-graph.stdout").read_text(encoding="utf-8").strip(), "")
        self.assertFalse((evidence / "observations-graph-attempt-1").exists())
        self.assertFalse((evidence / "local-role-vector.stdout").exists())

    def test_pending_role_is_retried_within_bound(self):
        started = time.monotonic()
        result, root, _ = self.harness(mode="pending", overrides="PHASE12_STABILIZATION_TIMEOUT_SECONDS=90")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertLess(time.monotonic() - started, 105)
        evidence = root / "out/evidence"
        self.assertTrue((evidence / "apply-status-01-result.txt").is_file())
        self.assertTrue((evidence / "observations-query-attempt-1").is_dir())
        self.assertTrue((evidence / "observations-query-attempt-2").is_dir())
        self.assertTrue((evidence / "local-role-query.stdout").is_file())
        self.assertEqual(len(list(evidence.glob("observations-*-attempt-1"))), 7)

    def test_slow_final_verifier_cannot_report_success_after_global_deadline(self):
        # Exercise the actual bounded-command contract used for final verification.
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            deadline = str(__import__("time").monotonic() + 0.15)
            result = subprocess.run(["python3", str(BOUNDED), "--timeout", "1", "--deadline", deadline,
                                     "--stdout", str(root / "out"), "--stderr", str(root / "err"), "--",
                                     "python3", "-c", "import time;time.sleep(.3)"], capture_output=True, text=True)
            self.assertEqual(result.returncode, 124)
            self.assertIn("deadline expired", result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
