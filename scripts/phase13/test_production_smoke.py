"""Pure package-binding and expected-refusal checks for production image smoke."""
from __future__ import annotations

import hashlib
import json
import math
import json
from pathlib import Path
import tempfile
import unittest
from contextlib import nullcontext
from unittest import mock

from scripts.phase13 import runner
from scripts.phase13 import production_smoke as smoke
from scripts.phase13 import production_runtime


class ProductionSmokeBindingTests(unittest.TestCase):
    def _manifest(self, root: Path, source: dict) -> dict:
        files = []
        for relative, content in (("target/phase4-jobs/hadoop-bundle.jar", b"hadoop-bundle"),
                                  ("target/phase6-bundle/spark-bundle.jar", b"spark-bundle")):
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            files.append({"path": relative, "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest(),
                          "sourceCommit": source["sourceCommit"],
                          "candidateContentSha256": source["candidateContentSha256"]})
        roles = list(smoke.ROLES)
        main = smoke.MAIN
        cpu_sha = "3" * 64
        runtime_sha = "5" * 64
        app_binding = {"schema": "scholarchain.phase13.application-binding.v1",
                       "sourceCommit": source["sourceCommit"],
                       "candidateContentSha256": source["candidateContentSha256"],
                       "sourceKind": source["sourceKind"],
                       "productionRuntimeManifestSha256": runtime_sha}
        app_binding_bytes = (json.dumps(app_binding, sort_keys=True, separators=(",", ":")) + "\n").encode()
        contract_files = [{"path": "classes/example.class", "bytes": 1, "sha256": "6" * 64}]
        image_tag = f"scholarchain:phase13-production-{source['sourceCommit'][:12]}-{source['candidateContentSha256'][:12]}"
        labels = {
            "org.opencontainers.image.revision": source["sourceCommit"],
            "io.scholarchain.candidate-content-sha256": source["candidateContentSha256"],
            "io.scholarchain.source-kind": source["sourceKind"],
            "io.scholarchain.runtime-kind": "production-role-candidate",
            "io.scholarchain.production.roles": ",".join(roles),
            "io.scholarchain.cpu-runtime-manifest-sha256": cpu_sha,
        }
        return {"kind": "phase13-local-production-role-package",
                **source, "status": "BUILT_LOCAL_PRODUCTION_ROLE_CANDIDATE_ONLY",
                "roles": roles, "runtimeStage": {"roles": roles, "main": main, "manifestSha256": runtime_sha},
                "applicationArtifacts": files,
                "applicationBinding": {"path": "target/phase13-production/application-binding.json",
                                        "bytes": len(app_binding_bytes),
                                        "sha256": hashlib.sha256(app_binding_bytes).hexdigest(), **app_binding},
                "contractTestRuntime": {
                    "schema": "scholarchain.phase13.production-contract-test-binding.v1",
                    **source, "productionRuntimeManifestSha256": runtime_sha,
                    "stageRelativePath": "target/phase13-production-contract-tests",
                    "manifestSha256": "7" * 64,
                    "main": "edu.uic.scholarchain.tests.phase13.ProductionImageTestRunner",
                    "suites": list(smoke.SERVICE_SUITE_CLASSES), "classpath": "classes:lib/*",
                    "fileCount": 1, "totalBytes": 1, "files": contract_files, "frameworkJars": []},
                "cpuRuntime": {"status": "READY", "manifestSha256": cpu_sha},
                "productionImage": {"tag": image_tag, "imageId": "sha256:" + "4" * 64,
                                     "labels": labels, "pushed": False, "buildNetwork": "none"},
                "smoke": "not_run", "cloud": False}

    def test_candidate_manifest_requires_source_image_roles_cpu_and_bundle_bindings(self):
        source = {"sourceCommit": "1" * 40, "candidateContentSha256": "2" * 64,
                  "sourceKind": "UNCOMMITTED_CANDIDATE"}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = self._manifest(root, source)
            with mock.patch.object(smoke, "ROOT", root):
                binding = smoke.validate_package_manifest(manifest, source, None)
                self.assertEqual(binding["tag"], manifest["productionImage"]["tag"])
                self.assertEqual(len(binding["labels"]), 10)
                bad = dict(manifest)
                bad["roles"] = ["query"]
                with self.assertRaises(ValueError):
                    smoke.validate_package_manifest(bad, source, None)
                with self.assertRaises(ValueError):
                    smoke.validate_package_manifest(manifest, {**source, "candidateContentSha256": "5" * 64}, None)
                with self.assertRaises(ValueError):
                    smoke.validate_package_manifest(manifest, source, "scholarchain:phase13-fixture-tag")
                bad_binding = {**manifest, "applicationBinding": {**manifest["applicationBinding"],
                                                                      "sourceCommit": "6" * 40}}
                with self.assertRaises(ValueError):
                    smoke.validate_package_manifest(bad_binding, source, None)
                bad_contract = {**manifest, "contractTestRuntime": {**manifest["contractTestRuntime"],
                                                                       "sourceKind": "COMMITTED"}}
                with self.assertRaises(ValueError):
                    smoke.validate_package_manifest(bad_contract, source, None)

    def test_entrypoint_refusal_is_not_treated_as_readiness(self):
        for role in smoke.ROLES:
            smoke.validate_role_refusal(role, 1, "production configuration is invalid")
            smoke.validate_role_refusal(
                role, 1,
                "Picked up JAVA_TOOL_OPTIONS: -XX:MaxRAMPercentage=70\n"
                "invalid production service configuration\n",
            )
            with self.assertRaises(ValueError):
                smoke.validate_role_refusal(role, 0, "production configuration is invalid")
        for wrong_output in (
            "invalid production configuration path",
            "NoClassDefFoundError: ProductionServiceMain",
            "invalid production service configuration extra",
            "Picked up JAVA_TOOL_OPTIONS: invalid production service configuration",
        ):
            with self.subTest(output=wrong_output), self.assertRaises(ValueError):
                smoke.validate_role_refusal("query", 1, wrong_output)
        with self.assertRaises(ValueError):
            smoke.validate_role_refusal("query", 2, "invalid production service configuration")
        smoke.validate_role_refusal("invalid-role", 64, "invalid SCHOLARCHAIN_SERVICE_ROLE", unknown=True)
        with self.assertRaises(ValueError):
            smoke.validate_role_refusal("query", 0, "ScholarChain production service started role=query")
        combined = smoke.validate_role_refusal_streams("query", 1, b"", b"production configuration is invalid")
        self.assertIn(b"production configuration is invalid", combined)

    def test_image_inspect_json_preserves_shell_pipes_and_rejects_bad_fields(self):
        image_id = "sha256:" + "4" * 64
        labels = {"org.opencontainers.image.revision": "1" * 40}
        entrypoint = ["sh", "-c", "set -eu; test -r config || exit 64; exec java ProductionServiceMain"]
        inspected = {"Id": image_id, "Config": {"Entrypoint": entrypoint, "Labels": labels}}
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)

            def run_inspect(_args, target, label, **_kwargs):
                (target / f"{label}.stdout.log").write_text(json.dumps(inspected), encoding="utf-8")

            with mock.patch.object(smoke.common, "run", side_effect=run_inspect):
                result = smoke._inspect_image(["docker"], {"tag": "candidate", "imageId": image_id}, labels, out)
            self.assertEqual(result["entrypoint"], entrypoint)
            self.assertIn("||", result["entrypoint"][2])

            inspected["Config"]["Labels"] = {"org.opencontainers.image.revision": "wrong"}
            with mock.patch.object(smoke.common, "run", side_effect=run_inspect), self.assertRaises(smoke.common.Failure):
                smoke._inspect_image(["docker"], {"tag": "candidate", "imageId": image_id}, labels, out)
            with mock.patch.object(smoke.common, "run", side_effect=lambda _a, t, label, **_k:
                                   (t / f"{label}.stdout.log").write_text("not-json", encoding="utf-8")), \
                    self.assertRaises(smoke.common.Failure):
                smoke._inspect_image(["docker"], {"tag": "candidate", "imageId": image_id}, labels, out)

    def test_owned_container_inspect_json_preserves_shell_pipes_and_enforces_fields(self):
        run_id = "a" * 32
        entrypoint = ["sh", "-c", "set -eu; test -r config || exit 64"]
        inspected = {"Id": "b" * 64, "Image": "sha256:" + "4" * 64,
                     "Name": "/smoke", "HostConfig": {"NetworkMode": "none", "NanoCpus": 1_000_000_000,
                     "Memory": 1024**3, "PidsLimit": 64, "ReadonlyRootfs": True},
                     "Config": {"Entrypoint": entrypoint, "Labels": {"io.scholarchain.phase13.smoke-run": run_id},
                                "Env": ["SCHOLARCHAIN_PHASE13_VERIFICATION_BEARER=DO_NOT_LOG"]},
                     "Mounts": []}
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)

            def run_inspect(_args, target, label, **_kwargs):
                fields = [inspected["Id"], inspected["Image"], inspected["Name"], inspected["HostConfig"],
                          inspected["Config"]["Entrypoint"], inspected["Config"]["Labels"], inspected["Mounts"]]
                (target / f"{label}.stdout.log").write_text("\n".join(json.dumps(v) for v in fields), encoding="utf-8")

            with mock.patch.object(smoke.common, "run", side_effect=run_inspect):
                result = smoke._inspect_owned_container(["docker"], "b" * 64, "sha256:" + "4" * 64,
                                                        "smoke", run_id, None, out)
            self.assertEqual(result["entrypoint"], entrypoint)
            self.assertEqual(result["pidsLimit"], 64)
            self.assertNotIn("DO_NOT_LOG", (out / "smoke-inspect.stdout.log").read_text(encoding="utf-8"))
            inspected["HostConfig"]["NetworkMode"] = "bridge"
            with mock.patch.object(smoke.common, "run", side_effect=run_inspect), self.assertRaises(smoke.common.Failure):
                smoke._inspect_owned_container(["docker"], "b" * 64, "sha256:" + "4" * 64,
                                               "smoke", run_id, None, out)
            inspected["HostConfig"]["NetworkMode"] = "none"
            inspected["Config"]["Labels"] = {}
            with mock.patch.object(smoke.common, "run", side_effect=run_inspect), self.assertRaises(smoke.common.Failure):
                smoke._inspect_owned_container(["docker"], "b" * 64, "sha256:" + "4" * 64,
                                               "smoke", run_id, None, out)

    def test_config_source_modes_require_expected_actual_entrypoint_or_main_refusal(self):
        json_only = smoke.validate_config_source_probe("json-only", 1, b"", b"production configuration is invalid")
        self.assertIn(b"production configuration is invalid", json_only)
        both = smoke.validate_config_source_probe("both", 64, b"", b"set only one production configuration source")
        self.assertIn(b"set only one production configuration source", both)
        neither = smoke.validate_config_source_probe("neither", 64, b"production configuration is required", b"")
        self.assertIn(b"production configuration is required", neither)
        for mode, code, output in (("json-only", 64, "production configuration is required"),
                                   ("both", 1, "production configuration is invalid"),
                                   ("neither", 0, "service started")):
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                smoke.validate_config_source_probe(mode, code, output.encode(), b"")
        smoke.validate_config_source_probe(
            "json-only", 1, b"Picked up JAVA_TOOL_OPTIONS: -Xmx768m\n",
            b"invalid production service configuration\n",
        )
        with self.assertRaises(ValueError):
            smoke.validate_config_source_probe("json-only", 1, b"", b"NoClassDefFoundError: Main")

    def test_positive_main_probe_requires_http_auth_contract_and_redacts_bearer(self):
        token = "synthetic-test-bearer-not-for-logs"
        good = json.dumps({"health": 200, "ready": 200, "metricsUnauthorized": 401,
                           "metricsAuthorized": 200}).encode()
        self.assertEqual(smoke.validate_positive_verification_probe(0, good, token), json.loads(good))
        for code, body in ((1, good), (0, b'{"health":200}'),
                           (0, good + token.encode())):
            with self.subTest(code=code, body=body), self.assertRaises(ValueError):
                smoke.validate_positive_verification_probe(code, body, token)
        compile(smoke._positive_verification_probe_code(), "positive-verification-probe", "exec")
        self.assertNotIn("synthetic-test-bearer", smoke._positive_verification_probe_code())

    def test_positive_http_command_uses_only_env_name_and_bounded_stdin(self):
        token = "synthetic-test-bearer-not-for-logs"
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            calls = []

            def run(argv, target, label, **kwargs):
                calls.append((argv, label, kwargs))
                (target / f"{label}.stdout.log").write_text(
                    json.dumps({"health": 200, "ready": 200, "metricsUnauthorized": 401,
                                "metricsAuthorized": 200}), encoding="utf-8")
                (target / f"{label}.stderr.log").write_bytes(b"")

            with mock.patch.object(smoke.common, "run", side_effect=run):
                result = smoke._execute_positive_verification_http_probe(["docker"], "a" * 64, out, token)
            argv, label, kwargs = calls[0]
            self.assertEqual(label, "verification-positive-http-probe")
            self.assertIn("--env", argv)
            env_index = argv.index("--env")
            self.assertEqual(argv[env_index + 1], smoke.POSITIVE_VERIFICATION_SECRET_ENV)
            self.assertEqual(argv[-2:], ["python3", "-"])
            self.assertNotIn(token, argv)
            self.assertNotIn("-c", argv)
            self.assertLessEqual(len(kwargs["input_data"]), 64 * 1024)
            self.assertNotIn(token.encode(), kwargs["input_data"])
            self.assertEqual(kwargs["env"], {smoke.POSITIVE_VERIFICATION_SECRET_ENV: token})
            self.assertEqual(result, json.dumps({"health": 200, "ready": 200, "metricsUnauthorized": 401,
                                                 "metricsAuthorized": 200}).encode())

    def test_positive_http_failure_collects_safe_diagnostics_without_masking_primary_failure(self):
        token = "synthetic-test-bearer-not-for-logs"
        primary = smoke.common.Failure("child exited 137; logs retained", 137, raw_exit_status=137)
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)

            def run(argv, target, label, **_kwargs):
                if label == "verification-positive-http-probe":
                    (target / f"{label}.stdout.log").write_bytes(b"")
                    (target / f"{label}.stderr.log").write_bytes(b"")
                    raise primary
                if label == "verification-positive-failure-logs":
                    (target / f"{label}.stdout.log").write_text(
                        f"request Authorization: Bearer {token}\n", encoding="utf-8")
                    (target / f"{label}.stderr.log").write_bytes(b"")
                    return
                if label == "verification-positive-failure-state":
                    (target / f"{label}.stdout.log").write_text('true\n137\nfalse\n""\n', encoding="utf-8")
                    (target / f"{label}.stderr.log").write_bytes(b"")
                    return
                self.fail(f"unexpected diagnostic command label {label}")

            with mock.patch.object(smoke.common, "run", side_effect=run):
                with self.assertRaises(smoke.common.Failure) as caught:
                    smoke._execute_positive_verification_http_probe(["docker"], "a" * 64, out, token)
            self.assertIs(caught.exception, primary)
            safe_logs = (out / "verification-positive-failure-logs.stdout.log").read_bytes()
            self.assertNotIn(token.encode(), safe_logs)
            self.assertIn(b"WITHHELD", safe_logs)
            state = (out / "verification-positive-failure-state.stdout.log").read_text(encoding="utf-8")
            self.assertIn("137", state)
            self.assertNotIn("Env", state)
            receipt = json.loads((out / "verification-positive-failure-diagnostics.json").read_text())
            self.assertFalse(receipt["bearerValueRecorded"])
            self.assertTrue(receipt["logsAndState"]["verification-positive-failure-logs.stdout"]["withheld"])

    def test_positive_verification_config_is_strict_fixture_shape_and_contains_no_secret(self):
        source = {"sourceCommit": "1" * 40, "candidateContentSha256": "2" * 64,
                  "sourceKind": "UNCOMMITTED_CANDIDATE"}
        manifest = {"runtimeStage": {"manifestSha256": "3" * 64}}
        config = smoke._positive_verification_config(source, manifest)
        top = config["scholarchain"]["production"]
        self.assertEqual(top["role"], "verification")
        self.assertEqual(top["credentialBindings"][0]["envName"], smoke.POSITIVE_VERIFICATION_SECRET_ENV)
        self.assertEqual(top["runtime"]["applicationArtifactSha256"], "3" * 64)
        rendered = json.dumps(config)
        self.assertNotIn("synthetic-test-bearer", rendered)
        self.assertEqual([row["envName"] for row in top["credentialBindings"]],
                         [smoke.POSITIVE_VERIFICATION_SECRET_ENV])

    def test_production_smoke_passes_validated_package_into_positive_main_probe(self):
        class StopAfterPositiveProbe(Exception):
            pass

        source = {"sourceCommit": "1" * 40, "candidateContentSha256": "2" * 64,
                  "sourceKind": "UNCOMMITTED_CANDIDATE"}
        package_path = Path("C:/outside/production-manifest.json")
        package = {"runtimeStage": {"manifestSha256": "3" * 64}}
        image = {"imageId": "sha256:" + "4" * 64, "tag": "scholarchain:candidate",
                 "labels": {}, "contractTestRuntime": {}}
        sentinel_args = {}
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "smoke-output"
            args = type("Args", (), {"endpoint": None, "candidate_manifest": None,
                                     "production_manifest": str(package_path), "image": None,
                                     "output": str(output)})()

            def stop_at_positive(_docker, _image_id, _out, _run_id, seen_source, seen_package):
                sentinel_args.update(source=seen_source, package=seen_package)
                raise StopAfterPositiveProbe()

            with mock.patch.object(smoke.common, "source_info", return_value=source), \
                    mock.patch.object(smoke, "_load_manifest", return_value=(package_path, package, image)), \
                    mock.patch.object(smoke.common, "new_output", side_effect=lambda p: p), \
                    mock.patch.object(smoke.common, "local_docker", return_value=("docker", "local", "npipe:////./pipe/docker_engine")), \
                    mock.patch.object(smoke, "_inspect_image", return_value={"imageId": image["imageId"]}), \
                    mock.patch.object(production_runtime, "load_ledger_pins", return_value=(
                        {"acceptedMiniLm": {"assets": [{"path": str(i), "sha256": "5" * 64} for i in range(6)]}},
                        "6" * 64)), \
                    mock.patch.object(smoke, "_run_entrypoint_probe", return_value={"status": "refused"}), \
                    mock.patch.object(smoke, "_run_positive_verification_probe", side_effect=stop_at_positive):
                with self.assertRaises(StopAfterPositiveProbe):
                    smoke.production_smoke(args)
        self.assertIs(sentinel_args["source"], source)
        self.assertIs(sentinel_args["package"], package)

    def test_entrypoint_probe_converts_false_refusal_to_failure_code_three(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)

            def run_probe(args, target, label, **_kwargs):
                if label == "query-file-container-create":
                    (target / f"{label}.stdout.log").write_text("a" * 64, encoding="ascii")
                elif label == "query-file-container-wait":
                    (target / f"{label}.stdout.log").write_text("1", encoding="ascii")
                elif label == "query-file-container-logs":
                    (target / f"{label}.stdout.log").write_bytes(b"")
                    (target / f"{label}.stderr.log").write_bytes(b"NoClassDefFoundError: ProductionServiceMain")

            with mock.patch.object(smoke.common, "run", side_effect=run_probe), \
                    mock.patch.object(smoke, "_inspect_owned_container", return_value={}), \
                    mock.patch.object(smoke, "_container_cleanup", return_value=nullcontext()), \
                    self.assertRaises(smoke.common.Failure) as caught:
                smoke._run_entrypoint_probe(["docker"], "sha256:" + "4" * 64, out, "c" * 32,
                                            "query", out / "empty.json")
            self.assertEqual(caught.exception.code, 3)

    def test_unknown_role_probe_accepts_only_entrypoint_exit_64(self):
        def invoke(root: Path, role: str, *, unknown: bool, exit_code: str):
            out = root / "out"
            out.mkdir()
            config_path = root / "empty.json"
            config_path.write_bytes(b"{}\n")

            def run_probe(_args, target, label, **_kwargs):
                if label.endswith("-file-container-create"):
                    (target / f"{label}.stdout.log").write_text("a" * 64, encoding="ascii")
                elif label.endswith("-file-container-wait"):
                    (target / f"{label}.stdout.log").write_text(exit_code, encoding="ascii")
                elif label.endswith("-file-container-logs"):
                    (target / f"{label}.stdout.log").write_bytes(b"")
                    (target / f"{label}.stderr.log").write_bytes(b"invalid SCHOLARCHAIN_SERVICE_ROLE\n")

            with mock.patch.object(smoke.common, "run", side_effect=run_probe), \
                    mock.patch.object(smoke, "_inspect_owned_container", return_value={}), \
                    mock.patch.object(smoke, "_container_cleanup", return_value=nullcontext()):
                return smoke._run_entrypoint_probe(["docker"], "sha256:" + "4" * 64, out, "c" * 32,
                                                   role, config_path, unknown=unknown)

        with tempfile.TemporaryDirectory() as tmp:
            result = invoke(Path(tmp), "invalid-role", unknown=True, exit_code="64")
            self.assertEqual(result["exitCode"], 64)
            self.assertEqual(result["expectedRefusal"], "unknown-role-entrypoint")
        for role, unknown, exit_code in (("invalid-role", True, "1"), ("query", False, "64")):
            with tempfile.TemporaryDirectory() as tmp, self.subTest(role=role, exit=exit_code):
                with self.assertRaises(smoke.common.Failure) as caught:
                    invoke(Path(tmp), role, unknown=unknown, exit_code=exit_code)
                self.assertEqual(caught.exception.code, 5)

    def test_scala_provider_probe_accepts_only_the_actual_model_receipt(self):
        text_hash = hashlib.sha256(smoke.SCALA_PROBE_TEXT.encode("utf-8")).hexdigest()
        response = {"status": "OK", "modelVersion": smoke.SCALA_PROBE_MODEL_VERSION,
                    "modelId": smoke.SCALA_PROBE_MODEL_ID, "settingsHash": smoke.SCALA_PROBE_SETTINGS_HASH,
                    "textSha256": text_hash, "vectorSha256": "a" * 64,
                    "vectorEncoding": "float32-big-endian", "dimension": 384, "l2Norm": 1.0}
        self.assertEqual(smoke.validate_scala_probe_response(json.dumps(response).encode()), response)
        for key, value in (("settingsHash", "b" * 64), ("vectorEncoding", "float32-little-endian"),
                           ("dimension", 383), ("l2Norm", math.inf)):
            bad = {**response, key: value}
            with self.assertRaises(ValueError):
                smoke.validate_scala_probe_response(json.dumps(bad).encode())
        with self.assertRaises(ValueError):
            smoke.validate_scala_probe_response(b'{"status":"FAILED"}')

    def test_contract_runner_requires_positive_success_events_from_both_suites(self):
        summary = {"runner": "phase13-production-image-tests", "suites": 2,
                   "suiteEvents": {name: 2 for name in smoke.SERVICE_SUITE_CLASSES},
                   "events": 4, "success": 4, "failure": 0, "error": 0, "canceled": 0,
                   "pending": 0, "skipped": 0, "ignored": 0, "fixture": "loopback-synthetic",
                   "aws": "none", "failed": [], "errorType": "", "exitCode": 0}
        self.assertEqual(smoke.validate_contract_test_summary(json.dumps(summary).encode()), summary)
        for patch_row in ({"exitCode": 1}, {"events": 0, "success": 0,
                                             "suiteEvents": {name: 0 for name in smoke.SERVICE_SUITE_CLASSES}},
                          {"aws": "configured"}, {"failed": ["Suite.test"]}):
            with self.subTest(patch_row=patch_row), self.assertRaises(ValueError):
                smoke.validate_contract_test_summary(json.dumps({**summary, **patch_row}).encode())

    def test_cleanup_failure_preserves_primary_probe_error_and_fails_a_successful_probe(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            receipt = {"attempted": False}
            with mock.patch.object(smoke, "_cleanup_container", return_value="container remove returned 1"):
                with self.assertRaisesRegex(RuntimeError, "original probe failure"):
                    with smoke._container_cleanup([], "id", out, "query", receipt):
                        raise RuntimeError("original probe failure")
            self.assertTrue(receipt["attempted"])
            persisted = json.loads((out / "cleanup-evidence-query.json").read_text())
            self.assertEqual(persisted["failure"], "container remove returned 1")
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(smoke, "_cleanup_container", return_value="container remove returned 1"):
                with self.assertRaises(smoke.common.Failure):
                    with smoke._container_cleanup([], "id", Path(tmp), "query", {"attempted": False}):
                        pass

    def test_production_smoke_cli_is_distinct_from_fixture_smoke(self):
        args = runner.parser().parse_args([
            "smoke-test", "--production", "--production-manifest", "C:/outside/production-manifest.json",
            "--image", "scholarchain:phase13-production-abc-def",
        ])
        self.assertTrue(args.production)
        self.assertEqual(args.production_manifest, "C:/outside/production-manifest.json")
        self.assertEqual(args.image, "scholarchain:phase13-production-abc-def")

    def test_production_smoke_rejects_arbitrary_endpoint_before_source_or_docker(self):
        args = runner.parser().parse_args(["smoke-test", "--production", "--endpoint", "http://127.0.0.1:1"])
        with mock.patch.object(smoke.common, "source_info", side_effect=AssertionError("must reject first")):
            with self.assertRaises(smoke.common.Failure):
                smoke.production_smoke(args)


if __name__ == "__main__":
    unittest.main(verbosity=2)
