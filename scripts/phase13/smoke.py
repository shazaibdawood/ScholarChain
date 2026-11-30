"""Bounded smoke checks against the accepted local scripted service fixture."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request


def _runtime():
    from . import common, runtime
    return common, runtime


def smoke(args):
    if getattr(args, "production", False):
        from .production_smoke import production_smoke
        return production_smoke(args)
    common, runtime = _runtime()
    out = runtime._output(args, "PHASE13_SMOKE_DIR")
    out.mkdir(parents=True)
    source = runtime._source(args)
    if args.image and args.endpoint:
        common.fail("choose one of --image or --endpoint")
    if args.endpoint:
        if args.image:
            common.fail("direct endpoint mode cannot select an image")
        token = os.environ.get("SCHOLARCHAIN_LOCAL_BEARER_TOKEN")
        if token is None:
            common.fail("direct endpoint requires explicit SCHOLARCHAIN_LOCAL_BEARER_TOKEN")
        if not 32 <= len(token.encode("utf-8")) <= 4089:
            common.fail("SCHOLARCHAIN_LOCAL_BEARER_TOKEN must contain 32..4089 bytes")
        _direct_smoke(args.endpoint, out, token, retry_health=5, source=source)
        return
    if not args.image:
        common.fail("smoke requires --image or an explicit loopback --endpoint")

    docker = common.local_docker()
    token = os.environ.get("SCHOLARCHAIN_LOCAL_BEARER_TOKEN") or secrets.token_urlsafe(36)
    if not 32 <= len(token.encode("utf-8")) <= 4089:
        common.fail("SCHOLARCHAIN_LOCAL_BEARER_TOKEN must contain 32..4089 bytes")
    expected_labels = {"org.opencontainers.image.revision": source["sourceCommit"],
                       "io.scholarchain.candidate-content-sha256": source["candidateContentSha256"],
                       "io.scholarchain.source-kind": source["sourceKind"],
                       "io.scholarchain.runtime-kind": "local-fixture"}
    common.run(
        [docker, "image", "inspect", "--format", "{{.Id}}|{{json .Config.Entrypoint}}|{{json .Config.Labels}}", args.image],
        out, "smoke-image-inspect", timeout=30)
    fields = (out / "smoke-image-inspect.stdout.log").read_text(encoding="utf-8").strip().split("|", 2)
    try:
        labels = json.loads(fields[2]) if len(fields) == 3 else None
    except json.JSONDecodeError:
        labels = None
    if (len(fields) != 3 or not re.fullmatch(r"sha256:[0-9a-f]{64}", fields[0])
            or "LocalServiceMain" not in fields[1] or "--mode local-fixture" not in fields[1]):
        common.fail("image does not expose the accepted LocalServiceMain local-fixture entrypoint")
    if not isinstance(labels, dict) or any(labels.get(key) != value for key, value in expected_labels.items()):
        common.fail("selected image source/candidate/runtime labels do not match this candidate")
    image_id = fields[0]
    name = "phase13-smoke-" + secrets.token_hex(8)
    output_path = out / "result"
    output_path.mkdir()
    source_path = out / "source-binding.json"
    source_record = {k: source[k] for k in ("sourceCommit", "candidateContentSha256", "sourceKind") if k in source}
    source_path.write_text(json.dumps(source_record, sort_keys=True) + "\n", encoding="utf-8")
    token_env = {"SCHOLARCHAIN_LOCAL_BEARER_TOKEN": token}
    container_id = ""
    container_config = None
    failure = None
    try:
        common.run([docker, "create", "--name", name, "--network=none", "--cpus=1", "--memory=1g",
                    "--pids-limit=128", "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,size=128m",
                    "--env", "SCHOLARCHAIN_LOCAL_BEARER_TOKEN",
                    "--mount", f"type=bind,source={common.ROOT},target=/workspace,readonly",
                    "--mount", f"type=bind,source={out},target=/phase13-output", args.image],
                   out, "smoke-container-create", timeout=30, env=token_env)
        container_id = (out / "smoke-container-create.stdout.log").read_text(encoding="ascii").strip()
        if not re.fullmatch(r"[0-9a-f]{64}", container_id):
            common.fail("Docker did not return an exact created container ID")
        inspect_format = ("{{.Id}}|{{.Image}}|{{json .Config.Entrypoint}}|{{.HostConfig.NetworkMode}}|"
                          "{{.HostConfig.NanoCpus}}|{{.HostConfig.Memory}}|{{.HostConfig.PidsLimit}}|"
                          "{{.HostConfig.ReadonlyRootfs}}|{{json .Mounts}}")
        common.run([docker, "inspect", "--format", inspect_format, container_id],
                   out, "smoke-container-inspect", timeout=15)
        raw = (out / "smoke-container-inspect.stdout.log").read_text(encoding="utf-8")
        try:
            fields = raw.strip().split("|", 8)
            if len(fields) != 9:
                common.fail("Docker selected-container inspection is malformed")
            actual_id, actual_image, entrypoint_raw, network, cpu, memory, pids, readonly, mounts_raw = fields
            entrypoint = json.loads(entrypoint_raw)
            mounts = json.loads(mounts_raw)
            if actual_id != container_id or actual_image != image_id:
                common.fail("selected container identity/image inspection mismatch")
            container_config = {"id": actual_id, "imageId": actual_image, "entrypoint": entrypoint,
                                "networkMode": network, "nanoCpus": int(cpu), "memory": int(memory),
                                "pidsLimit": int(pids), "readonlyRootfs": readonly.lower() == "true",
                                "mounts": mounts}
        except (json.JSONDecodeError, AttributeError, TypeError, ValueError) as exc:
            common.fail(f"Docker selected-container inspection is malformed: {type(exc).__name__}")
        workspace_mount = any(m.get("Destination") == "/workspace" and m.get("RW") is False for m in mounts)
        output_mount = any(m.get("Destination") == "/phase13-output" and m.get("RW") is True for m in mounts)
        if (network != "none" or int(cpu) != 1_000_000_000 or int(memory) != 1024**3 or int(pids) != 128
                or readonly.lower() != "true" or not workspace_mount or not output_mount):
            common.fail("created fixture container does not match required isolation and resource bounds")
        actual_entrypoint = " ".join(entrypoint) if isinstance(entrypoint, list) else ""
        if ("LocalServiceMain" not in actual_entrypoint or "--mode local-fixture" not in actual_entrypoint
                or "127.0.0.1" not in actual_entrypoint or "--port 8080" not in actual_entrypoint):
            common.fail("created container entrypoint is not the accepted local-fixture service")
        common.run([docker, "start", container_id], out, "smoke-container-start", timeout=30, env=token_env)
        snippet = ("import json,os,sys; sys.path.insert(0,'/workspace'); from pathlib import Path; "+
                   "from scripts.phase13.smoke import _direct_smoke; "+
                   "_direct_smoke('http://127.0.0.1:8080',Path('/phase13-output/result'),"+
                   "os.environ['SCHOLARCHAIN_LOCAL_BEARER_TOKEN'],retry_health=30,"+
                   "source=json.loads(Path(sys.argv[1]).read_text(encoding='utf-8')))" )
        common.run([docker, "exec", container_id, "python", "-B", "-c", snippet,
                    "/phase13-output/source-binding.json"], out, "smoke-http-validation", timeout=110, env=token_env)
        summary_path = output_path / "smoke-summary.json"
        receipt = {"kind": "local scripted model-free fixture smoke", **source,
                   "image": args.image, "imageId": image_id, "containerId": container_id,
                   "containerConfiguration": container_config, "resultPath": "result",
                   "resultSha256": common.file_hash(summary_path), "cloud": False,
                   "generation": False, "localFixture": True}
        runtime._write_json(out / "smoke-receipt.json", receipt)
        print(f"RESULT synthetic model-free service smoke completed; evidence={output_path}")
    except BaseException as exc:
        failure = exc
        raise
    finally:
        if container_id and re.fullmatch(r"[0-9a-f]{64}", container_id):
            log_failure = None
            try:
                common.run([docker, "logs", "--tail", "200", container_id], out,
                           "smoke-service-log", timeout=15)
                _assert_token_absent(token, out)
            except BaseException as exc:
                log_failure = exc
            _remove_owned(common, docker, container_id, out, token, failure)
            if failure is None and log_failure is not None:
                raise log_failure


def _remove_owned(common, docker, container_id, out, token, original_failure):
    cleanup_error = None
    for args in ([docker, "stop", "--time", "10", container_id], [docker, "rm", container_id]):
        try:
            proc = subprocess.run(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, timeout=15, check=False,
                                  env=common.child_env())
            if token.encode("utf-8") in proc.stdout or token.encode("utf-8") in proc.stderr:
                cleanup_error = "cleanup output contained bearer token"
            elif proc.returncode and not (args[1] == "stop" and b"not running" in proc.stderr.lower()):
                cleanup_error = "owned container cleanup command failed"
        except (OSError, subprocess.TimeoutExpired):
            cleanup_error = "owned container cleanup command unavailable or timed out"
    if cleanup_error and original_failure is None:
        common.fail(cleanup_error, 5)


def _assert_token_absent(token, root):
    secret = token.encode("utf-8")
    for path in root.rglob("*"):
        if path.is_file():
            try:
                content = path.read_bytes()
            except OSError:
                continue
            if secret in content:
                from . import common
                common.fail("smoke output unexpectedly contains the bearer token", 5)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _direct_smoke(endpoint, out, token, retry_health=1, source=None):
    common, runtime = _runtime()
    match = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})", endpoint)
    if not match or int(match.group(1)) > 65535:
        common.fail("endpoint must be explicit HTTP loopback with a valid port")
    if not isinstance(token, str) or not 32 <= len(token.encode("utf-8")) <= 4089:
        common.fail("local bearer token must contain 32..4089 bytes")
    if type(retry_health) is not int or not 1 <= retry_health <= 30:
        common.fail("health retry count must be between 1 and 30")
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    started = time.monotonic()
    deadline = started + 100
    request_number = 0
    responses = []

    def request(path, method="GET", body=None, key=None, expected=200, retry=False):
        nonlocal request_number
        if time.monotonic() >= deadline:
            common.fail("local fixture smoke exceeded 100 second deadline", 4)
        request_number += 1
        headers = {"Authorization": "Bearer " + token, "Accept": "application/json"}
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body, separators=(",", ":")).encode("utf-8")
        if key:
            headers["Idempotency-Key"] = key
        req = urllib.request.Request(endpoint + path, data=data, headers=headers, method=method)
        attempts = retry_health if retry else 1
        for attempt in range(attempts):
            try:
                with opener.open(req, timeout=min(10, max(0.1, deadline-time.monotonic()))) as response:
                    status, raw = response.status, response.read(512 * 1024 + 1)
            except urllib.error.HTTPError as exc:
                status, raw = exc.code, exc.read(512 * 1024 + 1)
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
                if retry and attempt + 1 < attempts and time.monotonic() < deadline:
                    time.sleep(min(1, max(0, deadline-time.monotonic())))
                    continue
                raise
            if token.encode("utf-8") in raw:
                common.fail("local fixture response unexpectedly contains the bearer token", 5)
            if len(raw) > 512 * 1024:
                common.fail("local fixture response exceeded 512 KiB")
            if retry and status != expected and attempt + 1 < attempts:
                time.sleep(min(1, max(0, deadline-time.monotonic())))
                continue
            try:
                value = json.loads(raw.decode("utf-8")) if raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                common.fail(f"local fixture {method} response was not valid JSON")
            if status != expected:
                common.fail(f"local fixture {method} {path} expected HTTP {expected}, received {status}")
            name = re.sub(r"[^A-Za-z0-9_-]", "_", path.strip("/")) or "root"
            saved = out / (f"{request_number:02d}-" + name + ("-error" if expected >= 400 else "") + ".json")
            runtime._write_json(saved, value)
            responses.append({"method": method, "path": path, "status": status,
                              "sha256": hashlib.sha256(raw).hexdigest(), "responsePath": saved.name})
            return value
        common.fail("bounded health retry count exhausted", 4)

    for path, expected_status in (("/healthz", "alive"), ("/readyz", "ready")):
        response = request(path, retry=True)
        if response.get("status") != expected_status:
            common.fail(f"local fixture returned unexpected {path} status")
    body = {"question": "Rank researchers by publication count from 1840 to 1850",
            "constraints": {"yearFrom": 1840, "yearTo": 1850},
            "analysis": {"rankingMetric": "PUBLICATION_COUNT", "includeTeamSize": False,
                         "includeBridgeMetrics": False, "includeCommunities": False, "includePaths": False},
            "retrieval": {"graphLimit": 10, "vectorLimit": 10, "maxPathDepth": 4},
            "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": True},
            "mode": "synchronous"}
    key = "phase13-local-smoke-001"
    first = request("/v1/query", "POST", body, key)
    replay = request("/v1/query", "POST", body, key)
    query_id = first.get("queryId")
    if not isinstance(query_id, str) or replay.get("queryId") != query_id:
        common.fail("idempotent replay did not retain queryId")
    claims = first.get("claims")
    if not isinstance(claims, list) or not claims:
        common.fail("query response contains no claims")
    replay_claims = replay.get("claims")
    if claims != replay_claims:
        common.fail("idempotent replay changed returned claims")
    first_bundle = first.get("evidence")
    replay_bundle = replay.get("evidence")
    if not isinstance(first_bundle, dict) or not isinstance(first_bundle.get("items"), list):
        common.fail("query response contains no evidence bundle")
    if _evidence_ids(first_bundle) != _evidence_ids(replay_bundle):
        common.fail("idempotent replay changed evidence IDs")
    evidence_id = None
    for claim in claims:
        ids = claim.get("evidenceIds") if isinstance(claim, dict) else None
        if isinstance(ids, list):
            evidence_id = next((value for value in ids if isinstance(value, str) and value), None)
            if evidence_id:
                cited_claim = claim
                break
    if not evidence_id:
        common.fail("no returned claim cites an evidence ID")
    matching = [item for item in first_bundle["items"]
                if isinstance(item, dict) and item.get("evidenceId") == evidence_id]
    if not matching:
        common.fail("claim-cited evidence ID is absent from the query evidence bundle")
    evidence_response = request("/v1/evidence/" + urllib.parse.quote(evidence_id, safe=""))
    if evidence_response.get("evidenceId") != evidence_id:
        common.fail("evidence endpoint returned a different evidence identity")
    substantive = evidence_response.get("evidence")
    if not isinstance(substantive, dict) or not any(v not in (None, "", [], {}) for v in substantive.values()):
        common.fail("evidence endpoint returned no substantive evidence")
    error = request("/v1/query", "POST", {}, "phase13-local-error-001", expected=400)
    code = error.get("error", error.get("code"))
    message = error.get("message")
    if not isinstance(code, str) or not code.strip() or not isinstance(message, str) or not message.strip():
        common.fail("malformed query returned no meaningful API error code/message")
    summary = {"kind": "synthetic scripted model-free local service fixture", **(source or {}),
               "queryId": query_id, "evidenceId": evidence_id,
               "citedClaim": cited_claim, "idempotency": "stable queryId, claims, and evidence IDs",
               "expectedError": {"status": 400, "code": code, "message": message},
               "responses": responses, "modelGeneration": False, "cloud": False,
               "localFixture": True, "responseBundleSha256": hashlib.sha256(
                   json.dumps(first_bundle, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}
    runtime._write_json(out / "smoke-summary.json", summary)
    _assert_token_absent(token, out)
    if time.monotonic() > deadline:
        common.fail("local fixture smoke exceeded 100 second deadline", 4)


def _evidence_ids(bundle):
    if not isinstance(bundle, dict) or not isinstance(bundle.get("items"), list):
        return []
    return sorted(item["evidenceId"] for item in bundle["items"]
                  if isinstance(item, dict) and isinstance(item.get("evidenceId"), str))
