"""Bounded loopback-only verification runner for the reviewed ECS smoke task.

The supplied configuration must be the existing synthetic verification fixture.
The bearer is generated here, never supplied by Terraform, and only the four
HTTP status integers are written to stdout. No AWS client is constructed.
"""
import json
import os
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request

ENTRYPOINT_SCRIPT = r'''set -eu; tmp_probe="$(mktemp /tmp/.scholarchain-write-check.XXXXXX)" || { echo '/tmp is not writable' >&2; exit 73; }; rm -f "$tmp_probe" || { echo '/tmp write check cleanup failed' >&2; exit 73; }; role="${SCHOLARCHAIN_SERVICE_ROLE:-}"; test -n "$role"; case "$role" in query|graph|vector|ranking|synthesis|verification|worker) ;; *) echo 'invalid SCHOLARCHAIN_SERVICE_ROLE' >&2; exit 64 ;; esac; config_file="${SCHOLARCHAIN_PRODUCTION_CONFIG:-}"; config_json="${SCHOLARCHAIN_PRODUCTION_CONFIG_JSON:-}"; if [ -n "$config_file" ] && [ -n "$config_json" ]; then echo 'set only one production configuration source' >&2; exit 64; fi; if [ -n "$config_file" ]; then test -r "$config_file" || { echo 'production config file is not readable' >&2; exit 64; }; set -- --config "$config_file"; elif [ -n "$config_json" ]; then set -- --config-env SCHOLARCHAIN_PRODUCTION_CONFIG_JSON; else echo 'production configuration is required' >&2; exit 64; fi; exec java -XX:ActiveProcessorCount=2 -Djdk.httpclient.disableRetryConnect=true -Djdk.httpclient.enableAllMethodRetry=false -Djdk.httpclient.redirects.retrylimit=1 -cp "$(cat /opt/scholarchain/production/classpath.txt)" edu.uic.scholarchain.services.ProductionServiceMain --role "$role" "$@"'''
TOKEN_ENV = "SCHOLARCHAIN_PHASE13_VERIFICATION_BEARER"
EXPECTED = {"health": 200, "ready": 200, "metricsUnauthorized": 401, "metricsAuthorized": 200}


def status(path, token=None):
    headers = {"Authorization": "Bearer " + token} if token else {}
    req = urllib.request.Request("http://127.0.0.1:8080" + path, headers=headers)
    try:
        return urllib.request.urlopen(req, timeout=2).status
    except urllib.error.HTTPError as exc:
        return exc.code


def main():
    config = os.environ.get("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON", "")
    parsed = json.loads(config)
    top = parsed["scholarchain"]["production"]
    if (top.get("role") != "verification" or top.get("bindHost") != "127.0.0.1"
            or top.get("allowNonLoopback") is not False
            or top.get("runtime", {}).get("storage") is not None
            and top["runtime"]["storage"].get("evidenceBucket") != "phase13-test-bucket"):
        raise ValueError("synthetic loopback verification config binding mismatch")
    token = secrets.token_urlsafe(40)
    child_env = dict(os.environ)
    child_env["SCHOLARCHAIN_SERVICE_ROLE"] = "verification"
    child_env[TOKEN_ENV] = token
    child = subprocess.Popen(["sh", "-c", ENTRYPOINT_SCRIPT], env=child_env,
                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL, close_fds=True)
    result = {key: 0 for key in EXPECTED}
    deadline = time.monotonic() + 25
    try:
        while time.monotonic() < deadline:
            if child.poll() is not None:
                break
            try:
                result = {"health": status("/healthz"), "ready": status("/readyz"),
                          "metricsUnauthorized": status("/metrics"),
                          "metricsAuthorized": status("/metrics", token)}
                if result == EXPECTED:
                    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
                    return 0
            except Exception:
                pass
            time.sleep(0.2)
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 1
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=2)
        child_env.pop(TOKEN_ENV, None)
        token = ""


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print("verification runner failed: " + type(exc).__name__, file=sys.stderr)
        raise SystemExit(2)
