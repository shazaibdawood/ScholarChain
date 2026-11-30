#!/usr/bin/env bash
set -euo pipefail

# Phase 2 evidence contract (the factory does not create this marker):
# .claude/.last-test-run is created by the successful test owner. Its mtime
# must be newer than every current changed Scala source. For a deleted path,
# the owner records the exact digest in a JSON marker object:
# `{"deleted_digests":{"path/to/file.scala":"<sha256-of-HEAD-bytes>"}}`.
# JSON keys keep newline and tab paths unambiguous. This digest proves the
# exact pre-deletion source; a timestamp alone cannot prove a deletion tested.
py=$(command -v python 2>/dev/null || command -v python3 2>/dev/null || true)
[ -n "$py" ] || { echo 'verify-tests-ran.sh: Python is required; refusing closed.' >&2; exit 2; }
payload=$(cat) || { echo 'verify-tests-ran.sh: unable to read hook payload; refusing closed.' >&2; exit 2; }
PAYLOAD="$payload" "$py" - <<'PY'
import hashlib, json, os, subprocess, sys
from pathlib import Path
def block(message):
    print("verify-tests-ran.sh: " + message, file=sys.stderr); raise SystemExit(2)
try: obj = json.loads(os.environ.get("PAYLOAD", ""))
except Exception: block("malformed hook payload; refusing closed")
if not isinstance(obj, dict) or "stop_hook_active" not in obj or not isinstance(obj["stop_hook_active"], bool):
    block("payload must contain boolean stop_hook_active; refusing closed")
if obj["stop_hook_active"]: raise SystemExit(0)
def git(*args):
    try: p = subprocess.run(["git", *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    except OSError as exc: block(f"Git unavailable: {exc}")
    if p.returncode:
        block(f"Git command failed ({' '.join(args)}): {p.stderr.decode('utf-8','replace').strip()}")
    return p.stdout
names = []
# Keep cached (staged), worktree (unstaged), and untracked changes explicit;
# this also handles a staged change subsequently reverted in the worktree.
for blob in (git("diff","--cached","--name-only","-z","--no-renames","--","*.scala"),
             git("diff","--name-only","-z","--no-renames","--","*.scala"),
             git("ls-files","--others","--exclude-standard","-z","--","*.scala")):
    names.extend(x.decode("utf-8","surrogateescape") for x in blob.split(b"\0") if x)
paths = list(dict.fromkeys(names))
if not paths: raise SystemExit(0)
marker = Path(".claude") / ".last-test-run"
if not marker.is_file(): block("Scala changed without current test evidence. Run sbt check (Phase 2+) or return a blocked report; do not forge a marker")
try:
    marker_mtime = marker.stat().st_mtime_ns; marker_text = marker.read_text(encoding="utf-8")
except Exception as exc: block(f"cannot read test evidence marker: {exc}")
for path in paths:
    source = Path(path)
    if source.exists():
        try: source_mtime = source.stat().st_mtime_ns
        except OSError as exc: block(f"cannot stat Scala path {path!r}: {exc}")
        if marker_mtime <= source_mtime: block(f"Scala path {path!r} is newer than test evidence")
        continue
    old = git("show", f"HEAD:{path}"); digest = hashlib.sha256(old).hexdigest()
    try: evidence = json.loads(marker_text)
    except Exception: block("deletion evidence marker is not valid JSON; refusing closed")
    digests = evidence.get("deleted_digests") if isinstance(evidence, dict) else None
    if not isinstance(digests, dict) or digests.get(path) != digest:
        block(f"deleted Scala path {path!r} lacks exact JSON digest evidence; record it under deleted_digests[{path!r}]")
raise SystemExit(0)
PY
