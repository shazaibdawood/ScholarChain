#!/usr/bin/env bash
set -Eeuo pipefail
IFS=$'\n\t'
SCRIPT_DIR="${BASH_SOURCE[0]%/*}"
[[ "$SCRIPT_DIR" != "${BASH_SOURCE[0]}" ]] || SCRIPT_DIR=.
ROOT="$(cd -- "$SCRIPT_DIR" && pwd -P)"
PYTHON="${PYTHON:-python3}"
[[ "$PYTHON" == python || "$PYTHON" == python3 ]] || { printf 'ERROR: PYTHON must be exactly python or python3\n' >&2; exit 3; }
command -v "$PYTHON" >/dev/null 2>&1 || { printf 'ERROR: required Python executable missing: %s\n' "$PYTHON" >&2; exit 3; }
exec "$PYTHON" -B "$ROOT/phase13/runner.py" run-bounded-pipeline "$@"
