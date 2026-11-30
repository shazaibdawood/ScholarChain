#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
if safe_info "$@"; then exit 0; fi
if [[ ${1:-} == receipt ]]; then
  shift
  exec python3 "$ROOT/scripts/phase12/batch_execution.py" receipt "$@"
fi
if [[ ${1:-} == produce ]]; then
  shift
  exec python3 "$ROOT/scripts/phase12/native_batch_receipt.py" produce "$@"
fi
if [[ ${1:-} == submit ]]; then
  exec python3 "$ROOT/scripts/phase12/native_batch_receipt.py" submit
fi
require_cloud_authorization
