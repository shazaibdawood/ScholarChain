#!/usr/bin/env bash
set -Eeuo pipefail
IFS=$'\n\t'
HERE="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT="$(cd -- "$HERE/../.." && pwd -P)"
TF_ROOT="$ROOT/infra/terraform/phase12-local-20261118"
usage() { printf '%s\n' 'Usage: validate-local.sh --workspace /absolute/isolated/preinitialized/workspace'; }
if [[ $# -eq 1 && ( "$1" == --help || "$1" == -h || "$1" == --offline-check ) ]]; then
  printf '%s\n' 'Static checks only. Requires explicit isolated workspace containing reviewed identical *.tf files, .terraform/providers and .terraform.lock.hcl. Never initializes, plans, downloads, reads state, or accesses AWS.'; exit 0
fi
[[ $# -eq 2 && "$1" == --workspace && "$2" == /* ]] || { usage >&2; exit 2; }
workspace="$(cd -- "$2" 2>/dev/null && pwd -P)" || { printf 'ERROR: workspace must exist\n' >&2; exit 2; }
[[ "$workspace" != "$ROOT" && "$workspace" != "$TF_ROOT" && "$workspace" != "$ROOT"/* && "$workspace" != "$TF_ROOT"/* ]] || { printf 'ERROR: workspace must be isolated outside checkout\n' >&2; exit 2; }
[[ -d "$workspace/.terraform/providers" && -f "$workspace/.terraform.lock.hcl" && ! -L "$workspace/.terraform.lock.hcl" ]] || { printf 'ERROR: preinitialized provider schemas and lockfile required; wrapper will not initialize\n' >&2; exit 3; }
[[ ! -e "$workspace/.terraform/terraform.tfstate" ]] || { printf 'ERROR: backend metadata may conceal real state; use a parent-provisioned isolated workspace without backend metadata\n' >&2; exit 3; }
if find "$workspace" \( -type f -o -type l \) \( -name terraform.tfstate -o -name '*.tfstate' -o -name '*.tfstate.backup' \) -print -quit | grep -q .; then printf 'ERROR: state file or state symlink found in isolated workspace\n' >&2; exit 3; fi
command -v terraform >/dev/null || { printf 'BLOCKED: terraform unavailable\n' >&2; exit 3; }
command -v bash >/dev/null || exit 3
command -v python3 >/dev/null || exit 3
python3 - "$TF_ROOT" "$workspace" <<'PY'
import hashlib,sys
from pathlib import Path
source=Path(sys.argv[1]); target=Path(sys.argv[2])
source_lock=source/".terraform.lock.hcl"; target_lock=target/".terraform.lock.hcl"
if not source_lock.is_file() or source_lock.is_symlink() or not target_lock.is_file() or target_lock.is_symlink(): raise SystemExit("reviewed source and workspace provider lockfiles are required")
if hashlib.sha256(source_lock.read_bytes()).digest()!=hashlib.sha256(target_lock.read_bytes()).digest(): raise SystemExit("workspace lockfile differs from reviewed source")
def files(root): return {p.relative_to(root).as_posix():p for p in root.rglob("*.tf") if ".terraform" not in p.parts}
a,b=files(source),files(target)
if not a or set(a)!=set(b): raise SystemExit("workspace Terraform file set differs from reviewed source")
for name in sorted(a):
 if a[name].is_symlink() or b[name].is_symlink() or hashlib.sha256(a[name].read_bytes()).digest()!=hashlib.sha256(b[name].read_bytes()).digest(): raise SystemExit("workspace Terraform bytes differ: "+name)
PY
printf 'STEP SHELL syntax\n'
for script in "$HERE"/*.sh; do bash -n "$script"; done
printf 'STEP TERRAFORM format-check\n'
terraform -chdir="$workspace" fmt -check -recursive
printf 'STEP TERRAFORM validate-isolated-provider-schema\n'
clean_home="$(mktemp -d "${TMPDIR:-/tmp}/phase12-validate.XXXXXX")"
trap 'rm -rf -- "$clean_home"' EXIT
mkdir -m 700 "$clean_home/.aws" "$clean_home/.config"
: >"$clean_home/.aws/credentials"; : >"$clean_home/.aws/config"
env -i PATH="$PATH" HOME="$clean_home" AWS_CONFIG_FILE="$clean_home/.aws/config" AWS_SHARED_CREDENTIALS_FILE="$clean_home/.aws/credentials" AWS_REGION=us-east-2 AWS_DEFAULT_REGION=us-east-2 AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=0 TF_CLI_CONFIG_FILE=/dev/null CHECKPOINT_DISABLE=1 TF_IN_AUTOMATION=1 terraform -chdir="$workspace" validate -no-color
printf '%s\n' 'Offline validation complete. No plan, init, test, credential process, backend, or cloud request was run.'
