#!/usr/bin/env python3
"""Prepare and verify immutable Phase 11 local-run inputs and receipts."""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path

IMAGE = 'scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf'
OLD_INVENTORY = Path('docs/agent-runs/phase-10/local-20261117/build-evidence/full-check-07/source-input-hash-inventory.json')
P7_ROOT = Path('target/phase7-build')
DATASETS = ('datasets/samples/acquired/dblp.metadata', 'datasets/samples/acquired/openalex.metadata', 'datasets/samples/acquired/orcid.metadata', 'datasets/samples/acquired/crossref.metadata')
EXCLUDED = 'tests/phase4/Phase4AdversarialSuite.scala'
EXPECTED_HEAD = '24cd0554a98652fa0886673c61c7bb12a7c07945'
INITIAL_STATE = Path('docs/agent-runs/phase-11/local-20261117/initial-state.json')

def run(root, *args, check=True, **kwargs):
    return subprocess.run(args, cwd=root, check=check, **kwargs)

def sha(data):
    return hashlib.sha256(data).hexdigest()

def source_paths(root):
    old=json.loads((root/OLD_INVENTORY).read_text(encoding='utf-8'))
    paths={entry['path'] for entry in old['files']}
    listed=run(root,'git','ls-files','--cached','--others','--exclude-standard',capture_output=True,text=True).stdout.splitlines()
    prefixes=('modules/','tests/','project/','scripts/phase11-build/','prompts/runtime/','prompts/schemas/')
    exact={'.dockerignore','.gitignore','build.sbt','.scalafmt.conf','Dockerfile','docker-compose.yml','docs/phase11-openapi.json'}
    paths.discard(EXCLUDED)
    paths.update(p for p in listed if p.startswith(('tests/phase11/','scripts/phase11-build/')) or p in {'build.sbt','project/build.properties','.scalafmt.conf','Dockerfile','.dockerignore','.gitignore'})
    paths.update(p for p in listed if (p.startswith(prefixes) or p in exact or p in {'docs/agent-runs/phase-10/local-20261117/prompt.md','docs/agent-runs/phase-10/local-20261117/user-request.txt'} or (p.startswith('prompts/runtime/') or p.startswith('prompts/schemas/') or p.startswith('experiments/phase9/'))) and p != EXCLUDED)
    return paths

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--repo', required=True, type=Path)
    ap.add_argument('--build-root', type=Path)
    ap.add_argument('--include-datasets', action='store_true')
    ap.add_argument('--paths-only', action='store_true')
    a=ap.parse_args(); root=a.repo.resolve()
    if a.paths_only:
        head=run(root,'git','rev-parse','HEAD',capture_output=True,text=True).stdout.strip()
        if head != EXPECTED_HEAD:
            raise SystemExit(f'Unexpected accepted input HEAD during path-set postflight: {head}')
        if run(root,'git','diff','--cached','--quiet',check=False).returncode != 0:
            raise SystemExit('Staged diff is nonempty during source path-set postflight.')
        print(json.dumps(sorted(source_paths(root))))
        return
    if a.build_root is None: ap.error('--build-root is required unless --paths-only is selected')
    build=a.build_root.resolve(); build.mkdir(parents=True, exist_ok=True)
    head=run(root,'git','rev-parse','HEAD',capture_output=True,text=True).stdout.strip()
    if head != EXPECTED_HEAD:
        raise SystemExit(f'Unexpected accepted input HEAD: {head}')
    branch=run(root,'git','branch','--show-current',capture_output=True,text=True).stdout.strip()
    if run(root,'git','diff','--cached','--quiet',check=False).returncode != 0:
        raise SystemExit('Refusing local runner preparation: staged diff is not empty.')
    initial=json.loads((root/INITIAL_STATE).read_text(encoding='utf-8'))
    excluded_binding=initial['excluded']
    excluded_path=root/EXCLUDED
    excluded_raw=excluded_path.read_bytes()
    if len(excluded_raw)!=excluded_binding['bytes'] or sha(excluded_raw)!=excluded_binding['sha256']:
        raise SystemExit('Excluded Phase 4 working file differs from its initial-state binding.')
    baseline=run(root,'git','show',f'{head}:{EXCLUDED}',capture_output=True).stdout
    blob=subprocess.run(['git','hash-object','--stdin'],cwd=root,input=baseline,capture_output=True,check=True).stdout.decode('ascii').strip()
    if blob != excluded_binding['gitBlob']:
        raise SystemExit('Accepted Phase 4 source blob differs from initial-state Git blob binding.')
    override_dir=build/'accepted-phase4'; override_dir.mkdir(parents=True,exist_ok=True)
    override_path=override_dir/'Phase4AdversarialSuite.scala'; override_path.write_bytes(baseline)
    if override_path.read_bytes()!=baseline: raise SystemExit('Accepted baseline override materialization failed byte verification.')
    override={'kind':'executionOverride','sourcePath':EXCLUDED,'artifactPath':'target/phase11-build/accepted-phase4/Phase4AdversarialSuite.scala','acceptedHead':head,'gitBlob':blob,'bytes':len(baseline),'sha256':sha(baseline),'mountTarget':'/workspace/'+EXCLUDED,'readOnly':True}
    paths=source_paths(root)
    files=[]
    for name in sorted(paths):
        path=root/name
        if not path.is_file() or path.is_symlink():
            raise SystemExit(f'Source input missing or not a plain file: {name}')
        raw=path.read_bytes(); files.append({'path':name,'bytes':len(raw),'sha256':sha(raw)})
    inventory={'capturedUtc':datetime.now(timezone.utc).isoformat(),'checkoutHead':head,'branch':branch,'fileCount':len(files),'files':files,'executionOverrides':[override]}
    inv=build/'source-input-hash-inventory.json'; inv.write_text(json.dumps(inventory,indent=2)+'\n',encoding='utf-8')

    # Run a real, read-only, resource-bounded Docker Git preflight against this checkout.
    docker_args=['docker','run','--rm','--pull=never','--network','none','--cpus','2','--memory','5g','--pids-limit','512','--read-only','--workdir','/workspace',
      '--mount',f'type=bind,source={root},target=/workspace,readonly','--env','GIT_DIR=/workspace/.git','--env','GIT_COMMON_DIR=/workspace/.git','--env','GIT_WORK_TREE=/workspace','--env','GIT_OPTIONAL_LOCKS=0',
      '--env','GIT_CONFIG_COUNT=1','--env','GIT_CONFIG_KEY_0=safe.directory','--env','GIT_CONFIG_VALUE_0=/workspace','--tmpfs','/tmp:rw,nosuid,size=16m',IMAGE,'timeout','--signal=TERM','--kill-after=30s','1200s','bash','-c',
      'set -eu; git --version; printf "topLevel="; git rev-parse --show-toplevel; printf "head="; git rev-parse HEAD; printf "branch="; git branch --show-current; if git diff --cached --quiet; then echo stagedDiff=empty; else echo stagedDiff=nonempty >&2; exit 23; fi']
    proc=subprocess.run(docker_args,cwd=root,capture_output=True,text=True)
    if proc.returncode: raise SystemExit(f'Bounded Docker Git preflight failed ({proc.returncode}): {proc.stderr.strip()}')
    result={}
    for line in proc.stdout.splitlines():
        if line.startswith('git version '): result['gitVersion']=line
        elif '=' in line:
            k,v=line.split('=',1); result[k]=v
    if result.get('topLevel')!='/workspace' or result.get('head')!=head or result.get('branch')!=branch or result.get('stagedDiff')!='empty':
        raise SystemExit('Docker Git preflight did not match actual current HEAD, branch, and empty staged diff.')
    receipt={'capturedUtc':datetime.now(timezone.utc).isoformat(),'containerImage':IMAGE,'dockerArgv':docker_args,'result':result,'stdout':proc.stdout}
    pf=build/'git-env-preflight.json'; pf.write_text(json.dumps(receipt,indent=2)+'\n',encoding='utf-8')

    if a.include_datasets:
        old_manifest=json.loads((root/P7_ROOT/'canonical-dataset-inputs/input-manifest.json').read_text(encoding='utf-8'))
        outdir=build/'canonical-dataset-inputs'; outdir.mkdir(parents=True,exist_ok=True)
        actual_sources={row.get('sourcePath') for row in old_manifest['files']}
        if actual_sources != set(DATASETS):
            raise SystemExit(f'Accepted canonical dataset set changed: {sorted(actual_sources)}')
        for row in old_manifest['files']:
            source=row['sourcePath']
            git_bytes=run(root,'git','show',f'HEAD:{source}',capture_output=True).stdout
            expected=sha(git_bytes)
            if expected != row['headSha256'] or len(git_bytes) != row['headBytes']:
                raise SystemExit(f'Current Git dataset differs from accepted canonical bytes: {source}')
            prior=root/row['hostFixturePath']
            if not prior.is_file() or sha(prior.read_bytes()) != expected:
                raise SystemExit(f'Accepted Phase 7 canonical asset is missing or changed: {prior}')
            destination=outdir/Path(source).name; shutil.copyfile(prior,destination)
            if sha(destination.read_bytes()) != expected:
                raise SystemExit(f'Copied Phase 11 dataset failed hash verification: {destination}')
            row['hostFixturePath']=str(destination)
            row['sourcePath']=source
            row['containerTarget']='/workspace/'+source
            row['readOnly']=True
        old_manifest['sourceCommit']=head
        target_manifest=outdir/'input-manifest.json'; target_manifest.write_text(json.dumps(old_manifest,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'inventory':str(inv),'inventoryFiles':len(files),'gitPreflight':str(pf),'head':head,'branch':branch,'datasetsPrepared':a.include_datasets},indent=2))

if __name__=='__main__': main()
