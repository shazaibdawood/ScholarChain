"""Produce a bounded, offline archive from native Hadoop and Spark exports."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from pathlib import Path

import batch_execution as protocol

MAX_SECONDS = 180
MAX_CONTROL = 1_048_576
CHUNK = 64 * 1024
REQUIRED_HADOOP_STAGES = (
    'normalize-dblp', 'normalize-openalex', 'normalize-crossref', 'normalize-orcid',
    'exact-identifiers', 'blocking', 'candidates', 'teams', 'graph-export')


def _time(started):
    if time.monotonic() - started > MAX_SECONDS:
        raise protocol.ProtocolError('native collection time bound exceeded')


def _walk_checked(root, started, files, total_bytes):
    """Return regular files beneath root while bounding dirs, files and bytes."""
    result = []
    for current, dirs, names in os.walk(root, followlinks=False):
        _time(started)
        dirs.sort(); names.sort()
        here = Path(current)
        for name in list(dirs):
            p = here / name
            if p.is_symlink() or protocol._is_reparse(p):
                raise protocol.ProtocolError('native reparse directory refused')
            files[0] += 1
            if files[0] > protocol.MAX_FILES:
                raise protocol.ProtocolError('native inventory entry bound exceeded')
        for name in names:
            p = here / name
            if p.is_symlink() or protocol._is_reparse(p) or not p.is_file():
                raise protocol.ProtocolError('native non-regular file refused')
            size = p.stat().st_size
            total_bytes[0] += size
            files[0] += 1
            if files[0] > protocol.MAX_FILES or total_bytes[0] > protocol.MAX_BYTES:
                raise protocol.ProtocolError('native inventory bound exceeded')
            result.append(p)
    return result


def _inventory_allowed(root, started):
    """Read only named controls and relation directories in the receipt contract."""
    controls = (
        'hadoop/summary.json', 'hadoop/input-manifest', 'configs/hadoop.conf',
        'configs/spark.json', 'spark/manifests/run.json',
        'spark/manifests/native-execution.json', 'steps/hadoop.json', 'steps/spark.json')
    paths = {}
    count, total = [0], [0]
    for rel in controls:
        path = _safe_native(root, rel)
        if path.exists():
            if path.is_symlink() or protocol._is_reparse(path) or not path.is_file():
                raise protocol.ProtocolError('native control is not a regular file')
            if path.stat().st_size > MAX_CONTROL:
                raise protocol.ProtocolError('native control document exceeds 1 MiB')
            count[0] += 1; total[0] += path.stat().st_size
            paths[rel] = path
    # Relation paths are fixed by the closed logical contract. Never enumerate root children.
    relation_dirs = {name for _, names in protocol.CONTRACTS.values() for name in names
                     if name not in ('manifests/run.json', 'load-manifests')}
    relation_dirs.add('load-manifests')
    for name in sorted(relation_dirs):
        rel = 'spark/load-manifests' if name == 'load-manifests' else 'spark/' + name
        directory = _safe_native(root, rel)
        if not directory.exists():
            continue
        if directory.is_symlink() or protocol._is_reparse(directory) or not directory.is_dir():
            raise protocol.ProtocolError('native relation path is not a regular directory')
        for path in _walk_checked(directory, started, count, total):
            paths[path.relative_to(root).as_posix()] = path
    if count[0] > protocol.MAX_FILES or total[0] > protocol.MAX_BYTES:
        raise protocol.ProtocolError('native inventory bound exceeded')
    return paths


def _hash_copy(src, dst, started, budget, expected):
    expected_size, expected_hash = expected
    h = hashlib.sha256(); size = 0
    dst.parent.mkdir(parents=True, exist_ok=True)
    with src.open('rb') as inp, dst.open('xb') as out:
        while True:
            _time(started)
            block = inp.read(CHUNK)
            if not block:
                break
            _time(started)
            size += len(block); budget[0] += len(block)
            if budget[0] > protocol.MAX_BYTES:
                raise protocol.ProtocolError('native copy byte bound exceeded')
            h.update(block); out.write(block)
        out.flush()
    digest = h.hexdigest()
    if size != expected_size or digest != expected_hash:
        raise protocol.ProtocolError('native source changed between fingerprint and copy')
    _time(started)
    return size, digest


def _hash_file(path, started, budget, limit=None):
    before = path.stat()
    if before.st_size > protocol.MAX_BYTES or (limit is not None and before.st_size > limit):
        raise protocol.ProtocolError('native input byte bound exceeded')
    h = hashlib.sha256(); size = 0
    with path.open('rb') as stream:
        while True:
            _time(started)
            block = stream.read(CHUNK)
            if not block:
                break
            size += len(block); budget[0] += len(block)
            if size > protocol.MAX_BYTES or budget[0] > protocol.MAX_BYTES:
                raise protocol.ProtocolError('native input byte bound exceeded')
            if limit is not None and size > limit:
                raise protocol.ProtocolError('native control document exceeds 1 MiB')
            h.update(block)
    after = path.stat()
    if size != before.st_size or after.st_size != before.st_size:
        raise protocol.ProtocolError('native source changed during fingerprint')
    _time(started)
    return size, h.hexdigest()


def _read_json(path, started):
    _time(started)
    if path.stat().st_size > MAX_CONTROL:
        raise protocol.ProtocolError('native control document exceeds 1 MiB')
    with path.open('rb') as stream:
        raw = stream.read(MAX_CONTROL + 1)
    _time(started)
    if len(raw) > MAX_CONTROL:
        raise protocol.ProtocolError('native control document exceeds 1 MiB')
    try:
        value = json.loads(raw.decode('utf-8'))
    except (UnicodeError, json.JSONDecodeError) as e:
        raise protocol.ProtocolError(f'invalid native JSON: {path.name}') from e
    if type(value) is not dict:
        raise protocol.ProtocolError(f'native JSON must be an object: {path.name}')
    return value


def _safe_native(root, rel):
    if not isinstance(rel, str) or not rel or '\\' in rel:
        raise protocol.ProtocolError('unsafe native path')
    p = Path(rel)
    if p.is_absolute() or any(x in ('', '.', '..') for x in p.parts):
        raise protocol.ProtocolError('unsafe native path')
    result = root
    for part in p.parts:
        result = result / part
        if result.is_symlink() or protocol._is_reparse(result):
            raise protocol.ProtocolError('native reparse point refused')
    return result


def _binding(doc):
    value = doc.get('nativeBinding') if isinstance(doc.get('nativeBinding'), dict) else doc.get('binding')
    if not isinstance(value, dict):
        raise protocol.ProtocolError('native execution binding absent')
    return value


def produce(native_root: Path, plan_path: Path, expected_plan_sha256: str,
            archive: Path, receipt: Path) -> dict:
    started = time.monotonic()
    original_root = Path(native_root).absolute()
    protocol._reject_reparse_ancestors(original_root)
    native_root = original_root.resolve(strict=True)
    if not native_root.is_dir() or not protocol._valid_hash(expected_plan_sha256):
        raise protocol.ProtocolError('invalid native root or expected plan digest')
    plan_file = protocol._regular(plan_path)
    if plan_file.stat().st_size > MAX_CONTROL:
        raise protocol.ProtocolError('plan exceeds 1 MiB')
    with plan_file.open('rb') as stream:
        plan_raw = stream.read(MAX_CONTROL + 1)
    if len(plan_raw) > MAX_CONTROL or hashlib.sha256(plan_raw).hexdigest() != expected_plan_sha256:
        raise protocol.ProtocolError('plan SHA-256 mismatch or size limit exceeded')
    try:
        plan = json.loads(plan_raw.decode('utf-8'))
    except (UnicodeError, json.JSONDecodeError) as e:
        raise protocol.ProtocolError('invalid plan JSON') from e
    if type(plan) is not dict or plan.get('schema') != 'scholarchain.native-batch-plan.v1':
        raise protocol.ProtocolError('unsupported plan schema')
    for dest in (archive, receipt):
        protocol._reject_reparse_ancestors(dest.parent)
        try:
            dest.resolve(strict=False).relative_to(native_root)
        except ValueError:
            pass
        else:
            raise protocol.ProtocolError('archive and receipt must be outside native evidence')

    # Inventory only allowlisted controls and contract-declared output directories.
    count, input_bytes, copy_bytes = [0], [0], [0]
    relative = _inventory_allowed(native_root, started)
    raw_bindings = [
        'hadoop/summary.json', 'hadoop/input-manifest', 'configs/hadoop.conf',
        'configs/spark.json', 'spark/manifests/run.json',
        'spark/manifests/native-execution.json', 'steps/hadoop.json', 'steps/spark.json'
    ]
    missing_required = [name for name in ('hadoop/input-manifest', 'configs/hadoop.conf', 'configs/spark.json')
                        if name not in relative]
    if missing_required:
        raise protocol.ProtocolError('required native binding file missing: ' + ', '.join(missing_required))
    # Summary and Spark manifests/steps may be absent after a known failed/cancelled
    # provider step. Keep absence explicit and produce an uncertain local archive.
    missing = [name for name in raw_bindings if name not in relative]
    input_path = relative['hadoop/input-manifest']
    hs = _read_json(relative['hadoop/summary.json'], started) if 'hadoop/summary.json' in relative else {}
    run = _read_json(relative['spark/manifests/run.json'], started) if 'spark/manifests/run.json' in relative else {}
    native = _read_json(relative['spark/manifests/native-execution.json'], started) if 'spark/manifests/native-execution.json' in relative else {}
    hb = _binding(hs) if hs else {}
    sb = native.get('binding', {})
    if 'binding' in native and not isinstance(sb, dict):
        raise protocol.ProtocolError('native execution binding malformed')
    if native and not sb:
        raise protocol.ProtocolError('native execution binding absent')

    stage_hashes = plan.get('stageConfigSha256')
    if not isinstance(stage_hashes, dict):
        raise protocol.ProtocolError('stage config hashes required')
    hashes = {}
    for stage, filename, binding in (('hadoop', 'configs/hadoop.conf', hb),
                                     ('spark', 'configs/spark.json', sb)):
        h = hashlib.sha256()
        with relative[filename].open('rb') as f:
            size = 0
            for block in iter(lambda: f.read(CHUNK), b''):
                _time(started); size += len(block)
                if size > MAX_CONTROL:
                    raise protocol.ProtocolError(f'{stage} config exceeds 1 MiB')
                h.update(block)
        hashes[stage] = h.hexdigest()
        evidence_present = bool(hs) if stage == 'hadoop' else bool(native)
        if stage_hashes.get(stage) != hashes[stage] or (evidence_present and binding.get('configSha256') != hashes[stage]):
            raise protocol.ProtocolError(f'{stage} raw config hash mismatch')
    input_size, input_hash = _hash_file(input_path, started, [0], MAX_CONTROL)
    if input_size > MAX_CONTROL or input_hash != plan.get('inputRawManifestSha256'):
        raise protocol.ProtocolError('raw input manifest bound or plan hash mismatch')
    for binding in (hb, sb):
        if not binding:
            continue
        if binding.get('inputManifestSha256') != input_hash:
            raise protocol.ProtocolError('native input manifest hash mismatch')
    identity = {k: plan.get(k) for k in ('runId', 'executionId')}
    if not all(isinstance(v, str) and v for v in identity.values()):
        raise protocol.ProtocolError('plan run and execution identity required')
    for binding in (hb, sb):
        if binding and any(binding.get(k) != v for k, v in identity.items()):
            raise protocol.ProtocolError('native run/execution identity mismatch')
    if (run and run.get('runId') != identity['runId']) or (native and native.get('runId') != identity['runId']):
        raise protocol.ProtocolError('run manifest identity mismatch')
    declared = plan.get('source') if isinstance(plan.get('source'), dict) else {}
    source_binding = hb or sb
    source = ({'sourceCommit': source_binding.get('sourceCommit'),
              'candidateSha256': source_binding.get('candidateSha256')} if source_binding else
              {'sourceCommit': declared.get('commit'), 'candidateSha256': declared.get('candidateSha256')})
    if source != {'sourceCommit': declared.get('commit'), 'candidateSha256': declared.get('candidateSha256')}:
        raise protocol.ProtocolError('source declaration mismatch')
    for key in ('sourceCommit', 'candidateSha256', 'inputManifestSha256', 'executionId', 'runId'):
        if hb and sb and hb.get(key) != sb.get(key):
            raise protocol.ProtocolError(f'native binding mismatch: {key}')
    hadoop_jobs = hs.get('jobs')
    if not isinstance(hadoop_jobs, list):
        hadoop_jobs = []
    jobs_by_name = {}
    duplicate_hadoop_stages = set()
    for job in hadoop_jobs:
        if isinstance(job, dict) and isinstance(job.get('name'), str):
            name = job['name']
            if name in jobs_by_name:
                duplicate_hadoop_stages.add(name)
            jobs_by_name[name] = job
    unknown_hadoop_stages = any(
        not isinstance(job, dict) or job.get('name') not in REQUIRED_HADOOP_STAGES
        for job in hadoop_jobs)
    selected = plan.get('selectedRecordCount')
    dblp = jobs_by_name.get('normalize-dblp', {}).get('counters', {}).get('phase4', {}).get('INPUT_RECORDS')
    if type(selected) is not int or selected < 0:
        raise protocol.ProtocolError('selected record count must be a non-negative integer')
    hadoop_complete = (
        hs.get('status') in ('SUCCEEDED', 'COMPLETED')
        and set(jobs_by_name) == set(REQUIRED_HADOOP_STAGES)
        and not duplicate_hadoop_stages and not unknown_hadoop_stages
        and len({str(j.get('jobId')) for j in jobs_by_name.values()
                 if isinstance(j, dict) and isinstance(j.get('jobId'), (str, int))
                 and str(j.get('jobId'))}) == len(REQUIRED_HADOOP_STAGES)
        and all(isinstance(j.get('jobId'), (str, int)) and str(j.get('jobId'))
                and j.get('status') in ('SUCCEEDED', 'COMPLETED')
                for j in jobs_by_name.values()))
    if hadoop_complete and dblp != selected:
        raise protocol.ProtocolError('selected record count does not match normalize-dblp phase4 counter')

    step_ids = plan.get('expectedStepIDs')
    if not isinstance(step_ids, dict):
        raise protocol.ProtocolError('expected native step identities required')
    step_docs = {stage: _read_json(relative[f'steps/{stage}.json'], started)
                 if f'steps/{stage}.json' in relative else {} for stage in ('hadoop', 'spark')}
    for stage, doc in step_docs.items():
        if doc and doc.get('Step', {}).get('Id') != step_ids.get(stage):
            raise protocol.ProtocolError('step identity mismatch')

    fingerprint_budget = [0]
    native_fingerprints = []
    fingerprint_by_path = {}
    for rel, path in sorted(relative.items()):
        size, digest = _hash_file(path, started, fingerprint_budget)
        native_fingerprints.append({'path': rel, 'bytes': size, 'sha256': digest})
        fingerprint_by_path[rel] = (size, digest)
    fingerprint = hashlib.sha256(json.dumps({
        'planSha256': expected_plan_sha256,
        'native': native_fingerprints}, sort_keys=True,
        separators=(',', ':')).encode()).hexdigest()
    marker = archive / 'native-producer-binding.json'
    if archive.exists() or receipt.exists():
        if not archive.is_dir() or not receipt.is_file() or not marker.is_file():
            raise protocol.ProtocolError('partial or conflicting producer destination')
        if marker.stat().st_size > MAX_CONTROL:
            raise protocol.ProtocolError('producer archive marker exceeds 1 MiB')
        try:
            with marker.open('rb') as stream:
                marker_raw = stream.read(MAX_CONTROL + 1)
            if len(marker_raw) > MAX_CONTROL:
                raise protocol.ProtocolError('producer archive marker exceeds 1 MiB')
            prior = json.loads(marker_raw.decode('utf-8'))
        except (OSError, UnicodeError, json.JSONDecodeError) as e:
            raise protocol.ProtocolError('producer archive marker is corrupt') from e
        if prior != {'schema': 'scholarchain.native-producer-binding.v1', 'fingerprint': fingerprint}:
            raise protocol.ProtocolError('native inputs or plan changed since archive production')
        _time(started)
        verified = protocol.archive_receipt(archive, receipt)
        _time(started)
        if json.loads(receipt.read_text(encoding='utf-8')) != verified:
            raise protocol.ProtocolError('existing receipt failed archive verification')
        return verified
    archive.mkdir(parents=True)
    marker.write_text(json.dumps({'schema': 'scholarchain.native-producer-binding.v1',
                                  'fingerprint': fingerprint}, sort_keys=True), encoding='utf-8')
    raw_root = archive / 'native'
    raw_rows = []
    for rel, src in sorted(relative.items()):
        size, sha = _hash_copy(src, raw_root / rel, started, copy_bytes, fingerprint_by_path[rel])
        raw_rows.append({'path': rel, 'bytes': size, 'sha256': sha})
    (archive / 'counters').mkdir(); (archive / 'output').mkdir()
    (archive / 'raw-native-index.json').write_text(json.dumps(
        {'schema': 'scholarchain.native-raw-inventory.v1', 'files': raw_rows},
        sort_keys=True, indent=2) + '\n', encoding='utf-8')
    # Receipt compatibility: retain the raw manifest in its historical location.
    shutil.copyfile(raw_root / 'hadoop/input-manifest', archive / 'raw-input-manifest.bin')
    envelope = {'schema': 'scholarchain.native-input-manifest-envelope.v1',
                'approvedRawManifestSha256': input_hash, 'rawManifestPath': 'raw-input-manifest.bin',
                'nativeEvidence': raw_rows}
    (archive/'input-manifest.json').write_text(json.dumps(envelope, sort_keys=True), encoding='utf-8')
    config_capsule = {'schema':'scholarchain.native-config-capsule.v1','stageConfigSha256':hashes}
    (archive/'config.json').write_text(json.dumps(config_capsule, sort_keys=True), encoding='utf-8')
    if hashlib.sha256((archive/'config.json').read_bytes()).hexdigest() != plan.get('configGlobalSha256'):
        raise protocol.ProtocolError('global config capsule hash mismatch')
    (archive/'source-manifest.json').write_text(json.dumps(source, sort_keys=True), encoding='utf-8')

    actual = []
    app_id = native.get('applicationId')
    if isinstance(app_id, str) and app_id:
        actual.append({'jobId':app_id,'kind':'SPARK_APPLICATION','state':native.get('state','UNKNOWN'),
                       'executionId':identity['executionId'],'runId':identity['runId']})
    for job in hs.get('jobs', []):
        if isinstance(job, dict) and job.get('jobId') and job.get('status') != 'NOT_SUBMITTED':
            actual.append({'jobId':str(job['jobId']),'kind':'HADOOP_JOB','state':job.get('status','UNKNOWN'),
                           'executionId':identity['executionId'],'runId':identity['runId']})
    uncertain_spark_action = False
    spark_action_outcomes = []
    for action in native.get('actions', []):
        if not isinstance(action, dict): continue
        ids, states = action.get('jobIds', []), action.get('jobStates', [])
        if not isinstance(ids, list) or not isinstance(states, list):
            uncertain_spark_action = True
            continue
        action_state = action.get('state', 'UNKNOWN')
        if action_state not in ('SUCCEEDED', 'COMPLETED', 'FAILED', 'CANCELLED',
                                'RUNNING', 'PENDING', 'PARTIAL'):
            uncertain_spark_action = True
        if len(ids) != len(states):
            uncertain_spark_action = True
        if any(not isinstance(state, str) or state not in
               ('SUCCEEDED', 'COMPLETED', 'FAILED', 'CANCELLED', 'RUNNING', 'PENDING', 'PARTIAL')
               for state in states):
            uncertain_spark_action = True
        for i, jobid in enumerate(ids):
            actual.append({'jobId':str(jobid),'kind':'SPARK_JOB','state':states[i] if i < len(states) else 'UNCERTAIN',
                           'executionId':identity['executionId'],'runId':identity['runId']})
        state = action.get('state', 'UNCERTAIN')
        spark_action_outcomes.append(state if state in
                                     ('FAILED', 'CANCELLED', 'PARTIAL', 'RUNNING', 'PENDING',
                                      'SUCCEEDED', 'COMPLETED') else 'UNCERTAIN')
    native_relations = native.get('relations', [])
    native_relations_by_name = {
        r.get('relation', r.get('name')): r for r in native_relations if isinstance(r, dict)
    } if isinstance(native_relations, list) else {}
    for relation in native_relations_by_name.values():
        ids, states = relation.get('jobIds', []), relation.get('jobStates', [])
        if not isinstance(ids, list) or not isinstance(states, list):
            continue
        for i, jobid in enumerate(ids):
            # Actions carry the same provider jobs. Add only IDs not already observed.
            if not any(row['jobId'] == str(jobid) for row in actual):
                actual.append({'jobId':str(jobid),'kind':'SPARK_JOB',
                               'state':states[i] if i < len(states) and isinstance(states[i], str) else 'UNCERTAIN',
                               'executionId':identity['executionId'],'runId':identity['runId']})
    for stage, raw in step_docs.items():
        step = raw.get('Step', {}); state = step.get('Status', {}).get('State')
        mapped = {'COMPLETED':'COMPLETED','FAILED':'FAILED','CANCELLED':'CANCELLED','RUNNING':'RUNNING','PENDING':'PENDING'}.get(state,'UNKNOWN')
        if isinstance(step.get('Id'), str) and step.get('Id'):
            actual.append({'jobId':step['Id'],'kind':'EMR_STEP','state':mapped,
                           'executionId':identity['executionId'],'runId':identity['runId']})

    hjobs = hs.get('jobs')
    if not isinstance(hjobs, list): hjobs = []
    aggregate_state = hs.get('status', 'UNKNOWN')
    observed_hadoop_states = [j.get('status') for j in hadoop_jobs if isinstance(j, dict)]
    pipeline_states = [aggregate_state]
    pipeline_states.extend(observed_hadoop_states)
    pipeline_states.extend(spark_action_outcomes)
    normalized_outcomes = []
    for state in pipeline_states:
        normalized_outcomes.append(state if state in
                                   ('FAILED', 'CANCELLED', 'UNCERTAIN', 'PARTIAL',
                                    'RUNNING', 'PENDING', 'SUCCEEDED', 'COMPLETED')
                                   else 'UNCERTAIN')
    if 'FAILED' in normalized_outcomes:
        pipeline_outcome = 'FAILED'
    elif 'CANCELLED' in normalized_outcomes:
        pipeline_outcome = 'CANCELLED'
    elif missing or uncertain_spark_action or 'UNCERTAIN' in normalized_outcomes:
        pipeline_outcome = 'UNCERTAIN'
    elif 'PARTIAL' in normalized_outcomes or 'RUNNING' in normalized_outcomes or 'PENDING' in normalized_outcomes:
        pipeline_outcome = 'PARTIAL'
    elif aggregate_state in ('SUCCEEDED', 'COMPLETED') and not hadoop_complete:
        pipeline_outcome = 'UNCERTAIN'
    elif all(state in ('SUCCEEDED', 'COMPLETED') for state in normalized_outcomes):
        pipeline_outcome = 'COMPLETE'
    else:
        pipeline_outcome = aggregate_state if aggregate_state in ('PARTIAL', 'UNCERTAIN') else 'UNCERTAIN'
    logical = []
    for jid, (contract, names) in protocol.CONTRACTS.items():
        row = {'id':jid,'contract':contract,'executionId':identity['executionId'],
               'state':'SUCCEEDED','physicalOutputs':[],'counters':{'records':0,'physicalBytes':0}}
        for name in names:
            if jid == 11 and name == 'manifests/run.json':
                src = raw_root/'spark/manifests/run.json'
                if src.is_file():
                    relpath='output/spark/manifests/run.json'
                    target=archive/relpath
                    _hash_copy(src, target, started, copy_bytes,
                               fingerprint_by_path['spark/manifests/run.json'])
                    row['physicalOutputs'].append({'logical':name,'path':relpath,'bytes':target.stat().st_size,
                                                   'sha256':hashlib.sha256(target.read_bytes()).hexdigest()})
                    row['counters']['physicalBytes'] += target.stat().st_size
                else: row['state']='PARTIAL'
                continue
            base_rel = 'spark/load-manifests' if jid == 11 and name == 'load-manifests' else 'spark/'+name
            srcdir = _safe_native(native_root, base_rel)
            if not srcdir.is_dir():
                row['state']='PARTIAL'; continue
            files = _walk_checked(srcdir, started, [0], [0])
            if not files:
                row['state']='PARTIAL'; continue
            for src in files:
                relative_path = src.relative_to(native_root).as_posix()
                outpath = 'output/' + relative_path
                target = archive / outpath
                if not target.exists():
                    _hash_copy(src, target, started, copy_bytes, fingerprint_by_path[relative_path])
                item = next(r for r in raw_rows if r['path'] == relative_path)
                row['physicalOutputs'].append({'logical':name,'path':outpath,'bytes':item['bytes'],'sha256':item['sha256']})
                row['counters']['physicalBytes'] += item['bytes']
            if jid != 11 or name != 'load-manifests':
                relrow = next((r for r in run.get('relations', []) if isinstance(r, dict) and r.get('relation', r.get('name')) == name), None)
                native_relrow = native_relations_by_name.get(name)
                if relrow is None or native_relrow is None or native_relrow.get('state') not in ('SUCCEEDED','COMPLETED'):
                    row['state']=(native_relrow.get('state', 'UNCERTAIN') if native_relrow else 'UNCERTAIN')
                    if row['state'] not in ('SUCCEEDED','COMPLETED','FAILED','CANCELLED','RUNNING','PENDING','PARTIAL','UNKNOWN'):
                        row['state']='UNCERTAIN'
                else:
                    count = relrow.get('count')
                    if type(count) is int and count >= 0:
                        row['counters']['records'] += count
        if any(j.get('status') not in ('SUCCEEDED','COMPLETED') for j in hjobs if isinstance(j, dict)):
            statuses=[j.get('status') for j in hjobs if isinstance(j, dict) and j.get('status') not in ('SUCCEEDED','COMPLETED')]
            row['state']=statuses[0] if statuses and statuses[0] in ('FAILED','CANCELLED','RUNNING','PENDING','PARTIAL') else 'UNCERTAIN'
        (archive/'counters'/f'{jid}.json').write_text(json.dumps({'counters':row['counters']}), encoding='utf-8')
        logical.append(row)
    observations={'runId':identity['runId'],'executionId':identity['executionId'],
      'inputManifestSha256':hashlib.sha256((archive/'input-manifest.json').read_bytes()).hexdigest(),
      'configSha256':hashlib.sha256((archive/'config.json').read_bytes()).hexdigest(),
      'sourceSha256':hashlib.sha256((archive/'source-manifest.json').read_bytes()).hexdigest(),
      'jobs':logical,'actualJobs':actual,
      'pipelineOutcome':pipeline_outcome,
      'missingNativeObservations':missing,
      **({'hadoopNativeSummarySha256':hashlib.sha256((raw_root/'hadoop/summary.json').read_bytes()).hexdigest()}
         if 'hadoop/summary.json' in relative else {}),
      'hadoopNativeSummary':hs}
    (archive/'observations.json').write_text(json.dumps(observations,sort_keys=True),encoding='utf-8')
    _time(started)
    result = protocol.archive_receipt(archive, receipt)
    _time(started)
    return result


def main(argv=None):
    p=argparse.ArgumentParser(description='Produce an offline receipt from native exports; never submits work')
    sub=p.add_subparsers(dest='command',required=True); sub.add_parser('submit')
    q=sub.add_parser('produce'); q.add_argument('--native-root',required=True,type=Path); q.add_argument('--plan',required=True,type=Path)
    q.add_argument('--expected-plan-sha256',required=True); q.add_argument('--archive',required=True,type=Path); q.add_argument('--receipt',required=True,type=Path)
    a=p.parse_args(argv)
    try:
        if a.command=='submit': protocol.refuse_submission()
        r=produce(a.native_root,a.plan,a.expected_plan_sha256,a.archive,a.receipt)
        print(json.dumps({'status':r['status'],'trust':r['trust'],'receipt':str(a.receipt)})); return 0
    except (protocol.ProtocolError, OSError, ValueError, KeyError, TypeError) as e:
        print(f'ERROR: {e}',file=sys.stderr); return 2
if __name__=='__main__': raise SystemExit(main())
