#!/usr/bin/env bash
set -euo pipefail
# Preparation mode explicitly reports pending Git modes for untracked hooks.
# VALIDATE_AGENT_FILES_MODE=strict fails closed until every hook is indexed 100755.
py=$(command -v python 2>/dev/null || command -v python3 2>/dev/null || true)
[ -n "$py" ] || { echo 'validate-agent-files.sh: Python is required; refusing closed' >&2; exit 2; }
"$py" - <<'PY'
from pathlib import Path
import json, os, re, stat, subprocess, sys
def fail(message): print("validate-agent-files.sh: " + message,file=sys.stderr); raise SystemExit(2)
expected={'factory-engineer','build-engineer','domain-engineer','dataset-engineer','hadoop-engineer','entity-resolution-engineer','spark-engineer','storage-engineer','rag-engineer','service-engineer','test-engineer','code-reviewer','infra-engineer','deploy-engineer','experiment-engineer','documentation-engineer','incident-responder','dependency-updater'}
labels=['STATUS','OWNER','WORK ORDER','FILES CREATED','FILES MODIFIED','COMMANDS RUN','TEST RESULTS','VALIDATION RESULTS','ASSUMPTIONS','RISKS','MANUAL ACTION REQUIRED','BLOCKED-ON OWNER','BLOCKED-ON EVIDENCE','NEXT GATE']
generic=['Role and routing','Laws and ordered procedure','Refusal and verification','Report contract']; factory=['Role and authority','Non-negotiable laws','Ordered procedure','Refuse and route','Platform and human authority','Report contract']; allowed={'Read','Grep','Glob','Write','Edit','Bash'}
root=Path('.claude/agents'); names=set()
if not root.is_dir(): fail('missing .claude/agents')
for path in sorted(root.glob('*.md')):
    try: text=path.read_text(encoding='utf-8')
    except Exception as exc: fail(f'cannot read {path}: {exc}')
    fm=re.match(r'^---\nname:\s*([^\n]+)\ndescription:\s*([^\n]+)\ntools:\s*([^\n]+)\n---\n',text)
    if not fm: fail(f'bad frontmatter: {path}')
    name,desc,tools_text=(x.strip() for x in fm.groups()); tools=[x.strip() for x in tools_text.split(',')]
    if not desc or not tools or any(not x or x not in allowed for x in tools) or len(set(tools))!=len(tools): fail(f'invalid explicit tools in {path}')
    if name in names: fail(f'duplicate role name: {name}')
    names.add(name); needed=factory if name=='factory-engineer' else generic; headings=re.findall(r'^## (.+)$',text,re.M)
    if any(s not in headings for s in needed): fail(f'missing required section in {path}')
    if [headings.index(s) for s in needed] != sorted(headings.index(s) for s in needed): fail(f'required sections out of order in {path}')
    procedure=text[text.index('## '+needed[1]):]
    if not re.search(r'(?m)^1\. ',procedure) or not re.search(r'(?m)^5\. ',procedure): fail(f'ordered procedure must include numbered steps 1 through 5: {path}')
    report=text[text.index('## Report contract'):]
    missing=[label for label in labels if not re.search(rf'\b{re.escape(label)}:',report)]
    if missing: fail(f'missing report labels in {path}: {missing}')
    if name=='code-reviewer' and (not tools or any(x not in {'Read','Grep','Glob'} for x in tools)): fail('code-reviewer requires an explicit read-only tools declaration')
if names != expected: fail(f'role set mismatch: expected {sorted(expected)}, found {sorted(names)}')
def load_json(path):
    try: return json.loads(Path(path).read_text(encoding='utf-8'))
    except Exception as exc: fail(f'invalid JSON {path}: {exc}')
settings=load_json('.claude/settings.json'); load_json('.mcp.json'); hooks=settings.get('hooks',{})
for phase,script in [('PreToolUse','guard-dangerous.sh'),('PostToolUse','format-scala.sh')]:
    if script not in json.dumps(hooks.get(phase,'')): fail(f'{phase} wiring missing {script}')
stop=json.dumps(hooks.get('Stop',''))
for script in ('verify-tests-ran.sh','validate-agent-files.sh'):
    if script not in stop: fail(f'Stop wiring missing {script}')
pending=[]; fs_pending=[]; fs_unavailable=(os.name == 'nt')
for script in ('guard-dangerous.sh','format-scala.sh','verify-tests-ran.sh','validate-agent-files.sh'):
    path=Path('.claude/hooks')/script
    if not path.is_file(): fail(f'missing hook: {path}')
    # Native Windows has no reliable POSIX executable bit. Git's indexed
    # 100755 mode below is the acceptance check; do not reject valid Windows
    # worktrees based on Python's emulated NTFS mode bits.
    if not fs_unavailable and not (path.stat().st_mode & stat.S_IXUSR): fs_pending.append(str(path))
    key=f'.claude/hooks/{script}'; listing=subprocess.run(['git','ls-files','--stage','--',key],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,check=False)
    if listing.returncode: fail('Git mode check failed: '+listing.stderr.strip())
    if not listing.stdout.strip(): pending.append(key)
    elif listing.stdout.split()[0] != '100755': fail(f'Git hook mode is {listing.stdout.split()[0]}, expected 100755: {key}')
mode=os.environ.get('VALIDATE_AGENT_FILES_MODE','preparation')
if mode not in ('preparation','strict'): fail('VALIDATE_AGENT_FILES_MODE must be preparation or strict')
if pending:
    message='Git executable modes pending (untracked): '+', '.join(pending)
    if mode=='strict': fail(message+'; strict acceptance cannot pass')
    print('PREPARATION: '+message,file=sys.stderr)
if fs_pending:
    message='filesystem executable bits pending: '+', '.join(fs_pending)
    if mode=='strict': fail(message+'; strict acceptance cannot pass')
    print('PREPARATION: '+message,file=sys.stderr)
if fs_unavailable:
    print('PREPARATION: native Windows POSIX filesystem execute bits are unavailable; strict acceptance relies on Git 100755 modes',file=sys.stderr)
print(f'validated {len(names)} role files, settings JSON, MCP JSON, hook wiring, and hook presence ({mode} mode)')
PY
