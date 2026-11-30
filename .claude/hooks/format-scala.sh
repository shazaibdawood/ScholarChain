#!/usr/bin/env bash
set -u
py=$(command -v python 2>/dev/null || command -v python3 2>/dev/null || true)
[ -n "$py" ] || { echo 'Scala formatter unavailable: Python is required; report this limitation.' >&2; exit 0; }
payload=$(cat)
PAYLOAD="$payload" "$py" - <<'PY'
import json, os, re, shutil, subprocess, sys
from pathlib import Path
try:
    data=json.loads(os.environ.get('PAYLOAD',''))
    tool=data.get('tool_input',{})
    paths=[]
    if isinstance(tool,dict):
        for key in ('file_path','path'):
            if isinstance(tool.get(key),str): paths.append(tool[key])
        for key in ('patch','command'):
            patch=tool.get(key,'')
            if isinstance(patch,str): paths += re.findall(r'^\*\*\* (?:Add File|Update File|Move to): (.+)$',patch,re.M)
    paths=list(dict.fromkeys(p for p in paths if p.endswith(('.scala','.sbt')) and Path(p).is_file()))
    formatter=shutil.which('scalafmt')
    if paths and not formatter: print('Scala formatter unavailable: install the approved scalafmt before claiming formatting success.',file=sys.stderr)
    for path in paths if formatter else []:
        result=subprocess.run([formatter,'--quiet',path],check=False)
        if result.returncode: print('Scala formatter failed for '+path+'; report and repair it.',file=sys.stderr)
except Exception as exc: print('Scala formatter input/execution error: '+str(exc)+'; report this limitation.',file=sys.stderr)
PY
exit 0
