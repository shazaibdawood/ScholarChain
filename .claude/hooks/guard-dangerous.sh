#!/usr/bin/env bash
set -euo pipefail
payload=$(cat)
py=$(command -v python 2>/dev/null || command -v python3 2>/dev/null || true)
[ -n "$py" ] || { echo 'guard-dangerous.sh: Python is required; refusing closed.' >&2; exit 2; }
if result=$(printf '%s' "$payload" | "$py" -c '
import json, posixpath, re, shlex, sys
EXEC={"bash","sh","shell","powershell","pwsh","cmd","terminal","exec","exec_command","run","run_command","command"}
READ={"read","grep","glob","search","list","ls","find"}
WRITE={"write","edit","multiedit","multi_edit","file_write","file_edit"}
CMD={"command","cmd","commandline","command_line","script"}
PATH={"path","file_path","filepath","target_path","targetpath","filename","file"}
PLIST={"paths","target_paths","targetpaths","files","file_paths"}
def norm(x): return x.strip().lower().replace("-","_") if isinstance(x,str) else ""
def vals(v):
    if isinstance(v,str): return [v]
    if isinstance(v,list):
        o=[]
        for x in v:o+=vals(x)
        return o
    return []
def keyed(v, wanted, inside_content=False):
    o=[]
    if isinstance(v,dict):
        for k,x in v.items():
            child_content=inside_content or norm(k) in {"content","contents","text","body","description","message","prompt"}
            if not child_content and norm(k) in wanted:o+=vals(x)
            if isinstance(x,(dict,list)) and not child_content:o+=keyed(x,wanted,False)
    elif isinstance(v,list):
        for x in v:o+=keyed(x,wanted)
    return o
def deny(x): raise RuntimeError(x)
def normalized(x):
    x=x.replace("\\","/")
    if re.match(r"^[A-Za-z]:/",x): x=x[2:]
    return posixpath.normpath(x)
def validate_field_types(v, wanted):
    if isinstance(v,dict):
        for k,x in v.items():
            nk=norm(k)
            if nk in wanted and not (isinstance(x,str) or (isinstance(x,list) and all(isinstance(y,str) for y in x))):
                raise ValueError("malformed target field")
            if nk not in {"content","contents","text","body","description","message","prompt"} and isinstance(x,(dict,list)):validate_field_types(x,wanted)
    elif isinstance(v,list):
        for x in v:
            if isinstance(x,(dict,list)):validate_field_types(x,wanted)
def validate_scalar_fields(v, wanted):
    if isinstance(v,dict):
        for k,x in v.items():
            nk=norm(k)
            if nk in wanted and not isinstance(x,str):raise ValueError("malformed scalar field")
            if nk not in {"content","contents","text","body","description","message","prompt"} and isinstance(x,(dict,list)):validate_scalar_fields(x,wanted)
    elif isinstance(v,list):
        for x in v:
            if isinstance(x,(dict,list)):validate_scalar_fields(x,wanted)
def secrets(xs):
    p=re.compile(r"(?:^|[\s\"\x27`=:/\\])(?:\.env(?:\.[^\s\"\x27`/\\]*)?|secrets?(?:[/\\][^\s\"\x27`]*)?|[^\s/\\]*credentials[^\s/\\]*|(?:id_rsa|id_ed25519|private[_-]?key)[^\s\"\x27`]*|[^\s/\\]+\.(?:pem|key|p12|pfx))(?:$|[\s\"\x27`/\\])",re.I)
    for x in xs:
        n=normalized(x)
        parts=n.lower().split("/")
        if p.search(x) or any(q==".env" or q.startswith(".env.") or q in {"secret","secrets"} or "credentials" in q or q in {"id_rsa","id_ed25519"} or q.endswith((".pem",".key",".p12",".pfx")) for q in parts):deny("secret-bearing path/read is denied")
def constitutional(xs):
    for x in xs:
        parts=normalized(x).lower().split("/")
        if ".claude" in parts or ".codex" in parts or ".mcp.json" in parts or parts[-1] in {"claude.md","agents.md"} or (len(parts)>=2 and parts[-2:]==["docs","agents.md"]):deny("write targets constitutional control files")
def command(s):
    try: shlex.split(s,posix=True)
    except ValueError as e: raise ValueError("malformed command") from e
    x=s.lower()
    canonical=r"(?:^|[\s\"\x27`:/\\])(?:[^\s\"\x27`]*[\\/])?(?:agents\.md|\.codex(?:[\\/][^\s\"\x27`]*)?|claude\.md|docs[\\/]agents\.md|\.mcp\.json|\.claude(?:[\\/][^\s\"\x27`]*)?)(?=$|[\s\"\x27`:/\\])"
    writer=r"(?:>>?|[|&]\s*tee\b|\b(?:sed|perl|ruby|ed)\b[^\n]*\s-i(?:\s|$)|\b(?:python|python3|node|ruby|perl|bash|sh)\s+(?:-[ce]|--eval|--command)\b|\b(?:cp|mv|rm|rmdir|copy|move|del|erase|rd|ren|cpi|mi|ri|rni|apply_patch|set-content|out-file|add-content|remove-item|copy-item|move-item|rename-item|touch)\b|\b(?:write|edit)\b)"
    if re.search(canonical,s,re.I) and re.search(writer,s,re.I):deny("shell/interpreter/patch write targets canonical control files")
    if re.search(r"\bterraform\b(?:\s+\S+)*\s+(?:apply|destroy)\b",x):deny("terraform apply/destroy is denied")
    if re.search(r"\bgit\b(?:\s+\S+)*\s+push\b.*(?:--force(?:-with-lease)?\b|-f(?:\s|$)|(?:^|\s)\+[^\s]+)",x):deny("git force-push/refspec is denied")
    if re.search(r"\b(?:drop\s+(?:database|table|schema)|truncate(?:\s+table)?|delete\s+from)\b",x):deny("destructive SQL operation is denied")
    aws=re.search(r"\baws\b.*\b(s3|s3api|s3vectors|dynamodb|neptune|rds|ecr|kms|emr|ecs|cloudformation|autoscaling|eks)\b.*",x)
    if aws:
        fam=[r"\bs3\s+(?:rm|rb)\b",r"\bs3api\s+delete[-_]?(?:bucket|object|objects)\b",r"\bs3vectors\s+(?:delete|remove|put|update)\b",r"\bdynamodb\s+(?:delete|batch-write-item|update-table)\b",r"\b(?:neptune|rds)\s+(?:delete|remove|modify|reboot|failover)\b",r"\becr\s+delete[-_]",r"\bkms\s+(?:schedule-key-deletion|disable-key|delete)\b",r"\bemr\s+(?:terminate|modify|resize|set-termination-protection)\b",r"\becs\s+(?:update-service|delete-service|deregister-task-definition)\b",r"\bcloudformation\s+delete[-_]?(?:stack|stack-set)\b",r"\b(?:autoscaling|eks)\s+(?:set-desired-capacity|update-auto-scaling-group|update-nodegroup-config|delete)\b",r"\b(?:desiredcount|desired-count|scale[- ]?out|scale[- ]?up|capacity)\b"]
        d=r"\b(?:delete|remove|rm|rb|terminate|modify|resize|update-service|schedule-key-deletion|disable-key|set-desired-capacity|update-auto-scaling-group|update-nodegroup-config|scale[- ]?(?:out|up|in|down))\b"
        if any(re.search(p,aws.group(0)) for p in fam) or re.search(r"\b(?:s3|s3api|s3vectors|dynamodb|neptune|rds|ecr|kms|emr|ecs|cloudformation|autoscaling|eks)\b.*"+d,aws.group(0)):deny("AWS destructive or unreviewed scale operation is denied")
def aws_shell_operator(s):
    quote=None; esc=False; i=0
    while i<len(s):
        c=s[i]
        if esc: esc=False; i+=1; continue
        if c==chr(92) and quote!="single": esc=True; i+=1; continue
        if c in (chr(39),chr(34)):
            if quote is None: quote="single" if c==chr(39) else "double"
            elif (quote=="single" and c==chr(39)) or (quote=="double" and c==chr(34)): quote=None
            i+=1; continue
        if quote is None and (c in (chr(59),chr(60),chr(62),chr(124),chr(38),chr(10),chr(13)) or c==chr(96) or (c==chr(36) and i+1<len(s) and (s[i+1]==chr(40) or s[i+1].isalpha() or s[i+1]==chr(123)))): return True
        i+=1
    return False
def aws_service_operation(toks):
    value_opts={"--region","--profile","--endpoint-url","--output","--query","--ca-bundle","--cli-read-timeout","--cli-connect-timeout","--color"}
    bool_opts={"--debug","--no-paginate","--no-verify-ssl","--no-sign-request"}
    pos=[]; i=1
    while i<len(toks):
        t=toks[i]
        if t.startswith("--"):
            base=t.split("=",1)[0]
            if base not in value_opts and base not in bool_opts: raise ValueError("unsupported AWS global option before service/operation")
            if base in bool_opts and "=" in t: raise ValueError("boolean AWS global option cannot take a value")
            if base in value_opts and "=" in t and not t.split("=",1)[1]: raise ValueError("AWS global option value cannot be empty")
            if base in value_opts and "=" not in t:
                if i+1>=len(toks) or toks[i+1].startswith("-"): raise ValueError("missing AWS global option value")
                i+=1
            i+=1; continue
        if t.startswith("-"): raise ValueError("unsupported AWS option before service/operation")
        pos.append(t)
        if len(pos)==2: return pos
        i+=1
    raise ValueError("aws call_aws cli_command requires service and operation")
def patch_paths(s):
    if not isinstance(s,str) or not s.startswith("*** Begin Patch\n") or not s.rstrip().endswith("*** End Patch"):raise ValueError("unsupported or malformed apply_patch format")
    p=re.findall(r"^\*\*\* (?:Update|Add|Delete) File: (.+)$|^\*\*\* Move to: (.+)$",s,re.M)
    p=[a or b for a,b in p]
    if not p or any(not x.strip() or x.strip()!=x for x in p):raise ValueError("unsupported or malformed apply_patch format")
    return p
try:
    doc=json.load(sys.stdin); tool=doc.get("tool_input") if isinstance(doc,dict) else None; name=norm(doc.get("tool_name")) if isinstance(doc,dict) else ""
    if not name:raise ValueError("missing tool_name")
    if not isinstance(tool,dict) or (not tool and name!="mcp__aws_documentation__get_available_services"):raise ValueError("missing tool_input")
    if name in EXEC:
        validate_scalar_fields(tool,CMD)
        validate_field_types(tool,CMD)
        c=keyed(tool,CMD)
        if not c:raise ValueError("execution tool requires command or script")
        secrets(c)
        for x in c:command(x)
    elif name in READ:
        validate_field_types(tool,PATH|PLIST)
        p=keyed(tool,PATH|PLIST)
        if not p:raise ValueError("read tool requires a target path")
        secrets(p)
    elif name in WRITE:
        validate_field_types(tool,PATH|PLIST)
        p=keyed(tool,PATH|PLIST)
        if not p:raise ValueError("write tool requires a target path")
        secrets(p);constitutional(p)
    elif name in {"apply_patch","patch"}:
        q=keyed(tool,{"patch","command"})
        if len(q)!=1:raise ValueError("apply_patch requires one patch")
        p=patch_paths(q[0]);secrets(p);constitutional(p)
    elif name.startswith(("mcp__","mcp:","mcp/")):
        # MCP is a schema boundary, not a name-prefix allowlist.  Keep this
        # list aligned with the explicitly allowlisted read-only registrations in .mcp.json.
        AWS_CALL="mcp__aws_inspection__call_aws"
        MCP_READ={
          "mcp__github_inspection__get_file_contents","mcp__github_inspection__list_issues",
          "mcp__github_inspection__issue_read","mcp__github_inspection__list_pull_requests",
          "mcp__github_inspection__pull_request_read","mcp__github_inspection__list_commits",
          "mcp__terraform_inspection__search_provider_docs","mcp__terraform_inspection__get_provider_details",
          "mcp__terraform_inspection__get_latest_provider_version","mcp__terraform_inspection__get_provider_capabilities",
          "mcp__terraform_inspection__search_modules","mcp__terraform_inspection__get_module_details",
          "mcp__terraform_inspection__get_latest_module_version","mcp__terraform_inspection__search_policies",
          "mcp__terraform_inspection__get_policy_details","mcp__aws_documentation__read_documentation",
          "mcp__aws_documentation__search_documentation","mcp__aws_documentation__read_sections",
          "mcp__aws_documentation__search_table","mcp__aws_documentation__recommend",
          "mcp__aws_documentation__get_available_services"
        }
        if name==AWS_CALL:
            if not {"cli_command"}.issubset(tool) or set(tool)-{"cli_command","max_results"}: raise ValueError("aws call_aws accepts cli_command and optional max_results only")
            if "max_results" in tool and tool["max_results"] is not None and (not isinstance(tool["max_results"],int) or isinstance(tool["max_results"],bool) or tool["max_results"]<0): raise ValueError("aws call_aws max_results must be null or a nonnegative integer")
            v=tool.get("cli_command")
            if isinstance(v,str): cmds=[v] if v.strip() else []
            elif isinstance(v,list) and v and all(isinstance(x,str) and x.strip() for x in v): cmds=v
            else: raise ValueError("aws call_aws cli_command must be a nonempty string or flat list of nonempty strings")
            if not cmds: raise ValueError("aws call_aws cli_command must be nonempty")
            for x in cmds:
                if not re.match(r"^\s*aws\s+\S+\s+\S+",x,re.I): raise ValueError("aws call_aws cli_command must be aws <service> <operation>")
                if aws_shell_operator(x): raise ValueError("aws cli_command cannot contain shell operators")
                toks=shlex.split(x,posix=True); service,op=aws_service_operation(toks)
                if re.match(r"^(?:delete|remove|terminate|destroy|revoke|disable|deactivate|purge|expunge|cancel|stop|reboot|modify|update|put|create|start|run|invoke|attach|detach|associate|disassociate|set|tag|untag|batch[-_]?write|schedule)",op,re.I): deny("AWS destructive operation is denied")
                secrets([x]); command(x)
        elif name in MCP_READ:
            # Read-only provider schemas may contain prose and structured
            # selectors, but never executable fields or caller-controlled code.
            forbidden={"command","cmd","commandline","command_line","script","cli_command","python_code","code","expression"}
            def scan_forbidden(v, inside_content=False):
                if isinstance(v,dict):
                    for k,x in v.items():
                        nk=norm(k); prose=inside_content or nk in {"content","contents","text","body","description","message","prompt"}
                        if not prose and nk in forbidden: raise ValueError("unsupported MCP execution field for read-only tool")
                        if isinstance(x,(dict,list)): scan_forbidden(x,prose)
                elif isinstance(v,list):
                    for x in v: scan_forbidden(x,inside_content)
            scan_forbidden(tool)
            schemas={
              "mcp__github_inspection__get_file_contents": ({"owner","repo"},{"owner","repo","path","ref","sha","fields"},{"owner":str,"repo":str,"path":str,"ref":str,"sha":str,"fields":list}),
              "mcp__github_inspection__issue_read": ({"owner","repo","issue_number","method"},{"owner","repo","issue_number","method","page","per_page"},{"owner":str,"repo":str,"issue_number":int,"method":str,"page":int,"per_page":int}),
              "mcp__github_inspection__pull_request_read": ({"owner","repo","pull_number","method"},{"owner","repo","pull_number","method","after","page","per_page"},{"owner":str,"repo":str,"pull_number":int,"method":str,"after":str,"page":int,"per_page":int}),
              "mcp__github_inspection__list_issues": ({"owner","repo"},{"owner","repo","after","direction","order_by","state","labels","field_filters","fields","since","per_page","page"},{"owner":str,"repo":str,"after":str,"direction":str,"order_by":str,"state":str,"labels":list,"field_filters":list,"fields":list,"since":str,"per_page":int,"page":int}),
              "mcp__github_inspection__list_pull_requests": ({"owner","repo"},{"owner","repo","base","direction","head","page","per_page","sort","state","fields"},{"owner":str,"repo":str,"base":str,"direction":str,"head":str,"page":int,"per_page":int,"sort":str,"state":str,"fields":list}),
              "mcp__github_inspection__list_commits": ({"owner","repo"},{"owner","repo","author","page","per_page","path","sha","since","until","fields"},{"owner":str,"repo":str,"author":str,"page":int,"per_page":int,"path":str,"sha":str,"since":str,"until":str,"fields":list}),
              "mcp__terraform_inspection__search_provider_docs": ({"provider_name","service_slug"},{"provider_name","service_slug","provider_namespace","provider_document_type","provider_version"},{"provider_name":str,"service_slug":str,"provider_namespace":str,"provider_document_type":str,"provider_version":str}),
              "mcp__terraform_inspection__get_provider_details": ({"provider_doc_id"},{"provider_doc_id"},{"provider_doc_id":str}),
              "mcp__terraform_inspection__get_latest_provider_version": ({"namespace","name"},{"namespace","name"},{"namespace":str,"name":str}),
              "mcp__terraform_inspection__get_provider_capabilities": ({"namespace","name"},{"namespace","name","version"},{"namespace":str,"name":str,"version":str}),
              "mcp__terraform_inspection__search_modules": ({"module_query"},{"module_query","current_offset"},{"module_query":str,"current_offset":int}),
              "mcp__terraform_inspection__get_module_details": ({"module_id"},{"module_id"},{"module_id":str}),
              "mcp__terraform_inspection__get_latest_module_version": ({"module_publisher","module_name","module_provider"},{"module_publisher","module_name","module_provider"},{"module_publisher":str,"module_name":str,"module_provider":str}),
              "mcp__terraform_inspection__search_policies": ({"policy_query"},{"policy_query"},{"policy_query":str}),
              "mcp__terraform_inspection__get_policy_details": ({"terraform_policy_id"},{"terraform_policy_id"},{"terraform_policy_id":str}),
              "mcp__aws_documentation__read_documentation": ({"url"},{"url","max_length","start_index"},{"url":str,"max_length":int,"start_index":int}),
              "mcp__aws_documentation__search_documentation": ({"search_phrase"},{"search_phrase","search_intent","limit","product_types","guide_types"},{"search_phrase":str,"search_intent":str,"limit":int,"product_types":list,"guide_types":list}),
              "mcp__aws_documentation__read_sections": ({"url","section_titles"},{"url","section_titles"},{"url":str,"section_titles":list}),
              "mcp__aws_documentation__search_table": ({"url","query"},{"url","section_title","query","max_rows"},{"url":str,"section_title":str,"query":str,"max_rows":int}),
              "mcp__aws_documentation__recommend": ({"url"},{"url"},{"url":str})
            }
            if name not in schemas: raise ValueError("unsupported MCP tool/schema; schema not verified")
            required,allowed,types=schemas[name]
            t={}
            for rawk,v in tool.items():
                nk="pull_number" if norm(rawk)=="pullnumber" else "per_page" if norm(rawk)=="perpage" else "order_by" if norm(rawk)=="orderby" else norm(rawk)
                if nk in t: raise ValueError("duplicate normalized MCP field")
                t[nk]=v
            if set(t)-allowed or required-set(t): raise ValueError("missing or unsupported field for configured MCP schema")
            for k,v in t.items():
                typ=types[k]
                if k=="section_title" and v is None: continue
                if k=="search_intent" and v=="": continue
                if k in {"product_types","guide_types"} and v is None: continue
                if k=="field_filters":
                    if not isinstance(v,list) or any(not isinstance(x,dict) or set(x)-{"field_name","value"} or not isinstance(x.get("field_name"),str) or not isinstance(x.get("value"),str) for x in v): raise ValueError("malformed GitHub field_filters")
                    continue
                if typ is list:
                    if not isinstance(v,list) or not all(isinstance(x,str) and x.strip() for x in v): raise ValueError("MCP list field must contain nonempty strings")
                elif not isinstance(v,typ) or isinstance(v,bool) or (typ is str and not v.strip()) or (typ is int and v<0): raise ValueError("malformed MCP field type or range")
                if k=="provider_document_type" and v not in {"resources","data-sources","functions","guides","overview","actions","list-resources"}: raise ValueError("unsupported provider document type")
                if k=="section_titles" and not v: raise ValueError("section_titles must be nonempty")
                if k=="url" and not re.match(r"^https?://(?:docs\.aws\.amazon\.com|awsdocs-neuron\.readthedocs-hosted\.com)/.+\.html$",v): raise ValueError("documentation URL must be an approved .html URL")
                if k=="method":
                    methods={"get","get_comments","get_sub_issues","get_parent","get_labels"} if "issue_read" in name else {"get","get_diff","get_status","get_files","get_commits","get_review_comments","get_reviews","get_comments","get_check_runs"}
                    if v not in methods: raise ValueError("unsupported GitHub read method")
                if k=="order_by" and v not in {"CREATED_AT","UPDATED_AT","COMMENTS"}: raise ValueError("unsupported GitHub order_by")
                if k=="direction":
                    dirs={"asc","desc"} if "list_pull_requests" in name else {"ASC","DESC"}
                    if v not in dirs: raise ValueError("unsupported GitHub direction")
                if k=="state":
                    states={"open","closed","all"} if "list_pull_requests" in name else {"OPEN","CLOSED"}
                    if v not in states: raise ValueError("unsupported GitHub state")
                if k=="max_length" and not 0<v<1000000: raise ValueError("max_length out of range")
                if k in {"limit","max_rows"} and not (1<=v<=(50 if k=="limit" else 100)): raise ValueError("MCP pagination range invalid")
            validate_field_types(t,PATH|PLIST)
            secrets(keyed(t,PATH|PLIST)); constitutional(keyed(t,{"target_path","targetpath","file_path","filepath"}))
        else:
            raise ValueError("unsupported MCP tool/schema; use a configured read-only tool")
    else:
        raise ValueError("unsupported tool surface")
    print("ALLOW")
except (ValueError,json.JSONDecodeError) as e:
    print(f"guard-dangerous.sh: malformed hook payload or missing tool_input: {e}",file=sys.stderr);sys.exit(2)
except RuntimeError as e:
    print(f"Blocked by guard-dangerous.sh: {e}. Route to human approval or a read-only check.",file=sys.stderr);sys.exit(2)
' 2>&1); then printf '%s\n' "$result"; exit 0; else s=$?; printf '%s\n' "$result" >&2; exit "$s"; fi
