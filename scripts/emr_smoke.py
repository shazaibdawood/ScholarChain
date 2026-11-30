#!/usr/bin/env python3
"""Bounded EMR plan/executor; execution is always human gated."""
import argparse,json,os,signal,subprocess,sys,time,math,hashlib,uuid,datetime
def die(s): print("ERROR: "+s,file=sys.stderr); raise SystemExit(2)
def s3(s): return s.startswith("s3://") and "/" in s[5:] and not s.endswith("/")
def uint(s,lo,hi):
 try:x=int(s)
 except ValueError:die("numeric bounds must be integers")
 if not lo<=x<=hi:die(f"value outside bound {lo}..{hi}")
 return x
def dec(s):
 try:
  x=float(s)
  if not math.isfinite(x) or x<0: raise ValueError
  return x
 except ValueError:die("rates and budget must be decimals")
def load_config(path):
 try:
  with open(path,encoding='utf-8') as f: raw=f.read()
  try:return json.loads(raw)
  except json.JSONDecodeError:
   out={}
   for line in raw.splitlines():
    line=line.split('#',1)[0].strip()
    if not line or '=' not in line:continue
    k,v=(x.strip() for x in line.split('=',1)); out[k]=v.strip('"')
   return out
 except OSError as e:die(f'cannot read --local-config: {e}')
def main():
 p=argparse.ArgumentParser()
 for n in ("input","output","snapshot","run-id","jar","main-class","config-uri","region","release-label","master-instance-type","core-instance-type","core-count","partitions","max-input-bytes","max-records","runtime-minutes","emr-hourly-usd","ec2-hourly-usd","max-cost-usd"):p.add_argument("--"+n,required=True)
 p.add_argument("--application-args-json",required=True);p.add_argument("--local-config",required=True);p.add_argument("--execute-cloud",action="store_true");p.add_argument("--service-role");p.add_argument("--instance-profile");p.add_argument("--log-uri")
 a=p.parse_args()
 for x in (a.input,a.output,a.jar,a.config_uri):
  if not s3(x):die("locations must be s3:// URIs")
 if a.input==a.output:die("input and output must differ")
 if a.main_class.endswith('Phase4Main'):
  try:
   with open(a.local_config,encoding='utf-8') as f: cfg=json.load(f)
  except Exception as e: die(f'Phase4Main requires strict JSON config: {e}')
 else: cfg=load_config(a.local_config)
 expected={'runId':a.run_id,'snapshot':a.snapshot,'dblpInput':a.input,'outputRoot':a.output,'partitions':a.partitions,'maxInputBytes':a.max_input_bytes,'maxRecords':a.max_records}
 for k,v in expected.items():
  if str(cfg.get(k,'')) != str(v):die(f'--local-config {k} does not match CLI value')
 try:
  with open(a.local_config,'rb') as f: local_bytes=f.read()
 except OSError as e: die(f'cannot read --local-config: {e}')
 config_sha=hashlib.sha256(local_bytes).hexdigest(); config_len=len(local_bytes)
 cores=uint(a.core_count,1,10);parts=uint(a.partitions,1,10000);maxb=uint(a.max_input_bytes,1,1099511627776);maxr=uint(a.max_records,1,100000000);mins=uint(a.runtime_minutes,1,120)
 emr,ec2,budget=dec(a.emr_hourly_usd),dec(a.ec2_hourly_usd),dec(a.max_cost_usd);estimate=(cores+1)*mins*(emr+ec2)/60
 if estimate>budget:die(f"estimated EMR+EC2 cost USD {estimate:.2f} exceeds budget")
 try:app=json.loads(a.application_args_json)
 except json.JSONDecodeError:die("--application-args-json must be a JSON array")
 if not isinstance(app,list) or not all(isinstance(x,str) for x in app):die("--application-args-json must be a JSON string array")
 if a.main_class.endswith('Phase4Main'):
  required=('openAlexInput','crossrefInput','orcidInput','inputManifest','dblpSidecar','openAlexSidecar','orcidSidecar','crossrefSidecar','schemaVersion','featureVersion','policyVersion','maxRecordBytes','splitBytes','maxBlockSize','maxTeamSize','compression','observedAt')
  for k in required:
   if str(cfg.get(k,''))=='':die(f'--local-config missing required Phase4Main key {k}')
  try:
   if not isinstance(cfg['runId'],str) or not cfg['runId'].startswith('run-'): raise ValueError('runId')
   uuid.UUID(cfg['runId'][4:]); dt=datetime.datetime.fromisoformat(str(cfg['observedAt']).replace('Z','+00:00'))
   if dt.tzinfo is None: raise ValueError('observedAt timezone')
   if not all(isinstance(cfg[k],int) and not isinstance(cfg[k],bool) and 0<cfg[k]<=2147483647 for k in ('maxInputBytes','maxRecords','maxRecordBytes','splitBytes','maxBlockSize','maxTeamSize')): raise ValueError('positive integer limits')
   if not all(str(cfg[k]).strip() for k in ('featureVersion','policyVersion')): raise ValueError('versions')
   if not isinstance(cfg['schemaVersion'],int) or isinstance(cfg['schemaVersion'],bool) or cfg['schemaVersion']!=1: raise ValueError('schemaVersion')
  except (ValueError,TypeError,KeyError) as e: die(f'Phase4Main config validation failed: {e}')
  if str(cfg.get('frameworkName',''))!='yarn':die('Phase4Main EMR execution requires frameworkName=yarn')
  if app != [a.config_uri,config_sha,str(config_len)]:die('Phase4Main application args must be [config-uri, config SHA-256, config byte count]')
  for k in ('dblpInput','openAlexInput','crossrefInput','orcidInput','inputManifest','dblpSidecar','openAlexSidecar','orcidSidecar','crossrefSidecar'):
   if not s3(str(cfg[k])):die(f'Phase4Main key {k} must be an s3:// URI')
  if int(cfg['schemaVersion'])!=1 or not isinstance(cfg['compression'],bool):die('Phase4Main schemaVersion/compression invalid')
 else:
  if len(app)!=1 or app[0] != a.local_config:die('application args must be exactly the localized --local-config path')
 if a.execute_cloud and a.main_class.endswith('Phase4LocalMain'):die('Phase4LocalMain forces local Hadoop/localfs and is not EMR executable')
 step={"Name":"ScholarChain-Hadoop-Smoke","ActionOnFailure":"TERMINATE_CLUSTER","HadoopJarStep":{"Jar":a.jar,"MainClass":a.main_class,"Args":app}}
 req={"Name":"scholarchain-"+a.run_id,"ReleaseLabel":a.release_label,"Applications":[{"Name":"Hadoop"}],"Instances":{"InstanceGroups":[{"InstanceGroupType":"MASTER","InstanceCount":1,"InstanceType":a.master_instance_type},{"InstanceGroupType":"CORE","InstanceCount":cores,"InstanceType":a.core_instance_type}],"KeepJobFlowAliveWhenNoSteps":False,"TerminationProtected":False},"Steps":[step],"LogUri":a.log_uri,"ServiceRole":a.service_role,"InstanceProfile":a.instance_profile}
 plan={"mode":"execution-plan" if a.execute_cloud else "offline-plan-only","cloudExecution":a.execute_cloud,"request":req,"inputBounds":{"maxBytes":maxb,"maxRecords":maxr},"runtimeBound":{"maxMinutes":mins,"enforcement":"wall-clock deadline starts before RunJobFlow; subprocess timeouts include startup and polling"},"costEstimate":{"estimatedUsd":estimate,"maxUsd":budget,"scope":"EMR plus EC2 only; excludes storage, transfer, tax, price changes, and termination lag"},"limitations":["No billing guarantee.","Unknown RunJobFlow outcome can leave an orphan; cleanup is attempted when a cluster ID is known."]}
 if not a.execute_cloud:print(json.dumps(plan,indent=2,sort_keys=True));return 0
 if os.environ.get("SCHOLARCHAIN_HUMAN_APPROVED")!="YES":die("execution requires SCHOLARCHAIN_HUMAN_APPROVED=YES")
 if not(a.service_role and a.instance_profile and a.log_uri and s3(a.log_uri)):die("execution requires valid --service-role, --instance-profile, and --log-uri")
 aws=os.environ.get("AWS_CLI","aws");deadline=time.monotonic()+mins*60;cid=None;stopping=False
 def call(args,remaining):
  if remaining<=0:raise TimeoutError
  return subprocess.run([aws]+args,capture_output=True,text=True,check=True,timeout=remaining,env={**os.environ,"AWS_MAX_ATTEMPTS":"1","AWS_RETRY_MODE":"standard","AWS_PAGER":""})
 def cleanup(*_):
  nonlocal stopping
  if stopping:return
  stopping=True
  if cid:
   try:call(["emr","terminate-clusters","--region",a.region,"--cluster-ids",cid],max(1,deadline-time.monotonic()))
   except Exception:pass
 def interrupt(sig,_):
  cleanup(); raise SystemExit(128+sig)
 signal.signal(signal.SIGINT,interrupt);signal.signal(signal.SIGTERM,interrupt)
 try:
  flat_step={"Type":"CUSTOM_JAR","Name":step["Name"],"ActionOnFailure":step["ActionOnFailure"],"Jar":a.jar,"MainClass":a.main_class,"Args":step["HadoopJarStep"]["Args"]}
  groups=[{"InstanceGroupType":"MASTER","InstanceCount":1,"InstanceType":a.master_instance_type},{"InstanceGroupType":"CORE","InstanceCount":cores,"InstanceType":a.core_instance_type}]
  out=call(["emr","create-cluster","--region",a.region,"--name",req["Name"],"--release-label",a.release_label,"--applications","Name=Hadoop","--service-role",a.service_role,"--ec2-attributes",json.dumps({"InstanceProfile":a.instance_profile}),"--instance-groups",json.dumps(groups),"--steps",json.dumps([flat_step]),"--log-uri",a.log_uri,"--auto-terminate","--output","json"],deadline-time.monotonic());cid=json.loads(out.stdout)["ClusterId"]
  while True:
   rem=deadline-time.monotonic()
   if rem<=0:raise TimeoutError
   cluster=json.loads(call(["emr","describe-cluster","--region",a.region,"--cluster-id",cid,"--output","json"],rem).stdout)["Cluster"]["Status"]["State"]
   steps=json.loads(call(["emr","list-steps","--region",a.region,"--cluster-id",cid,"--output","json"],max(.1,deadline-time.monotonic())).stdout).get("Steps",[])
   state=steps[0]["Status"]["State"] if steps else "PENDING"
   if state=="COMPLETED":return 0
   if state in ("FAILED","CANCELLED","INTERRUPTED"):raise RuntimeError("step "+state)
   if cluster in ("TERMINATED","TERMINATED_WITH_ERRORS","TERMINATING"):raise RuntimeError("cluster "+cluster)
   time.sleep(min(5,max(0,deadline-time.monotonic())))
 except (TimeoutError,subprocess.SubprocessError,RuntimeError,KeyError,json.JSONDecodeError) as e:
  cleanup();print("ERROR: "+str(e),file=sys.stderr);return 1
 finally:cleanup()
if __name__=="__main__":raise SystemExit(main())
