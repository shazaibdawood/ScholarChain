#!/usr/bin/env python3
import argparse, hashlib, json, os, pathlib, subprocess, sys, time, urllib.error, urllib.request

def sha(data): return hashlib.sha256(data).hexdigest()
def http(method, url, body=None, timeout=190):
    req = urllib.request.Request(url, data=body, method=method, headers={"Content-Type":"application/json"} if body is not None else {})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return response.status, response.read()

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--config', default='/demo/config.loopback.json')
    parser.add_argument('--request', default='/demo/selftest-request.json')
    parser.add_argument('--output', default='/selftest-output')
    args=parser.parse_args()
    out=pathlib.Path(args.output); out.mkdir(parents=True, exist_ok=True)
    work=pathlib.Path('/tmp/scholarchain-app-selftest'); work.mkdir(parents=True, exist_ok=True)
    cp='/opt/scholarchain/production/local-overlay:'+pathlib.Path('/opt/scholarchain/production/classpath.txt').read_text().strip()
    cmd=['java','-XX:ActiveProcessorCount=2','-Djdk.httpclient.disableRetryConnect=true','-Djdk.httpclient.enableAllMethodRetry=false','-Djdk.httpclient.redirects.retrylimit=1','-cp',cp,'edu.uic.scholarchain.services.LocalEvidenceQueryMain','--config',args.config]
    log_path=out/'service.log'
    start=time.monotonic(); started_utc=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime())
    with log_path.open('wb') as log:
        process=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT)
        try:
            deadline=time.monotonic()+60
            health=None
            while time.monotonic()<deadline:
                if process.poll() is not None: raise RuntimeError('service exited before health; inspect service.log')
                try:
                    status,body=http('GET','http://127.0.0.1:8088/healthz',timeout=2)
                    if status==200 and json.loads(body).get('status')=='alive': health=body; break
                except Exception:
                    time.sleep(.25)
            if health is None: raise RuntimeError('health did not become alive within 60 seconds')
            request_bytes=pathlib.Path(args.request).read_bytes()
            req_obj=json.loads(request_bytes)
            if set(req_obj)!= {'question'} or not isinstance(req_obj['question'],str): raise RuntimeError('selftest request schema invalid')
            post_status,post_bytes=http('POST','http://127.0.0.1:8088/v1/query',request_bytes,timeout=190)
            result=json.loads(post_bytes)
            outcome=result.get('outcome') or {}
            if outcome.get('disposition')!='Answered': raise RuntimeError('query was not Answered')
            claims=(outcome.get('response') or {}).get('claims') or []
            if not claims or any(c.get('verificationStatus')!='Verified' for c in claims): raise RuntimeError('claims are missing or not all Verified')
            metric=next((c.get('fact') for c in claims if (c.get('fact') or {}).get('metric')=='DistinctCoauthorCount'),None)
            if not metric or metric.get('metricValue')!=25: raise RuntimeError('expected verified DistinctCoauthorCount=25 missing')
            stages=result.get('stageOutcomes') or []
            semantic=next((s for s in stages if s.get('stage')=='SemanticContextAgent'),None)
            if not semantic or semantic.get('status')!='Succeeded': raise RuntimeError('SemanticContextAgent did not succeed')
            traces=result.get('modelTraces') or []
            if len(traces)<2: raise RuntimeError('expected at least two actual model-trace references')
            bundle=result.get('evidenceBundle') or {}
            items=bundle.get('items') or []
            text_citations=[item for item in items if item.get('evidenceType')=='TextChunk' and item.get('sourceUri')]
            if not text_citations: raise RuntimeError('semantic text citation absent')
            evidence_url=result.get('evidenceUrl')
            if not isinstance(evidence_url,str) or not evidence_url.startswith('/v1/queries/'): raise RuntimeError('evidence URL invalid')
            get_status,get_bytes=http('GET','http://127.0.0.1:8088'+evidence_url,timeout=30)
            if get_status!=200 or get_bytes!=post_bytes: raise RuntimeError('evidence readback bytes differ from POST result')
            (out/'request.json').write_bytes(request_bytes)
            (out/'post-response.json').write_bytes(post_bytes)
            (out/'evidence-readback.json').write_bytes(get_bytes)
            (out/'health.json').write_bytes(health)
            summary={
              'status':'PASS','startedUtc':started_utc,'elapsedSeconds':round(time.monotonic()-start,3),
              'healthStatus':200,'queryStatus':post_status,'evidenceStatus':get_status,
              'disposition':'Answered','claims':len(claims),'verifiedClaims':sum(c.get('verificationStatus')=='Verified' for c in claims),
              'verifiedMetric':{'name':'DistinctCoauthorCount','value':metric['metricValue']},
              'semanticStage':semantic['status'],'semanticTextCitations':len(text_citations),
              'modelTraceReferences':len(traces),'queryId':result.get('queryId'),
              'requestSha256':sha(request_bytes),'responseSha256':sha(post_bytes),'evidenceReadbackSha256':sha(get_bytes),
              'evidenceBytesEqual':True,'evidenceTitles':[item.get('text','').splitlines()[0] for item in text_citations]
            }
            (out/'summary.json').write_text(json.dumps(summary,sort_keys=True,indent=2)+'\n',encoding='utf-8')
            print(json.dumps(summary,sort_keys=True))
        finally:
            if process.poll() is None:
                process.terminate()
                try: process.wait(timeout=10)
                except subprocess.TimeoutExpired: process.kill(); process.wait(timeout=5)
    return 0
if __name__=='__main__':
    try: sys.exit(main())
    except Exception as exc:
        print(json.dumps({'status':'FAIL','errorType':type(exc).__name__,'error':str(exc)[:240]},sort_keys=True),file=sys.stderr)
        sys.exit(1)