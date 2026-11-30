#!/usr/bin/env python3
"""Deterministically select records from a validated local JSON sample."""
from __future__ import annotations
import argparse, json, uuid
from datetime import datetime, timezone
from pathlib import Path
from bounded_io import MAX_RECORDS, MAX_TOTAL_BYTES, atomic_write, sha256_bytes, write_json

def main():
 p=argparse.ArgumentParser(); p.add_argument('--input',type=Path,required=True); p.add_argument('--output',type=Path,required=True); p.add_argument('--records',type=int,default=MAX_RECORDS); a=p.parse_args()
 if not 1<=a.records<=MAX_RECORDS: raise SystemExit('records must be between 1 and 4')
 parent_path=a.input.with_name(a.input.name+'.provenance.json')
 if not parent_path.is_file(): raise SystemExit('parent provenance descriptor is required')
 parent=json.loads(parent_path.read_text(encoding='utf-8'))
 with a.input.open('rb') as handle:
  source=handle.read(MAX_TOTAL_BYTES+1)
 if len(source)>MAX_TOTAL_BYTES: raise SystemExit('input exceeds bounded local read limit')
 value=json.loads(source)
 if isinstance(value,dict) and isinstance(value.get('results'),list): value['results']=value['results'][:a.records]; count=len(value['results'])
 elif isinstance(value,dict) and isinstance(value.get('message',{}).get('items'),list): value['message']['items']=value['message']['items'][:a.records]; count=len(value['message']['items'])
 else: raise SystemExit('input is not a supported native JSON collection')
 if count<1: raise SystemExit('selected sample is empty')
 data=(json.dumps(value,sort_keys=True,separators=(',',':'))+'\n').encode(); atomic_write(a.output,data)
 ids=[]
 if isinstance(value.get('results'),list): ids=[x.get('id') for x in value['results']]
 elif isinstance(value.get('message',{}).get('items'),list): ids=[x.get('DOI') for x in value['message']['items']]
 descriptor={'dataset':parent.get('dataset','derived-json-sample'),'runId':str(uuid.uuid4()),'parent_run_id':parent.get('runId'),'retrieved_at':datetime.now(timezone.utc).isoformat(),'parent_retrieved_at':parent.get('retrieved_at'),'source_url':parent.get('source_url'),'source_record_ids':ids,'parent_source_record_ids':parent.get('source_record_ids',[]),'source_uri':str(a.input),'source_sha256':sha256_bytes(source),'output_sha256':sha256_bytes(data),'output_bytes':len(data),'records':count,'schema_version':parent.get('schema_version','derived-native-sample-v1'),'transformation_lineage':'validated source-native payload -> deterministic bounded record-prefix selection; parent retrieval URL, run ID and source IDs preserved','parameters':{'records':a.records,'input_max_bytes':MAX_TOTAL_BYTES}}
 write_json(a.output.with_name(a.output.name+'.provenance.json'),descriptor)
 print(f'WROTE {a.output} sha256={sha256_bytes(data)} records={count}'); return 0
if __name__=='__main__': raise SystemExit(main())
