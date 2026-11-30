import json, sys, tempfile, unittest, time, gzip
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).parents[2]; sys.path.insert(0,str(ROOT/'datasets/scripts'))
import acquire_samples as acquire
import bounded_io
import validate_manifest
import sync_manifest
class R:
 def __init__(self,body=b'x',status=200,headers=None): self.body=body; self.pos=0; self.status=status; self.headers=headers or {}
 def read(self,n=-1):
  if n<0:n=len(self.body)-self.pos
  b=self.body[self.pos:self.pos+n]; self.pos+=len(b); return b
class RepairTests(unittest.TestCase):
 def test_observed_size_explanation_uses_measured_payload_size(self):
  self.assertIn("373 bytes", sync_manifest.observed_size_explanation("orcid", 373))
  self.assertNotIn("88 bytes", sync_manifest.observed_size_explanation("orcid", 373))
 def test_content_length_absent_is_allowed(self): self.assertEqual(b'x',bounded_io.read_bounded(R(headers={}),started=time.monotonic()))
 def test_negative_content_length_rejected(self):
  with self.assertRaises(bounded_io.AcquisitionError): bounded_io.read_bounded(R(headers={'Content-Length':'-1'}),started=time.monotonic())
 def test_dblp_prefix_preserves_complete_records_only(self):
  import gzip
  raw=b'<dblp><article key="a"><author>A</author></article><article key="b"><author>B</author></article></dblp>'; out,n=acquire.dblp_prefix(gzip.compress(raw)); self.assertEqual(2,n); self.assertEqual(2,out.count(b'<article'))
 def test_dblp_prefix_rejects_truncated_record(self):
  import gzip
  with self.assertRaises(bounded_io.AcquisitionError): acquire.dblp_prefix(gzip.compress(b'<dblp><article key="a">'))
 def test_dblp_prefix_rejects_external_declarations(self):
  import gzip
  with self.assertRaises(bounded_io.AcquisitionError): acquire.dblp_prefix(gzip.compress(b'<!DOCTYPE dblp [<!ENTITY x SYSTEM "x">]><dblp/>'))
 def test_manifest_release_has_no_errors_with_acquired_samples(self): self.assertEqual([], validate_manifest.validate(validate_manifest.load(ROOT/'datasets/dataset-manifest.yaml'),release=True))
 def test_manifest_rejects_bad_hash(self):
  m=validate_manifest.load(ROOT/'datasets/dataset-manifest.yaml'); m['datasets']['dblp']['local_sha256']='z'*64; self.assertTrue(any('SHA' in x for x in validate_manifest.validate(m)))
 def test_manifest_requires_positive_observed_size(self):
  m=validate_manifest.load(ROOT/'datasets/dataset-manifest.yaml'); m['datasets']['dblp']['observed_size_bytes']=0; self.assertTrue(any('positive' in x for x in validate_manifest.validate(m)))
 def test_projection_removes_nested_crossref_abstract(self):
  body=json.dumps({'message':{'items':[{'DOI':'10/x','abstract':'redacted','nested':{'abstract':'redacted'}}]}}).encode(); payload,_=acquire.validate_payload('crossref',body,'application/json'); self.assertNotIn(b'abstract',payload.lower())
 def test_orcid_projection_keeps_identifier_and_removes_contact(self):
  body=json.dumps({'orcid-identifier':{'path':'0000-0000-0000-0000'},'person':{'name':{'given-names':{'value':'Public'}}},'emails':[{'email':'contact@example.org'}]}).encode(); payload,_=acquire.validate_payload('orcid',body,'application/json'); self.assertIn(b'0000-0000-0000-0000',payload); self.assertNotIn(b'example.org',payload)
 def test_orcid_person_shape_rejects_mismatched_source_path(self):
  body=json.dumps({'name':{'given-names':{'value':'Public'}},'path':'/0000-0000-0000-0001/person'}).encode()
  with self.assertRaises(acquire.AcquisitionError): acquire.json_document('orcid',body,'application/json','0000-0003-0655-7347')
 def test_dblp_range_requires_206_and_valid_range(self):
  fake=R(b'notgzip',status=200,headers={'Content-Range':'bytes 0-6/7','Content-Length':'7','Content-Type':'application/x-gzip'})
  with patch('acquire_samples.urllib.request.urlopen') as op: op.return_value.__enter__.return_value=fake; self.assertEqual(2,acquire.acquire('dblp',Path(tempfile.mkdtemp())))
 def test_dblp_range_rejects_mismatched_end_before_xml_projection(self):
  raw=gzip.compress(b'<dblp><article key="a"><author>A</author></article></dblp>')
  fake=R(raw,status=206,headers={'Content-Range':f'bytes 0-{len(raw)}/999999','Content-Length':str(len(raw)),'Content-Type':'application/gzip'})
  with patch('acquire_samples.urllib.request.urlopen') as op:
   op.return_value.__enter__.return_value=fake
   self.assertEqual(2,acquire.acquire('dblp',Path(tempfile.mkdtemp())))
 def test_bundle_publication_preserves_previous_generation_on_pointer_failure(self):
  root=Path(tempfile.mkdtemp())
  first={'runId':'11111111-1111-4111-8111-111111111111','dataset':'crossref'}
  second={'runId':'22222222-2222-4222-8222-222222222222','dataset':'crossref'}
  old=bounded_io.publish_bundle(root,'crossref',b'old',first)
  with patch('bounded_io.write_json', side_effect=RuntimeError('interrupt')):
   with self.assertRaises(RuntimeError): bounded_io.publish_bundle(root,'crossref',b'new',second)
  self.assertEqual(b'old',old[0].read_bytes())
  self.assertEqual('11111111-1111-4111-8111-111111111111',json.loads((root/'crossref.current.json').read_text())['generation'])
 def test_manifest_replace_preserves_old_bytes_when_replace_is_interrupted(self):
  root=Path(tempfile.mkdtemp()); path=root/'dataset-manifest.yaml'; old=b'{"old":true}\n'; path.write_bytes(old)
  with patch('sync_manifest.os.replace', side_effect=OSError('interrupt')):
   with self.assertRaises(OSError): sync_manifest.atomic_replace_manifest(path,b'{"new":true}\n')
  self.assertEqual(old,path.read_bytes())
  self.assertEqual([],list(root.glob('.dataset-manifest.yaml.*')))
if __name__=='__main__': unittest.main()
