// Synthetic UI-contract fixtures only; no production or human labels are used.
const {encodeCSV,parseCSV,validateImport,decodeImport,normalizeState}=require('./review_ui_helpers.js');
const fs=require('fs');
const rows=[
  ['pair_id','split','category','left_id','right_id','annotation_status','human_choice','human_rationale','reviewer_identity','reviewed_at'],
  ['synthetic-p1','supplement_diagnostic','researcher','oa:A1@W1','cr:doi#0','reviewed','same entity','comma, quote " and\nnewline','synthetic reviewer','2026-10-31'],
  ['synthetic-p2','supplement_diagnostic','researcher','oa:A2@W2','cr:doi#1','','','','','']
];
const parsed=parseCSV(encodeCSV(rows));
if(JSON.stringify(parsed)!==JSON.stringify(rows))throw Error('synthetic CSV round trip failed');
const expected=new Map([
  ['synthetic-p1',{split:'supplement_diagnostic',category:'researcher',left_id:'oa:A1@W1',right_id:'cr:doi#0'}],
  ['synthetic-p2',{split:'supplement_diagnostic',category:'researcher',left_id:'oa:A2@W2',right_id:'cr:doi#1'}]
]);
const imported=validateImport(parsed,'synthetic-packet-hash',expected);
if(imported['synthetic-p1'][2]!=='comma, quote " and\nnewline')throw Error('quoted rationale import failed');
const jsonImport=decodeImport(JSON.stringify({packet_hash:'synthetic-packet-hash',rows}), 'review.json','synthetic-packet-hash',expected);
if(jsonImport['synthetic-p1'][1]!=='same entity')throw Error('packet-bound JSON import failed');
const normalized=normalizeState({p1:['reviewed','same entity','ok','reviewer','2026-10-31'],p2:['reviewed','same entity','','','']});
if(normalized.p1[0]!=='reviewed'||normalized.p2[0]!=='')throw Error('review completion gate failed');
const mutate=(row,index,value)=>{const copy=row.slice();copy[index]=value;return copy};
for(const bad of [
  [rows[0],['foreign-pair','x','researcher','a','b','','','','','']],
  [rows[0],rows[1],rows[1]],
  [rows[0],mutate(rows[1],3,'foreign-left-id')],
  [rows[0].slice(0,9),rows[1]],
  [rows[0],mutate(rows[2],5,'reviewed')],
  [rows[0],mutate(rows[1],9,'2026-02-30')],
  [rows[0],mutate(rows[1],6,'model suggested')]
]){let rejected=false;try{validateImport(bad,'synthetic-packet-hash',expected)}catch(_){rejected=true}if(!rejected)throw Error('malformed schema/foreign metadata/incomplete receipt accepted')}
let hashRejected=false;try{decodeImport(JSON.stringify({packet_hash:'wrong',rows}),'review.json','synthetic-packet-hash',expected)}catch(_){hashRejected=true}if(!hashRejected)throw Error('wrong-packet JSON accepted');
const html=fs.readFileSync(__dirname+'/review.html','utf8');
if(!html.includes('Packet SHA-256:')||!html.includes('Export CSV')||!html.includes('Export JSON')||!html.includes('packet hash mismatch')||!html.includes('pair metadata mismatch'))throw Error('review UI packet/export/import controls missing');
if(html.includes('suggested label')||html.includes('model prediction'))throw Error('machine suggestion surfaced in annotation UI');
console.log('PASS synthetic CSV/JSON round trip, packet hash, full-schema/metadata validation, duplicate/foreign rejection, complete-receipt gate, blinded UI controls');
