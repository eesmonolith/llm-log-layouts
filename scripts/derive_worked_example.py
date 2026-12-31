#!/usr/bin/env python3
"""PACKAGE COPY of the worked-example derivation: same code as the research tree except for the lines marked PACKAGE PATCH.
Reads a staged public OpenHands window (processed/eab/openhands/ohs21) and writes the three tabular rows of paper_pvldb/tables/nl4_worked_example.tex."""
from pathlib import Path
import argparse, hashlib, json, os, platform, sys
import pyarrow
import numpy as np
import pyarrow.parquet as pq

ROOT = Path(os.environ.get('EAB_ROOT') or Path(__file__).resolve().parents[1])   # PACKAGE PATCH: package root / work tree
PKG = Path(__file__).resolve().parents[1]   # PACKAGE PATCH: code lives in the package, staged data in the work tree ROOT
sys.path.insert(0, str(PKG / 'code'))
from eab.common import join_msg
from k1.model import mjson

def sha(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda: f.read(1024 * 1024), b''): h.update(b)
    return h.hexdigest()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--stage', type=Path, default=ROOT/'processed/eab/openhands/ohs21')
    ap.add_argument('--output', type=Path, required=True)
    ap.add_argument('--table-out', type=Path, required=True)   # PACKAGE PATCH: never write into paper/tables
    args = ap.parse_args(); stage=args.stage; out=args.output; out.mkdir(parents=True, exist_ok=True)
    # Source content is read only in memory; only roles, ordinals, byte lengths and hashes are emitted.
    messages = pq.read_table(stage/'messages.parquet').to_pylist()
    catalog={}
    for row in messages:
        b=mjson(join_msg(row['role'],row['content'],row['tool_name'],row['tokens'],row['ts'],row['user'],row['extra'])).encode('utf-8')
        catalog[(row['sid'],row['ord'])] = (len(b), hashlib.sha256(b).hexdigest(), row['role'])
    del messages
    req=pq.read_table(stage/'requests.parquet').to_pylist()
    sizes=np.array([sum(catalog[(r['sid'],o)][0] for o in r['ords']) for r in req],dtype=np.int64)
    ts=np.array([r['ts'] for r in req]); perm=np.lexsort((np.arange(len(req)),ts))
    pos=np.empty(len(req),dtype=np.int64);pos[perm]=np.arange(len(req))
    starts=np.zeros(len(req),dtype=np.int64); starts[perm]=np.r_[0,np.cumsum(sizes[perm][:-1])]
    sessions={}
    for i,r in enumerate(req): sessions.setdefault(r['sid'],[]).append(i)
    candidates=[]
    for sid,idx in sorted(sessions.items()):
        first=sorted(idx,key=lambda i:req[i]['turn'])[:3]
        if len(first)<3: continue
        a,b,c=[req[i]['ords'] for i in first]
        if not (a==b[:len(a)] and b==c[:len(b)] and len(a)<len(b)<len(c)):continue
        if c!=list(range(len(c))) or len(c)>8:continue
        distance=int(starts[first[2]]-starts[first[1]])
        candidates.append((sid,first,distance))
    preferred=[c for c in candidates if 2**21<c[2]<2**27]
    assert candidates, 'No first-three-request A0 example with at most eight messages.'
    sid,idx,distance=(preferred or candidates)[0]
    # The public run's identifier consists of the model/run prefix and public SWE-bench instance ID.
    chosen=[req[i] for i in idx]; ords=chosen[-1]['ords']; records=[]
    for o in ords:
        n,h,role=catalog[(sid,o)]
        records.append({'label':chr(65+o),'ordinal0':o,'ordinal1':o+1,'role':role,'canonical_json_bytes':n,'canonical_json_sha256':h})
    requests=[]
    for step,(i,r) in enumerate(zip(idx,chosen),1):
        requests.append({'step':step,'source_turn0':r['turn'],'ordinals1':[o+1 for o in r['ords']],
          'actual_canonical_request_json_bytes':int(sizes[i])+2+max(0,len(r['ords'])-1),
          'ideal_envelope_free_message_bytes':int(sizes[i]),
          'index_compact_json_bytes':len(json.dumps(r['ords'],separators=(',',':')).encode('utf-8'))})
    chosen_messages = {}
    for row in pq.read_table(stage/'messages.parquet', filters=[('sid', '=', sid)]).to_pylist():
        chosen_messages[row['ord']] = mjson(join_msg(row['role'],row['content'],row['tool_name'],row['tokens'],row['ts'],row['user'],row['extra'])).encode('utf-8')
    canonical = {r['turn']: b'[' + b','.join(chosen_messages[o] for o in r['ords']) + b']' for r in chosen}
    # Verify the three staged API bodies without ever serializing their contents to an output file.
    verified={}
    for batch in pq.ParquetFile(stage/'api.parquet').iter_batches(batch_size=128,columns=['sid','turn','body']):
        d=batch.to_pydict()
        for s,t,body in zip(d['sid'],d['turn'],d['body']):
            if s==sid and t in [r['turn'] for r in chosen]:
                assert body.encode('utf-8') == canonical[t], 'API body differs from reconstructed canonical bytes'
                verified[t]=len(body.encode('utf-8'))
        if len(verified)==3:break
    assert all(verified[r['source_turn0']]==r['actual_canonical_request_json_bytes'] for r in requests)
    for r in requests: r['actual_canonical_request_sha256'] = hashlib.sha256(canonical[r['source_turn0']]).hexdigest()
    del chosen_messages, canonical
    d_session=int(sizes[idx[1]]); g=distance-d_session
    between=perm[int(pos[idx[1]])+1:int(pos[idx[2]])]
    assert g==int(sizes[between].sum()) and all(req[i]['sid']!=sid for i in between)
    frame=2**27
    geometry={}
    for order,d in [('session',d_session),('timestamp',distance)]:
        geometry[order]={'distance_bytes':d,'intervening_other_session_requests':0 if order=='session' else len(between),
          'other_session_ideal_message_bytes':0 if order=='session' else g,
          'within_W2MiB':d<=2**21,'within_W128MiB':d<=2**27,
          'ideal_random_phase_same_B128MiB_frame_probability':max(0.0,1-d/frame),
          'physical_column_frame_co_residence':'not measured'}
    ledger={'derivation_kind':'existing staged data only; not a new benchmark',
      'environment':{'python':platform.python_version(),'numpy':np.__version__,'pyarrow':pyarrow.__version__},
      'source_dataset':'OpenHands/openhands-evaluation-outputs','source_revision':'aa8977805b4cefd317001d80ddf1ad52790e9d23',
      'stage':'processed/eab/openhands/ohs21','stage_sessions':len(sessions),'stage_requests':len(req),'stage_messages':len(catalog),
      'selection':{'seed':None,'policy':'First lexical public benchmark session among A0-prefix-valid first-three-request examples with <=8 messages and 2 MiB < timestamp distance < 128 MiB; lexical first eligible fallback if none. Pedagogical threshold-crossing selection, not a population estimate.',
        'small_A0_candidates':len(candidates),'threshold_crossing_candidates':len(preferred)},
      'safe_provenance':{'public_benchmark_technical_session_id':sid,'session_id_semantics':'run/model prefix plus public SWE-bench instance_id; not a personal identifier'},
      'encoding':{'message':'UTF-8 compact JSON from eab.common.join_msg and k1.model.mjson; ensure_ascii=False; source key order preserved',
        'request':'actual staged canonical message-array JSON including brackets and commas; matches api.parquet body byte lengths',
        'index':'UTF-8 compact JSON array of zero-based occurrence ordinals; paper ordinals are relabeled one-based',
        'normalized_size':'sum of unique message-object JSON byte lengths plus three compact ordinal-array JSON byte lengths; excludes dictionary/index table envelopes and metadata; not measured physical database bytes',
        'ideal_stream':'message-object canonical bytes concatenated at each occurrence; excludes array brackets, commas, outer envelope, and all request metadata',
        'frame_model':'Uniform random starting phase in independent B=128MiB ideal-stream frames gives max(1-d/B,0) for corresponding byte positions; no physical column-frame observation',
        'timestamps':'Original event timestamps interpreted as UTC by loader; assistant endpoint/response-event time, not provider request arrival or ingestion. Ordered by (ts, original staged row index), matching eab_rev4.realorder.real_order.',
        'missing_source_fields':'System prompt and tool schemas absent in source; none invented; requests are reconstructed assistant-endpoint prefixes, not native provider inputs'},
      'messages':records,'requests':requests,'totals':{'actual_canonical_request_json_bytes':sum(r['actual_canonical_request_json_bytes'] for r in requests),
        'unique_message_json_bytes':sum(m['canonical_json_bytes'] for m in records),
        'request_index_json_bytes':sum(r['index_compact_json_bytes'] for r in requests)},
      'q2_to_q3_geometry':geometry,'validation':{'all_three_api_bodies_byte_exactly_match':True,'all_three_api_body_lengths_exactly_match':True,'first_three_requests_A0_prefix_valid':True,'timestamp_ties_in_trace':len(ts)-len(np.unique(ts))},
      'input_files':{str(p.relative_to(ROOT) if ROOT in p.parents else p.relative_to(PKG)):{'bytes':p.stat().st_size,'sha256':sha(p)} for p in [stage/'messages.parquet',stage/'requests.parquet',stage/'api.parquet',PKG/'code/eab/common.py',PKG/'code/k1/model.py',PKG/'code/eab_rev4/realorder.py',PKG/'code/eab_rev6/openhands_loader.py',Path(__file__).resolve()]}}
    ledger['totals']['normalized_unique_message_plus_index_json_bytes']=ledger['totals']['unique_message_json_bytes']+ledger['totals']['request_index_json_bytes']
    (out/'worked_example.json').write_text(json.dumps(ledger,indent=2)+'\n')
    lines=['% Generated by derive_example.py; existing-data derivation, not measured physical storage.']
    for r in requests:
        ordinal_list=','.join(map(str,r['ordinals1']))
        lines.append(f"{r['step']} & $[{ordinal_list}]$ & {r['actual_canonical_request_json_bytes']:,} & {r['ideal_envelope_free_message_bytes']:,} & {r['index_compact_json_bytes']} \\")
    # Raw tabular rows only; writer owns caption and prose.
    lines = [line + chr(92) if line.endswith(chr(92)) else line for line in lines]
    tex='\n'.join(lines)+'\n'; (out/'worked_example_rows.tex').write_text(tex)
    target=args.table_out;target.parent.mkdir(parents=True,exist_ok=True);target.write_text(tex)
    print(json.dumps({k:ledger[k] for k in ['selection','messages','requests','totals','q2_to_q3_geometry','validation']},indent=2))
if __name__=='__main__':main()
