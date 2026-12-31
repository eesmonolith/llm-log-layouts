"""Reconcile the B128 ledger and generate the manuscript table from aggregates."""
import argparse, hashlib, json, sys
from collections import Counter
from itertools import permutations
from pathlib import Path
from statistics import median
sys.path.insert(0,str(Path(__file__).resolve().parent))
from summarize import native_sizes, ORDER, read, write_csv
HOME = Path(__file__).resolve().parents[2]
ROOT = HOME/'results/pvldb_mechanism/20261227/native_eight'
TABLES={'api':('arr_api','native_requests_B'),'msg_local':('arr_msg','native_message_table_B'),
        'req_idx':('arr_req','native_request_index_B')}
TERMS=['reset','window','repeats','other','index','net']

def load(p):
    return json.loads(p.read_text())

def measure(root,item,merges):
    tag=item['sample']
    name=tag+'.json'
    receipt=root/'receipts'/name
    r=load(receipt)
    d=load(root/'sections'/name)
    e=load(root/'projected'/name)
    assert d['receipt_sha256']==hashlib.sha256(receipt.read_bytes()).hexdigest()
    assert d['sample']==e['sample']==r['tag']==tag
    assert (r['codec'],r['block_mib'],r['order'],r['key'],r['state'])==('ZSTD(3, 27)',128,'real','sess','final')
    assert e['requests']==item['requests']==d['body_check']['bodies']
    assert d['zstd']=='1.5.7' and d['clickhouse']==r['clickhouse']=='26.10.2.103'
    R,D,I=[item[t] for _,t in TABLES.values()]
    S=R-D-I
    archived=read(HOME/'results/eab/rev9/i1_tuned/tuned_cells.csv')
    cells={c['view']:c for c in archived if c['tag']==tag and (c['order'],c['key'],c['state'],c['codec'],c['block_MiB'],c['partition'])==('real','sess','final','ZSTD(3, 27)','128','none')}
    checks=[]
    for k,(tbl,label) in TABLES.items():
        raw=r['layout'][k]
        out=d['layout'][k]
        part=raw['part']
        assert out['part']==part and int(part['level'])>0
        assert int(part['rows'])==(e['first'] if k=='msg_local' else e['requests'])
        hist=item[label]
        stamp=cells['req' if k=='api' else 'msg']['time']
        source,=[m for m in merges if m['tbl']==tbl and int(m['out_B'])==hist and m['error']=='0' and m['algo']=='Horizontal' and m['t'].endswith(stamp)]
        logged=int(source['out_unc_B'])
        files={f['file']:f for f in raw['files']}
        assert len(files)==len(out['files'])
        counts=Counter()
        for f in out['files']:
            assert f['packed_sha256']==files[f['file']]['sha256']
            assert f['nonidentical_reset_frames']==0 and f['reset']==f['native']
            counts.update(f['native'])
        extra=out['extras']
        headers=25*counts['frames']+sum(counts[z] for z in ['frame_header_B','block_header_B','checksum_B'])
        stored=int(part['bytes_on_disk'])
        unc=int(part['data_uncompressed_bytes'])+extra['mark_and_index_raw_B']
        q=dict(sample=tag,table=tbl,merge_uuid=source["uuid"],merge_time=source["t"],historical_B=hist,rebuilt_B=stored,drift_B=stored-hist,
               historical_unc_B=logged,rebuilt_unc_B=unc,unc_drift_B=unc-logged,
               frames=counts['frames'],sequences=counts['sequences'],sequence_B=counts['sequence_section_B'],
               literals_B=counts['literal_section_B'],raw_rle_B=counts['raw_block_B']+counts['rle_block_B'],
               headers_B=headers,marks_B=extra['marks_B'],primary_B=extra['primary_B'],other_B=extra['other_B'])
        assert stored==sum(q[i] for i in ('sequence_B','literals_B','raw_rle_B','headers_B','marks_B','primary_B','other_B'))
        checks.append(q)
    physical=dict(sample=tag)
    for key in ['sequence_B','literals_B','raw_rle_B','headers_B','marks_B','primary_B','other_B']:
        physical[key]=checks[0][key]-checks[1][key]
    physical.update(index_B=-I,bridge_B=checks[1]['drift_B']-checks[0]['drift_B'])
    assert sum(v for k,v in physical.items() if k.endswith('_B'))==S
    physical.update(net_B=S,seq_share_of_net_pct=physical['sequence_B']*100/S)
    body,=[f for f in d['layout']['api']['files'] if f['file']==d['body_check']['file']]
    assert body['raw_sha256']==e['body_sha256'] and body['raw_B']==e['body_B']==d['body_check']['raw_B']
    a,j,w,f=[x['zstd_B'] for x in (body['native'],body['joined'],body['wide'],e['first512'])]
    # The intervention holds charged bytes outside the body frames fixed.
    row=dict(sample=tag,request_B=R,message_B=D,request_index_B=I,original_body_zstd_B=a,
             joined128_B=j,joined512_B=w,first512_B=f,reset_B=a-j,window_B=j-w,
             repeats_B=w-f,other_B=R-a+f-D,index_B=-I,net_B=S)
    assert sum(row[k+'_B'] for k in TERMS[:-1])==S
    row.update({k+'_pp':row[k+'_B']*100/R for k in TERMS})
    row.update(requests=e['requests'],repeated_occurrences=e['repeats'],nearest_max_B=e['nearest_max_B'],
               body_frames=body['native']['frames'],repeat_seq_B=body['wide']['sequence_section_B']-e['first512']['sequence_section_B'],
               repeat_lit_B=body['wide']['literal_section_B']-e['first512']['literal_section_B'])
    # Split the layout term into physical components after elision.
    for dest,keys in [('sequence',['sequence_section_B']),('literals',['literal_section_B']),
                      ('raw_rle',['raw_block_B','rle_block_B']),
                      ('headers',['block_header_B','frame_header_B','checksum_B'])]:
        row['other_'+dest+'_B']=physical[dest+'_B']+sum(e['first512'].get(key,0)-body['native'].get(key,0) for key in keys)
    for key in ['marks_B','primary_B','other_B','bridge_B']:
        row['other_'+key]=physical[key]
    assert row['other_B']==sum(v for k,v in row.items() if k.startswith('other_') and k.endswith('_B') and k!='other_B')
    row['repeat_remaining_B']=row['repeats_B']-row['repeat_seq_B']-row['repeat_lit_B']
    cube={0:a,1:j,2:e['split512_B'],3:w,4:e['projected128_B'],5:e['first128']['zstd_B'],6:e['projected512_B'],7:f}
    sensitivity=[]
    for perm in permutations(range(3)):
        bits=0
        delta={}
        for i in perm:
            nxt=bits | (1<<i)
            delta[TERMS[i]+'_B']=cube[bits]-cube[nxt]
            bits=nxt
        assert sum(delta.values())==a-f
        sensitivity.append(dict(sample=tag,order='>'.join(TERMS[i] for i in perm),**delta))
    row['repeats_min_B']=min(p['repeats_B'] for p in sensitivity)
    row['repeats_max_B']=max(p['repeats_B'] for p in sensitivity)
    return row,checks,physical,sensitivity

def generate(root,out,tex):
    out.mkdir(parents=True,exist_ok=True)
    merges=read(HOME/'results/eab/rev10/e0/draft9_out/rev9_partlog_merges.csv')
    rows,checks,ledger,orders=[],[],[],[]
    for source in native_sizes(HOME):
        row,detail,physical,paths=measure(root,source,merges)
        rows.append(row)
        checks.extend(detail)
        ledger.append(physical)
        orders.extend(paths)
    assert len(rows)==8 and len(checks)==24 and len(orders)==48
    for name,records in [('ATTRIBUTION',rows),('TABLE_CHECKS',checks),('PHYSICAL',ledger),('ORDER_SENSITIVITY',orders)]:
        write_csv(out/(name+'.csv'),records)
    summary=dict(tables=len(checks),exact_storage_and_unc=sum(r['drift_B']==r['unc_drift_B']==0 for r in checks),
        max_abs_table_drift_B=max(abs(r['drift_B']) for r in checks),frames_identical=sum(r['frames'] for r in checks),
        bodies_verified=sum(r['requests'] for r in rows),nearest_max_B=max(r['nearest_max_B'] for r in rows),
        body_frames=sum(r['body_frames'] for r in rows),orders=len(orders),
        positive_repeats=sum(p['repeats_B']>0 for p in orders),
        positive_sequence_delta=sum(p['sequence_B']>0 for p in ledger))
    for k in TERMS:
        x=[r[k+'_pp'] for r in rows]
        summary[k+'_pp']=dict(min=min(x),median=median(x),max=max(x))
    (out/'SUMMARY.json').write_text(json.dumps(summary,indent=2)+'\n')
    if tex:
        lines=['% Generated from native_eight/ATTRIBUTION.csv by attribute_native.py.']
        for r in rows:
            vals=[ORDER[r['sample']]]+['$%.1f$'%r[k+'_pp'] for k in TERMS]
            lines.append(' & '.join(vals)+' '+chr(92)*2)
        for path in tex:
            body='\n'.join(lines)+'\n'
            if path.name=='ko.tex' or 'ko' in path.parts:
                import re
                months={'Jan':1,'Feb':2,'Apr':4,'May':5}
                body=re.sub(r'^(Jan|Feb|Apr|May) (\d+) &',lambda m:f'{months[m[1]]}월 {m[2]}일 &',body,flags=re.M)
            path.write_text(body)
    print(json.dumps(summary,indent=2))

if __name__=='__main__':
    if not __debug__:
        raise RuntimeError('Assertions required')
    ap=argparse.ArgumentParser()
    ap.add_argument('--root',type=Path,default=ROOT)
    ap.add_argument('--out',type=Path,default=ROOT)
    ap.add_argument('--tex',action='append',type=Path)
    a=ap.parse_args()
    generate(a.root,a.out,a.tex)
