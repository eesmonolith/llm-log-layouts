"""Exploratory estimator for the cost of ordered request-index fields.

The staged inputs are pre-compression. The proxy does not open any target data
files, use target part boundaries, or read the request/message payloads.
"""
import argparse, csv, ctypes as C, hashlib, json, random, statistics, struct, sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
pa.set_cpu_count(1)
pa.set_io_thread_count(1)
code=Path(__file__).resolve().parent
root=code.parents[1]
sys.path[:0]=[str(code),str(root/'code/pvldb_mechanism')]
from count import names,stage
from section_ledger import reencode,z
from measure_serializations import uleb128

CHUNK_ROWS=8192
BLOCK=1<<20
SEED=20261227
single=names[-1]
replays=['general_chat','tool_trajectories','oh_anchor']
key={'single_turn_replay':'one_turn_negative'}
def sha(f):
    with f.open('rb') as s:
        return hashlib.file_digest(s,'sha256').hexdigest()
def read(f):
    with f.open() as s:return list(csv.DictReader(s))
def write(f,rows):
    with f.open('x') as s:
        w=csv.DictWriter(s,fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
def size(raw):
    assert len(raw)
    result=0
    for start in range(0,len(raw),BLOCK):
        b=bytes(raw[start:start+BLOCK])
        addr=C.cast(C.c_char_p(b),C.c_void_p).value
        # Re-encoder independently checks the entire decoded output.
        result+=25+len(reencode(addr,len(b),27))
    return result

def row_columns(rows,rng):
    sid,turn,ts,tokens,lengths,ids,shuffle=(bytearray() for _ in range(7))
    for s,t,ztime,token,v in rows:
        b=s.encode('utf8')
        sid+=uleb128(len(b))+b
        turn+=struct.pack('<i',t)
        ts+=struct.pack('<d',ztime)
        tokens+=struct.pack('<q',token)
        lengths+=struct.pack('<Q',len(v))
        ids+=struct.pack(f'<{len(v)}i',*v)
        u=list(v)
        rng.shuffle(u)
        assert sorted(v)==sorted(u)
        shuffle+=struct.pack(f'<{len(v)}i',*u)
    return dict(session=sid,turn=turn,event=ts,token=tokens,refs=lengths+ids,shuffle=lengths+shuffle)

def profile(sample,path):
    f=pq.ParquetFile(path)
    rows=[]
    for batch in f.iter_batches(columns=['sid','turn','ts','tokens','ords'],use_threads=False):
        rows.extend(zip(*(c.to_pylist() for c in batch.columns)))
    rows.sort(key=lambda r:r[:2])
    assert len(rows)==len({r[:2] for r in rows})
    rng=random.Random(SEED)
    sums={}
    raw=0
    for i in range(0,len(rows),CHUNK_ROWS):
        for label,column in row_columns(rows[i:i+CHUNK_ROWS],rng).items():
            sums[label]=sums.get(label,0)+size(column)
            if label!='shuffle':
                raw+=len(column)
    proxy=sum(sums.values())-sums['shuffle']
    return dict(sample=sample,requests=len(rows),raw_B=raw,proxy_B=proxy,
                **{label+'_B':v for label,v in sums.items()})

def main(dest):
    files={}
    def source(f):
        files[str(f.relative_to(root))]=sha(f)
        return f
    features=[]
    for n in names+replays:
        p=stage(n) if n in names else root/'processed/eab/rev14/staged/main_v3'/n
        features.append(profile(n,source(p/'requests.parquet')))
    sym=read(source(root/'results/pvldb_symmetric/20261227/SYMMETRIC.csv'))
    target={r['sample']:(int(r['requests']),int(r['request_index_B'])) for r in sym if r['level']=='3'}
    for n in [single]+replays:
        d=root/'results/eab/rev14/20261109_generalization_v1'/key.get(n,n)
        idx,=[r for r in read(source(d/'cells_parts.csv')) if r['table']=='arr_req' and r['state']=='final' and
           r['cfg_name']=='B128_W128' and r['key']=='sess' and r['order']=='replay' and r['view']=='msg']
        target[n]=(int(idx['rows']),int(idx['bytes_on_disk']))
    for r in features:
        n=r['sample']
        rows,idx=target[n]
        assert rows==r['requests']
        r['idx_B']=idx
        r['resid_B']=idx-r['proxy_B']
    for r in features:
        train=[row for row in features[:8] if row['sample']!=r['sample']]
        overhead=statistics.median(row['resid_B'] for row in train)
        a=r['idx_B']/r['requests']
        b=(r['proxy_B']+overhead)/r['requests']
        r.update(heldout='loo' if r['sample'] in names[:8] else 'replay',
            trained_on='|'.join(s['sample'] for s in train),median_offset_B=overhead,
            actual=a,pred=b,abs_err=abs(a-b),uncalibrated_err=abs(a-r['proxy_B']/r['requests']),
            mean_err=abs(a-statistics.mean(t['idx_B']/t['requests'] for t in train)),
            refs_per_req=r['refs_B']/r['requests'],shuffle_per_req=r['shuffle_B']/r['requests'])
    write(dest/'index_profile.csv',features)
    def check(group):
        return dict(n=len(group),mae=statistics.mean(t['abs_err'] for t in group),max_abs_err=max(t['abs_err'] for t in group),
                    mae_uncal=statistics.mean(t['uncalibrated_err'] for t in group),
                    mae_mean=statistics.mean(t['mean_err'] for t in group),
                    shuffle_larger=sum(t['shuffle_B']>t['refs_B'] for t in group))
    version=z.LIB.ZSTD_versionNumber()
    summary=dict(level=3,window=27,ldm=True,row_group=CHUNK_ROWS,block_B=BLOCK,shuffle_seed=SEED,
                 zstd=version,arrow=pa.__version__,loo=check(features[:8]),replays=check(features[8:]))
    for f in [Path(__file__),code/'count.py',root/'code/pvldb_mechanism/measure_serializations.py',
              root/'code/pvldb_mechanism/section_ledger.py',root/'code/pvldb_mechanism/native_regroup.py']:source(f)
    with (dest/'index_check.json').open('x') as s:json.dump(dict(summary,inputs=files,output_sha256=sha(dest/'index_profile.csv')),s,indent=2)
    print(summary)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('output',type=Path)
    main(p.parse_args().output)
