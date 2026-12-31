"""Adjacent-call prefix changes on source-verified stages. No text is exported."""
import argparse, collections, hashlib, itertools, json, os, platform, sys
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
ROOT = Path(__file__).resolve().parents[2]
TAGS = 'v2d0224 v2d0128 v2d0503 v2d0423 v2r0125 v2r0412 v2r0421 ohs21'.split()
SAMPLES = {('2026-'+s[-4:-2]+'-'+s[-2:]) if s != 'ohs21' else s:s for s in TAGS}
def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f,'sha256').hexdigest()

def ref(tag):
    r=json.loads((ROOT/'results/pvldb_source_oracle/20261227'/f'{tag}.json').read_text())
    assert r['source_stable'] and not r['mismatched_keys'] and not r['mismatched_bytes']
    return r

def counts(sequences, normalized):
    out=collections.Counter(sessions=1,requests=len(sequences),multicall=int(len(sequences)>1))
    assert sequences
    for label,getkey in [('canonical',lambda i:i),('role_content',lambda i:normalized[i])]:
        out[label+'_transitions']=0
        out[label+'_shorter']=0
        out[label+'_mismatch']=0
        last=None
        for seq in sequences:
            items=list(map(getkey,seq))
            if last is not None and items[:len(last)]!=last:
                out[label+'_transitions']+=1
                if len(items)<len(last) and last[:len(items)]==items:
                    out[label+'_shorter']+=1
                else:
                    out[label+'_mismatch']+=1
            last=items
        out[label+'_sessions']=int(bool(out[label+'_transitions']))
    return out

def group(stage,table,columns,receipt):
    path=stage/(table+'.parquet')
    assert sha(path)==receipt['staged_sha256'][path.name]
    def gen():
        for b in pq.ParquetFile(path).iter_batches(batch_size=128,columns=columns,use_threads=False):
            yield from b.to_pylist()
    return itertools.groupby(gen(),key=lambda r:r['sid'])

def profile(work,tag):
    receipt=ref(tag)
    stage=work/'processed/eab'/('openhands' if tag=='ohs21' else 'exgentic')/tag
    msg=group(stage,'messages',['sid','ord','role','content','tool_name','tokens','ts','user'],receipt)
    req=group(stage,'requests',['sid','turn','ords'],receipt)
    totals=collections.Counter()
    seen=set()
    for (s,messages),(t,requests) in zip(msg,req,strict=True):
        assert s==t and s not in seen
        seen.add(s)
        tokens={}
        exact={}
        members={}
        for m in messages:
            o=m.pop('ord')
            del m['sid']
            assert o not in members
            members[o]=exact.setdefault(tuple(m.values()),len(exact))
            tokens[members[o]]=(m['role'],m['content'])
        sequences=[]
        for turn,r in enumerate(requests):
            assert turn==r['turn']
            sequences.append([members[o] for o in r['ords']])
        totals.update(counts(sequences,tokens))
    assert totals['requests']==receipt['requests']
    return dict(totals)

def main():
    assert __debug__
    parser=argparse.ArgumentParser()
    parser.add_argument('--work',type=Path,default=ROOT)
    args=parser.parse_args()
    pa.set_cpu_count(1)
    out=args.work/'results/pvldb9_daily/prefix.json'
    out.parent.mkdir(parents=True,exist_ok=True)
    rows={t:profile(args.work,t) for t in TAGS}
    payload=dict(python=platform.python_version(),pyarrow=pa.__version__,
                 system=platform.system(),machine=platform.machine(),script=sha(Path(__file__)),samples=rows)
    if out.exists():
        assert json.loads(out.read_text())==payload
    else:
        with out.open('x') as f:json.dump(payload,f,sort_keys=True,indent=2);f.write('\n')
    for t,r in rows.items():
        print(t, r['sessions'],r['multicall'],r['canonical_sessions'],r['role_content_sessions'])
    print(dict(sum((collections.Counter(r) for r in rows.values()),collections.Counter())))
if __name__=='__main__':main()
