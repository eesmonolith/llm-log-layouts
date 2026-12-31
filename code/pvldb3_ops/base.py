"""Standalone control using the Apr21 factorial harness and canonical SQL from W10."""
import sys, os, re, platform, time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'code'/d) for d in ('pvldb_factor','pvldb_tier2_query')]
from common import *
import measure as M, q1sql as Q
assert 'pvldb_factor' in M.__file__
def setup(name):
    assert re.fullmatch('[a-z0-9_]+',name)
    p=ROOT/'processed/pvldb3_ops'/name
    out=ROOT/'results/pvldb3_ops'/name
    H.R10=str(p); H.CH_DATA=str(p/'ch_data'); H.TMP=str(p/'tmp'); H.RES=str(out)
    H.HTTP,H.TCP=19368,19369
    return p,out
def gold():
    import pyarrow.parquet as pq
    literals={'error':'Error', 'rare':oracle()['rare',0][0]}
    ids={k:set() for k in literals}
    allkeys=set()
    for batch in pq.ParquetFile(STAGE/'api.parquet').iter_batches(batch_size=64,columns=['sid','turn','body']):
        for r in batch.to_pylist():
            key=r['sid'],r['turn']
            assert key not in allkeys
            allkeys.add(key)
            a=json.loads(r['body'])
            for label,lit in literals.items():
                if any(lit in (m['content'] or '') for m in a):ids[label].add(key)
    assert len(allkeys)==7984 and all(ids.values())
    return literals,ids
def fingerprint(t):
    return hashlib.sha256(json.dumps(sorted(t),separators=(',',':')).encode()).hexdigest()
def main(name):
    p,out=setup(name); check()
    assert not p.exists() and not out.exists()
    p.mkdir(mode=0o700); out.mkdir()
    H.env_json(str(out/'env.json'),dict(versions={x:metadata.version(x) for x in ['clickhouse-connect','pyarrow','numpy','psutil']},inputs=hashes(),granule=64,settings=cfg(0),host=platform.platform(),script=sha(__file__)))
    with server() as spec:
        W=H.Win(TAG,orders=('real',))
        assert W.ws.api.num_rows==7984
        for v in VIEWS:
            rows=H.run_cell(None,W,'real',v,'sess',CFG,str(out/'build.csv'),dict(layout=v,setting='B16'),DBN='fact_'+v,keep=True)
            end=rows[-1]; assert end['n_sessions']==287 and end['parts']==(2 if v=='msg' else 1)
            print(v,end['bytes'],flush=True)
    lits,ids=gold()
    save(out/'oracle.json',{label:dict(requests=len(t),sessions=len(set(x for x,y in t)),sha256=fingerprint(t),literal_sha256=hashlib.sha256(lits[label].encode()).hexdigest()) for label,t in ids.items()})
    print('Build verified')
if __name__=='__main__':main(sys.argv[1])
