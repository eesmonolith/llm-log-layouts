"""Read pinned source in parallel with the existing v2 loader. No raw records to results."""
import os, pathlib, sys, struct, array, hashlib, json, time, random, concurrent.futures, pickle, zstandard as zs
P=pathlib.Path
ROOT=P(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code'))
from eab_rev6 import exgentic_loader as EX
from eab.stage import assign, api_bytes_of
from k1.model import canonical_request_bytes
S=ROOT/'processed/pvldb3_scale'
O=ROOT/'results/pvldb3_scale'
RP=ROOT/'results/pvldb_runpod/20261219/raw/pvldb_runpod/alldays'
SRC=P(json.loads((ROOT/'processed/eab/exgentic/v2r0421/loader_stats.json').read_text())['source'])
PAT=ROOT/'processed/pvldb_final_exp/patterns_v2r0421.json'
WORDS=[x['pattern'] for x in json.loads(PAT.read_text())['common']]
def dump(p,x):
    with p.open('x') as f: json.dump(x,f,indent=2); f.write('\n')
def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def digest(x): return hashlib.sha256(json.dumps(x,sort_keys=True).encode()).hexdigest()
def var(x):
    b=bytearray()
    while x>127:
        b.append((x%128)+128)
        x=x>>7
    b.append(x)
    return bytes(b)
def st(x):
    b=x.encode();return var(len(b))+b
def ns(x):return b'\1' if x is None else b'\0'+st(x)
def typed(m):
    return st(m['role'])+ns(m['content'])+ns(m.get('tool_name'))+struct.pack('<qd',m['tokens'],m['ts'])+st(m['user'])
def work(file):
    # Unmodified v2 session generator, restricted to one verified file per worker.
    import types
    EX.glob=types.SimpleNamespace(glob=lambda _: [file])
    inp=P(file)
    path=S/(inp.stem+'.stage')
    idx=[]
    enc=zs.ZstdCompressor(level=2)
    with path.open('xb') as f:
        for s in EX.load_exgentic(str(SRC),'all','v2'):
            sid=s['sid']
            msgs,mj,blen,parent,ords,_=assign(s)
            assert all(set(m).issubset({'role','content','tool_name','tokens','ts','user'}) for m in msgs)
            hits=[any(w in (m['content'] or '') for m in msgs) for w in WORDS]
            meta=[(msgs[oo[-1]]['ts'],sum(msgs[o]['tokens'] for o in oo),oo) for oo in ords]
            raw=([x.encode() for x in mj],[typed(x) for x in msgs],parent,meta)
            b=enc.compress(pickle.dumps(raw,protocol=5))
            idx.append((sid,s['tenant'],inp.stem,f.tell(),len(b),len(msgs),len(ords),api_bytes_of(blen,ords),hits,sorted({int(r[2]//86400) for r in EX.SIDE[-len(ords):]})))
            f.write(b)
    dump(S/(inp.stem+'.json'),idx)
    print(inp.stem,len(idx),time.time(),flush=True)
def load(row):
    with (S/(row[2]+'.stage')).open('rb') as f:
        f.seek(row[3]); return pickle.loads(zs.ZstdDecompressor().decompress(f.read(row[4])))
def main():
    os.umask(0o077)
    pins=json.loads((ROOT/'artifact_pvldb/data/sources.json').read_text())['sources']['exgentic_v2']
    files=sorted((SRC/'data/train').glob('*.parquet'))
    assert len(files)==9
    for p in files: assert [k['sha256'] for k in pins['files'] if k['path']=='data/train/'+p.name]==[sha(p)]
    todo=[p for p in files if not (S/(p.stem+'.json')).exists()]
    with concurrent.futures.ProcessPoolExecutor(max_workers=5) as workers:
        list(workers.map(work,sorted(todo,key=lambda f:-f.stat().st_size)))
    seen=set()
    data=[]
    for f in files:
        for r in json.loads((S/(f.stem+'.json')).read_text()):
            k=0;sid=r[0]
            while sid in seen:
                k+=1;sid=f'{r[0]}~{k}'
            r[0]=sid;seen.add(sid);data.append(r)
    calls=[(r[0],j) for r in data for j in range(r[6])]
    rng=random.Random(7)
    probes=[rng.choice(calls) for i in range(30)]
    counts=[len(seen),len(calls),sum(r[7] for r in data)]
    oracle=json.loads((RP/'oracle.json').read_text())
    hits=[sum(r[8][i] for r in data) for i in range(3)]
    days=set(x for r in data for x in r[9])
    assert counts==json.loads((RP/'source.json').read_text())['counts'] and len(days)==21
    assert digest(probes)==oracle['q1_probes_hash'] and hits==oracle['q2_hits']
    dump(S/'index.json',dict(probes=probes,data=sorted(data)))
    dump(O/'stage.json',dict(counts=counts,messages=sum(r[5] for r in data),days=len(days),source_revision=pins['revision'],source_sha256=[sha(p) for p in files],stage_sha256={f.name:sha(f) for f in S.glob('*.stage')},probes=digest(probes),hits=hits,patterns_sha256=sha(PAT),script=sha(P(__file__)),index=sha(S/'index.json')))
    print('verified',counts,hits)
if __name__=='__main__':main()
