"""Verify complete canonical bodies and query target sets against the original public files."""
from base import *
import struct,types,hashlib,concurrent.futures
from eab_rev6 import exgentic_loader as loader
from k1.model import mjson
from eab.common import make_msg

def decode(binary):
    k=0
    def field(optional=False):
        nonlocal k
        if optional:
            flag=binary[k];k+=1
            if flag==1:return None
            assert flag==0
        size=0;shift=0
        while True:
            b=binary[k];k+=1;size|=(b&127)<<shift
            if b<128:break
            shift+=7
        text=binary[k:k+size].decode('utf-8')
        k+=size
        return text
    role=field();content=field(True);tool=field(True)
    tokens,ts=struct.unpack_from('<qd',binary,k)
    k+=16
    user=field()
    assert k==len(binary)
    return make_msg(role,content,tokens,ts,user,tool)

def one(item):
    file,rows,targets=item
    loader.glob=types.SimpleNamespace(glob=lambda _: [file])
    n=m=bytes_checked=occ=0
    hits={k:0 for k in targets}
    sessions=0
    for s in loader.load_exgentic(str(R.SRC),'all','v2'):
        j,row=rows.pop(s['sid'])
        assert row[1]==s['tenant'] and file.stem==row[2]
        mj,mt,par,meta=R.load(row)
        assert len(mj)==len(mt)==len(par)==row[5]
        typed=[mjson(decode(b)).encode() for b in mt]
        assert typed==mj
        cache={};contents=set()
        assert len(s['requests'])==len(meta)==row[6]
        for req,(ts,tokens,ords) in zip(s['requests'],meta):
            assert len(req)==len(ords)>0 and ts==req[-1]['ts'] and tokens==sum(x['tokens'] for x in req)
            # Canonical arrays are compact JSON of the ordered messages. Cache only by object identity.
            for obj in req:
                if id(obj) not in cache:
                    cache[id(obj)]=mjson(obj).encode()
                    if obj['content']:contents.add(obj['content'])
            original=b'['+b','.join(cache[id(obj)] for obj in req)+b']'
            assert original==b'['+b','.join(mj[o] for o in ords)+b']'
            assert original==b'['+b','.join(typed[o] for o in ords)+b']'
            bytes_checked+=len(original)
            occ+=len(req)
            n+=1
        for k,t in targets.items():
            yes=any(t['word'] in content for content in contents)
            assert yes==(j in t['rows'])
            hits[k]+=yes
        m+=len(mj)
        sessions+=1
    assert not rows
    return dict(shard=file.stem,sessions=sessions,requests=n,messages=m,body_B=bytes_checked,occurrences=occ,hits=hits)

def main():
    stage=read(R.O/'stage.json')
    orig=sorted((R.SRC/'data/train').glob('*.parquet'))
    assert len(orig)==9 and [sha(p) for p in orig]==stage['source_sha256']
    data=check()['data']
    table={r[0]:(i,r) for i,r in enumerate(data)}
    assert len(table)==len(data)
    targets=read(P/'targets.json')
    for t in targets.values():t['rows']=set(t['rows'])
    jobs=[(f,{s:(i,r) for s,(i,r) in table.items() if r[2]==f.stem},targets) for f in orig]
    jobs.sort(key=lambda x:-x[0].stat().st_size)
    with concurrent.futures.ProcessPoolExecutor(max_workers=3) as pool:
        rows=list(pool.map(one,jobs))
    totals={k:sum(r[k] for r in rows) for k in ('sessions','requests','messages','body_B','occurrences')}
    totals['hits']={k:sum(r['hits'][k] for r in rows) for k in targets}
    assert [totals[k] for k in ('sessions','requests','messages','body_B')]==[9078,206915,914671,29996366328]
    assert totals['hits']=={k:len(x['rows']) for k,x in targets.items()}
    save(O/'source.json',dict(totals=totals,shards=rows,checked=True,script=sha(Path(__file__)),stream=sha(O/'stream/complete.json'),pins=stage['source_sha256']))
    print(totals)
if __name__=='__main__':main()
