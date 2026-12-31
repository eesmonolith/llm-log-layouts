"""Read-only source replay. Emit sample totals only. Run from the project root."""
import sys, hashlib, json, platform, struct, time, traceback
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code'))
from eab_rev6 import exgentic_loader as EX, openhands_loader as OH
from k1.model import canonical_request_bytes
TAGS={'ohs21':8475,'v2r0421':7984,'v2r0412':1011,'v2r0125':1472,
      'v2d0224':7650,'v2d0128':41362,'v2d0503':4890,'v2d0423':10435}
PAIRED={'ohs21':(6,122,250),'v2r0421':(6,86,237)}
PINS=ROOT/'data/sources.json'
BASE=ROOT/'results/pvldb_mechanism/20261227'
MANIFEST=ROOT/'results/eab/rev11/20261105_845d8da0/practical/manifest.json'

def dump(p,d):
    with p.open('x') as f:
        json.dump(d,f,sort_keys=True,indent=2)
        f.write('\n')

def digest(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for b in iter(lambda:f.read(1<<20),b''):
            h.update(b)
    return h.hexdigest()

def patterns(tag):
    path=ROOT/'processed/pvldb_final_exp'/('patterns_'+tag+'.json')
    p=json.loads(path.read_text())
    assert list(p)==['rare','medium','common']
    single={k:v[0] for k,v in p.items()}
    actual=hashlib.sha256(json.dumps(single,indent=1).encode()).hexdigest()
    assert actual==json.loads(MANIFEST.read_text())['pattern_sha256'][tag]
    assert tuple(v['sessions'] for v in single.values())==PAIRED[tag]
    words=[(k,i+1,x) for k,v in p.items() for i,x in enumerate(v)]
    assert len(words)==len({x['pattern'] for k,i,x in words})==9
    return words,{'mac_file_sha256':digest(path),'vm_manifest_sha256':digest(MANIFEST),'vm_file_sha256':actual}

def api_rows(p):
    for b in pq.ParquetFile(p).iter_batches(batch_size=32,columns=['sid','turn','body'],use_threads=False):
        yield from zip(*(c.to_pylist() for c in b.columns))

def compare_q2(p,words,source,seen):
    hits=[set() for _ in words]
    staged=set()
    for b in pq.ParquetFile(p).iter_batches(batch_size=4096,columns=['sid','content'],use_threads=False):
        sid,c=b.columns
        staged.update(pc.unique(sid).to_pylist())
        for j,(_,_,x) in enumerate(words):
            hits[j].update(pc.unique(pc.filter(sid,pc.match_substring(c,x['pattern']))).to_pylist())
    assert seen==staged
    rows=[]
    for (k,i,x),a,b in zip(words,source,hits):
        rows.append(dict(frequency=k,ordinal=i,vm=i==1,sessions=len(seen),manifest_hits=x['sessions'],
                         source_hits=len(a),staged_message_hits=len(b),symmetric_difference=len(a^b)))
        assert a==b and len(a)==x['sessions'] and len(seen)==x['sessions_total']
    return rows

def check(tag):
    oh=tag=='ohs21'
    stage=ROOT/'processed/eab'/('openhands' if oh else 'exgentic')/tag
    st=stage/'loader_stats.json'
    meta=json.loads(st.read_text())
    root=Path(meta['source'])
    api=stage/'api.parquet'
    msg=stage/'messages.parquet'
    if oh:
        paths=[root/'metadata.json',root/'output.jsonl']
        stream=OH.load_openhands(str(root))
    else:
        paths=sorted((root/'data/train').glob('*.parquet'))
        assert len(paths)==9 and meta['version']=='v2'
        assert meta['subset']=='day:2026-'+tag[3:5]+'-'+tag[5:]
        stream=EX.load_exgentic(str(root),meta['subset'],'v2')
    refs=[digest(p) for p in paths]
    pins=json.loads(PINS.read_text())['sources']['openhands' if oh else 'exgentic_v2']
    for p,ref in zip(paths,refs):
        match=[f for f in pins['files'] if p.as_posix().endswith(f['path'])]
        assert len(match)==1 and match[0]['sha256']==ref and p.stat().st_size==match[0]['size']
    receipt=BASE/'native_eight/matched/receipts'/(tag+'.json')
    ledger=BASE/'serializations'/(tag+'.json')
    expected=json.loads(ledger.read_text())
    locked=json.loads(receipt.read_text())['staged_inputs_sha256']
    staged={f:digest(stage/f) for f in ('api.parquet','messages.parquet','requests.parquet')}
    assert all(locked[k]==v==expected['staged_inputs_sha256'][k] for k,v in staged.items())
    report=dict(sample=tag,source_files_sha256=refs,staged_sha256=staged,stats_sha256=digest(st),
                pin_manifest_sha256=digest(PINS),native_receipt_sha256=digest(receipt),serialization_ledger_sha256=digest(ledger))
    words=[]
    if tag in PAIRED:
        words,report['patterns']=patterns(tag)
    hits=[set() for _ in words]
    rows=api_rows(api)
    seen=set()
    n=size=renamed=0
    h=hashlib.sha256()
    for s in stream:
        sid=s['sid']
        if sid in seen:
            k=1
            while f'{sid}~{k}' in seen:
                k+=1
            sid=f'{sid}~{k}'
            renamed+=1
        seen.add(sid)
        contents=set()
        for turn,req in enumerate(s['requests']):
            key,t,body=next(rows)
            assert key==sid and t==turn
            canonical=canonical_request_bytes(req)
            assert canonical==body.encode('utf-8')
            h.update(struct.pack('<Q',len(canonical)))
            h.update(canonical)
            size+=len(canonical)
            n+=1
            if words:
                contents.update(m['content'] for m in req)
        for j,(_,_,x) in enumerate(words):
            if any(x['pattern'] in c for c in contents):
                hits[j].add(sid)
    assert next(rows,None) is None
    assert n==TAGS[tag]==meta['requests'] and len(seen)==meta['sessions']
    assert n==expected['canonical_requests_verified'] and size==expected['body_B_without_framing']
    assert len(seen)==expected['sessions']
    if words:
        report['q2']=compare_q2(msg,words,hits,seen)
    assert refs==[digest(p) for p in paths]
    report.update(sessions=len(seen),renamed=renamed,requests=n,canonical_B=size,stream_sha256=h.hexdigest(),
                  mismatched_keys=0,mismatched_bytes=0,source_stable=True)
    return report

def main(out):
    if not __debug__: raise RuntimeError()
    out.mkdir(exist_ok=False,parents=True)
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    code=[Path(__file__)]+[ROOT/'code'/f for f in ('eab_rev6/exgentic_loader.py','eab_rev6/openhands_loader.py',
                                                   'eab/common.py','eab/stage.py','k1/model.py')]
    dump(out/'env.json',dict(host=platform.platform(),python=sys.version,pyarrow=pa.__version__,seed=None,
                              start=time.strftime('%Y-%m-%d %H:%M:%S %z'),code_sha256={p.name:digest(p) for p in code}))
    results=[]
    for tag in TAGS:
        print('START',tag,flush=True)
        d=check(tag)
        dump(out/(tag+'.json'),d)
        results.append(d)
        print('PASS',tag,d['requests'],d['canonical_B'],flush=True)
    assert len({tuple(x['source_files_sha256']) for x in results[1:]})==1
    assert sum(x['requests'] for x in results)==83279
    dump(out/'complete.json',dict(requests=83279,canonical_B=sum(x['canonical_B'] for x in results),
                                  q2_sets=sum(len(x.get('q2',[])) for x in results),mismatched_keys=0,
                                  mismatched_bytes=0,files_sha256={p.name:digest(p) for p in out.glob('*.json')}))

if __name__=='__main__':
    try:
        main(ROOT/'results/pvldb_source_oracle'/sys.argv[1])
    except Exception as e:
        print('STOP',type(e).__name__,[(Path(f.filename).name,f.lineno) for f in traceback.extract_tb(e.__traceback__)])
        sys.exit(1)
