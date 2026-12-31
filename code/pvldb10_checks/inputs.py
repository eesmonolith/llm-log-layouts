"""Count prefix changes with and without the response. Export only per-sample totals."""
import argparse, collections, csv, datetime as dt, itertools, json, sys
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code/pvldb9_daily'))
from prefix import TAGS, SAMPLES, group, ref, sha

def ts(s):
    d=dt.datetime.fromisoformat(s)
    return (d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)).timestamp()

def boundaries(folder):
    files=sorted((folder/'data/train').glob('*.parquet'))
    assert len(files)==9
    hashes=[sha(p) for p in files]
    assert all(ref(tag)['source_files_sha256']==hashes for tag in TAGS if tag!='ohs21')
    answer=collections.defaultdict(dict)
    cols=['session_id']+['spans.list.element.'+k for k in
        ('end_time','status.code','attributes.gen_ai.input.messages','attributes.gen_ai.output.messages')]
    for file in files:
        for b in pq.ParquetFile(file).iter_batches(batch_size=8,columns=cols,use_threads=False):
            spans=b.column(1)
            flat=spans.flatten()
            at=flat.field('attributes')
            good_input=pc.fill_null(pc.greater(pc.binary_length(at.field('gen_ai.input.messages')),0),False)
            outputs=at.field('gen_ai.output.messages')
            code=flat.field('status').field('code')
            times=flat.field('end_time')
            offsets=spans.offsets.to_pylist()
            for i,sid in enumerate(b.column(0).to_pylist()):
                indices=range(offsets[i]-offsets[0],offsets[i+1]-offsets[0])
                if not indices:continue
                order=sorted(indices,key=lambda j:ts(times[j].as_py()))
                date=dt.datetime.fromtimestamp(ts(times[order[0]].as_py()),dt.timezone.utc).date().isoformat()
                if date not in SAMPLES:continue
                counts=[len(json.loads(outputs[j].as_py())) for j in order
                        if code[j].as_py()==1 and good_input[j].as_py() and outputs[j].as_py()]
                if counts:
                    m=answer[SAMPLES[date]]
                    assert sid not in m
                    m[sid]=counts
    return answer

def changed(arrays):
    return sum(b[:len(a)]!=a for a,b in zip(arrays,arrays[1:]))

def sample(work,tag,limits):
    receipt=ref(tag)
    oh=tag=='ohs21'
    stage=work/'processed/eab'/('openhands' if oh else 'exgentic')/tag
    msg=group(stage,'messages',['sid','ord','role','content','tool_name','tokens','ts','user'],receipt)
    req=group(stage,'requests',['sid','turn','ords'],receipt)
    totals=collections.Counter()
    for (s,ms),(t,rs) in zip(msg,req,strict=True):
        assert s==t
        ids={}; keys={}; roles={}
        for m in ms:
            o=m.pop('ord'); del m['sid']
            ids[o]=keys.setdefault(tuple(m.values()),len(keys))
            roles[o]=m['role']
        full=[]; bare=[]
        cuts=None if oh else limits.pop(s)
        for i,r in enumerate(rs):
            assert i==r['turn']
            ords=r['ords']
            if oh:
                # OH loader ends each request with the entire adjacent assistant run.
                n=0
                for o in reversed(ords):
                    if roles[o]!='assistant':break
                    n+=1
                assert n
            else:
                n=cuts[i]
            assert 0<=n<=len(ords)
            full.append([ids[o] for o in ords])
            bare.append(full[-1][:len(ords)-n])
            totals.update(responses=n,multiple_outputs=int(n>1),empty_outputs=int(n==0))
        assert full and (oh or len(full)==len(cuts))
        f,g=changed(full),changed(bare)
        totals.update(sessions=1,requests=len(full),full_sessions=int(f>0),input_sessions=int(g>0),
                      full_transitions=f,input_transitions=g,both_sessions=int(g>0 and f>0))
    assert not limits and totals['requests']==receipt['requests']
    return dict(sample=tag,**totals)

if __name__=='__main__':
    assert __debug__
    ap=argparse.ArgumentParser()
    ap.add_argument('--work',type=Path,required=True)
    ap.add_argument('--source',type=Path,required=True,help='Pinned Exgentic v2 directory containing data/train')
    ap.add_argument('--out',type=Path,required=True)
    args=ap.parse_args()
    pa.set_cpu_count(1)
    limits=boundaries(args.source)
    rows=[sample(args.work,t,limits[t]) for t in TAGS]
    with args.out.open('x',newline='') as f:
        w=csv.DictWriter(f,fieldnames=rows[0],lineterminator='\n')
        w.writeheader(); w.writerows(rows)
    for row in rows:print(row['sample'],row['sessions'],row['full_sessions'],row['input_sessions'])
