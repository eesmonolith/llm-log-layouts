"""Recheck pairing, queries, timing populations and residency before writing summaries."""
import sys, csv, json, math, random, hashlib, statistics, collections
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
VIEWS=('req','typ','msg')
PATHS=(*VIEWS,'typ_sql','msg_sql')
def sha(f):return hashlib.sha256(f.read_bytes()).hexdigest()
def read(f):
    with f.open() as h:return list(csv.DictReader(h))
def write(f,rs):
    with f.open('w',newline='') as h:
        w=csv.DictWriter(h,list(rs[0]));w.writeheader();w.writerows(rs)
def load(f):return json.loads(f.read_text())
def run(name,label):
    root=ROOT/'results/pvldb3_ops'/name
    run=root/label
    env=load(run/'env.json')
    build=load(root/'env.json')
    for f,s in {**env['driver'],**build['inputs']}.items():assert sha(ROOT/f)==s,f
    assert build['script']==sha(ROOT/'code/pvldb3_ops/base.py')
    assert env['settings']==build['settings']
    assert load(run/'server_slot0.json')['version']==load(root/'server_slot0.json')['version']=='26.10.2.103'
    orig={z['layout']:int(z['merged_B']) for z in read(ROOT/'results/pvldb_factor/apr21/sizes.csv')}
    sizes={z['view']:int(z['bytes']) for z in read(root/'build.csv') if z['state']=='final'}
    assert orig==sizes
    gold=load(root/'oracle.json')
    observations=read(run/'times.csv')
    prof=collections.defaultdict(list)
    for r in read(run/'profile.csv'):prof[r['call']].append(r)
    assert set(prof)=={r['call'] for r in observations}
    cells=[('q1',str(j),v) for j in range(50) for v in PATHS]+[(k,x,v) for k in ('sessions','calls') for x in ('error','rare') for v in VIEWS]
    valid=[]
    for i in range(4):
        rr=cells.copy();random.Random(env['seed']+i).shuffle(rr)
        if i==0:rr.sort(key=lambda z:z[0]=='q1')
        valid.extend((i,j,*t,mode) for j,t in enumerate(rr) for mode in (('cold','warm') if i or j<18 else ('warm',)))
    assert len(valid)==len(observations)
    groups=collections.defaultdict(list)
    pages=load(run/'pages.json')
    truth={}
    for r,exp in zip(observations,valid):
        i,j,k,t,v,m=exp
        assert exp==(int(r['run']),int(r['idx']),r['kind'],r['target'],r['layout'],r['mode'])
        assert int(r['ok'])==1 and float(r['ms'])>0
        if k=='q1':
            truth.setdefault(t,int(r['size']))
            assert int(r['size'])==truth[t]
        else:assert int(r['size'])==gold[t]['requests' if k=='calls' else 'sessions']
        profs=prof[r['call']]
        assert len(profs)==(2 if k=='q1' and v=='msg' else 1)
        assert int(r['pages'])==pages[v.split('_')[0]]
        assert int(r['before'])==(0 if m=='cold' else int(r['pages']))
        assert 0<int(r['after'])<=int(r['pages'])
        if i:groups[k,'all' if k=='q1' else t,v,m].append(r)
    assert len(groups)==34
    summary=[]
    for (k,t,v,m),obs in groups.items():
        times=sorted(float(r['ms']) for r in obs)
        n=len(times);assert n==(150 if k=='q1' else 3)
        row=dict(query=k,literal=t,layout=v,cache=m,n=n,mean_ms=statistics.mean(times),sd_ms=statistics.stdev(times),p50_ms=times[math.ceil(.5*n)-1],p95_ms=times[math.ceil(.95*n)-1],min_ms=min(times),max_ms=max(times))
        for metric in ('read_rows','fd_B','mark_hits','mark_misses'):
            row[metric]=sum(int(p[metric]) for r in obs for p in prof[r['call']])
        summary.append(row)
    out=run/'report';out.mkdir()
    write(out/'summary.csv',sorted(summary,key=lambda r:tuple(r.values())[:4]))
    timed=[r for r in observations if int(r['run'])]
    audit=dict(oracles=gold,timed=len(timed),warmups=len(observations)-len(timed),queries=sum(len(prof[r['call']]) for r in timed),cold_verified=sum(1 for r in timed if r['mode']=='cold'),warm_verified=sum(1 for r in timed if r['mode']=='warm'),errors=0,merged_B=sizes,inputs={str(f.relative_to(ROOT)):sha(f) for f in [*root.glob('*.*'),*run.glob('*.*'),out/'summary.csv',Path(__file__).resolve()]})
    (out/'VALIDATION.json').write_text(json.dumps(audit,indent=2)+'\n')
    print('timed',len(timed),'queries',audit['queries'],'ok')
if __name__=='__main__':run(*sys.argv[1:])
