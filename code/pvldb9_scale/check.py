"""Audit B16 mix rows and generate summaries from the existing ledgers."""
from pathlib import Path
import csv, statistics as st, io, math, json, random, argparse, hashlib
from collections import defaultdict

ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'results/pvldb9_scale'
if not __debug__:raise RuntimeError('Assertions required')
def read(path):
    return json.loads(path.read_text())
def rows(path):
    with path.open(newline='') as f:return list(csv.DictReader(f))
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def closest(values,p):return sorted(values)[math.ceil(len(values)*p)-1]
def save(name,records,create):
    buffer=io.StringIO()
    w=csv.DictWriter(buffer,fieldnames=list(records[0]),lineterminator='\n')
    w.writeheader()
    w.writerows(records)
    file=OUT/name
    if create:
        with file.open('x') as f:f.write(buffer.getvalue())
    assert file.read_text()==buffer.getvalue(),file
    print(buffer.getvalue(),end='')
def main(create):
    build=OUT/'build'
    mix=OUT/'mix'
    env=read(mix/'protocol.json')
    b=read(build/'protocol.json')
    assert env['source']==b['sha256']['results/pvldb3_scale/stage.json']
    assert b['version']=='26.10.2.103' and b['scope']=='ZSTD(3, 24)'
    assert (env['seed'],env['clients'],env['calls'],env['search_sessions'],env['search_counts'])==(20261229,4,200,8194,[1,2,4])
    assert env['script']==sha(Path(__file__).with_name('mix.py'))
    assert b['sha256']['code/pvldb9_scale/build.py']==sha(Path(__file__).with_name('build.py'))
    assert sha(build/'wall.csv')==read(build/'complete.json')['wall']
    for name,h in read(mix/'complete.json')['hashes'].items():
        assert sha(mix/name)==h,name
    current=rows(build/'wall.csv')
    assert [r['cell'] for r in current]==['typ16','msg16']
    for r in current:
        tbl=build/r['cell']
        vals=rows(tbl/'sizes.csv')
        assert all(int(s['parts'])==1 for s in vals)
        assert [int(s['rows']) for s in vals]==([206915] if r['cell']=='typ16' else [914671,206915])
        assert int(r['bytes'])==sum(int(s['bytes']) for s in vals)
        assert all(sum(float(s[k]) for s in vals)==float(r[k]) for k in ['insert_s','final_s'])
        assert float(r['wall_s'])>=float(r['insert_s'])+float(r['final_s'])
        receipt=read(tbl/'build.json')
        assert not receipt['errors'] and all('index_granularity = 8192' in q for q in receipt['ddl'])
    groups=defaultdict(list)
    for row in rows(mix/'calls.csv'):
        assert row['verified']=='1'
        assert float(row['ms'])==(int(row['end'])-int(row['start']))/1e6>0
        groups[int(row['trial']),row['layout']].append(row)
    bursts=rows(mix/'runs.csv')
    assert len(groups)==len(bursts)==18
    by_rate=defaultdict(dict)
    latencies=defaultdict(list)
    for i,run in enumerate(bursts):
        tr=i//2
        layout=['typ','msg'][(tr+i)%2]
        rep=tr//3+1
        bins=[1,2,4]
        random.Random(20261229+rep+100).shuffle(bins)
        n=bins[tr%3]
        assert (int(run['trial']),run['layout'],int(run['rep']),int(run['searches']))==(tr,layout,rep,n)
        g=groups[tr,layout]
        assert len(g)==int(run['calls'])==200
        assert sorted(set(int(x['client']) for x in g))==list(range(4))
        rng=random.Random(20261229+rep)
        expected=[]
        while len(expected)<200:
            pool=list(range(30))
            rng.shuffle(pool)
            expected.extend(pool)
        expected=expected[:200]
        for k in rng.sample(range(200),4)[:n]:expected[k]=-1
        for j,r in enumerate(g):
            assert int(r['idx'])==j and int(r['probe'])==expected[j]
            assert (int(r['rep']),int(r['searches']))==(rep,n)
            latencies[n,layout,'Q1' if expected[j]>=0 else 'Q2'].append(float(r['ms']))
        elapsed=(max(int(x['end']) for x in g)-min(int(x['start']) for x in g))/1e9
        assert float(run['s'])==elapsed and float(run['qps'])==200/elapsed
        by_rate[n,layout][rep]=200/elapsed
    summary=[]
    lats=[]
    for n in (1,2,4):
        for v in ('typ','msg'):
            values=list(by_rate[n,v].values())
            assert len(values)==3
            wins=sum(qps>by_rate[n,'typ' if v=='msg' else 'msg'][rep] for rep,qps in by_rate[n,v].items())
            summary.append(dict(search_pct=n/2,layout=v,n=3,mean_qps='%.4f'%st.mean(values),sd_qps='%.4f'%st.stdev(values),min_qps='%.4f'%min(values),max_qps='%.4f'%max(values),paired_wins=wins))
            for operation in ['Q1','Q2']:
                t=latencies[n,v,operation]
                lats.append(dict(search_pct=n/2,layout=v,query=operation,n=len(t),median_ms='%.4f'%st.median(t),p95_ms='%.4f'%closest(t,.95)))
    save('summary.csv',summary,create)
    save('latency.csv',lats,create)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--create',action='store_true')
    main(p.parse_args().create)
