"""Recompute the factorial summary, including run means and nearest-rank p95."""
import itertools,csv,json,hashlib,math,sys
from pathlib import Path
from statistics import mean,stdev
from collections import Counter,defaultdict
ROOT=Path(__file__).resolve().parents[2]
def read(path):return list(csv.DictReader(path.open()))
def table(path,rows):
    with path.open('w',newline='') as f:
        w=csv.DictWriter(f,list(rows[0]))
        w.writeheader();w.writerows(rows)
def percentile(xs,p):return sorted(xs)[math.ceil(p*len(xs))-1]
def sha(file):return hashlib.sha256(file.read_bytes()).hexdigest()
def main(base,run):
    d=base/run
    env=json.loads((d/'env.json').read_text())
    filter_KiB=16 if 'indexed_settings' in env else 256
    q1=read(d/'retrieval.csv')
    obs=read(d/'obs.csv'); log=read(d/'querylog.csv')
    episodes=read(d/'episodes.csv')
    warm=read(d/'warm.csv')
    assert len(q1)==600 and all(x['ok']=='1' for x in q1)
    assert len(warm)==54 and len(episodes)==162
    assert len(obs)==len(log)==2862 and all(x['ok']=='1' for x in obs)
    assert {r['tag'] for r in obs}=={r['tag'] for r in log}
    assert len(set(r['tag'] for r in obs))==len(obs)
    server={r['tag']:r for r in log}
    views=['req','typ','msg'];classes=['rare','medium','common']
    key=lambda r:(r['layout'],r['klass'],int(r['clients']),int(r['idx']))
    calls={1:9,4:12,32:32}
    retrieval={};retrievals=[]
    for v in views:
        rows=[r for r in q1 if r['layout']==v and r['run']!='0']
        assert len(rows)==150 and Counter(r['probe'] for r in rows)==Counter({str(i):3 for i in range(50)})
        vals=[float(r['ms']) for r in rows]
        retrieval[v]=mean(vals)
        retrievals.append(dict(layout=v,calls=len(vals),mean_ms=mean(vals),p50_ms=percentile(vals,.5),p95_ms=percentile(vals,.95)))
    cells={};outputs=[];peaks=[];sizes={};intervals=[]
    for cell in itertools.product(views,classes,calls,(0,1)):
        v,k,c,idx=cell
        raw=[r for r in obs if key(r)==cell]
        assert Counter(r['lit'] for r in raw)==Counter({str(i):calls[c] for i in range(3)})
        part=[r for r in episodes if key(r)==cell]
        assert len(part)==3 and all(int(r['calls'])==calls[c] and r['failures']=='0' for r in part)
        through=[float(x['cps']) for x in part]
        for r in part:
            ids=[z for z in raw if z['run']==r['run']]
            assert len(ids)==calls[c] and len({z['worker'] for z in ids})==c
            assert math.isclose(max(float(x['end']) for x in ids)-min(float(x['start']) for x in ids), float(r['elapsed']))
            assert math.isclose(int(r['calls'])/float(r['elapsed']),float(r['cps']))
            edges=sorted([(float(x['start']),1) for x in ids]+[(float(x['end']),-1) for x in ids])
            peak=max(itertools.accumulate(delta for t,delta in edges))
            peaks.append(dict(run=r['run'],num=r['num'],clients=c,peak=peak))
        vals=[float(x['ms']) for x in raw]
        hits=Counter(int(r['got']) for r in raw)
        assert all(x['got']==x['expected'] for x in raw)
        row=dict(layout=v,klass=k,clients=c,idx=idx,sessions_min=min(hits),sessions_max=max(hits),calls=len(vals),
                 failures=0,mean_ms=mean(vals),p50_ms=percentile(vals,.5),p95_ms=percentile(vals,.95),
                 cps_mean=mean(through),cps_sd=stdev(through),cps_min=min(through),cps_max=max(through),
                 mean_read_rows=mean(int(server[x['tag']]['read_rows']) for x in raw),
                 mean_marks=mean(int(server[x['tag']]['marks']) for x in raw))
        cells[cell]=row;outputs.append(row)
    comparisons=[]
    for v,k,c,idx in itertools.product(['req','typ'],classes,calls,(0,1)):
        a,b=cells[v,k,c,idx],cells['msg',k,c,idx]
        y=dict(layout=v,klass=k,clients=c,idx=idx,p95_req_over_msg=a['p95_ms']/b['p95_ms'],cps_msg_over_req=b['cps_mean']/a['cps_mean'])
        comparisons.append(y)
    crossings=[]
    for v,k,idx in itertools.product(['req','typ'],classes,(0,1)):
        a=retrieval['msg']-retrieval[v]; b=cells[v,k,1,idx]['mean_ms']-cells['msg',k,1,idx]['mean_ms']
        if a>0 and b>0:state='message_above'
        elif a<0 and b<0:state='message_below'
        else:state='message_dominates' if a<=0 and b>=0 else 'request_dominates'
        crossings.append(dict(layout=v,klass=k,idx=idx,a_ms=a,b_ms=b,qstar_pct=100*a/(a+b) if a*b>0 else '',state=state))
    plans=[r for r in read(base/'plans.csv') if r['idx']=='1']
    assert len(plans)==27 and all(x['used']=='True' for x in plans)
    active_plan=(plans if filter_KiB==256 else read(base/'small/plans.csv'))
    planned={(x['layout'],x['klass'],x['lit']):int(x['kept']) for x in active_plan}
    assert len(planned)==27
    for r in obs:
        h=server[r['tag']]
        assert h['max_threads']=='1' and h['max_block_size']=='16'
        assert h['query_cache'] in ('','0') and h['condition_cache'] in ('','0')
        assert h['result_rows']==r['got']
        if r['idx']=='1':
            assert h['use_skip_indexes'] in ('','1')
            expected=planned[r['layout'],r['klass'],r['lit']]
        else:
            assert h['use_skip_indexes']=='0'
            expected=713 if r['layout']=='msg' else 125
        assert int(h['marks'])==expected, (h['tag'],h['marks'],expected)
    plan_summary=[]
    for kib,rows in ([(256,plans),(16,read(base/'small/plans.csv'))] if (base/'small/plans.csv').exists() else [(256,plans)]):
        assert len(rows)==27
        for v,k in itertools.product(views,classes):
            z=[r for r in rows if r['layout']==v and r['klass']==k]
            assert len(z)==3
            kept=sum(int(r['kept']) for r in z);total=sum(int(r['total']) for r in z)
            plan_summary.append(dict(filter_KiB=kib,layout=v,klass=k,granules_total=total,granules_kept=kept,skip_pct=100*(1-kept/total)))
    for name,rows in [('q1_summary',retrievals),('q2_summary',outputs),('q2_comparisons',comparisons),('qstar',crossings),('overlap',peaks),('skip',plan_summary)]:table(d/(name+'.csv'),rows)
    stats=dict(filter_KiB=filter_KiB,verified_per_call_plan_marks=len(obs),episodes=len(episodes),cells=len(cells),Q1=len(q1)-150,Q2=len(obs),Q1_warm=150,Q2_warm=len(warm),failures=0,
               overlap_histogram={c:dict(Counter(r['peak'] for r in peaks if r['clients']==c)) for c in calls},
               input_output_sha256={str(f.relative_to(base)):sha(f) for f in sorted(base.rglob('*.csv')) if f.name!='ALL_CELLS.csv' and f.parent in (base,d,base/'small')},
               summarize_sha256=sha(Path(__file__)))
    (d/'VALIDATION.json').write_text(json.dumps(stats,indent=2,sort_keys=True)+'\n')
    print({k:v for k,v in stats.items() if 'sha256' not in k})
if __name__=='__main__':main(ROOT/'results/pvldb_factor'/sys.argv[1],sys.argv[2])
