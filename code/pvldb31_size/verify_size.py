"""Verify schedule and counters and reproduce the size comparisons without database access."""
import math, statistics as st, sys, random, argparse
from pathlib import Path
from collections import defaultdict
if not __debug__: raise RuntimeError('Assertions required')
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code/pvldb10_scale'))
from check import records,digest,load,emit
O=ROOT/'results/pvldb31_size'
M=O/'visits'

def marginal(rows):
    per_op = defaultdict(list)
    for r in rows:
        per_op[(r['layout'],r['probe']=='-1')].append(int(r['elapsed_ns']))
    t,m,s,h=[st.mean(per_op[k])/1e6 for k in [('typ',False),('msg',False),('typ',True),('msg',True)]]
    a,b=m-t,s-h
    pct=100*a/(a+b) if a>0 and b>0 else None
    return dict(typ_get_ms=t,msg_get_ms=m,typ_search_ms=s,msg_search_ms=h,crossing_pct=pct)

def fmt(z):
    return {k:('' if v is None else f'{v:.8f}' if isinstance(v,float) else v) for k,v in z.items()}

def verify(create):
    d=load(O/'design.json')
    v=load(M/'schedule.json')
    assert digest(Path(__file__).with_name('measure_size.py'))==v['sha256']
    assert digest(Path(__file__).with_name('load_size.py'))==d['script_sha256']
    assert digest(ROOT/'results/pvldb3_scale/stage.json')==d['stage_sha256']
    assert v['built']==digest(O/'built.json')
    for k,h in load(O/'built.json').items():assert digest(O/k)==h
    assert d['sessions_seed']==20261231 and d['target_shuffle_seed']==20261230
    assert d['timing_order']==v['visit_order']==[3,10,30,30,10,3] and d['layout_orders']==['tm','mt']*4
    assert d['query']['max_threads']==6 and d['query']['max_block_size']==256 and d['query']['use_skip_indexes']==0
    assert d['scope']=='ZSTD(3, 24)' and d['search']=='C1' and d['paired_warmups_per_visit']==2 and d['paired_rounds_per_visit']==6
    assert not any(d['cache'].values())
    stats={int(x['target_GB']):x for x in records(O/'input.csv')}
    assert list(stats)==[3,10,30]
    for k in ['sessions','requests','canonical_B','C1_sessions','messages']:
        seq=[int(x[k]) for x in stats.values()]
        assert 0<seq[0]<seq[1]<seq[2]
    parts=records(O/'parts.csv')
    assert len(parts)==9
    for p in parts:
        n=int(p['target_GB'])
        assert p['active_parts']=='1' and p['rows']==stats[n]['messages' if p['table']=='arr_msg' else 'requests']
    plans=load(M/'complete.json')
    measured=defaultdict(list)
    visits,rounds,summary,latency,quiet=[],[],[],[],[]
    for i,n in enumerate(v['visit_order']):
        folder=M/str(i)
        assert digest(folder/'done.json')==plans[str(i)]
        for k,h in load(folder/'done.json').items():assert digest(folder/k)==h
        host=records(folder/'host.csv')
        calls=records(folder/'calls.csv')
        wait,=records(folder/'prepared.csv')
        assert wait['quiet_s']=='3' and int(wait['visit'])==i and int(wait['target_GB'])==n and len(calls)==496 and len(host)==8
        for j,order in enumerate(d['layout_orders']):
            r=j-1
            seq=list(range(30))
            random.Random(d['target_shuffle_seed']+j+6*(i>=3)).shuffle(seq)
            h=host[j]
            assert [int(h[k]) for k in ['visit','target_GB','round']]==[i,n,r]
            group=calls[62*j:62*(j+1)]
            for a,label in enumerate(order):
                name={'m':'msg','t':'typ'}[label]
                for b,index in enumerate(seq+[-1]):
                    x=group[31*a+b]
                    assert x['tag']==f'size_{i}_{j}_{a}_{b}' and x['layout']==name
                    assert [int(x[k]) for k in ['visit','target_GB','round','slot','probe','verified']]==[i,n,r,a,index,1]
                    assert all(int(x[k])>0 for k in ['resident_pages','elapsed_ns','read_rows','read_B'])
                    assert int(x['statements'])==(2 if index>=0 and name=='msg' else 1)
                    if index<0:assert x['result_rows']==stats[n]['C1_sessions']
            if r>0:
                measured[n].extend(group)
                rounds.append(dict(target_GB=n,visit=i,round=r,order=order,swapins=int(h['swapins']),swapouts=int(h['swapouts']),**marginal(group)))
        visits.append(dict(target_GB=n,visit=i,**marginal(calls[124:])))
    for n in d['levels']:
        runs=[x for x in rounds if x['target_GB']==n]
        raw=measured[n]
        assert len(raw)==744 and len(runs)==12
        pct=[x['crossing_pct'] for x in runs if x['crossing_pct'] is not None]
        summ=dict(**stats[n],pairs=len(runs),**marginal(raw),crossings=len(pct),min_pct=min(pct,default=None),max_pct=max(pct,default=None),
                  quiet_pairs=sum(x['swapins']==x['swapouts']==0 for x in runs),swapin_pages=sum(x['swapins'] for x in runs),swapout_pages=sum(x['swapouts'] for x in runs))
        for lay in ('typ','msg'):
            for search in (False,True):
                op='search' if search else 'get'
                group=[r for r in raw if r['layout']==lay and (r['probe']=='-1')==search]
                obs=sorted(int(r['elapsed_ns'])/1e6 for r in group)
                assert len(obs)==(12 if search else 360)
                means=[x[f'{lay}_{op}_ms'] for x in runs]
                read=st.mean(int(r['read_B']) for r in group)
                latency.append(dict(target_GB=n,layout=lay,operation=op,calls=len(obs),mean_ms=st.mean(obs),round_mean_sd_ms=st.stdev(means),median_ms=st.median(obs),p95_ms=obs[math.ceil(.95*len(obs))-1],mean_logical_read_B=read))
        silent={(r['visit'],r['round']) for r in runs if r['swapins']==r['swapouts']==0}
        if silent:
            quiet_calls=[r for r in raw if (int(r['visit']),int(r['round'])) in silent]
            assert len(quiet_calls)==62*len(silent)
            quiet.append(dict(target_GB=n,pairs=len(silent),**marginal(quiet_calls)))
        summary.append(summ)
    for stem,data in [('visits',visits),('rounds',rounds),('summary',summary),('latency',latency),('quiet',quiet)]:
        if not data:continue
        emit(O/(stem+'.csv'),list(map(fmt,data)),create)
    print((O/'summary.csv').read_text())

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--create',action='store_true')
    verify(parser.parse_args().create)
