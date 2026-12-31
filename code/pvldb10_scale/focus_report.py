"""Audit the focused client-only series and preserve all rounds."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
from check import *

def one(folder,create):
    calls=records(folder/'calls.csv')
    host=records(folder/'host.csv')
    plan=load(folder/'design.json')
    assert plan['driver']==digest(Path(__file__).with_name('focused.py'))
    assert plan['paired']==digest(Path(__file__).with_name('paired.py'))
    assert plan['inputs']==digest(ROOT/'results/pvldb3_scale/stage.json')
    for name,h in load(folder/'complete.json').items():assert digest(folder/name)==h
    assert len(calls)==14*62 and len(host)==28
    assert plan['orders']==['tm','mt']*7 and plan['seed']==20261230
    assert plan['settings']==load(D/'design.json')['search_settings']
    assert int(plan['measured'])==12 and int(plan['warmups'])==2
    last=records(folder/'settle.csv')[-1]
    assert int(last['swapins'])==int(last['swapouts'])==0
    pages=load(D/'runtime.json')['pages']
    overall=defaultdict(list)
    stats=[]
    metrics=('swapins','swapouts','pageouts')

    def summarize_subset(obs):
        t,m,s1,s2=[latency(obs[k]) for k in ['typ','msg','typ_search','msg_search']]
        a=m-t;b=s1-s2
        pct=f'{100*a/(a+b):.8f}' if a>0 and b>0 else 'no_client_tradeoff'
        return dict(typ_ms=f'{t:.8f}',msg_ms=f'{m:.8f}',typ_search_ms=f'{s1:.8f}',msg_search_ms=f'{s2:.8f}',typ_to_msg_pct=pct)

    for j,order in enumerate(plan['orders']):
        rep=j-1
        seq=list(range(30));random.Random(plan['seed']+j).shuffle(seq)
        before,after=host[2*j:2*j+2]
        assert before['side']=='before' and after['side']=='after'
        assert int(before['round'])==int(after['round'])==rep
        delta={k:int(after[k])-int(before[k]) for k in metrics}
        assert min(delta.values())>=0
        obs=defaultdict(list)
        for slot,k in enumerate(order):
            v={'t':'typ','m':'msg'}[k]
            for pos,probe in enumerate(seq+[-1]):
                row=calls[j*62+slot*31+pos]
                assert row['layout']==v
                assert [int(row[k]) for k in ('round','slot','position','probe','verified','resident_pages')]==[rep,slot,pos,probe,1,pages[v]]
                assert int(row['elapsed_ns'])>0
                obs[v if probe>=0 else v+'_search'].append(int(row['elapsed_ns']))
        if rep<=0:continue
        for key,items in obs.items():overall[key].extend(items)
        stats.append(dict(round=rep,order=order,**summarize_subset(obs),**delta))
    total={k:int(host[-1][k])-int(host[4][k]) for k in metrics}
    quiet=[r for r in stats if r['swapins']==r['swapouts']==0]
    stats.append(dict(round='pooled',order='all',**summarize_subset(overall),**total))
    emit(OUT/(folder.name+'_rounds.csv'),stats,create)
    summary=[]
    for k,x in sorted(overall.items()):
        rv=[float(r[k+'_ms']) for r in stats[:-1]]
        summary.append(dict(metric=k,calls=len(x),mean_ms=f'{latency(x):.6f}',sd_round_means_ms=f'{st.stdev(rv):.6f}',
                   p50_ms=f'{st.median(x)/1e6:.6f}',p95_ms=f'{sorted(x)[math.ceil(len(x)*.95)-1]/1e6:.6f}',
                   first6_mean_ms=f'{st.mean(rv[:6]):.6f}',last6_mean_ms=f'{st.mean(rv[6:]):.6f}'))
    emit(OUT/(folder.name+'_latency.csv'),summary,create)
    print(folder.name,'verified',len(calls),'calls including warm-ups;',len(quiet),'of 12 pairs had no system swap events. All included.')
    print('Estimate from the full series',stats[-1])
    x=[float(r['typ_to_msg_pct']) for r in stats[:-1] if r['typ_to_msg_pct']!='no_client_tradeoff']
    if x:print('Paired crossings',len(x),'min/median/max',min(x),st.median(x),max(x))
    return len(quiet)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--create',action='store_true')
    create=parser.parse_args().create
    quiet=one(OUT/'focused',create)
    if quiet<10:one(OUT/'focused2',create)
    else:assert not (OUT/'focused2').exists()
    runs=[]
    for name in ['focused']+(['focused2'] if quiet<10 else []):
        for r in records(OUT/(name+'_rounds.csv'))[:-1]:
            runs.append(r)
    all_rows=[]
    for label,group in [('all',runs),('no_swap_sensitivity',[r for r in runs if int(r['swapins'])==int(r['swapouts'])==0])]:
        if not group:continue
        keys=['typ_ms','msg_ms','typ_search_ms','msg_search_ms']
        vals=[st.mean(float(r[k]) for r in group) for k in keys]
        a,b=vals[1]-vals[0],vals[2]-vals[3]
        line=dict(selection=label,pairs=len(group),**dict(zip(keys,[f'{v:.8f}' for v in vals])),
                  crossing_pct=f'{100*a/(a+b):.8f}' if a>0 and b>0 else 'no_client_tradeoff')
        all_rows.append(line)
        print('Across focused runs',line)
    emit(OUT/'focused_summary.csv',all_rows,create)
