"""Reproduce S30 paired serial and server reconstruction summaries from the published ledgers."""
from pathlib import Path
import argparse, csv, hashlib, io, json, math, random, statistics as st
from collections import Counter, defaultdict

if not __debug__:
    raise RuntimeError('Run with assertions enabled')
ROOT=Path(__file__).resolve().parents[2]
OUT=ROOT/'results/pvldb10_scale'
D=OUT/'paired'
P=OUT/'build'
layouts=('req','typ','msg')
views=layouts+('typ_sql','msg_sql')

def records(path):
    with path.open() as f:
        return list(csv.DictReader(f))

def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def load(path):
    return json.loads(path.read_text())

def emit(path, rows, create):
    buf=io.StringIO()
    writer=csv.DictWriter(buf, rows[0], lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    data=buf.getvalue().encode()
    if create and not path.exists():
        with path.open('xb') as f:
            f.write(data)
    assert data==path.read_bytes(),path.name

def latency(ns):
    return st.mean(ns)/1e6

def summarize(obs):
    means={v:latency(obs[v]) for v in views}
    means.update({v+'_search':latency(obs[v+'_search']) for v in layouts})
    for left,right in [('req','typ'),('typ','msg'),('req','msg'),('typ_sql','msg_sql')]:
        a=means[right]-means[left]
        b=means[left[:3]+'_search']-means[right[:3]+'_search']
        if a>0 and b>0:
            result=100*a/(a+b)
        elif a<=0 and b>=0:
            result=right
        elif a>=0 and b<=0:
            result=left
        else:
            result=100*a/(a+b)
        means[left+'_to_'+right+'_pct']=result
    return {key:f'{x:.8f}' if isinstance(x,float) else x for key,x in means.items()}

def verify(create):
    plan=load(D/'design.json')
    proto=load(P/'protocol.json')
    env=load(D/'runtime.json')
    for name,sha in {**proto['sha256'],**plan['scripts']}.items():
        assert digest(ROOT/name)==sha,name
    assert digest(ROOT/'results/pvldb3_scale/stage.json')==plan['input_sha']
    assert digest(P/'wall.csv')==load(P/'complete.json')['wall']
    assert plan['warmup']==2 and plan['repeats']==12 and plan['rows']==8194 and plan['retrieval_targets']==30
    assert plan['search_settings']['max_threads']==6 and plan['search_settings']['max_block_size']==256
    assert proto['scope']=='ZSTD(3, 24)' and proto['version']=='26.10.2.103'
    builds=records(P/'wall.csv')
    assert [x['cell'] for x in builds]==['typ16','msg16','req16']
    for row in builds:
        folder=P/row['cell']
        sizes=records(folder/'sizes.csv')
        assert load(folder/'build.json')['errors']==0
        assert all(int(x['parts'])==1 and int(x['rows'])==(914671 if x['table']=='arr_msg' else 206915) for x in sizes)
        for column in ['insert_s','final_s','bytes']:
            assert math.isclose(sum(float(x[column]) for x in sizes),float(row[column]),rel_tol=1e-12)
        assert float(row['wall_s'])>=float(row['insert_s'])+float(row['final_s'])
    continuation=OUT/'continuation'
    resumed=continuation.is_dir()
    last=continuation if resumed else D
    partial=(last/'partial.json').exists()
    ledger=last/('partial.json' if partial else 'complete.json')
    for name,sha in load(ledger).items():
        assert digest(last/name)==sha
    if resumed:
        for name,sha in load(last/'previous.json').items():assert digest(D/name)==sha
        more=load(last/'design.json')
        assert more['orders']==plan['orders'][9:] and more['repeats']==3
        assert load(last/'runtime.json')==env
        assert all(more[k]==plan[k] for k in ('cache','search_settings','seed','input_sha','pagesize','warmup'))
        assert all(digest(ROOT/p)==h for p,h in more['scripts'].items())
        settle=records(last/'settle.csv')[-1]
        assert int(settle['swapins'])==int(settle['swapouts'])==0

    assert plan['seed']==20261230 and plan['orders']==['rtm','mtr','tmr','rmt','mrt','trm']*2
    assert plan['layout_keys']=={'r':'req','t':'typ','m':'msg'}
    settle=records(D/'settle.csv')[-1]
    assert int(settle['swapins'])==int(settle['swapouts'])==0
    host=records(D/'host.csv')
    calls=records(D/'calls.csv')
    if resumed:
        assert (int(host[-1]['swapouts'])-int(host[12]['swapouts']))*int(plan['pagesize'])>=256*1024**2
        assert len(host)==11*6 and len(calls)==11*153
        host+=records(continuation/'host.csv')
        calls+=records(continuation/'calls.csv')
    n=16 if resumed else 14
    assert len(host)==6*n-(2 if partial else 0)
    assert len(calls)==n*153-(61 if partial else 0)
    series=[]
    all_obs=defaultdict(list)
    tag_counts=Counter()
    pos=offset=0
    ids=list(range(11))+[0,1,11,12,13] if resumed else list(range(14))
    for block,j in enumerate(ids):
        order=(['rtm','mtr']+plan['orders'])[j]
        prefix='pair10c' if block in (11,12) and resumed else 'pair10b'
        rep=j-1
        obs=defaultdict(list)
        seq=list(range(30))
        random.Random(plan['seed']+j).shuffle(seq)
        blocks=host[pos:pos+6]
        if partial and rep==12:
            assert resumed and order=='trm'
            assert (int(host[-1]['swapouts'])-int(host[78]['swapouts']))*plan['pagesize']>=256*1024**2
            order=order[:2]
        for slot,letter in enumerate(order):
            v=plan['layout_keys'][letter]
            types=[v] if v=='req' else [v,v+'_sql']
            if j%2:types.reverse()
            for side in ('before','after'):
                snap=host[pos];pos+=1
                assert [snap[k] for k in ['side','layout','round','slot']]==[side,v,str(rep),str(slot)]
                if side=='before':assert int(snap['resident_pages'])==env['pages'][v]
            batch=[(t,p) for t in types for p in seq]+[(v,-1)]
            for index,(method,probe) in enumerate(batch):
                row=calls[offset];offset+=1
                assert row['layout']==method and [int(row[k]) for k in ['round','slot','position','probe','verified']]==[rep,slot,index,probe,1]
                assert int(row['elapsed_ns'])>0
                label=method if probe>=0 else v+'_search'
                obs[label].append(int(row['elapsed_ns']))
                tag_counts[f'{prefix}_{j}_{slot}_{index}']=2 if label=='msg' else 1
        if rep<=0 or (partial and rep==12):continue
        for key,x in obs.items():all_obs[key].extend(x)
        deltas={k:int(blocks[-1][k])-int(blocks[0][k]) for k in ['swapins','swapouts','pageouts']}
        series.append(dict(round=rep,order=order,**summarize(obs),**deltas))
    assert len(series)==(11 if partial else 12)
    profile=records(last/'profile.csv')
    assert Counter(r['tag'] for r in profile)==tag_counts
    intervals=[host[12:66],host[78:-4] if partial else host[78:]] if resumed else [host[12:]]
    timed=[row for interval in intervals for row in interval]
    deltas={k:sum(int(seg[-1][k])-int(seg[0][k]) for seg in intervals) for k in ['swapins','swapouts','pageouts']}
    series.append(dict(round='pooled',order='all',**summarize(all_obs),**deltas))
    emit(OUT/'rounds.csv',series,create)
    summary=[]
    for key,x in sorted(all_obs.items()):
        assert len(x)==(len(series)-1)*(1 if key.endswith('_search') else 30)
        x=[i/1e6 for i in x]
        rv=[float(r[key]) for r in series[:-1]]
        summary.append(dict(metric=key,calls=len(x),mean_ms=f'{st.mean(x):.6f}',sd_round_means_ms=f'{st.stdev(rv):.6f}',
                p50_ms=f'{st.median(x):.6f}',p95_ms=f'{sorted(x)[math.ceil(len(x)*.95)-1]:.6f}',
                first6_mean_ms=f'{st.mean(rv[:6]):.6f}',remaining_mean_ms=f'{st.mean(rv[6:]):.6f}'))
    emit(OUT/'latency.csv',summary,create)
    pagesize=plan['pagesize']
    rss=records(OUT/'rss.csv')
    if resumed:rss+=records(OUT/'rss_continuation.csv')
    print('Verified',len(calls),'calls incl. warm-up and',len(profile),'server queries,',len(series)-1,'timed rounds')
    print('Host pages',deltas,'page size',pagesize,'swap bytes min/max',
          min(int(r['swap_B']) for r in timed),max(int(r['swap_B']) for r in timed),'max sampled server RSS',max(int(r['server_B']) for r in rss))
    print('Paired results',series[-1])
    for key in ('req_to_typ_pct','typ_to_msg_pct','typ_sql_to_msg_sql_pct'):
        values=[float(r[key]) for r in series[:-1] if r[key] not in views]
        print(key,len(values),'internal crossings, min/median/max', (min(values),st.median(values),max(values)) if values else None)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--create',action='store_true',help='create missing summaries during a fresh run')
    verify(parser.parse_args().create)
