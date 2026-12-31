"""Check S32 replay counters, split message statement costs and compare with the S32 ledgers."""
from pathlib import Path
import sys, math, statistics as st, argparse
from collections import defaultdict
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code/pvldb10_scale'))
from check import records,digest,load,emit
O=ROOT/'results/pvldb32_reads'
REF=ROOT/'results/pvldb31_size'
D=O/'reads'
if not __debug__: raise RuntimeError("Assertions required")

def f(x): return f'{x:.8f}'
def report(calls,n,v):
    get=lambda k:[r[k] for r in calls]
    ms=sorted(get('ms'))
    dec=get('CompressedReadBufferBytes')
    blocks=get('CompressedReadBufferBlocks')
    return dict(GB=n,part=v,calls=len(calls),mean_decompressed_MB=f(st.mean(dec)/1e6),
        sd_decompressed_MB=f(st.stdev(dec)/1e6),mean_blocks=f(st.mean(blocks)),sd_blocks=f(st.stdev(blocks)),
        bytes_per_block=f(sum(dec)/sum(blocks)),mean_compressed_MB=f(st.mean(get('ReadCompressedBytes'))/1e6),
        mean_marks=f(st.mean(get('SelectedMarks'))),mean_logical_MB=f(st.mean(get('read_bytes'))/1e6),
        mean_ms=f(st.mean(ms)),sd_ms=f(st.stdev(ms)),median_ms=f(st.median(ms)),p95_ms=f(ms[math.ceil(.95*len(ms))-1]),
        mean_sql_client_ms=f(st.mean(get('client_sql_ns'))/1e6),mean_cpu_ms=f((st.mean(get('SystemTimeMicroseconds'))+st.mean(get('UserTimeMicroseconds')))/1000),
        mean_server_ms=f(st.mean(get('query_duration_ms'))))
def verify(create):
    plan=load(D/'plan.json')
    assert plan['built']==digest(O/'built.json') and not plan['q2']
    assert plan['script_sha256']==digest(Path(__file__).with_name('probe.py'))
    assert load(O/'build.json')['script_sha256']==digest(Path(__file__).with_name('rebuild.py'))
    assert load(O/'built.json')['parts_sha256']==digest(O/'parts.csv')
    assert load(O/'build.json')['reference_sha256']==digest(REF/'built.json')
    assert load(O/'build.json')['stage_sha256']==load(REF/'design.json')['stage_sha256']
    assert plan['visit_order']==load(REF/'design.json')['timing_order']
    manifest=load(D/'complete.json')
    summary=defaultdict(list)
    diffs=defaultdict(list)
    visits=[]
    check=defaultdict(set)
    for i,n in enumerate(plan['visit_order']):
        base=D/str(i)
        assert digest(base/'done.json')==manifest[str(i)]
        for name,h in load(base/'done.json').items(): assert digest(base/name)==h
        assert all(int(r['swapouts'])==0 for r in records(base/'host.csv') if int(r['round'])>0)
        old={(int(r['round']),r['layout'],int(r['probe'])):r for r in records(REF/'visits'/str(i)/'calls.csv') if r['probe']!='-1'}
        rows=records(base/'statements.csv')
        assert len(rows)==720 and len(old)==480
        parts=defaultdict(list)
        for row in rows:
            key=int(row['round']),row['layout'],int(row['probe'])
            assert int(row['target_GB'])==n and int(row['visit'])==i
            assert row['slot']==old[key]['slot'] and row['verified']==old[key]['verified']=='1'
            assert row['tag'].split('_')[1:]==old[key]['tag'].split('_')[1:]
            assert min(int(row[k]) for k in ['CompressedReadBufferBytes','CompressedReadBufferBlocks','client_sql_ns','resident_pages'])>0
            parts[key].append(row)
        assert set(parts)==set(old)
        visit=defaultdict(list)
        for key,items in parts.items():
            rep,v,idx=key
            assert [r['part'] for r in items]==(['typed'] if v=='typ' else ['index','body'])
            vals=[{k:int(x) for k,x in r.items() if k not in ('part','tag','layout')} for r in items]
            totals={k:sum(r[k] for r in vals) for k in vals[0]}
            assert all(r['elapsed_ns']==vals[0]['elapsed_ns'] for r in vals)
            assert totals['client_sql_ns']<=vals[0]['elapsed_ns']
            for k,k2 in [('read_rows','read_rows'),('read_bytes','read_B'),('result_rows','result_rows')]:
                if int(old[key][k2])!=totals[k]:diffs[n].append((i,key,k))
            check[n,v,idx].add((totals['CompressedReadBufferBytes'],totals['CompressedReadBufferBlocks']))
            if rep<=0: continue
            totals['ms']=vals[0]['elapsed_ns']/1e6
            summary[n,v].append(totals)
            visit[v].append(totals)
            if v=='msg':
                for r,part in zip(vals,['index','body']):
                    r['ms']=r['client_sql_ns']/1e6
                    summary[n,part].append(r)
                    visit[part].append(r)
        for v in ('typ','msg','index','body'):visits.append(dict(visit=i,**report(visit[v],n,v)))
    assert len(check)==180
    out=[report(summary[n,v],n,v) for n in (3,10,30) for v in ('typ','msg','index','body')]
    checks=[dict(GB=n,matched_parts=records(O/'parts.csv')[3*i:3*i+3]==records(REF/'parts.csv')[3*i:3*i+3],calls=960,statements=1440,
            verified=960,logical_counter_differences=len(diffs[n]),stable_byte_and_block_pairs=sum(len(s)==1 for k,s in check.items() if k[0]==n)) for i,n in enumerate((3,10,30))]
    for name,data in [('summary',out),('visits',visits),('checks',checks)]:emit(O/(name+'.csv'),data,create)
    print(checks)
    for r in out:print(*(r[k] for k in ('GB','part','mean_decompressed_MB','mean_blocks','mean_ms','mean_sql_client_ms','mean_cpu_ms')))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--create',action='store_true')
    verify(p.parse_args().create)
