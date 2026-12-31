"""Offline reconstruction of S28. All calculations use archived aggregates."""
import argparse,collections,csv,io,math,statistics as st
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
SUP=ROOT/'supplement/data'
if not SUP.is_dir():
    SUP=ROOT/'processed/manuscript_updates/pvldb9_revision/release/supplement/data'
R=ROOT/'results'
OUT=R/'pvldb10_checks'

def read(p):
    with p.open(newline='') as f:return list(csv.DictReader(f))

def emit(name,rows,create):
    buf=io.StringIO()
    writer=csv.DictWriter(buf,rows[0].keys(),lineterminator='\n')
    writer.writeheader();writer.writerows(rows)
    p=OUT/(name+'.csv')
    if create and not p.exists():p.write_bytes(buf.getvalue().encode())
    assert p.read_bytes()==buf.getvalue().encode(),name

def inputs():
    old={x['sample']:x for x in read(R/'pvldb9_daily/prefix.csv')}
    rows=read(OUT/'inputs.csv')
    assert len(rows)==8 and {r['sample'] for r in rows}==set(old)-{'all'}
    for r in rows:
        prev=old[r['sample']]
        for a,b in [('sessions','sessions'),('requests','requests'),('full_sessions','canonical_sessions'),('full_transitions','canonical_transitions')]:
            assert r[a]==prev[b]
        assert r['responses']==r['requests'] and int(r['empty_outputs'])==int(r['multiple_outputs'])==0
        assert int(r['both_sessions'])==int(r['input_sessions'])<=int(r['full_sessions'])
        assert int(r['input_sessions'])<=int(r['input_transitions'])<=int(r['requests'])-int(r['sessions'])
    total=lambda k:sum(int(r[k]) for r in rows)
    assert [total(k) for k in ('sessions','full_sessions','input_sessions','input_transitions')]==[3678,1544,593,9084]
    for k in ('full_sessions','input_sessions'):
        f=[100*int(r[k])/int(r['sessions']) for r in rows]
        print(k,100*total(k)/total('sessions'),min(f),max(f))

def paired(create):
    v=read(R/'pvldb6_scale/timed/serial.csv')
    rows=[]
    for cache in ['warm','cold']:
        for rep in (1,2,3):
            def obs(kind,target):
                a=[float(r['wall_ms']) for r in v if r['cache']==cache and r['layout']==kind
                   and int(r['rep'])==rep and r['verified']=='1' and
                   (r['query']=='q1' if target=='all' else r['query']=='q2' and r['target']==target)]
                assert len(a)==(30 if target=='all' else 1)
                return st.mean(a)
            cost=obs('msg','all')-obs('typ','all')
            for term in ['common','medium','rare1','rare2','rare3']:
                u,m=obs('typ',term),obs('msg',term)
                assert cost>0 and u>m
                rows.append(dict(cache=cache,rep=rep,target=term,extra_ms=f'{cost:.6f}',
                      typ_ms=f'{u:.6f}',msg_ms=f'{m:.6f}',crossing_pct=f'{100*cost/(cost+u-m):.6f}'))
    emit('rounds',rows,create)
    warm=[x for x in rows if x['cache']=='warm']
    assert [round(float(x['crossing_pct']),2) for x in warm if x['target']=='common']==[1.33,0.72,0.38]
    for t in {x['target'] for x in warm}:
        v=[float(r['crossing_pct']) for r in warm if r['target']==t]
        assert v[0]>v[1]>v[2]
    d=read(R/'pvldb8_queries/crossings.csv')
    def a(fmt):
        r,=[x for x in d if x['build']=='1' and x['term']=='C1' and x['MiB']=='16' and x['format']==fmt]
        return [float(r[k]) for k in ('request_q1_ms','request_q2_ms','message_q1_ms','message_q2_ms')]
    x,y,p,q=a('req');u,v,t,s=a('typ')
    assert p==t and q==s and x<u<p and y>v>q
    first=100*(u-x)/(u-x+y-v)
    second=100*(p-u)/(p-u+v-q)
    assert first<second and (round(first,2),round(second,2))==(.12,1.49)
    print('Warm serial C1, three layouts, build 1',first,second)

def mixed(create):
    runs=read(R/'pvldb9_scale/mix/runs.csv')
    calls=read(R/'pvldb9_scale/mix/calls.csv')
    rows=[]
    for g in runs:
        a=[x for x in calls if x['trial']==g['trial'] and x['layout']==g['layout']]
        assert len(a)==200 and all(x['verified']=='1' for x in a)
        elapsed=(max(int(x['end']) for x in a)-min(int(x['start']) for x in a))/1e9
        busy=sum(int(x['end'])-int(x['start']) for x in a)/1e9
        assert 0<busy<=elapsed*4 and math.isclose(200/elapsed,float(g['qps']))
        pos=[int(x['idx'])+1 for x in a if int(x['probe'])<0]
        assert len(pos)==int(g['searches'])
        rows.append(dict(rep=g['rep'],layout=g['layout'],searches=g['searches'],one_based_positions='|'.join(map(str,pos)),
             measured_qps=f'{200/elapsed:.6f}',outside_calls_pct=f'{100*(1-busy/(4*elapsed)):.6f}',
             busy_only_qps=f'{800/busy:.6f}'))
    assert len(rows)==18
    emit('queue',rows,create)
    for n in ['1','2','4']:
        for metric in ('measured_qps','busy_only_qps'):
            def series(layout):return [float(x[metric]) for x in rows if x['searches']==n and x['layout']==layout]
            t,m=series('typ'),series('msg')
            wins=sum(x<y for x,y in zip(t,m,strict=True))
            assert wins==((2 if metric=='measured_qps' else 1) if n=='1' else 3)
            print(n,metric,round(st.mean(t),2),round(st.mean(m),2),wins)

def storage(create):
    live=read(SUP/'S5_live_rewrite_cells.csv')
    d={k:{r['sample']:r for r in live if r['setting']=='tuned' and r['run']=='1' and r['view']==k} for k in ('req','msg')}
    assert d['req'].keys()==d['msg'].keys() and len(d['req'])==8
    for k in d:
        ratio=[int(r['compressed_merge_output_B'])/int(r['FINAL_B']) for r in d[k].values()]
        print('Run 1 background merge',k,sum(int(r['compressed_merge_output_B']) for r in d[k].values()),st.median(ratio))
    print('Higher message bytes:',sum(int(d['msg'][s]['compressed_merge_output_B'])>int(r['compressed_merge_output_B']) for s,r in d['req'].items()))
    s1={r['sample']:float(r['B128_reduction_pct']) for r in read(SUP/'S1_matched_paired_bytes.csv')}
    diff=[abs(s1[r['sample']]-float(r['vs_json_pct'])) for r in read(R/'pvldb9_daily/storage.csv') if r['sample'] and r['sample']!='v2r0125']
    assert len(diff)==7 and max(diff)<.03
    print('Maximum rebuild difference (pp)',max(diff))
    rows=[]
    for i,name in enumerate(['pvldb3_scale','pvldb6_scale','pvldb9_scale','pvldb10_scale'],1):
        def times(k):
            directory=('H' if k=='typ16' else 'G') if i==1 else 'build'
            v=read(R/name/directory/k/'sizes.csv')
            assert len(v)==(1 if k=='typ16' else 2)
            return sum(float(r[t]) for t in ('insert_s','final_s') for r in v)
        t,m=times('typ16'),times('msg16')
        rows.append(dict(build=i,typed_s=f'{t:.6f}',message_s=f'{m:.6f}',ratio=f'{t/m:.6f}'))
    emit('loads',rows,create)
    print(rows)

if __name__=='__main__':
    if not __debug__:raise RuntimeError('Enable assertions')
    p=argparse.ArgumentParser()
    p.add_argument('--create',action='store_true')
    mode=p.parse_args().create
    inputs();paired(mode);mixed(mode);storage(mode)
