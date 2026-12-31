"""Recompute S12 best observed rates and the Apr 21 matched-filter comparison."""
import argparse, csv, hashlib, io, itertools, json, math, statistics
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
DEFAULT=ROOT/'results/pvldb9_filter'
K=('rare','medium','common')
CALLS={1:9,4:12,32:32}
CELLS={'fact_typ':(7984,1,125),'fact_msg':(45600,1,713),'equal_typ':(7984,3,42),'equal_msg':(45600,17,42)}
def read(p):
    with p.open() as f:return list(csv.DictReader(f))
def csv_bytes(rows):
    f=io.StringIO()
    w=csv.DictWriter(f,list(rows[0]),lineterminator='\n')
    w.writeheader();w.writerows(rows)
    return f.getvalue().encode()
def commit(p,b,write):
    if write and not p.exists():
        with p.open('xb') as f:f.write(b)
    else:assert p.read_bytes()==b,p
def pc(x,p):
    return sorted(x)[math.ceil(p*len(x))-1]
def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def previous(source):
    rows=[]
    for trial,order in [('original',{'a':256,'b':16}),('reverse',{'f':16,'g':256})]:
        rates={}
        for step,sz in order.items():
            for r in read(source/f'S12{step}_q2_summary.csv'):
                if r['idx']!='1':continue
                key=r['layout'],r['klass'],int(r['clients']),sz
                assert key not in rates and int(r['failures'])==0 and int(r['calls'])==3*CALLS[key[2]]
                rates[key]=float(r['cps_mean'])
        assert len(rates)==54
        for k,n in itertools.product(K,CALLS):
            row=dict(trial=trial,klass=k,clients=n)
            for v in ('req','typ','msg'):
                best=max([16,256],key=lambda b:rates[v,k,n,b])
                row[v+'_KiB']=best
                row[v+'_cps']=rates[v,k,n,best]
            row['highest_mean']=max(('req','typ','msg'),key=lambda v:row[v+'_cps'])
            rows.append(row)
    return rows

def export(src,dest):
    assert json.loads((src/'completed.json').read_text())['ok']
    logs=read(src/'querylog.csv')
    log={x['tag']:x for x in logs}
    obs=read(src/'obs.csv')
    assert len(log)==len(logs)==len(obs)==1908 and set(log)=={x['tag'] for x in obs}
    by={}
    for r in obs:
        assert r['ok']=='1' and not r['error'] and r['idx']=='1'
        x=log[r['tag']]
        assert x['max_threads']=='1' and x['max_block_size']=='16'
        assert x['condition_cache']=='0' and x['query_cache'] in ('','0')
        assert x['use_skip_indexes'] in ('','1')
        assert x['result_rows']==r['expected']==r['got']
        by.setdefault((r['run'],r['num']),[]).append(r)
    assert len(by)==108
    summary=[]
    for row in read(src/'episodes.csv'):
        assert row['failures']=='0'
        group=by.pop((row['run'],row['num']))
        assert all(o['layout']==row['layout'] and o['klass']==row['klass'] and o['clients']==row['clients'] for o in group)
        assert len(group)==int(row['calls'])==CALLS[int(row['clients'])]
        assert {int(r['worker']) for r in group}==set(range(int(row['clients'])))
        sec=max(float(r['end']) for r in group)-min(float(r['start']) for r in group)
        assert math.isclose(sec,float(row['elapsed'])) and math.isclose(len(group)/sec,float(row['cps']))
        ms=[float(r['ms']) for r in group]
        summary.append(dict(run=row['run'],position=row['num'],layout=row['layout'],klass=row['klass'],clients=row['clients'],
                            calls=len(group),elapsed_s=sec,verified=sum(int(r['ok']) for r in group),
                            max_threads=1,max_block_size=16,p50_ms=pc(ms,.5),p95_ms=pc(ms,.95),
                            rows_read=sum(int(log[o['tag']]['read_rows']) for o in group),
                            selected_marks=sum(int(log[o['tag']]['marks']) for o in group)))
    assert len(summary)==108 and not by
    for f in ['env.json','storage.csv','warm.csv','server_slot0.json']:
        commit(dest/f,(src/f).read_bytes(),True)
    commit(dest/'bursts.csv',csv_bytes(summary),True)

def inspect(path,source):
    env=json.loads((path/'env.json').read_text())
    server=json.loads((path/'server_slot0.json').read_text())
    assert env['settings']['max_threads']==1 and env['settings']['max_block_size']==16
    assert server['version']=='26.10.2.103' and int(server['max_server_memory_usage'])==5*2**30
    assert env['seed']==20261227 and env['rounds']==3
    assert env['driver']==digest(ROOT/'code/pvldb9_filter/run.py')
    ref=ROOT/'results/pvldb_final_exp/q2_literals_v2r0421.json'
    assert env['selector_receipt']==digest(ref)
    target=json.loads(ref.read_text())
    sizes=read(path/'storage.csv')
    by={r['layout']:r for r in sizes}
    assert set(by)==set(CELLS) and len(sizes)==4
    for db,(size,g,count) in CELLS.items():
        r=by[db]
        assert int(r['primary_rows'])==64 and int(r['rows'])==size and int(r['granules_per_filter'])==g
        assert int(r['filters'])==count==math.ceil(size/(64*g))
        assert int(r['uncompressed_B'])==count*16*1024
        assert int(r['parts'])==1+db.endswith('msg')
        assert 0<int(r['mark_B'])<int(r['index_B'])<int(r['total_B'])
        assert r['data_digest']==by['fact_'+db.split('_')[-1]]['data_digest']
    warm=read(path/'warm.csv')
    assert len(warm)==36 and {(r['layout'],r['klass'],int(r['lit'])) for r in warm}==set(itertools.product(CELLS,K,range(3)))
    for r in warm:
        assert int(r['sessions'])==target[r['klass']][int(r['lit'])]['sessions']
        assert 0<int(r['kept'])<=int(r['total'])
    trials=read(path/'bursts.csv')
    assert len(trials)==108 and sum(int(r['verified']) for r in trials)==1908
    assert {(int(r['run']),int(r['position'])) for r in trials}==set(itertools.product(range(1,4),range(36)))
    result=[]
    for db,k,n in itertools.product(CELLS,K,CALLS):
        t=[r for r in trials if (r['layout'],r['klass'],int(r['clients']))==(db,k,n)]
        assert len(t)==3 and {int(r['run']) for r in t}=={1,2,3}
        for r in t:
            assert int(r['calls'])==int(r['verified'])==CALLS[n]
            assert int(r['max_threads'])==1 and int(r['max_block_size'])==16
            assert float(r['p95_ms'])>=float(r['p50_ms'])>0
        rates=[CALLS[n]/float(r['elapsed_s']) for r in t]
        result.append(dict(layout=db,klass=k,clients=n,rounds=len(t),calls=3*CALLS[n],
                   cps_mean=round(statistics.mean(rates),6),cps_sd=round(statistics.stdev(rates),6),
                   cps_min=round(min(rates),6),cps_max=round(max(rates),6),
                   mean_rows_read=round(sum(int(r['rows_read']) for r in t)/(3*CALLS[n]),6)))
    return result

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--s12',type=Path,default=ROOT/'supplement/data')
    p.add_argument('--dest',type=Path,default=DEFAULT)
    p.add_argument('--export',type=Path,help='fresh local run directory after the server has stopped')
    p.add_argument('--historical-only',action='store_true')
    a=p.parse_args()
    assert __debug__
    before=previous(a.s12)
    a.dest.mkdir(parents=True,exist_ok=True)
    commit(a.dest/'best_filters.csv',csv_bytes(before),a.historical_only or a.export is not None)
    print('S12 original and reverse. Message layout highest mean',sum(r['highest_mean']=='msg' for r in before),'of',len(before))
    if a.historical_only:return
    if a.export:export(a.export,a.dest)
    new=inspect(a.dest,a.s12)
    commit(a.dest/'throughput.csv',csv_bytes(new),a.export is not None)
    print('Checked 4 tables, 36 warm-ups and 1,908 calls across 108 three-round bursts.')
if __name__=='__main__':main()
