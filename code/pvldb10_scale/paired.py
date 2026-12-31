"""Matched B16 control. Local macOS, private data stage, fresh merged tables."""
from build import B,P,O,R,ROOT
from pathlib import Path
import csv, sys, re, random, time, subprocess, shutil
import timing as T
sys.path.insert(0,str(ROOT/'code/pvldb_tier2_query'))
import q1sql as Q
from pages import Region, mmap
from contextlib import ExitStack

SEED=20261230
ORDERS=['rtm','mtr','tmr','rmt','mrt','trm']*2
CODE={'r':'req','t':'typ','m':'msg'}
T.Q2['req']=R.MF.q2_sql('req').replace('@DB@','scalereq16')
server_typ=R.calls(ROOT/'code/pvldb_final_exp/measure_fx.py',['MSGX','q1_typ_sql'],q1sql=Q)
def timestamp(sql,field):
    # JSON float timestamps with no fractional digits still require the ".0" suffix.
    old=f'toString({field})'
    fixed=f"if({field}=floor({field}), concat(toString({field}), '.0'), toString({field}))"
    assert sql.count(old)==1
    return sql.replace(old,fixed)
server_msg=timestamp(Q.q1_join('scalemsg16'),'ts')
server_typed=timestamp(f"SELECT concat('[',arrayStringConcat(arrayMap(m -> {server_typ.MSGX('m')},msgs),','),']') FROM scaletyp16.arr_typ WHERE sid={{s:String}} AND turn={{t:Int32}}",'m.ts')
GIB=1024**3

def snapshot(proc):
    raw=subprocess.check_output(['vm_stat'],text=True)
    counters={k.lower():int(re.search(k+r':\s+(\d+)',raw)[1]) for k in ('Swapins','Swapouts','Pageouts','Pageins')}
    counters.update(clock_ns=time.perf_counter_ns(),swap_B=B.psutil.swap_memory().used,free_disk_B=shutil.disk_usage(P).free,
                    ch_rss_B=proc.memory_info().rss,python_rss_B=B.psutil.Process().memory_info().rss)
    assert counters['free_disk_B']>4*GIB and counters['ch_rss_B']<8*GIB
    return counters

def resident(regions):
    for f in regions:f.touch()
    n=sum(f.npages for f in regions)
    assert n and n==sum(f.nres() for f in regions)
    return n

def run():
    stage=B.check()
    assert B.read(O/'build/complete.json')['wall']==B.sha(O/'build/wall.csv')
    probes=stage['probes']
    q1,q2=R.oracle(stage['data'],probes)
    assert len(probes)==len(q1)==30 and len(q2[0])==8194
    out=O/'paired';out.mkdir()
    B.save(out/'design.json',dict(seed=SEED,orders=ORDERS,layout_keys=CODE,warmup=2,
        repeats=len(ORDERS),search='C1',rows=len(q2[0]),retrieval_targets=len(probes),
        cache=T.CFG,search_settings=R.QUERY,pagesize=mmap.PAGESIZE,
        timing='serial, wall; includes UTF-8 and client assembly, excludes equality check',
        input_sha=B.sha(R.O/'stage.json'),scripts={str(p.relative_to(ROOT)):B.sha(p) for p in
            [Path(__file__),B.D/'timing.py',ROOT/'code/pvldb3_ops/pages.py',ROOT/'code/pvldb_tier2_query/q1sql.py',
             ROOT/'code/pvldb_final_exp/measure_fx.py',ROOT/'code/pvldb_tier2_query/measure.py']}))
    with B.server(19876,P/'pairslot',5*GIB) as ctrl, ExitStack() as stack:
        proc=B.psutil.Process(B.H.server_pid())
        c=T.client()
        stack.callback(c.close_connections)
        region={v:[] for v in CODE.values()}
        for v in region:
            db='scale'+v+'16'
            for r in B.rows(O/'build'/(v+'16')/'sizes.csv'):
                part,=ctrl.query(f"SELECT rows,bytes_on_disk,path FROM system.parts WHERE database='{db}' AND table='{r['table']}' AND active").result_rows
                assert list(part[:2])==[int(r['rows']),int(r['bytes'])]
                root=Path(part[2]).resolve()
                assert (P/'server/data').resolve() in root.parents
                for f in root.rglob('*'):
                    if f.is_file() and f.stat().st_size:
                        assert not f.is_symlink() and root in f.resolve().parents
                        area=Region(f)
                        region[v].append(area)
                        stack.callback(area.close)
        counts={v:resident(f) for v,f in region.items()}
        B.save(out/'runtime.json',dict(q1_max_threads=c.command("SELECT value FROM system.settings WHERE name='max_threads'"),
               pages=counts,host_clock='macOS vm_stat counters in pages, device-wide',reassembly='ordered JOIN with canonical escaping'))
        def call(v,i,tag):
            search=i==-1
            st=time.perf_counter_ns()
            if search:
                res=T.q2(c,v,R.WORDS[0],tag,6)
            elif v in ('typ_sql','msg_sql'):
                sid,turn=probes[i]
                row,=c.query(server_msg if v=='msg_sql' else server_typed,parameters={'s':sid,'t':turn},settings=dict(Q.JSETTINGS,log_comment=tag,use_query_condition_cache=0,max_execution_time=300)).result_rows
                res=row[0].encode('utf8')
            else:res=T.retrieve(c,v,probes[i],tag)
            end=time.perf_counter_ns()
            if search:assert len(res)==len(q2[0]) and {x[0] for x in res}==q2[0],tag
            else:assert res==q1[i],tag
            return dict(probe=i,elapsed_ns=end-st,verified=1)
        first=None
        for j,order in enumerate(['rtm','mtr']+ORDERS):
            rep=j-1
            seq=list(range(30));random.Random(SEED+j).shuffle(seq)
            if rep==1:
                baseline=snapshot(proc)
                for attempt in range(20):
                    time.sleep(3)
                    first=snapshot(proc)
                    R.record(out/'settle.csv',dict(attempt=attempt,swapins=first['swapins']-baseline['swapins'],swapouts=first['swapouts']-baseline['swapouts']))
                    if all(first[k]==baseline[k] for k in ('swapins','swapouts')):break
                    baseline=first
                else: raise RuntimeError('Host did not settle after warm-up')
            for rank,k in enumerate(order):
                v=CODE[k]
                kinds=[v] if k=='r' else [v,v+'_sql']
                if j%2:kinds.reverse()
                start=snapshot(proc)
                if first is not None:assert (start['swapouts']-first['swapouts'])*mmap.PAGESIZE<256*1024**2
                before=resident(region[v])
                targets=[(kind,i) for kind in kinds for i in seq]
                targets.append((v,-1))
                rows=[]
                for z,(kind,i) in enumerate(targets):
                    obs=call(kind,i,f'pair10b_{j}_{rank}_{z}')
                    rows.append(dict(round=rep,slot=rank,layout=kind,position=z,**obs))
                after=sum(x.nres() for x in region[v])
                stop=snapshot(proc)
                for row in rows:R.record(out/'calls.csv',row)
                for label,state in [('before',start),('after',stop)]:
                    R.record(out/'host.csv',dict(round=rep,slot=rank,layout=v,side=label,
                             resident_pages=before if label=='before' else after,**state))
                R.stamp('round',rep,v,'search_ms',round(rows[-1]['elapsed_ns']/1e6),'swapout_pages',stop['swapouts']-start['swapouts'])
        ctrl.command('SYSTEM FLUSH LOGS')
        diag=ctrl.query("""SELECT log_comment,query_duration_ms,read_rows,read_bytes,ProfileEvents['CompressedReadBufferBytes'],
                           memory_usage,result_rows,length(thread_ids) FROM system.query_log WHERE type='QueryFinish' AND startsWith(log_comment,'pair10b_')
                           ORDER BY query_start_time_microseconds""").result_rows
        for row in diag:R.record(out/'profile.csv',dict(zip('tag ms read_rows read_B decompressed_B peak_alloc_B rows threads'.split(),row)))
    B.save(out/'complete.json',{p.name:B.sha(p) for p in out.iterdir() if p.is_file()})

if __name__=='__main__':run()
