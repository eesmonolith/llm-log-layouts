"""Q1 serial and Q2 single-class bursts. Never issue mixed calls in this experiment."""
from common import *
import random,threading,concurrent.futures,csv,collections,urllib3,clickhouse_connect
from eab.systems.base import body_of
def load_probes():
    import pyarrow.parquet as pq
    probes=[tuple(k) for k in json.loads((STAGE/'params.json').read_text())['q1_probes'][:50]]
    assert len(set(probes))==50
    subset=set(probes);truth={}
    for batch in pq.ParquetFile(STAGE/'api.parquet').iter_batches(batch_size=64,columns=['sid','turn','body']):
        for i,(sid,t) in enumerate(zip(batch.column(0).to_pylist(),batch.column(1).to_pylist())):
            if (sid,t) in subset:truth[sid,t]=batch.column(2)[i].as_py().encode('utf-8')
    assert len(truth)==50
    return [(k,truth[k]) for k in probes]
def client():
    return clickhouse_connect.get_client(host='127.0.0.1',port=H.HTTP,compress=False,
               send_receive_timeout=320,query_retries=0,pool_mgr=urllib3.PoolManager(maxsize=1))
def q1(c,v,key,comment):
    params={'s':key[0],'t':key[1]}
    tbl,col={'req':('arr_api','body'),'typ':('arr_typ','msgs'),'msg':('arr_req','ords')}[v]
    st=dict(cfg(0),log_comment=comment)
    result=c.query(f"SELECT {col} FROM fact_{v}.{tbl} WHERE sid={{s:String}} AND turn={{t:Int32}}",parameters=params,settings=st).result_rows
    assert len(result)==1
    r=result[0][0]
    if v=='req':return r.encode('utf-8')
    if v=='typ':
        return body_of((m['role'],m['content'],m['tool_name'],m['tokens'],m['ts'],m['usr'],None) if isinstance(m,dict) else (*m,None) for m in r)
    if not r:return b'[]'
    rows=c.query('SELECT ord,role,content,tool_name,tokens,ts,usr,extra FROM fact_msg.arr_msg WHERE sid={s:String} AND ord IN {o:Array(Int32)}',
                 parameters={'s':key[0],'o':sorted(set(r))},settings=st).result_rows
    by={m[0]:m[1:] for m in rows}
    assert set(r)==set(by)
    return body_of(by[o] for o in r)
def serial(client,probes,run,out):
    ids=list(range(50));random.Random(SEED+run).shuffle(ids)
    for v in VIEWS[run:]+VIEWS[:run]:
        for i in ids:
            key,truth=probes[i]
            t=time.perf_counter()
            ans=q1(client,v,key,f"q1_{run}_{v}_{i}")
            ms=(time.perf_counter()-t)*1000
            emit(out/'retrieval.csv',run=run,layout=v,probe=i,ms=ms,ok=int(ans==truth))
            assert ans==truth
def q2(c,v,idx,s,comment):
    ans=c.query(sql(v),parameters={'p':s},settings=dict(cfg(idx),log_comment=comment,log_query_settings=1)).result_rows
    return {r[0] for r in ans},len(ans)
def verify(c,patterns,out):
    for (k,i),(s,truth) in patterns.items():
        for v in VIEWS:
            for idx in (0,1):
                ans,n=q2(c,v,idx,s,f'check_{v}_{k}_{i}_{idx}')
                assert ans==truth and n==len(truth)
                emit(out/'warm.csv',layout=v,klass=k,lit=i,idx=idx,sessions=n)
def episode(run,num,cell,patterns,clients,pool,out,prefix):
    v,k,n,idx=cell
    order=[(j+run-1)%3 for j in range(CALLS[n])]
    random.Random(SEED+10*run+n).shuffle(order)
    bar=threading.Barrier(n+1,timeout=120)
    def worker(i):
        c=clients[i];obs=[]
        bar.wait()
        for j in range(i,len(order),n):
            lit=order[j];s,truth=patterns[k,lit]
            tag=f'{prefix}_{run}_{num}_{j}'
            t=time.perf_counter()
            try:
                ans,count=q2(c,v,idx,s,tag)
                end=time.perf_counter()
                ok=ans==truth and count==len(truth)
                err='' if ok else 'oracle'
            except Exception as exc:
                end=time.perf_counter()
                count=-1;ok=False
                code=re.search(r'Code: (\d+)',str(exc))
                err=type(exc).__name__+(':'+code.group(1) if code else '')
            obs.append(dict(tag=tag,worker=i,op=j,lit=lit,start=t,end=end,ms=(end-t)*1000,
                            got=count,expected=len(truth),ok=int(ok),error=err))
        return obs
    jobs=[pool.submit(worker,i) for i in range(n)]
    bar.wait(); obs=[r for job in jobs for r in job.result()]
    key=dict(run=run,num=num,layout=v,klass=k,clients=n,idx=idx)
    for r in obs:emit(out/'obs.csv',**key,**r)
    elapsed=max(r['end'] for r in obs)-min(r['start'] for r in obs)
    failures=sum(1-x['ok'] for x in obs)
    emit(out/'episodes.csv',**key,calls=len(obs),failures=failures,elapsed=elapsed,
         cps=(len(obs)/elapsed if failures==0 else ''),host_load=os.getloadavg()[0],
         disk_B=shutil.disk_usage(ROOT).free,swap_B=psutil.swap_memory().used)
    print(time.strftime('%T'),run,num,v,k,n,idx,round(elapsed,3),failures,flush=True)
    if failures:raise RuntimeError('call failure')
def export(c,prefix,out):
    c.command('SYSTEM FLUSH LOGS')
    fields="log_comment,read_rows,read_bytes,query_duration_ms,memory_usage,ProfileEvents['SelectedMarks'],ProfileEvents['SelectedRows'],ProfileEvents['UserTimeMicroseconds'],ProfileEvents['SystemTimeMicroseconds'],Settings['max_threads'],Settings['max_block_size'],Settings['use_skip_indexes'],Settings['force_data_skipping_indices'],Settings['use_query_cache'],Settings['use_query_condition_cache'],result_rows"
    rows=c.query(f"SELECT {fields} FROM system.query_log WHERE type='QueryFinish' AND startsWith(log_comment,'{prefix}_')").result_rows
    for r in rows:emit(out/'querylog.csv',tag=r[0],read_rows=r[1],read_bytes=r[2],ms=r[3],peak_B=r[4],marks=r[5],selected_rows=r[6],user_us=r[7],system_us=r[8],max_threads=r[9],max_block_size=r[10],use_skip_indexes=r[11],forced=r[12],query_cache=r[13],condition_cache=r[14],result_rows=r[15])
def main(name,label):
    p,base=init(name)
    assert re.fullmatch('[a-z0-9]+',label) and (base/'ready.json').exists()
    check()
    ready=json.loads((base/'ready.json').read_text())['inputs']
    actual=hashes()
    if actual!=ready:
        # Preserve both script versions when changing the read-phase free-space guard.
        previous=base/'common_at_build.py'
        source=Path(__file__).parent/'common.py'
        expected=previous.read_text().replace('    assert shutil.disk_usage(ROOT).free>2*1024**3',
            '    # For an existing read-only benchmark fixture only the server logs are additional.\n    floor = 700*1024**2 if Path(H.CH_DATA).is_dir() else 2*1024**3\n    assert shutil.disk_usage(ROOT).free>floor')
        assert source.read_text()==expected
        assert dict(actual, **{'code/pvldb_factor/common.py':sha(previous)})==ready
    out=base/label; out.mkdir()
    prefix='factor'+label
    H.RES=str(out)
    H.env_json(str(out/'env.json'),dict(seed=SEED,settings=BASE,clients=CLIENTS,calls=CALLS,rounds=RUNS,driver_sha256=sha(__file__),inputs=actual))
    patterns=oracle(); probes=load_probes()
    with server() as spec:
        clients=[]
        control=H.chc()
        assert int(control.command("SELECT count() FROM system.data_skipping_indices WHERE database IN ('fact_req','fact_msg','fact_typ')"))==3
        control.close()
        try:
            for _ in range(max(CLIENTS)):clients.append(client())
            verify(clients[0],patterns,out)
            serial(clients[0],probes,0,out)
            print('Verified all warm-ups',flush=True)
            with concurrent.futures.ThreadPoolExecutor(max_workers=max(CLIENTS)) as pool:
                for run in range(1,RUNS+1):
                    serial(clients[0],probes,run,out)
                    cells=CELLS[:];random.Random(SEED+run).shuffle(cells)
                    for num,cell in enumerate(cells):
                        if shutil.disk_usage(ROOT).free < 700*1024**2:raise RuntimeError('low free disk')
                        episode(run,num,cell,patterns,clients,pool,out,prefix)
        finally:
            if clients:export(clients[0],prefix,out)
            for c in clients:c.close_connections();c.close()
if __name__=='__main__':main(*sys.argv[1:])
