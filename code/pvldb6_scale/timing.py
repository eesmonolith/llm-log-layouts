"""Paired warm and cold latency, then synchronized warm one- and four-client search bursts."""
from base import *
import clickhouse_connect,urllib3,threading,concurrent.futures
sys.path.insert(0,str(ROOT/'code/pvldb3_ops'))
import pages
SEED=20261228
Q2={k:R.MF.q2_sql(k).replace('@DB@','scale'+k+'16') for k in ('msg','typ')}
CFG=dict(use_query_cache=0,use_query_condition_cache=0,use_uncompressed_cache=0,use_skip_indexes=0)
def client():
    return clickhouse_connect.get_client(host='127.0.0.1',port=H.HTTP,compress=False,query_retries=0,send_receive_timeout=600,pool_mgr=urllib3.PoolManager(maxsize=1),settings=CFG)
class Parts(pages.Fixture):
    def __init__(self,c):
        root=(P/'server/data').resolve()
        self.files={'msg':[],'typ':[]}
        rows=c.query("SELECT database,path FROM system.parts WHERE active AND database IN ('scaletyp16','scalemsg16')").result_rows
        assert len(rows)==3
        for db,raw in rows:
            p=Path(raw).resolve()
            assert p.is_relative_to(root)
            for f in p.rglob('*'):
                if f.is_file() and f.stat().st_size>0:
                    assert not f.is_symlink() and f.resolve().is_relative_to(p)
                    self.files[db[5:8]].append(pages.Region(f))
        self.pages={k:sum(x.npages for x in group) for k,group in self.files.items()}
        assert all(self.pages.values())
def q2(c,v,value,tag,threads):
    opts=dict(R.QUERY,max_threads=threads,log_comment=tag)
    return c.query(Q2[v],parameters={'p':value},settings=opts).result_rows
def retrieve(c,v,probe,tag):
    db='scale'+v+'16'
    return R.MF.q1_typ_py(c,db,probe,tag) if v=='typ' else R.M.q1_py(c,db,v,probe,tag)
def export(c,out):
    c.command('SYSTEM FLUSH LOGS')
    rec=c.query("""SELECT log_comment,query_start_time_microseconds,event_time_microseconds,query_duration_ms,read_rows,read_bytes,
        ProfileEvents['CompressedReadBufferBytes'],ProfileEvents['MarkCacheHits'],ProfileEvents['MarkCacheMisses'],result_rows
        FROM system.query_log WHERE type='QueryFinish' AND startsWith(log_comment,'v6_') ORDER BY query_start_time_microseconds""").result_rows
    fields='tag start end ms read_rows read_B decomp_B mark_hits mark_misses result_rows'.split()
    for r in rec:R.record(out/'profile.csv',dict(zip(fields,r)))
def main(label,port):
    assert label.isalnum()
    obj=check()
    gold=read(O/'oracle.json')
    assert sha(P/'targets.json')==gold['private']
    assert all(t['exact'] for t in read(O/'stream/complete.json')['tables'].values())
    targets=read(P/'targets.json')
    data,probes=obj['data'],obj['probes']
    expected=R.oracle(data,probes)[0]
    sets={key:{data[j][0] for j in v['rows']} for key,v in targets.items()}
    out=O/label;out.mkdir()
    save(out/'protocol.json',dict(seed=SEED,caches=CFG,queries=Q2,serial=R.QUERY,clients=[1,4],burst_threads=1,burst_literals=['rare1','common'],serial_targets=list(targets),n_reps=3,pagesize=pages.mmap.PAGESIZE,oracle=sha(O/'oracle.json'),code=sha(Path(__file__)),cache_driver=sha(Path(pages.__file__))))
    with server(port,out,1<<30) as c:
        pool=[client() for _ in range(4)]
        active=Parts(c)
        save(out/'pages.json',active.pages)
        try:
            pairs=[(v,'q1',i) for v in Q2 for i in range(len(probes))]+[(v,'q2',i) for v in Q2 for i in targets]
            for rep in range(4):
                R.stamp('serial',rep)
                seq=pairs.copy()
                random.Random(SEED+rep).shuffle(seq)
                for j,(v,query,i) in enumerate(seq):
                    for mode in (('cold','warm') if rep else ('warm',)):
                        tag=f'v6_s_{rep}_{j}_{mode}'
                        before=active.set(c,v,mode)
                        tick=time.perf_counter_ns()
                        if query=='q1':res=retrieve(pool[0],v,probes[i],tag)
                        else:res=q2(pool[0],v,targets[i]['word'],tag,6)
                        ms=(time.perf_counter_ns()-tick)/1e6
                        after=active.count(v)
                        ok=res==expected[i] if query=='q1' else len(res)==len(sets[i]) and {r[0] for r in res}==sets[i]
                        R.record(out/'serial.csv',dict(tag=tag,rep=rep,layout=v,query=query,target=i,cache=mode,pages=active.pages[v],before=before,after=after,wall_ms=ms,verified=int(ok)))
                        assert ok,tag
            export(c,out)
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                jobs=list(R.itertools.product([1,4],['rare1','common'],['typ','msg']))
                for rep in range(4):
                    R.stamp('bursts',rep)
                    seq=jobs.copy();random.Random(SEED+100+rep).shuffle(seq)
                    for j,(n,kind,v) in enumerate(seq):
                        if rep==0 and n==1:continue
                        sync=threading.Barrier(n)
                        word=targets[kind]['word']
                        before=active.set(c,v,'warm')
                        def worker(i):
                            tag=f'v6_b_{rep}_{j}_{i}'
                            sync.wait(timeout=20)
                            st=time.perf_counter_ns()
                            ans=q2(pool[i],v,word,tag,1)
                            en=time.perf_counter_ns()
                            return tag,st,en,ans
                        responses=list(ex.map(worker,range(n)))
                        for tag,st,en,ans in responses:
                            ok=len(ans)==len(sets[kind]) and {r[0] for r in ans}==sets[kind]
                            R.record(out/'bursts.csv',dict(tag=tag,rep=rep,layout=v,clients=n,target=kind,pages=active.pages[v],before=before,start_ns=st,end_ns=en,wall_ms=(en-st)/1e6,verified=int(ok)))
                            assert ok,tag
        finally:
            active.close()
            for h in pool:h.close_connections()
        # The complete ledger supersedes the serial checkpoint.
        f=out/'profile.csv'
        f.rename(out/'serial_checkpoint.csv')
        export(c,out)
        save(out/'complete.json',dict(status='success',hashes={p.name:sha(p) for p in out.iterdir() if p.is_file()}))
if __name__=='__main__':main(sys.argv[1],int(sys.argv[2]))
