"""Separate S32 diagnostic replay. Only retrieve requests. Keep SQL and input data private."""
from rebuild import L, B, T, A, R, O, P, ROOT, GIB
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
import random, time, sys
from collections import defaultdict

EVENTS=['ReadCompressedBytes','CompressedReadBufferBytes','CompressedReadBufferBlocks','SelectedMarks',
        'UserTimeMicroseconds','SystemTimeMicroseconds','MarkCacheHits','MarkCacheMisses',
        'DiskReadElapsedMicroseconds','RealTimeMicroseconds','ReadBufferFromFileDescriptorReadBytes']
FIELDS=['read_rows','read_bytes','result_rows','result_bytes','query_duration_ms']
class Client:
    def __init__(self,c):
        self.c=c
        self.rpc=[]
    def query(self,*args,**kwargs):
        t=time.perf_counter_ns()
        result=self.c.query(*args,**kwargs).result_rows
        self.rpc.append(time.perf_counter_ns()-t)
        return SimpleNamespace(result_rows=result)

def visit(i,n,probes,truth,out):
    L.slot(n)
    with B.server(19978+2*i,B.P/('reads'+str(i)),5*GIB) as ctrl, ExitStack() as stack:
        proc,=B.psutil.Process(B.H.server_pid()).children()
        assert proc.name()=='clickhouse'
        c=T.client()
        stack.callback(c.close_connections)
        parts=T.Parts(ctrl)
        stack.callback(parts.close)
        q1_threads=c.command("SELECT value FROM system.settings WHERE name='max_threads'")
        assert q1_threads in ('auto(12)','12')
        raw=[]
        prefix=f's32reads_{i}_'
        for j,order in enumerate(['tm','mt']*4):
            rep=j-1
            seq=list(range(len(probes)))
            random.Random(A.SEED+j+6*(i>=3)).shuffle(seq)
            if rep==1:
                base=A.snapshot(proc)
                for trial in range(20):
                    time.sleep(3)
                    start=A.snapshot(proc)
                    if all(base[k]==start[k] for k in ('swapins','swapouts')):break
                    base=start
                else:raise RuntimeError('No quiet interval after warmup')
                R.record(out/'prepared.csv',dict(visit=i,target_GB=n,attempts=trial+1,quiet_s=3,q1_threads=q1_threads))
            before=A.snapshot(proc)
            for idx,k in enumerate(order):
                v={'t':'typ','m':'msg'}[k]
                resident=parts.set(c,v,'warm')
                for pos,probe in enumerate(seq):
                    tag=f'{prefix}{j}_{idx}_{pos}'
                    view=Client(c)
                    t=time.perf_counter_ns()
                    actual=T.retrieve(view,v,probes[probe],tag)
                    elapsed=time.perf_counter_ns()-t
                    assert actual==truth[probe]
                    assert len(view.rpc)==(1 if k=='t' else 2)
                    raw.append(dict(tag=tag,visit=i,target_GB=n,round=rep,slot=idx,layout=v,probe=probe,
                        elapsed_ns=elapsed,resident_pages=resident,verified=1,rpc=view.rpc))
                assert parts.count(v)==resident
            after=A.snapshot(proc)
            delta={k:after[k]-before[k] for k in ['swapins','swapouts','pageouts']}
            R.record(out/'host.csv',dict(visit=i,target_GB=n,round=rep,ch_rss_B=after['ch_rss_B'],**delta))
            if rep>0:assert (after['swapouts']-start['swapouts'])*A.mmap.PAGESIZE < 256*1024**2
            R.stamp('visit',i,n,rep,'swap pages',delta['swapins'],delta['swapouts'])
        B.save(B.P/('reads'+str(i))/'calls.json',raw)
        ctrl.command('SYSTEM FLUSH LOGS')
        fields=','.join(FIELDS+[f"ProfileEvents['{k}']" for k in EVENTS])
        sql=f"""SELECT log_comment,multiIf(has(tables,'scalemsg16.arr_msg'),'body',has(tables,'scalemsg16.arr_req'),'index',has(tables,'scaletyp16.arr_typ'),'typed','unknown'),{fields}
            FROM system.query_log WHERE type='QueryFinish' AND startsWith(log_comment,'{prefix}')
            ORDER BY query_start_time_microseconds"""
        rec=ctrl.query(sql).result_rows
        groups=defaultdict(list)
        for tag,part,*vs in rec:
            groups[tag].append(dict(part=part,**dict(zip(FIELDS+EVENTS,vs))))
        assert set(groups)=={r['tag'] for r in raw}
        for row in raw:
            records=groups[row['tag']]
            assert [r['part'] for r in records]==(['typed'] if row['layout']=='typ' else ['index','body'])
            rpc=row.pop('rpc')
            for stmt,dt in zip(records,rpc):
                assert stmt['CompressedReadBufferBytes']>0 and stmt['CompressedReadBufferBlocks']>0
                R.record(out/'statements.csv',dict(**row,client_sql_ns=dt,**stmt))
    B.save(out/'done.json',{k:B.sha(out/k) for k in ['statements.csv','host.csv','prepared.csv']})

if __name__=='__main__':
    assert B.read(O/'built.json')['parts_sha256']==B.sha(O/'parts.csv')
    data,probes=L.inputs()
    truth=R.oracle(data[30],probes)[0]
    out=O/'reads'
    out.mkdir()
    B.save(out/'plan.json',dict(visit_order=L.ORDER,seed=A.SEED,warmup_rounds=2,paired_rounds=6,
        q2=False,retrieval='S32 with query wrapper to record client SQL elapsed times',cache=T.CFG,
        script_sha256=B.sha(Path(__file__)),retrieval_sha256=B.sha(Path(T.__file__)),built=B.sha(O/'built.json')))
    for i,n in enumerate(L.ORDER):
        target=out/str(i)
        target.mkdir()
        visit(i,n,probes,truth,target)
    B.save(out/'complete.json',{str(i):B.sha(out/str(i)/'done.json') for i in range(len(L.ORDER))})
