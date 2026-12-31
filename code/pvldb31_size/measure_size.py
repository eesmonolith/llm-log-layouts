"""Warm serial queries on the three fresh B16 tablesets. No raw inputs in results."""
from load_size import A, B, P, O, R, T, GIB, ORDER, ROOT, inputs, slot, stats
from contextlib import ExitStack
from pathlib import Path
import random, time

def visit(i,n,probes,truth,hits,out):
    slot(n)
    with B.server(19960+2*i,B.P/('query'+str(i)),5*GIB) as ctrl, ExitStack() as stack:
        proc,=B.psutil.Process(B.H.server_pid()).children()
        assert proc.name()=='clickhouse'
        c=T.client()
        stack.callback(c.close_connections)
        parts=T.Parts(ctrl)
        stack.callback(parts.close)
        q1_threads=c.command("SELECT value FROM system.settings WHERE name='max_threads'")
        assert q1_threads in ('auto(12)','12'),q1_threads
        calls=[]
        prefix=f'size_{i}_'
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
                for pos,probe in enumerate(seq+[-1]):
                    tag=f'{prefix}{j}_{idx}_{pos}'
                    t=time.perf_counter_ns()
                    actual=T.retrieve(c,v,probes[probe],tag) if probe>=0 else T.q2(c,v,R.WORDS[0],tag,6)
                    elapsed=time.perf_counter_ns()-t
                    if probe>=0:assert actual==truth[probe]
                    else:assert len(actual)==len(hits) and {r[0] for r in actual}==hits
                    calls.append(dict(tag=tag,visit=i,target_GB=n,round=rep,slot=idx,layout=v,probe=probe,
                                      elapsed_ns=elapsed,resident_pages=resident,verified=1))
                assert parts.count(v)==resident
            after=A.snapshot(proc)
            delta={k:after[k]-before[k] for k in ['swapins','swapouts','pageouts']}
            R.record(out/'host.csv',dict(visit=i,target_GB=n,round=rep,ch_rss_B=after['ch_rss_B'],**delta))
            if rep>0:
                assert (after['swapouts']-start['swapouts'])*A.mmap.PAGESIZE < 256*1024**2
            R.stamp('visit',i,n,rep,'swap pages',delta['swapins'],delta['swapouts'])
        # Keep private call data available for diagnosing a missing query-log row.
        for row in calls:R.record(B.P/('query'+str(i))/'calls.csv',row)
        ctrl.command('SYSTEM FLUSH LOGS')
        rec=ctrl.query(f"""SELECT log_comment,count(),sum(read_rows),sum(read_bytes),sum(result_rows)
            FROM system.query_log WHERE type='QueryFinish' AND startsWith(log_comment,'{prefix}')
            GROUP BY log_comment""").result_rows
        profile={tag:dict(statements=k,read_rows=rows,read_B=b,result_rows=rt) for tag,k,rows,b,rt in rec}
        assert set(profile)=={r['tag'] for r in calls}
        for row in calls:
            log=profile[row['tag']]
            assert log['statements']==(2 if row['layout']=='msg' and row['probe']>=0 else 1)
            assert row['probe']>=0 or log['result_rows']==len(hits)
            R.record(out/'calls.csv',{**row,**log})
    B.save(out/'done.json',{k:B.sha(out/k) for k in ['calls.csv','host.csv','prepared.csv']})

if __name__=='__main__':
    for k,h in B.read(O/'built.json').items():assert B.sha(O/k)==h
    d,probes=inputs()
    assert B.rows(O/'input.csv')==[{k:str(x) for k,x in stats(n,rows).items()} for n,rows in d.items()]
    truth,sets=R.oracle(d[30],probes)
    measure=O/'visits'
    measure.mkdir()
    B.save(measure/'schedule.json',dict(sha256=B.sha(Path(__file__)),built=B.sha(O/'built.json'),
                visit_order=ORDER,host_page_B=A.mmap.PAGESIZE))
    for i,n in enumerate(ORDER):
        out=measure/str(i)
        out.mkdir()
        matched=sets[0].intersection(x[0] for x in d[n])
        assert len(matched)==stats(n,d[n])['C1_sessions']
        visit(i,n,probes,truth,matched,out)
    B.save(measure/'complete.json',{str(i):B.sha(measure/str(i)/'done.json') for i in range(len(ORDER))})
