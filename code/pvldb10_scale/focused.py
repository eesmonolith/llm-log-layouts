"""Only the two client-side layouts, no intervening JSON scans or SQL assembly."""
from paired import B,P,O,R,T,Path,snapshot,GIB,time,random,SEED
from contextlib import ExitStack

def quiet(path):
    rows=B.rows(path/'host.csv')[4:]
    assert len(rows)==24
    return sum(all(x[k]==y[k] for k in ['swapins','swapouts']) for x,y in zip(rows[::2],rows[1::2]))

def run(extra=False):
    stage=B.check()
    probes=stage['probes']
    truth,sets=R.oracle(stage['data'],probes)
    assert len(truth)==30 and len(sets[0])==8194
    name='focused2' if extra else 'focused'
    out=O/name;out.mkdir()
    orders=['tm','mt']*7
    B.save(out/'design.json',dict(seed=SEED,orders=orders,warmups=2,measured=12,search='C1',settings=R.QUERY,
                                 inputs=B.sha(R.O/'stage.json'),paired=B.sha(Path(__file__).with_name('paired.py')),driver=B.sha(Path(__file__))))
    with B.server(19882 if extra else 19880,P/(name+'_slot'),5*GIB) as ctrl, ExitStack() as stack:
        watchdog=B.psutil.Process(B.H.server_pid())
        server,=watchdog.children()
        assert server.name()=='clickhouse'
        c=T.client()
        stack.callback(c.close_connections)
        # Use the S19 two-layout residency check with its own scratch root.
        T.P=P
        pages=T.Parts(ctrl)
        stack.callback(pages.close)
        for j,order in enumerate(orders):
            rep=j-1
            seq=list(range(30));random.Random(SEED+j).shuffle(seq)
            if rep==1:
                base=snapshot(server)
                for trial in range(20):
                    time.sleep(3)
                    start=snapshot(server)
                    R.record(out/'settle.csv',dict(trial=trial,swapins=start['swapins']-base['swapins'],swapouts=start['swapouts']-base['swapouts']))
                    if base['swapins']==start['swapins'] and base['swapouts']==start['swapouts']:break
                    base=start
                else:raise RuntimeError('No quiet interval after warm-up')
            before=snapshot(server)
            if rep>0:assert (before['swapouts']-start['swapouts'])*T.pages.mmap.PAGESIZE<256*1024**2
            batch=[]
            for slot,k in enumerate(order):
                v={'t':'typ','m':'msg'}[k]
                pre=pages.set(c,v,'warm')
                for pos,i in enumerate(seq+[-1]):
                    tag=f'focus_{j}_{slot}_{pos}'
                    t=time.perf_counter_ns()
                    actual=T.retrieve(c,v,probes[i],tag) if i>=0 else T.q2(c,v,R.WORDS[0],tag,6)
                    elapsed=time.perf_counter_ns()-t
                    if i>=0:assert actual==truth[i]
                    else:assert len(actual)==len(sets[0]) and {r[0] for r in actual}==sets[0]
                    batch.append(dict(round=rep,slot=slot,layout=v,position=pos,probe=i,elapsed_ns=elapsed,resident_pages=pre,verified=1))
                assert pages.count(v)==pre
            after=snapshot(server)
            for row in batch:R.record(out/'calls.csv',row)
            for label,state in [('before',before),('after',after)]:
                R.record(out/'host.csv',dict(round=rep,side=label,**state))
            R.stamp('focus',rep,order,'swapin/out pages',after['swapins']-before['swapins'],after['swapouts']-before['swapouts'])
    B.save(out/'complete.json',{p.name:B.sha(p) for p in out.iterdir() if p.is_file()})

if __name__=='__main__':
    run()
    if quiet(O/'focused')<10:
        run(True)
