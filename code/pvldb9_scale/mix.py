"""Four closed-loop clients drawing from the same 200-call list on each layout."""
import concurrent.futures, threading, time, random, queue, csv
from pathlib import Path
from build import B, P, O, R
import timing as T
SEED=20261229
CLIENTS=4
N=200
def make_seq(rep,num):
    # Same underlying balanced retrieval list and nested C1 positions per round.
    rng=random.Random(SEED+rep)
    seq=[]
    while len(seq)<N:
        x=list(range(30));rng.shuffle(x);seq.extend(x)
    seq=seq[:N]
    for i in rng.sample(range(N),4)[:num]:
        seq[i]=-1
    return seq
def main():
    obj=B.check()
    assert B.read(O/'build/complete.json')['wall']==B.sha(O/'build/wall.csv')
    data, probes = obj['data'],obj['probes']
    truth,sets=R.oracle(data,probes)
    assert len(truth)==30 and len(sets[0])==8194 and len(data)==9078
    folder=O/'mix';folder.mkdir()
    B.save(folder/'protocol.json',dict(seed=SEED,clients=CLIENTS,search_tag='C1',search_sessions=len(sets[0]),search_settings=R.QUERY,client=T.CFG,warmup='all 30 retrieval targets and C1 on each layout',order='randomized shares each round; alternating layout order',calls=N,search_counts=[1,2,4],repeats=3,source=B.sha(R.O/'stage.json'),script=B.sha(Path(__file__)),timing=B.sha(B.D/'timing.py')))
    with B.server(19730,P/'mixslot',1<<30) as c:
        for v in ('typ16','msg16'):
            for r in B.rows(O/'build'/v/'sizes.csv'):
                sql=f"SELECT rows,bytes_on_disk FROM system.parts WHERE database='scale{v}' AND table='{r['table']}' AND active"
                parts=c.query(sql).result_rows
                assert len(parts)==1 and list(parts[0])==[int(r['rows']),int(r['bytes'])]
        pool=[T.client() for _ in range(CLIENTS)]
        try:
            def call(v,k,client,tag):
                t=time.perf_counter_ns()
                if k<0:
                    out=T.q2(pool[client],v,R.WORDS[0],tag,6)
                    end=time.perf_counter_ns()
                    ok=len(out)==8194 and {r[0] for r in out}==sets[0]
                else:
                    out=T.retrieve(pool[client],v,probes[k],tag)
                    end=time.perf_counter_ns()
                    ok=out==truth[k]
                assert ok,tag
                return t,end
            for v in ('typ','msg'):
                for i in range(-1,30):
                    call(v,i,(i+1)%CLIENTS,f'v9_w_{v}_{i}')
                R.stamp('warm verified',v)
            with concurrent.futures.ThreadPoolExecutor(max_workers=CLIENTS) as ex:
                trial=0
                for rep in range(1,4):
                    counts=[1,2,4];random.Random(SEED+rep+100).shuffle(counts)
                    for num in counts:
                        seq=make_seq(rep,num)
                        for v in (['typ','msg'] if trial%2==0 else ['msg','typ']):
                            sync=threading.Barrier(CLIENTS)
                            q=queue.Queue()
                            for idx,key in enumerate(seq): q.put((idx,key))
                            def worker(client):
                                rows=[]
                                sync.wait(timeout=30)
                                while True:
                                    try:idx,k=q.get_nowait()
                                    except queue.Empty:break
                                    start,end=call(v,k,client,f'v9_m_{trial}_{v}_{idx}')
                                    rows.append(dict(trial=trial,rep=rep,searches=num,layout=v,client=client,idx=idx,probe=k,start=start,end=end,ms=(end-start)/1e6,verified=1))
                                return rows
                            groups=list(ex.map(worker,range(CLIENTS)))
                            assert all(groups)
                            done=sorted([r for g in groups for r in g],key=lambda x:x['idx'])
                            assert [r['probe'] for r in done]==seq
                            elapsed=(max(r['end'] for r in done)-min(r['start'] for r in done))/1e9
                            with (folder/'calls.csv').open('a',newline='') as f:
                                writer=csv.DictWriter(f,fieldnames=done[0],lineterminator='\n')
                                if not f.tell():writer.writeheader()
                                writer.writerows(done)
                            R.record(folder/'runs.csv',dict(trial=trial,rep=rep,searches=num,layout=v,calls=N,s=elapsed,qps=N/elapsed))
                            R.stamp('replay',rep,num,v,round(N/elapsed,2))
                        trial+=1
            B.save(folder/'complete.json',dict(status='verified',expected_calls=3*3*2*N,hashes={k.name:B.sha(k) for k in folder.iterdir() if k.is_file()}))
        finally:
            for client in pool:client.close_connections()
if __name__=='__main__':main()
