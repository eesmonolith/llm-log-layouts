"""Matched retrieval and search under verified part-page residency."""
from base import *
import pages, random, itertools, csv
from q1sql import J
REPS=3
SEED=202612271
PATHS=('req','typ','msg','typ_sql','msg_sql')
def typ_sql():
    msg=(f"concat('{{\"role\":', {J('m.role')}, ',\"content\":', {J('m.content')}, "
         f"if(isNull(m.tool_name), '', concat(',\"tool_name\":', {J('m.tool_name')})), "
         f"',\"tokens\":', toString(m.tokens), ',\"ts\":', toString(m.ts), ',\"user\":', {J('m.usr')}, '}}')")
    return f"SELECT concat('[', arrayStringConcat(arrayMap(m -> {msg}, msgs), ','), ']') FROM fact_typ.arr_typ WHERE sid={{s:String}} AND turn={{t:Int32}}"
def q2(v,kind):
    sel='SELECT DISTINCT sid' if kind=='sessions' else 'SELECT sid,turn'
    if v=='msg':
        clause=" FROM fact_msg.arr_msg WHERE position(content, {p:String})>0"
        if kind=='sessions':return sel+clause
        return ("SELECT r.sid,r.turn FROM fact_msg.arr_req r INNER JOIN (SELECT sid,groupArray(ord) AS hits"
                +clause+" GROUP BY sid) g ON r.sid=g.sid WHERE hasAny(r.ords,g.hits)")
    col="JSONExtract(body,'Array(Tuple(content Nullable(String)))')" if v=='req' else 'msgs'
    tbl='fact_req.arr_api' if v=='req' else 'fact_typ.arr_typ'
    return sel+f" FROM {tbl} WHERE arrayExists(m -> position(m.content, {{p:String}})>0, {col})"
def export(c,out):
    c.command('SYSTEM FLUSH LOGS')
    log=c.query("""SELECT log_comment, read_rows,read_bytes,memory_usage,query_duration_ms,ProfileEvents['MarkCacheHits'],ProfileEvents['MarkCacheMisses'],ProfileEvents['ReadBufferFromFileDescriptorReadBytes'],result_rows FROM system.query_log WHERE type='QueryFinish' AND startsWith(log_comment,'ops_') ORDER BY event_time_microseconds""").result_rows
    for row in log:emit(out/'profile.csv',**dict(zip('call read_rows read_B memory_B duration_ms mark_hits mark_misses fd_B result_rows'.split(),row)))
def main(name,label):
    p,out=setup(name)
    H.HTTP,H.TCP=[int(x) for x in os.environ.get("OPS_PORTS","19370,19371").split(",")]

    assert re.fullmatch('[a-z0-9_]+',label)
    assert (out/'oracle.json').exists()
    truth=json.loads((out/'oracle.json').read_text())
    out=out/label;out.mkdir()
    H.RES=str(out)
    probes=M.load_probes()
    lits,ids=gold()
    assert all(fingerprint(t)==truth[k]['sha256'] for k,t in ids.items())
    goldsets={(k,'calls'):v for k,v in ids.items()}
    goldsets.update({(k,'sessions'):{(s,) for s,r in v} for k,v in ids.items()})
    serverq={'msg_sql':Q.q1_join('fact_msg'),'typ_sql':typ_sql()}
    searchq={(v,k):q2(v,k) for v in VIEWS for k in ('calls','sessions')}
    setupcells=[('q1',j,v) for j in range(50) for v in PATHS]+[(k,x,v) for k in ('sessions','calls') for x in lits for v in VIEWS]
    H.env_json(str(out/'env.json'),dict(seed=SEED,repetitions=REPS,settings=cfg(0),sql=serverq,search={','.join(k):v for k,v in searchq.items()},pagesize=pages.mmap.PAGESIZE,driver={str(f.relative_to(ROOT)):sha(f) for f in [Path(__file__).resolve(),Path(pages.__file__),Path(Q.__file__),Path(M.__file__),Path(__file__).resolve().with_name('base.py')]}))
    with server() as spec:
        c=M.client(); active=pages.Fixture(c,p/'ch_data')
        save(out/'pages.json',active.pages)
        try:
            # Untimed validation of every operation and target, followed by three random permutations.
            for r in range(REPS+1):
                if r==1 and label.startswith('smoke'):break
                cells=setupcells.copy()
                random.Random(SEED+r).shuffle(cells)
                if r==0:
                    cells.sort(key=lambda z:z[0]=='q1')
                print(time.strftime('%T'),'round',r,flush=True)
                for i,(kind,target,v) in enumerate(cells):
                    base=v.split('_')[0]
                    for mode in (('cold','warm') if r or i<18 else ('warm',)):
                        tag=f'ops_{label}_{r}_{i}_{mode}'
                        if kind=='q1':
                            key,expected=probes[target]
                            params={'s':key[0],'t':key[1]}
                        else:
                            expected=goldsets[target,kind]
                            params={'p':lits[target]}
                        st=dict(cfg(0),log_comment=tag)
                        n=active.set(c,base,mode)
                        start=time.perf_counter_ns()
                        if kind=='q1':
                            if v in serverq:
                                rows=c.query(serverq[v],parameters=params,settings=st).result_rows
                                answer=rows[0][0].encode('utf-8')
                            else:answer=M.q1(c,v,key,tag)
                        else:
                            answer=c.query(searchq[v,kind],parameters=params,settings=st).result_rows
                        dur=(time.perf_counter_ns()-start)/1e6
                        after=active.count(base)
                        ok=(answer==expected and (v not in serverq or len(rows)==1)) if kind=='q1' else (set(answer)==expected and len(answer)==len(expected))
                        emit(out/'times.csv',call=tag,run=r,idx=i,kind=kind,target=target,layout=v,mode=mode,pages=active.pages[base],before=n,after=after,ms=dur,size=len(answer),ok=int(ok))
                        assert ok and after>0,(tag,kind,v,after,ok)
        finally:
            active.close()
            export(c,out)
            c.close_connections();c.close()
    print(time.strftime('%T'),'Done')
if __name__=='__main__':main(*sys.argv[1:])
