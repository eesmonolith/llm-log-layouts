"""Within-table codec intervention on the full sessions containing the Apr 21 probes."""
from pathlib import Path
import json, sys, random, tempfile, shutil, statistics, time
sys.path.insert(0,str(Path(__file__).resolve().parent))
import run as r

tag='v2r0421'
stage=r.ROOT/'processed/eab/exgentic'/tag
out=r.OUTBASE/sys.argv[1]
assert sys.argv[1].isidentifier() and not sys.flags.optimize
out.mkdir()
base=dict(tag=tag,duckdb=r.duckdb.__version__,seed=r.SEED,threads=6,memory_limit='8GB',
          version='v1.4.0',runs=3,probe_count=50,warm_passes=1,measured_passes=1,
          code={p.name:r.digest(p) for p in (Path(__file__),Path(r.__file__))},
          inputs={f:r.digest(stage/f) for f in ('params.json','requests.parquet','messages.parquet','api.parquet')})
(out/'environment.json').write_text(json.dumps(base,indent=2)+'\n')
probes,truth=r.oracle(stage)
sids=sorted(set(p[0] for p in probes))
assert len(sids)==40
assert shutil.disk_usage(r.SCRATCH).free>0.86*r.GIB
with tempfile.TemporaryDirectory(dir=r.SCRATCH) as tmp:
    path=Path(tmp)/'paired.duckdb'
    c=r.duckdb.connect()
    c.execute(f"""set threads=2;set memory_limit='3GB';set max_temp_directory_size='0B';
        ATTACH '{path}' AS x (STORAGE_VERSION 'v1.4.0');USE x""")
    where=" WHERE list_contains(?, sid)"
    c.execute("PRAGMA force_compression='uncompressed'")
    c.execute(f"""CREATE TABLE req_t AS SELECT sid,turn,tenant,ts,tokens,body AS body_p
       FROM read_parquet('{stage}/api.parquet') {where} ORDER BY sid, turn""",[sids])
    c.execute("checkpoint")
    plain_size=path.stat().st_size
    assert plain_size<235000000
    c.execute("PRAGMA force_compression='zstd'")
    c.execute("ALTER TABLE req_t ADD COLUMN body_z VARCHAR")
    c.execute("UPDATE req_t SET body_z=body_p")
    c.execute("checkpoint")
    dual_size=path.stat().st_size
    c.execute(f"""CREATE TABLE msg_t AS SELECT sid,ord,parent,role,content,tool_name,tokens,ts,"user" AS usr,extra
       FROM read_parquet('{stage}/messages.parquet') {where} ORDER BY sid,ord""",[sids])
    c.execute(f"""CREATE TABLE idx_t AS SELECT sid,turn,ts,tokens,ords FROM
       read_parquet('{stage}/requests.parquet') {where} ORDER BY sid,turn""",[sids])
    c.execute("checkpoint")
    c.close()
    c=r.duckdb.connect(str(path),read_only=True)
    md=c.execute("""SELECT column_name, compression, count(distinct row_group_id), sum(count)
       FROM pragma_storage_info('req_t') WHERE segment_type='VARCHAR' AND column_name IN ('body_p','body_z')
       GROUP BY column_name,compression ORDER BY 1""").fetchall()
    assert md==[('body_p','Uncompressed',1,2024),('body_z','ZSTD',1,2024)], md
    n,s,eq=c.execute("select count(*),sum(octet_length(encode(body_p))),count(*) filter(where body_z=body_p) from req_t").fetchone()
    assert n==eq==2024 and s==220385485
    assert c.execute("select count(*) from msg_t").fetchone()[0]==18954
    assert c.execute("select count(*) from idx_t").fetchone()[0]==n
    c.close()
    (out/'physical.json').write_text(json.dumps(dict(body_columns=md, plain_checkpoint_B=plain_size,dual_checkpoint_B=dual_size,
       final_checkpoint_B=path.stat().st_size,raw_body_B=s,requests=n,matched=eq,sessions=40,messages=18954),indent=2)+'\n')
    print(md,plain_size,dual_size,path.stat().st_size,flush=True)
    observations=[]
    for run in [1,2,3]:
        c=r.duckdb.connect(str(path),read_only=True)
        c.execute("set threads=6;set memory_limit='8GB';set max_temp_directory_size='0B'")
        ep=r.Endpoints(c,dict(req='req_t',msg='msg_t',idx='idx_t'),probes)
        blocks=[(mode,source) for mode in ('direct','codec','http') for source in ('body_p','body_z','msg')]
        random.Random(r.SEED+run).shuffle(blocks)
        rows=[]
        with r.loopback(ep) as http:
            for block,(mode,source) in enumerate(blocks):
                layout='msg' if source=='msg' else 'req'
                if layout=='req':
                    ep.sql['req']=f"SELECT {source} FROM req_t WHERE sid = ? AND turn = ?"
                send=http if mode=='http' else ep.wire
                for i in range(50): r.call(ep,send,mode,layout,i,truth)
                for i in range(50):
                    detail=r.call(ep,send,mode,layout,i,truth)
                    rows.append(dict(run=run,block=block,mode=mode,source=source,**detail))
        c.close()
        r.append(out/'obs.csv',rows)
        observations.extend(rows)
        print(run,len(rows),"verified",flush=True)
    summary=[]
    for mode in ('direct','codec','http'):
        for source in ('body_p','body_z','msg'):
            group=[x for x in observations if x['mode']==mode and x['source']==source]
            assert len(group)==150 and all(x['oracle_ok'] for x in group)
            xs=[x['total_ns']/1e6 for x in group]
            summary.append(dict(mode=mode,source=source,n=150,
             **{k[:-3]+'_ms':round(statistics.mean(x[k] for x in group)/1e6,6) for k in group[0] if k.endswith('_ns')},
             p50_ms=r.w7.pctl(xs,50),p95_ms=r.w7.pctl(xs,95),
             mean_response_B=round(statistics.mean(x['response_B'] for x in group),3)))
    for mode in ('codec','http'):
        bytesets=[{(x['probe'],x['response_B']) for x in observations if x['source']==src and x['mode']==mode} for src in ('body_p','body_z')]
        assert bytesets[0]==bytesets[1] and len(bytesets[0])==50
    r.append(out/'summary.csv',summary)
(out/'complete.json').write_text(json.dumps(dict(calls=len(observations),digest=r.digest(out/'obs.csv')))+'\n')
