"""Bounded rev14 query hook; runs only after the complete cell oracle passes."""
from __future__ import annotations
import collections,csv,hashlib,json,math,statistics,subprocess,time,uuid
from pathlib import Path
import sys
CODE=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(CODE));sys.path.insert(0,str(CODE/'eab_rev11'))
from practical import q1_body,PORTABLE_Q2_SETTINGS
from eab.systems.base import body_of

def require(value,message):
    if not value:raise RuntimeError(message)

def write(path,row):
    exists=path.exists()
    with path.open('a',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(row))
        if not exists:w.writeheader()
        w.writerow(row)

def fingerprint(items):
    return hashlib.sha256(json.dumps(sorted(items),ensure_ascii=False,separators=(',',':'),sort_keys=True).encode()).hexdigest()

def percentile(values,p):return sorted(values)[max(0,math.ceil(p/100*len(values))-1)]

def cold(client,out,cell,trial):
    result=subprocess.run(['sudo','-n','sh','-c','sync; echo 3 > /proc/sys/vm/drop_caches'],capture_output=True)
    require(result.returncode==0,'guest cache drop failed')
    dropped=[];unsupported=[]
    for name in ('MARK','UNCOMPRESSED','PRIMARY INDEX','INDEX MARK','INDEX UNCOMPRESSED','PAGE','QUERY CONDITION'):
        try:client.command(f'SYSTEM DROP {name} CACHE');dropped.append(name)
        except Exception:
            require(name not in ('MARK','UNCOMPRESSED','PRIMARY INDEX'),'required CH cache drop failed')
            unsupported.append(name)
    write(out/'query_cache_control.csv',dict(**cell,trial=trial,guest_os_dropped=1,ch_dropped='|'.join(dropped),optional_unsupported='|'.join(unsupported),host_backing_cache_dropped=0))

def run(*,client,H,stage,view,key,scope,out):
    # Frozen eight-cell practical subset; B128_W2 remains storage-only.
    if not ((view=='req' and scope in ('default','B16_W16','B128_W128')) or (view=='msg' and scope=='B16_W16')):return
    out=Path(out);params=json.loads((stage.folder/'params.json').read_text())
    cell=dict(cohort=stage.tag,view=view,key=key,scope=scope)
    required={tuple(p) for p in params['q1_probes']}
    truth={}
    for b in stage.api.select(['sid','turn','body']).to_batches(max_chunksize=64):
        for r in b.to_pylist():
            if (r['sid'],r['turn']) in required:truth[(r['sid'],r['turn'])]=r['body'].encode()
    require(set(truth)==required,'missing frozen Q1 oracle')
    unique='r14_'+uuid.uuid4().hex
    def measure(name,mode,jobs):
        prefix=unique+'_'+name+'_'+mode+'_'
        for fn,expected in jobs:
            require(fn(prefix+'verify')==expected,'pre-timing query oracle failed')
            if mode=='warm':require(fn(prefix+'warmup')==expected,'warm-up oracle failed')
        observations=[]
        for i,(fn,expected) in enumerate(jobs):
            for rep in range(5):
                trial=f'{name}_{mode}_{i}_{rep}'
                if mode=='cold':cold(client,out,cell,trial)
                start=time.perf_counter();got=fn(prefix+f'timed_{i}_{rep}');elapsed=1000*(time.perf_counter()-start)
                require(got==expected,'timed query oracle failed')
                observations.append(elapsed)
                write(out/'query_observations.csv',dict(**cell,query=name,mode=mode,probe_index=i,repetition=rep,wall_ms=elapsed,verified=1))
        client.command('SYSTEM FLUSH LOGS')
        logs=client.query("SELECT memory_usage,read_bytes,read_rows,Settings['max_block_size'],Settings['preferred_block_size_bytes'],Settings['max_threads'] FROM system.query_log WHERE type='QueryFinish' AND startsWith(log_comment,{p:String})",parameters={'p':prefix+'timed_'}).result_rows
        require(bool(logs),'query log missing')
        if name.startswith('q2_'):
            require(len(logs)==len(observations),'Q2 query log count mismatch')
            require(all(tuple(str(x) for x in r[3:])==('32','1048576','1') for r in logs),'Q2 frozen setting mismatch')
        write(out/'query_summaries.csv',dict(**cell,query=name,mode=mode,n=len(observations),p50_ms=percentile(observations,50),p95_ms=percentile(observations,95),sql_queries=len(logs),query_memory_max_B=max(r[0] for r in logs),read_bytes_p50=statistics.median(r[1] for r in logs),read_rows_p50=statistics.median(r[2] for r in logs),verified=1))
    q1jobs=[(lambda lc,p=p:q1_body(client,H.DB,view,p,lc,body_of),truth[tuple(p)]) for p in params['q1_probes']]
    measure('q1','warm',q1jobs);measure('q1','cold',q1jobs[:5])
    actual=client.query("SELECT getSetting('max_block_size'),getSetting('preferred_block_size_bytes'),getSetting('max_threads')",settings=PORTABLE_Q2_SETTINGS).result_rows[0]
    require(tuple(map(int,actual))==(32,1048576,1),'actual Q2 settings mismatch')
    write(out/'query_actual_settings.csv',dict(**cell,max_block_size=32,preferred_block_size_bytes=1048576,max_threads=1,verified=1))
    for label,item in params['q2_patterns'].items():
        if item['status']!='available':
            write(out/'query_missing.csv',dict(**cell,query='q2_'+label,status='N/A',reason=item['reason']));continue
        pattern=item['pattern']
        expected={r['sid'] for r in stage.message_rows if pattern in (r['content'] or '')}
        require(len(expected)==item['matched_sessions'] and fingerprint(expected)==item['oracle_session_set_sha256'],'frozen Q2 oracle mismatch')
        if view=='req':
            sql=f"SELECT DISTINCT sid FROM {H.DB}.arr_api WHERE position(body,{{p:String}})>0 AND arrayExists(x -> position(JSONExtractString(x,'content'),{{p:String}})>0,JSONExtractArrayRaw(body))"
        else:sql=f"SELECT DISTINCT sid FROM {H.DB}.arr_msg WHERE position(content,{{p:String}})>0"
        def q2(lc,pattern=pattern,sql=sql):
            return {r[0] for r in client.query(sql,parameters={'p':pattern},settings={'log_comment':lc,'use_query_condition_cache':0,'max_execution_time':300,**PORTABLE_Q2_SETTINGS}).result_rows}
        for mode in ('warm','cold'):measure('q2_'+label,mode,[(q2,expected)])
    write(out/'query_completed.csv',dict(**cell,Q1_probes=len(q1jobs),repetitions=5,cold_probes=min(5,len(q1jobs)),Q2_available=sum(x['status']=='available' for x in params['q2_patterns'].values()),verified=1))
