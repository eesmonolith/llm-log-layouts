"""All-day Exgentic scale check, release exact probes, warm matched single-client queries."""
from stage import *
import contextlib, csv, shutil, platform, socket, subprocess, ast, types, itertools, psutil
from importlib import metadata
from eab.systems.base import body_of
D=ROOT/'code'
os.environ.update(EAB_ROOT=str(ROOT),EAB10_MEMGB='13',EAB10_POOL='1',EAB10_POOL_ZERO='1')
sys.path[:0]=[str(D/'eab_rev10'),str(D/'pvldb_final_exp')]
import common10 as H
sys.modules["common_fx"]=types.SimpleNamespace(H=H)
import typed
H.HTTP,H.TCP=19650,19651
# Import the exact W10 functions without changing old result directories or starting old server slots.
def calls(path,names,**scope):
    n=ast.parse(path.read_text())
    n.body=[f for f in n.body if isinstance(f,ast.FunctionDef) and f.name in names]
    assert len(n.body)==len(names)
    exec(compile(n,str(path),'exec'),scope)
    return types.SimpleNamespace(**{k:scope[k] for k in names})
M=calls(D/'pvldb_tier2_query/measure.py',['q1_py','q2_sql'],body_of=body_of)
MF=calls(D/'pvldb_final_exp/measure_fx.py',['q1_typ_py','q2_sql'],M=M,body_of=body_of)
QUERY=dict(max_threads=6,use_skip_indexes=0,max_block_size=256,use_query_condition_cache=0,max_execution_time=300)
SETTINGS={128:'ZSTD(3, 27)',16:'ZSTD(3, 24)'}
SEQUENCE=['typ128','msg128','req128','req16','msg16','typ16']
def stamp(*a):print(time.strftime('%H:%M:%S'),*a,flush=True)
def record(path,row):H.append_fast(str(path),row)
def payload(data,tbl,counters):
    part=bytearray()
    for row in data:
        sid=st(row[0]);tenant=ns(row[1])
        mj,mt,par,meta=load(row)
        if tbl=='arr_msg':
            for j,m in enumerate(mt):
                part+=sid+struct.pack('<ii',j,par[j])+m+b'\1'
                counters[0]+=1
        else:
            for j,(ts,tokens,oo) in enumerate(meta):
                part+=sid+struct.pack('<i',j)
                if tbl!='arr_req':part+=tenant
                part+=struct.pack('<dq',ts,tokens)
                if tbl=='arr_api':
                    ar=b','.join(map(mj.__getitem__,oo))
                    part+=var(len(ar)+2);part+=b'[';part+=ar;part+=b']'
                    counters[1]+=len(ar)+2
                elif tbl=='arr_typ':
                    part+=var(len(oo))
                    part+=b''.join(map(mt.__getitem__,oo))
                elif tbl=='arr_req':
                    part+=var(len(oo))+array.array('i',oo).tobytes()
                else:raise ValueError(tbl)
                counters[0]+=1
                if len(part)>=(2<<20):
                    yield bytes(part)
                    part.clear()
        if len(part)>=(2<<20):
            yield bytes(part)
            part.clear()
    if part:yield bytes(part)
def oracle(rows,probes):
    mapping={r[0]:r for r in rows}
    ans=[]
    for sid,j in probes:
        mj,mt,par,meta=load(mapping[sid])
        ans.append(b'['+b','.join(mj[k] for k in meta[j][2])+b']')
    sets=[{r[0] for r in rows if r[8][i]} for i in range(3)]
    assert list(map(len,sets))==[8194,6255,6058] and len(probes)==30
    return ans,sets
def cfg(name):
    v=name[:3];size=int(name[3:])
    return v,dict(name='B'+str(size),codec=SETTINGS[size],block_MiB=size)
INS=dict(max_insert_threads=1,input_format_parallel_parsing=0,min_insert_block_size_bytes=268435456,max_insert_block_size=1024,max_threads=1)
def build(c,name,data,out):
    v,cf=cfg(name)
    db='scale'+name
    c.command('CREATE DATABASE '+db)
    names=H.make_tables(c,v,'sess',cf,DBN=db)
    for table in names:
        stamp(name,'insert',table)
        c.command(f'ALTER TABLE {db}.{table} MODIFY SETTING min_bytes_for_wide_part=2147483648, parts_to_delay_insert=2000,parts_to_throw_insert=3000')
        c.command(f'SYSTEM STOP MERGES {db}.{table}')
        chk=[0,0]
        t=time.perf_counter()
        c.raw_insert(db+'.'+table,insert_block=payload(data,table,chk),settings=INS,fmt='RowBinary')
        secs=time.perf_counter()-t
        stamp(name,table,chk,'loaded',round(secs,1))
        assert chk[0]==(914671 if table=='arr_msg' else 206915)
        if table=='arr_api':assert chk[1]==29996366328
        t=time.perf_counter()
        c.command(f'ALTER TABLE {db}.{table} RESET SETTING min_bytes_for_wide_part,parts_to_delay_insert,parts_to_throw_insert')
        c.command(f'SYSTEM START MERGES {db}.{table}')
        for k in range(5):
            c.command(f'OPTIMIZE TABLE {db}.{table} FINAL',settings={'mutations_sync':2})
            parts=c.query(f"SELECT count(),sum(rows),sum(bytes_on_disk),sum(data_uncompressed_bytes) FROM system.parts WHERE database='{db}' AND table='{table}' AND active").result_rows[0]
            if parts[0]==1:break
            time.sleep(2)
        assert parts[:2]==(1,chk[0]) or list(parts[:2])==[1,chk[0]],parts
        assert c.command(f'SELECT uniqExact(sid) FROM {db}.{table}')==9078
        record(out/'sizes.csv',dict(cell=name,table=table,rows=parts[1],parts=parts[0],bytes=parts[2],uncompressed=parts[3],insert_s=secs,final_s=time.perf_counter()-t))
        stamp(name,table,parts)
    c.command('SYSTEM FLUSH LOGS')
    bad=c.command(f"SELECT count() FROM system.part_log WHERE database='{db}' AND error!=0")
    dump(out/'build.json',dict(name=name,tables=names,errors=bad,ddl=[c.command(f'SHOW CREATE TABLE {db}.{n}') for n in names]))
    assert bad==0,bad
def measure(c,name,probes,truth,sets,out):
    db='scale'+name
    v=name[:3]
    sql=MF.q2_sql(v).replace('@DB@',db)
    path=out/'obs.csv'
    assert not path.exists()
    stamp(name,'timing')
    for rep in range(-1,3):
        for i,key in enumerate(probes):
            start=time.perf_counter_ns()
            actual=MF.q1_typ_py(c,db,key,'scale_typ') if v=='typ' else M.q1_py(c,db,v,key,'scale')
            dt=(time.perf_counter_ns()-start)/1e6
            ok=actual==truth[i]
            record(path,dict(cell=name,operation='q1',probe=i,rep=rep,ms=dt,verified=int(ok),count=1))
            assert ok
    stamp(name,'q1 complete')
    for rep in range(-1,3):
        for i,word in enumerate(WORDS):
            start=time.perf_counter_ns()
            actual=c.query(sql,parameters={'p':word},settings=QUERY).result_rows
            dt=(time.perf_counter_ns()-start)/1e6
            ok=len(actual)==len(sets[i]) and {r[0] for r in actual}==sets[i]
            record(path,dict(cell=name,operation='q2',probe=i,rep=rep,ms=dt,verified=int(ok),count=len(actual)))
            assert ok
            stamp(name,'search',rep,i,round(dt))
    c.command('SYSTEM FLUSH LOGS')
    rows=c.query(f"SELECT query_duration_ms,read_rows,read_bytes,result_rows,memory_usage FROM system.query_log WHERE type='QueryFinish' AND query_kind='Select' AND positionCaseInsensitive(query,'select distinct sid from {db}.')=1 ORDER BY event_time_microseconds").result_rows
    dump(out/'q2_diagnostics.json',dict(fields=['ms','read_rows','read_bytes','result_rows','peak_allocated'],queries=rows))
    stamp(name,'finished')
def main(label,names):
    assert all(n in SEQUENCE for n in names) and label.isalnum()
    folder=O/label
    scratch=S/label
    folder.mkdir();scratch.mkdir()
    H.RES,H.R10,H.CH_DATA,H.TMP=map(str,[folder,scratch,scratch/'data',scratch/'tmp'])
    stage=json.loads((O/'stage.json').read_text())
    assert stage['index']==sha(S/'index.json') and sha(PAT)==stage['patterns_sha256']
    obj=json.loads((S/'index.json').read_text())
    data,probes=obj['data'],obj['probes']
    truth,sets=oracle(data,probes)
    dump(folder/'plan.json',dict(cells=names,baseline=SEQUENCE,ddl_settings=SETTINGS,insert=INS,q2settings=QUERY,q2sql={v:MF.q2_sql(v) for v in ['req','typ','msg']},warmup=1,reps=3,probes=30,literals=3,source=sha(O/'stage.json'),versions={k:metadata.version(k) for k in ['clickhouse-connect','pyarrow','numpy','psutil','zstandard']},python=sys.version,memory=psutil.virtual_memory().total,platform=platform.platform(),processor=subprocess.check_output(['sysctl','-n','machdep.cpu.brand_string'],text=True).strip(),logical_cpus=os.cpu_count(),scripts={str(p.relative_to(ROOT)):sha(p) for p in [P(__file__),D/'pvldb3_scale/stage.py',D/'eab_rev10/common10.py',D/'pvldb_final_exp/typed.py',D/'pvldb_tier2_query/measure.py',D/'pvldb_final_exp/measure_fx.py',D/'eab_rev6/exgentic_loader.py',D/'eab/stage.py']}))
    assert shutil.disk_usage(ROOT).free>2*(1<<30)
    for port in [H.HTTP,H.TCP]:
        with socket.socket() as s:s.bind(('127.0.0.1',port))
    assert not H.ch_up()
    info=H.start()
    proc=psutil.Process(H.server_pid())
    assert f'--path={H.CH_DATA}/' in proc.cmdline()
    try:
        assert info['version']=='26.10.2.103',info
        c=H.chc()
        for name in names:
            out=folder/name;out.mkdir()
            build(c,name,data,out)
            measure(c,name,probes,truth,sets,out)
            c.command('DROP DATABASE scale'+name+' SYNC')
            dump(out/'complete.json',dict(obs=sha(out/'obs.csv'),sizes=sha(out/'sizes.csv')))
        c.close()
    finally:
        if proc.is_running():
            proc.terminate();proc.wait(60)
if __name__=='__main__':
    os.umask(0o077)
    main(sys.argv[1],sys.argv[2:] or SEQUENCE)
