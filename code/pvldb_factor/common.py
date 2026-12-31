"""Same-host Q2 factorial control using the Apr 21 public Exgentic sample."""
import os,sys,hashlib,socket,time,json,re,itertools,types,shutil,contextlib,logging
from pathlib import Path
import psutil
from importlib import metadata
ROOT=Path(__file__).resolve().parents[2]
CODE=ROOT/'code'
sys.path[:0]=[str(CODE/'eab_rev10'),str(CODE/'pvldb_final_exp')]
os.environ.update(EAB_ROOT=str(ROOT), EAB10_MEMGB='8', EAB10_POOL='4', EAB10_POOL_ZERO='1')
import common10 as H
# Reuse the W10 typed loader without constructing the W10 scratch or result paths.
sys.modules['common_fx']=types.SimpleNamespace(H=H)
import typed
TAG='v2r0421'
STAGE=ROOT/'processed/eab/exgentic'/TAG
PAT=ROOT/'processed/pvldb_final_exp'/('patterns_'+TAG+'.json')
REF=ROOT/'results/pvldb_final_exp'/('q2_literals_'+TAG+'.json')
VIEWS=('req','typ','msg')
CLASSES=('rare','medium','common')
THREADS=1
CLIENTS=(1,4,32)
CALLS={1:9,4:12,32:32}
RUNS=3
SEED=20261227
CELLS=list(itertools.product(VIEWS,CLASSES, CLIENTS,(0,1)))
H.CH_SET+=', index_granularity=64, index_granularity_bytes=0'
CFG=dict(name='B16_W24',codec='ZSTD(3, 24)',block_MiB=16)
IX="ngrambf_v1(4,262144,3,0)"
BASE={'max_threads':THREADS,'max_block_size':16,'use_query_cache':0,'use_query_condition_cache':0,
      'use_uncompressed_cache':0,'max_execution_time':300,'max_memory_usage':1024**3,'log_queries':1}
# Keep the candidate predicate identical with indexing disabled. Each literal is alphabetic, so
# LIKE is literal substring search. The newline delimiter prevents cross-message matches.
COLS={'req':('arr_api','body'), 'typ':('arr_typ',"arrayStringConcat(msgs.content, '\\n')"),
      'msg':('arr_msg',"ifNull(content, '')")}
def sql(v):
    tbl,expr=COLS[v]
    q=f"SELECT DISTINCT sid FROM fact_{v}.{tbl} WHERE {expr} LIKE concat('%', {{p:String}}, '%')"
    if v=='req':
        q+=" AND arrayExists(m -> position(m.content, {p:String}) > 0, JSONExtract(body,'Array(Tuple(content Nullable(String)))'))"
    return q
def cfg(idx):
    return dict(BASE,use_skip_indexes=idx,**({'force_data_skipping_indices':'ix'} if idx else {}))
def save(path,obj):
    Path(path).write_text(json.dumps(obj,indent=2,sort_keys=True)+'\n')
def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def hashes():
    files=list(STAGE.glob('*.parquet'))+[PAT, REF,CODE/'pvldb_final_exp/typed.py',CODE/'eab_rev10/common10.py',
         CODE/'eab_arrival/core.py',CODE/'eab_rev4/realorder.py',CODE/'pvldb_factor/common.py',CODE/'pvldb_factor/build.py']
    return {str(f.relative_to(ROOT)):sha(f) for f in files}
def init(name):
    assert re.fullmatch('[a-zA-Z0-9_]+',name)
    p=ROOT/'processed/pvldb_factor'/name; out=ROOT/'results/pvldb_factor'/name
    H.R10=str(p); H.CH_DATA=str(p/'ch_data'); H.TMP=str(p/'tmp'); H.RES=str(out)
    H.HTTP,H.TCP=19276,19277
    return p,out
def check():
    # For an existing read-only benchmark fixture only the server logs are additional.
    floor = 700*1024**2 if Path(H.CH_DATA).is_dir() else 2*1024**3
    assert shutil.disk_usage(ROOT).free>floor
    for port in [H.HTTP,H.TCP]:
        with socket.socket() as s:s.bind(('127.0.0.1',port))
    assert not H.ch_up()
@contextlib.contextmanager
def server():
    check()
    info=H.start()
    proc=psutil.Process(H.server_pid())
    assert f'--path={H.CH_DATA}/' in proc.cmdline()
    try:
        assert info['version']=='26.10.2.103'
        yield info
    finally:
        try:
            if H.ch_up(): H.chc().close_connections()
        except Exception: pass
        if proc.is_running():
            proc.terminate()
            proc.wait(60)
def oracle():
    import pyarrow.compute as pc,pyarrow.parquet as pq
    mt=pq.read_table(STAGE/'messages.parquet',columns=['sid','content'])
    assert len(set(mt['sid'].to_pylist()))==287
    p=json.loads(PAT.read_text()); ref=json.loads(REF.read_text())
    ret={}
    for k in CLASSES:
        assert len(p[k])==3
        for i,entry in enumerate(p[k]):
            s=entry['pattern']
            assert re.fullmatch('[a-zA-Z]{6,14}',s)
            got=set(pc.unique(pc.filter(mt['sid'],pc.match_substring(mt['content'],s))).to_pylist())
            assert len(got)==ref[k][i]['sessions'] and hashlib.sha256(s.encode()).hexdigest()[:16]==ref[k][i]['sha256']
            ret[k,i]=s,got
    return ret
def emit(path,**row):
    H.append_fast(str(path),row)
def plans(c,v,idx,pat):
    settings={**cfg(idx),'use_skip_indexes_on_data_read':0}
    rows=c.query("EXPLAIN indexes=1 "+sql(v),parameters={'p':pat},settings=settings).result_rows
    plan='\n'.join(r[0] for r in rows)
    name='Name: ix' in plan
    assert name==bool(idx), (v,idx,name)
    found=re.findall(r'Granules: ([0-9]+)/([0-9]+)',plan)
    return name,found[-1] if found else ('','')
