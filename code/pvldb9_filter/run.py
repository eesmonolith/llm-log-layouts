"""Apr 21 search with one filter per 64 rows or exactly 42 filters per layout."""
from pathlib import Path
import argparse, concurrent.futures as futures, hashlib, itertools, json, os, platform
import random, re, shutil, socket, struct, sys
from importlib.metadata import version

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE.parent/'pvldb_factor'))
import common as C
sys.path.insert(0,str(HERE.parent/'pvldb_factor'))
import measure as M
import pyarrow.parquet as pq
from eab_arrival import core
H=C.H
H.MEMGB=5
IX='ngrambf_v1(4,16384,3,0)'
BLOCK={'fact_typ':1,'fact_msg':1,'equal_typ':3,'equal_msg':17}
def layout(db):
    return db.split('_')[-1]
def sql(db):
    v=layout(db)
    return C.sql(v).replace('fact_'+v+'.',db+'.')

def filehash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def inventory(c,db):
    v=layout(db)
    t=C.COLS[v][0]
    rows,total,parts=c.query(f"SELECT sum(rows),sum(bytes_on_disk),count() FROM system.parts WHERE database='{db}' AND active").result_rows[0]
    assert parts==1+(v=='msg')
    entries=c.query(f"SELECT table,granularity,data_compressed_bytes,data_uncompressed_bytes,marks_bytes FROM system.data_skipping_indices WHERE database='{db}' AND name='ix'").result_rows
    (name,gran,sz,raw,marks),=entries
    assert name==t and gran==BLOCK[db]
    n=7984 if v=='typ' else 45600
    assert rows==n+7984*(v=='msg')
    ddl=c.command(f"SHOW CREATE TABLE {db}.{t}").replace(' ','')
    assert IX in ddl and 'index_granularity=64' in ddl and 'index_granularity_bytes=0' in ddl
    assert 'max_compress_block_size=16777216' in ddl and 'ZSTD(3,24)' in ddl
    streams={}
    ix_unpacked=0
    for name,path in c.query(f"SELECT table,path FROM system.parts WHERE database='{db}' AND active").result_rows:
        p=Path(path).resolve()
        assert Path(H.CH_DATA) in p.parents
        streams[name]=sorted(filehash(f) for f in p.glob('*.bin'))
        assert streams[name]
        if name==t:
            if (p/'skp_idx.packed').is_file():
                rawdata=(p/'skp_idx.packed').read_bytes()
                label=b'skp_idx_ix.idx'
                assert rawdata[0]==1 and rawdata.count(label)==1
                off,size,ulen=struct.unpack_from('<QQQ',rawdata,rawdata.index(label)+len(label))
                data=rawdata[off:off+size]
                assert len(data)==size and ulen==raw
                packed=1
            else:
                f,=p.glob('*.idx')
                data=f.read_bytes()
                assert len(data)==sz
                packed=0
            pos=0
            while pos<len(data):
                comp,plain=struct.unpack_from('<II',data,pos+17)
                assert comp>=9
                pos+=16+comp
                ix_unpacked+=plain
            assert pos==len(data)
    count=(n+64*gran-1)//(64*gran)
    assert raw==ix_unpacked==count*16384,(raw,ix_unpacked,count)
    return dict(layout=db,rows=n,primary_rows=64,granules_per_filter=gran,filters=count,
                uncompressed_B=raw,index_B=sz,mark_B=marks,total_B=total,parts=parts,packed=packed,
                data_digest=hashlib.sha256(json.dumps(streams,sort_keys=True).encode()).hexdigest())

def add_index(c,db):
    t,col=C.COLS[layout(db)]
    c.command(f'ALTER TABLE {db}.{t} ADD INDEX ix {col} TYPE {IX} GRANULARITY {BLOCK[db]}')
    c.command(f'ALTER TABLE {db}.{t} MATERIALIZE INDEX ix',settings={'mutations_sync':2})

def build(c,out,cached):
    if not cached:
        w=H.Win(C.TAG,orders=('real',))
        for v in ('typ','msg'):
            db='fact_'+v
            r=H.run_cell(None,w,'real',v,'sess',C.CFG,str(out/'build.csv'),{},DBN=db,keep=True)
            assert r[-1]['parts']==1+(v=='msg')
            add_index(c,db)
    for v in ('typ','msg'):
        old='fact_'+v
        new='equal_'+v
        before=inventory(c,old)
        c.command('CREATE DATABASE '+new)
        for t in ([C.COLS[v][0]]+(['arr_req'] if v=='msg' else [])):
            c.command(f'CREATE TABLE {new}.{t} AS {old}.{t}')
            c.command(f'ALTER TABLE {new}.{t} ATTACH PARTITION tuple() FROM {old}.{t}')
        c.command(f'ALTER TABLE {new}.{C.COLS[v][0]} DROP INDEX ix',settings={'mutations_sync':2})
        add_index(c,new)
        after=inventory(c,new)
        print(v,before['filters'],after['filters'],before['total_B'],after['total_B'],flush=True)
        assert before['data_digest']==after['data_digest']
        for obj in [before,after]:C.emit(out/'storage.csv',**obj)

def patterns(out):
    if not C.PAT.is_file():
        C.PAT=out/'words.json'
        C.REPO=C.STAGE.parents[3]
        sys.path.insert(0,str(HERE.parent/'pvldb_tier2_query'))
        import patterns as P
        C.save(C.PAT,P.select(C.TAG))
    truth=C.oracle()
    # Independent oracle over serialized request bodies before sharing.
    hits={k:set() for k in truth}
    n=0
    for b in pq.ParquetFile(C.STAGE/'api.parquet').iter_batches(columns=['sid','body'],batch_size=64):
        for sid,body in zip(b[0].to_pylist(),b[1].to_pylist()):
            n+=1
            arr=json.loads(body)
            text='\n'.join(m.get('content') or '' for m in arr)
            for k,(s,_) in truth.items():
                if s in text:hits[k].add(sid)
    assert n==7984 and all(oracle==hits[k] for k,(_,oracle) in truth.items())
    return truth

def measure(c,truth,out):
    M.sql=sql
    for db in BLOCK:
        for (k,i),(s,expected) in truth.items():
            rows=c.query('EXPLAIN indexes=1 '+sql(db),parameters={'p':s},
                         settings={**C.cfg(1),'use_skip_indexes_on_data_read':0}).result_rows
            plan='\n'.join(r[0] for r in rows)
            assert 'Name: ix' in plan
            kept,total=re.findall(r'Granules: ([0-9]+)/([0-9]+)',plan)[-1]
            got,n=M.q2(c,db,1,s,'check')
            assert got==expected and len(got)==n
            C.emit(out/'warm.csv',layout=db,klass=k,lit=i,sessions=n,kept=kept,total=total)
    clients=[M.client() for _ in range(32)]
    pref='equalfilters'
    try:
        with futures.ThreadPoolExecutor(max_workers=32) as pool:
            for run in range(1,4):
                cells=list(itertools.product(BLOCK,C.CLASSES,C.CLIENTS,(1,)))
                random.Random(C.SEED+run).shuffle(cells)
                for i,cell in enumerate(cells):
                    assert shutil.disk_usage(out).free > 100*2**20
                    M.episode(run,i,cell,truth,clients,pool,out,pref)
        M.export(c,pref,out)
    finally:
        for cli in clients:cli.close_connections(); cli.close()

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work',type=Path,required=True)
    parser.add_argument('--name',required=True)
    parser.add_argument('--snapshot',type=Path,help='Optional stopped S12 reverse-pass 16 KiB fixture')
    a=parser.parse_args()
    assert __debug__ and re.fullmatch(r'[a-z0-9_]+',a.name)
    os.umask(0o077)
    work=a.work.resolve()
    out=work/'processed/pvldb9_filter'/a.name
    out.mkdir(parents=True)
    H.HTTP,H.TCP=19463,19464
    H.RES=H.R10=str(out)
    H.CH_DATA,H.TMP=str(out/'ch_data'),str(out/'tmp')
    core.PROCESSED=str(work/'processed/eab')
    C.STAGE=Path(core.PROCESSED)/'exgentic'/C.TAG
    C.PAT=work/'processed/pvldb_final_exp'/('patterns_'+C.TAG+'.json')
    inputs={k:filehash(C.STAGE/(k+'.parquet')) for k in ('api','sessions','messages','requests','calls')}
    cloning=bool(a.snapshot and sys.platform=='darwin')
    assert shutil.disk_usage(work).free > (200 if cloning else 700)*2**20
    if a.snapshot:
        src=a.snapshot.resolve()
        assert src.name=='ch_data' and src.parent.name=='apr21' and src.parent.parent.name=='pvldb_factor_reverse'
        assert not C.psutil.pid_exists(int((src.parent/'server.pid').read_text().strip()))
        for f in src.rglob('*'):
            if f.is_symlink():assert not os.path.isabs(os.readlink(f)) and src in f.resolve().parents
        if cloning:
            import ctypes
            clone=ctypes.CDLL(None,use_errno=True).clonefile
            clone.argtypes=(ctypes.c_char_p,ctypes.c_char_p,ctypes.c_int)
            assert clone(os.fsencode(src),os.fsencode(H.CH_DATA),0)==0,ctypes.get_errno()
            # Reusing a stopped APFS clone needs little new storage. Never start on a live path.
            def check_clone():
                assert Path(H.CH_DATA).is_dir() and Path(H.CH_DATA).resolve()==out/'ch_data'
                assert shutil.disk_usage(out).free > 160*2**20
                for port in [H.HTTP,H.TCP]:
                    with socket.socket() as sock:sock.bind(('127.0.0.1',port))
                assert not H.ch_up()
            C.check=check_clone
        else:
            shutil.copytree(src,H.CH_DATA,symlinks=True)
    else:Path(H.CH_DATA).mkdir()
    truth=patterns(out)
    C.save(out/'env.json',dict(stage=inputs,settings=C.BASE,seed=C.SEED,rounds=3,calls=C.CALLS,
         packages={k:version(k) for k in ('pyarrow','clickhouse-connect','psutil','numpy')},
         python=platform.python_version(),host=platform.platform(),cores=os.cpu_count(),
         memory_B=C.psutil.virtual_memory().total,fixture='S12_reverse' if a.snapshot else 'fresh',
         driver=filehash(Path(__file__)),selector_receipt=filehash(C.REF)))
    with C.server() as spec:
        assert int(spec['max_server_memory_usage'])==5*2**30
        c=H.chc()
        assert Path(c.command("SELECT path FROM system.disks WHERE name='default'")).resolve()==Path(H.CH_DATA)
        try:
            build(c,out,a.snapshot)
            measure(c,truth,out)
        finally:c.close()
    C.save(out/'completed.json',dict(ok=True))
if __name__=='__main__':main()
