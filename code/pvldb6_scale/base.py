from pathlib import Path
import sys, os, socket, contextlib, shutil, json, time, csv, random, psutil, platform, re
ROOT=Path(__file__).resolve().parents[2]
SRC=ROOT/'code/pvldb3_scale'
P=ROOT/'processed/pvldb6_scale'
O=ROOT/'results/pvldb6_scale'
os.umask(0o077)
sys.path.insert(0,str(SRC))
import run as R
H=R.H
D=ROOT/'code/pvldb6_scale'
save=R.dump
sha=R.sha
def read(p):return json.loads(p.read_text())
def rows(p):return list(csv.DictReader(p.open()))
def check():
    meta=read(R.O/'stage.json')
    assert meta['counts']==[9078,206915,29996366328] and meta['index']==sha(R.S/'index.json')
    assert meta['patterns_sha256']==sha(R.PAT)
    assert all(sha(R.S/k)==v for k,v in meta['stage_sha256'].items())
    return read(R.S/'index.json')
def guards(port,floor):
    assert shutil.disk_usage(ROOT).free>floor
    for x in [port,port+1]:
        with socket.socket() as s:s.bind(('127.0.0.1',x))
    assert not any(p.info['name']=='clickhouse' for p in psutil.process_iter(['name']))
@contextlib.contextmanager
def server(port,out,floor):
    guards(port,floor)
    H.HTTP,H.TCP=port,port+1
    H.RES,H.R10,H.CH_DATA,H.TMP=map(str,[out,P/'server',P/'server/data',P/'server/tmp'])
    info=H.start()
    proc=psutil.Process(H.server_pid())
    assert f'--path={H.CH_DATA}/' in proc.cmdline()
    c=H.chc()
    try:
        assert info['version']=='26.10.2.103'
        assert Path(c.command('SELECT path FROM system.disks LIMIT 1')).resolve()==Path(H.CH_DATA).resolve()
        yield c
    finally:
        c.close_connections()
        if proc.is_running():proc.terminate();proc.wait(60)
def build():
    data=check()['data']
    folder=O/'build';folder.mkdir()
    assert not (P/'server').exists()
    paths=[Path(__file__),SRC/'run.py',SRC/'stage.py',ROOT/'code/eab_rev10/common10.py',ROOT/'code/pvldb_final_exp/typed.py',R.O/'stage.json']
    save(folder/'protocol.json',dict(input_order='session',sort='session',scope=R.SETTINGS[16],host=platform.platform(),cpus=os.cpu_count(),memory=psutil.virtual_memory().total,python=sys.version,versions={k:R.metadata.version(k) for k in ['clickhouse-connect','zstandard','pyarrow','psutil']},sha256={str(k.relative_to(ROOT)):sha(k) for k in paths},insert=R.INS))
    with server(19682,folder,int(3.0*2**30)) as c:
        totals={}
        for name,old in [('typ16','H'),('msg16','G')]:
            assert shutil.disk_usage(ROOT).free>int(2.3*2**30)
            out=folder/name;out.mkdir()
            R.build(c,name,data,out)
            a,b=[rows(f/'sizes.csv') for f in [out,R.O/old/name]]
            for field in ('rows','table','parts','uncompressed'):
                assert [r[field] for r in a]==[r[field] for r in b]
            totals[name]=dict(current=sum(int(r['bytes']) for r in a),former=sum(int(r['bytes']) for r in b))
            print(name,totals[name],flush=True)
        save(folder/'sizes.json',totals)
if __name__=='__main__':build()
