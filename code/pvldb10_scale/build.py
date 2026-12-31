"""Paired warm serial follow-up to S19. Run in a fresh workspace with the S19 inputs."""
from pathlib import Path
import os,sys,platform,time
if not __debug__:raise RuntimeError('Assertions required')
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code/pvldb6_scale'))
import base as B
P=ROOT/'processed/pvldb10_scale'
O=ROOT/'results/pvldb10_scale'
B.P=P
R=B.R

def build():
    data=B.check()['data']
    P.mkdir(exist_ok=True)
    O.mkdir(exist_ok=True)
    assert not (P/'server').exists()
    folder=O/'build';folder.mkdir()
    scripts=[Path(__file__),B.D/'base.py',B.SRC/'run.py',B.SRC/'stage.py',ROOT/'code/eab_rev10/common10.py',ROOT/'code/pvldb_final_exp/typed.py',R.O/'stage.json']
    B.save(folder/'protocol.json',dict(input_order='session',sort='session',scope=R.SETTINGS[16],host=platform.platform(),cpus=os.cpu_count(),memory=B.psutil.virtual_memory().total,python=platform.python_version(),versions={k:R.metadata.version(k) for k in ['clickhouse-connect','zstandard','pyarrow','psutil']},sha256={str(k.relative_to(ROOT)):B.sha(k) for k in scripts},insert=R.INS,version='26.10.2.103',server_GiB=13,background_threads=1,measurement='one fresh build each; typed first; session order; includes stage decoding, transport and FINAL, excludes stage preparation'))
    with B.server(19870,P,5*2**30) as c:
        for name in ['typ16','msg16','req16']:
            out=folder/name;out.mkdir()
            t=time.perf_counter()
            R.build(c,name,data,out)
            elapsed=time.perf_counter()-t
            entries=B.rows(out/'sizes.csv')
            R.record(folder/'wall.csv',dict(cell=name,wall_s=elapsed,insert_s=sum(float(x['insert_s']) for x in entries),final_s=sum(float(x['final_s']) for x in entries),tables=len(entries),bytes=sum(int(x['bytes']) for x in entries)))
            R.stamp(name,elapsed)
    B.save(folder/'complete.json',dict(status='ok',wall=B.sha(folder/'wall.csv')))
if __name__=='__main__':build()
