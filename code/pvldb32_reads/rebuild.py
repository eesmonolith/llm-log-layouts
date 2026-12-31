"""Reconstruct the S32 B16 parts and check the archived part sizes."""
from pathlib import Path
import sys, platform, os, subprocess, shutil
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code/pvldb31_size'))
import load_size as L
from load_size import B, A, T, R, GIB
P=ROOT/'processed/pvldb32_reads'
O=ROOT/'results/pvldb32_reads'
L.P=P
if __name__=='__main__':
    P.mkdir(parents=True,exist_ok=True)
    O.mkdir(parents=True,exist_ok=True)
    assert not list(O.iterdir()) and not any((P/str(n)).exists() for n in L.LEVELS)
    d,probes=L.inputs()
    assert B.sha(R.O/'stage.json')==B.read(L.O/'design.json')['stage_sha256']
    assert B.rows(L.O/'input.csv')==[{k:str(v) for k,v in L.stats(n,x).items()} for n,x in d.items()]
    B.save(O/'build.json',dict(stage_sha256=B.sha(R.O/'stage.json'),script_sha256=B.sha(Path(__file__)),
        loader_sha256=B.sha(Path(L.__file__)),reference_sha256=B.sha(L.O/'built.json'),
        levels=L.LEVELS,nested_seed=L.SEED,probes=len(probes),scope=R.SETTINGS[16], insert=R.INS,
        server_GiB=13, merge_threads=1, clickhouse='26.10.2.103',python=platform.python_version(),
        host=platform.platform(),memory_B=B.psutil.virtual_memory().total,logical_cpus=os.cpu_count(),
        cpu=subprocess.check_output(['sysctl','-n','machdep.cpu.brand_string'],text=True).strip(),
        versions={k:R.metadata.version(k) for k in ['clickhouse-connect','zstandard','psutil']}))
    for i,n in enumerate(L.LEVELS):
        L.slot(n)
        with B.server(19972+2*i,B.P/'build',5*GIB) as c:
            for key in ['typ16','msg16']:
                L.load(c,n,d[n],key,O)
        R.stamp('merged',n)
    B.save(O/'built.json',dict(parts_sha256=B.sha(O/'parts.csv'),match_to_S32=B.rows(O/'parts.csv')==B.rows(L.O/'parts.csv')))
