"""Supervise a single follow-up cell. Keep the original run.py unchanged."""
from pathlib import Path
import json, os, shutil, subprocess, sys, tempfile, time
ROOT=Path(__file__).resolve().parents[2]
SCRATCH=ROOT/'processed/pvldb_duck_cause'
OUT=ROOT/'results/pvldb_duck_cause'
GIB=1<<30
def child(cfg,name,path,mode):
    sys.path.insert(0,str(Path(__file__).parent))
    import run
    run.SCRATCH=path
    if mode!='w7':
        import limited_native as limited
        limited.configure(run,mode)
    sys.argv=[sys.argv[0],"--name",name,"--tags","ohs21","--configs",cfg]
    run.main()
def supervisor(cfg,name,mode):
    assert name.isidentifier()
    assert cfg in ['native','native_zstd','pq_z19']
    target=OUT/(name+'.guard.json')
    assert not target.exists() and not (OUT/name).exists()
    free=shutil.disk_usage(SCRATCH).free
    assert free > GIB*({'pq_z19':1.75,'native_zstd':3.25,'native':3.25}[cfg])
    obs=[]
    guard=False
    with tempfile.TemporaryDirectory(dir=SCRATCH,prefix='cell_') as d:
        p=Path(d)
        with open(OUT/(name+'.log'),'xb') as log:
            proc=subprocess.Popen([sys.executable,'-I','-B',__file__,cfg,name,mode,d],stdout=log,stderr=log)
            start=time.time()
            while proc.poll() is None:
                remaining=shutil.disk_usage(p).free
                files={}
                for f in p.rglob('*'):
                    try:
                        if f.is_file():
                            files[f.name]=f.stat().st_blocks*512
                    except FileNotFoundError:
                        pass
                sizes=[remaining,sum(files.values()),sum(v for k,v in files.items() if k.endswith('.wal'))]
                if not obs or sizes!=obs[-1][1:]:obs.append([round(time.time()-start,4),*sizes])
                if remaining < GIB or sizes[1]>2.42*GIB:
                    guard=True
                    proc.terminate()
                    try:proc.wait(timeout=2)
                    except subprocess.TimeoutExpired:proc.kill()
                    break
                time.sleep(.025)
            status=proc.wait()
    record=dict(config=cfg,build=mode,run=name,exit=status,guarded=guard,free_before=free,
          free_after=shutil.disk_usage(SCRATCH).free,min_available_B=min(x[1] for x in obs),
          max_disk_B=max(x[2] for x in obs),max_wal_B=max(x[3] for x in obs),samples=obs)
    target.write_text(json.dumps(record)+'\n')
    print({k:v for k,v in record.items() if k!='samples'})
    raise SystemExit(status)
if __name__=='__main__':
    if len(sys.argv)==5: child(*sys.argv[1:3],Path(sys.argv[4]),sys.argv[3])
    else: supervisor(*sys.argv[1:])
