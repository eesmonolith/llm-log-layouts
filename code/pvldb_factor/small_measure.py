"""Repeat the complete same-host study with the 16 KiB filter, hiding the original index."""
import measure as M
from common import *
def small_cfg(idx):
    return dict(cfg(idx),**({'force_data_skipping_indices':'small_ix','ignore_data_skipping_indices':'ix'} if idx else {}))
def main(name,label):
    p,base=init(name)
    assert (base/'small/plans.csv').exists()
    H.HTTP,H.TCP=19280,19281
    check()
    out=base/label;out.mkdir()
    H.RES=str(out);prefix='factor'+label
    M.cfg=small_cfg
    H.env_json(str(out/'env.json'),dict(seed=SEED,settings=BASE,indexed_settings=small_cfg(1),clients=CLIENTS,calls=CALLS,rounds=RUNS,driver_sha256=sha(__file__),inputs=hashes(),measure_sha256=sha(Path(M.__file__))))
    patterns=oracle();probes=M.load_probes()
    with server() as spec:
        clients=[]
        try:
            for _ in range(max(CLIENTS)):clients.append(M.client())
            c=clients[0]
            for v in VIEWS:
                indexes=c.query(f"SELECT name FROM system.data_skipping_indices WHERE database='fact_{v}'").result_rows
                assert sorted(indexes)==[('ix',),('small_ix',)]
            M.verify(c,patterns,out)
            M.serial(c,probes,0,out)
            print('Verified all small-index warm-ups',flush=True)
            with M.concurrent.futures.ThreadPoolExecutor(max_workers=max(CLIENTS)) as pool:
                for run in range(1,RUNS+1):
                    M.serial(c,probes,run,out)
                    cells=CELLS[:];M.random.Random(SEED+run).shuffle(cells)
                    for num,cell in enumerate(cells):
                        assert shutil.disk_usage(ROOT).free>700*1024**2
                        M.episode(run,num,cell,patterns,clients,pool,out,prefix)
        finally:
            if clients:M.export(clients[0],prefix,out)
            for c in clients:c.close_connections();c.close()
if __name__=='__main__':main(*sys.argv[1:])
