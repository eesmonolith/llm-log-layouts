"""rev8 item 6 (W8): PostgreSQL TOAST compression pglz vs lz4 (column COMPRESSION lz4, i.e. default_toast_compression = lz4) for both views, real arrival order, through the rev3 System classes
(PGApi: one table sid/turn/body, PGNorm: messages + requests + sessions, primary keys, VACUUM ANALYZE). Bytes = pg_total_relation_size of the tables (heap + TOAST + indexes). Build time = COPY + vacuum analyze.
Earlier raw results (results/eab/raw_v2, matrix_v2.csv) hold pg_*_lz4 only for the SWE-rebench / WildChat / smoke workloads in session order, not for the agent windows.
usage: python -I code/eab_rev8/i6_pg_lz4_bytes.py <tag> [<tag> ...]"""
import os, sys, time, json, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common8 import *
import env8
LY, PGm = env8.patch()
import numpy as np, pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO
from eab.systems import pg as PGS
CSV = os.path.join(RES, "i6_pg_lz4_langfuse", "pg_lz4_bytes.csv")
for tag in sys.argv[1:]:
    ws = C.WS(WINDOWS[tag], tag); ts = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
    perm = RO.real_order(ws, ts)[0]; mo, _ = ws.message_order(perm); d = LY.write_arrival_dir(ws, perm, mo, f"pglz4_{tag}")
    for view, cls in (("req", PGS.PGApi), ("msg", PGS.PGNorm)):
        for codec in ("pglz", "lz4"):
            if (tag, view, codec) in {(r["tag"], r["view"], r["codec"]) for r in __import__("csv").DictReader(open(CSV))} if os.path.exists(CSV) else False: continue
            s = cls(codec); t0 = time.time(); s.build(d); bs = time.time() - t0; nb = s.nbytes()
            row = dict(tag=tag, order="real", view=view, codec=codec, total_bytes=int(sum(nb.values())), build_s=round(bs, 1), tables=json.dumps(nb), loadavg=round(os.getloadavg()[0], 2), pg=PGS.version() if hasattr(PGS, "version") else "")
            append_csv(CSV, row); print(json.dumps(row), flush=True); s.drop()
    shutil.rmtree(d, ignore_errors=True); del ws
print("DONE")
