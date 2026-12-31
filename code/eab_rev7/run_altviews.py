"""rev7 item 2: stored bytes of sess / thread / glob message views (alt_views.py) in zstd, Parquet 16 MiB and ClickHouse layouts, bulk (N=1) and real order (N=0).
usage: python -I code/eab_rev7/run_altviews.py <tag> [--workload exgentic] [--views sess,thread,glob] [--layouts zstd,pq,ch] [--Ns 1,0]
Output: results/eab/rev7/altviews/<tag>/altviews.csv (appended)"""
import argparse, csv, json, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--workload", default="exgentic"); ap.add_argument("--views", default="sess,thread,glob")
ap.add_argument("--layouts", default="zstd,pq,ch"); ap.add_argument("--Ns", default="1,0"); a = ap.parse_args()
LYm, _ = env7.patch(); LYm.DB = "eabalt"
import numpy as np, pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO
import alt_views as AV
ws = C.WS(a.workload, a.tag)
ts = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
OUT = os.path.join(env7.OUT, "altviews", a.tag); os.makedirs(OUT, exist_ok=True)
P = os.path.join(OUT, "altviews.csv")
def emit(**r):
    new = not os.path.exists(P)
    with open(P, "a", newline="") as fh:
        w = csv.DictWriter(fh, ["tag", "N", "view", "layout", "config", "state", "bytes", "per_table", "rows", "loadavg", "t_s"]); 
        if new: w.writeheader()
        w.writerow(dict(tag=a.tag, loadavg=round(os.getloadavg()[0], 2), **r))
pl = None
for N in [int(x) for x in a.Ns.split(",")]:
    perm = RO.real_order(ws, ts)[0] if N == 0 else C.arrival_order(ws.n_req, 1)[0]
    parts16 = ws.partitions(perm, 16 << 20); batches = ws.batches(perm)
    for v in a.views.split(","):
        t0 = time.time()
        if v == "thread":
            if pl is None: pl = AV.thread_assign(ws)
            tabs = AV.build_thread(ws, perm, pl)
        else: tabs = AV.BUILD[v](ws, perm)
        rows = {t.name: t.tbl.num_rows for t in tabs}
        print(a.tag, "N", N, v, "built", rows, round(time.time() - t0, 1), "s", flush=True)
        if "zstd" in a.layouts:
            t1 = time.time(); z, raw = AV.zstd_bytes(tabs, parts16)
            for cfg, (b, per) in z.items(): emit(N=N, view=v, layout="zstd_stream", config=cfg, state="stream", bytes=b, per_table=json.dumps(per), rows=json.dumps(rows), t_s=round(time.time() - t1, 1))
            print(" zstd", {c: x[0] for c, x in z.items()}, flush=True)
        if "pq" in a.layouts:
            t1 = time.time(); b, per = AV.parquet_bytes(tabs, parts16, f"altpq_{a.tag}_{N}_{v}")
            emit(N=N, view=v, layout="parquet", config="F16MiB", state="files", bytes=b, per_table=json.dumps(per), rows=json.dumps(rows), t_s=round(time.time() - t1, 1)); print(" pq", b, flush=True)
        if "ch" in a.layouts:
            for key in ("sidkey", "timekey"):
                t1 = time.time()
                try: out, per, ing = AV.ch_bytes(tabs, batches, key)
                except Exception as e: print("CH FAILED", repr(e)[:300]); continue
                for st, (b, np_) in out.items(): emit(N=N, view=v, layout="clickhouse", config=key, state=st, bytes=b, per_table=json.dumps(per) if st == "final" else "", rows=json.dumps(rows), t_s=round(time.time() - t1, 1))
                print(" ch", key, {s: x[0] for s, x in out.items()}, flush=True)
print("DONE", a.tag, os.getloadavg(), flush=True)
