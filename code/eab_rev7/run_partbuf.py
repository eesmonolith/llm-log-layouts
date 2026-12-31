"""rev7 item 3: session-partitioned ingest buffer on a staged window. usage:
python -I code/eab_rev7/run_partbuf.py <tag> [--workload exgentic] [--order real|ghcp<Na>|bulk] [--Ks 1,4,16,64,256] [--Fbs 4,16,64] [--cfgs default,w24] [--sorts 0,1] [--pq 1]
Output results/eab/rev7/partbuf/<workload>_<tag>_<order>/partbuf.csv. Order: real = real timestamps (calls.parquet); ghcpNA = GHCP-gap replay (rev5 run_replay construction, seed 1) at mean active sessions NA."""
import argparse, csv, os, sys, time, json
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--workload", default="exgentic"); ap.add_argument("--order", default="real")
ap.add_argument("--Ks", default="1,4,16,64,256"); ap.add_argument("--Fbs", default="4,16,64"); ap.add_argument("--cfgs", default="default,w24"); ap.add_argument("--sorts", default="0,1")
ap.add_argument("--pq", type=int, default=1); a = ap.parse_args()
env7.patch()
import numpy as np, pyarrow.parquet as pq, importlib.util
from eab_arrival import core as C
from eab_rev4 import realorder as RO
import partbuf as PB
ws = C.WS(a.workload, a.tag)
if a.order == "real":
    ts = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64); perm, _, act = RO.real_order(ws, ts)
elif a.order.startswith("ghcp"):
    spec = importlib.util.spec_from_file_location("replay_ts", os.path.join(CODE, "eab_rev5", "replay_ts.py")); RT = importlib.util.module_from_spec(spec); spec.loader.exec_module(RT)
    ts = RT.build(ws, RO, float(a.order[4:]), 1, os.path.join(env7.ROOT, "processed", "eab_rev5", "ghcp_0601.npz")); perm, _, act = RO.real_order(ws, ts)
else:
    perm = C.arrival_order(ws.n_req, 1)[0]; act = np.ones(len(perm))
OUT = os.path.join(env7.OUT, "partbuf", f"{a.workload}_{a.tag}_{a.order}"); os.makedirs(OUT, exist_ok=True); P = os.path.join(OUT, "partbuf.csv")
ll = PB.line_len(ws)
# header formula check against the real lines
rows = np.array([0, len(ws.ords) // 2, len(ws.ords) - 1]); assert all(len(PB.lines_of(ws, rows[i:i + 1])) == ll[rows[i]] for i in range(3)), "line_len mismatch"
WL = {"default": None, "w24": 24}; WIN = {"default": 1 << 21, "w24": 1 << 24}
FIELDS = ["workload", "tag", "order", "requests", "api_bytes", "mean_active", "backend", "config", "K", "Fb_MiB", "sort", "view_order", "bytes", "n_files", "n_flushes", "buffer_cap_MiB",
          "peak_buffered_MiB", "window_state_MiB", "pred_ratio", "inscope_pred", "inscope_bulk", "meas_ratio", "loadavg", "t_s", "note"]
def emit(**r):
    new = not os.path.exists(P)
    with open(P, "a", newline="") as fh:
        w = csv.DictWriter(fh, FIELDS, restval="")
        if new: w.writeheader()
        w.writerow(r)
base = dict(workload=a.workload, tag=a.tag, order=a.order, requests=len(perm), api_bytes=int(ws.body_len.sum()), mean_active=round(float(act.mean()), 2))
bulk = C.arrival_order(ws.n_req, 1)[0]
ref = {}
fl, _ = PB.write_order(ws, bulk, 1, 1 << 62, 0, ll)
for cfg in a.cfgs.split(","): ref[cfg] = PB.zstd_partitioned(ws, fl, 1, WL[cfg]); emit(**base, backend="zstd", config=cfg, K=1, Fb_MiB=0, sort=0, view_order="bulk", bytes=ref[cfg], note="single stream, session-grouped (reference)")
if a.pq: b, nf = PB.parquet_partitioned(ws, PB.write_order(ws, bulk, 1, 16 << 20, 0, ll)[0], f"pbq_{a.tag}"); emit(**base, backend="parquet", config="F16MiB", K=1, Fb_MiB=16, sort=0, view_order="bulk", bytes=b, n_files=nf, note="session-grouped, 16 MiB files (reference)"); ref["pq"] = b
for K in [int(x) for x in a.Ks.split(",")]:
    for Fb in [int(x) for x in a.Fbs.split(",")]:
        for srt in [int(x) for x in a.sorts.split(",")]:
            t0 = time.time()
            fl, peak = PB.write_order(ws, perm, K, Fb << 20, srt, ll)
            pr, inK, in1 = PB.model_ratio(ws, fl, ll, K)
            for cfg in a.cfgs.split(","):
                b = PB.zstd_partitioned(ws, fl, K, WL[cfg])
                emit(**base, backend="zstd", config=cfg, K=K, Fb_MiB=Fb, sort=srt, view_order="arrival", bytes=b, n_flushes=len(fl), buffer_cap_MiB=K * Fb, peak_buffered_MiB=round(peak / 2**20, 1),
                     window_state_MiB=K * WIN[cfg] / 2**20, pred_ratio=round(pr, 4), inscope_pred=round(inK, 4), inscope_bulk=round(in1, 4), meas_ratio=round(b / ref[cfg], 4),
                     loadavg=round(os.getloadavg()[0], 2), t_s=round(time.time() - t0, 1))
            if a.pq:
                b, nf = PB.parquet_partitioned(ws, fl, f"pbq_{a.tag}")
                emit(**base, backend="parquet", config="F%dMiB" % Fb, K=K, Fb_MiB=Fb, sort=srt, view_order="arrival", bytes=b, n_files=nf, n_flushes=len(fl), buffer_cap_MiB=K * Fb, peak_buffered_MiB=round(peak / 2**20, 1),
                     meas_ratio=round(b / ref["pq"], 4), loadavg=round(os.getloadavg()[0], 2), t_s=round(time.time() - t0, 1))
            print(a.tag, a.order, "K", K, "Fb", Fb, "sort", srt, "pred", round(pr, 3), "done", round(time.time() - t0, 1), flush=True)
print("DONE", os.getloadavg())
