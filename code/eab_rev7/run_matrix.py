"""rev7 item 1: full layout matrix (request view = "api", message view = "norm") of one staged real-order agent window, bulk (N=1) and real arrival order (N=0).
Layouts: zstd-3 default/long27/long31, Parquet 16 and 128 MiB, ClickHouse session key (pre-merge, merged, final) and time key, PostgreSQL pglz.
Reuses the rev6 harness (eab_arrival.run_arrival / mech_scope) on PRIVATE servers (env7). Difference to rev6/run_real_agent.py: the real arrival time of request t is the
span time in calls.parquet (a per-call value, monotone within a session); requests.parquet.ts is the ts of the LAST MESSAGE and is inherited from an earlier call when the
output message equals an earlier message, which broke the turn-order assertion in v2d0128 (225 sessions, 542 requests).
usage: python -I code/eab_rev7/run_matrix.py <tag> [--workload exgentic] [--Ns 1,0] [--groups zstd,parquet,ch,pg,model] [--out DIR]"""
from __future__ import annotations
import argparse, csv, os, sys, time, json
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--workload", default="exgentic"); ap.add_argument("--Ns", default="1,0")
ap.add_argument("--groups", default="zstd,parquet,ch,pg,model"); ap.add_argument("--out", default=None); a = ap.parse_args()
env7.patch()
import numpy as np, pyarrow.parquet as pq
from eab_arrival import core as C
OUT = a.out or os.path.join(env7.OUT, "matrix", a.tag); os.makedirs(os.path.join(OUT, "mechanism"), exist_ok=True)
os.environ["ARR_OUT"] = OUT; C.RES = OUT
from eab_arrival import run_arrival as RA
from eab_rev4 import realorder as RO
ws0 = C.WS(a.workload, a.tag); S = len(ws0.sids)
cp = os.path.join(ws0.d, "calls.parquet")
calls_ts = np.asarray(pq.read_table(cp, columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
assert len(calls_ts) == len(ws0.ords)
n_diff = int((np.asarray(ws0.req.column("ts").to_numpy()) != calls_ts).sum())
TS = calls_ts
orig = C.arrival_order
C.arrival_order = lambda n_req, N, seed=C.SEED: RO.real_order(ws0, TS) if N == 0 else orig(n_req, N, seed)
perm, tt, act = RO.real_order(ws0, TS)
mean_act = float(act.mean())
json.dump(dict(tag=a.tag, sessions=S, requests=len(ws0.ords), req_ts_ne_calls_ts=n_diff, mean_active=mean_act, loadavg_start=os.getloadavg()), open(os.path.join(OUT, "run_meta.json"), "w"))
with open(os.path.join(OUT, "modes.csv"), "w", newline="") as fh:       # analyze_real_agent.py expects this file; no slot-model run in rev7, so matched_synthetic_N = 1 (label bulk)
    w = csv.writer(fh); w.writerow(["workload", "tag", "N_code", "label", "mean_active_sessions", "matched_synthetic_N"]); w.writerow([a.workload, a.tag, 0, "real", round(mean_act, 3), 1])
print("real order OK (turn order preserved in all sessions); req.ts != calls.ts:", n_diff, "mean active", mean_act, "loadavg", os.getloadavg(), flush=True)
Ns = [int(x) for x in a.Ns.split(",")]
RA.run(a.workload, a.tag, Ns, set(a.groups.split(",")), [16, 128])
from eab_arrival import mech_scope as MS
MS.run(a.workload, a.tag, Ns)
m = json.load(open(os.path.join(OUT, "run_meta.json"))); m["loadavg_end"] = os.getloadavg(); json.dump(m, open(os.path.join(OUT, "run_meta.json"), "w"))
print("DONE", a.tag, "loadavg", os.getloadavg(), flush=True)
