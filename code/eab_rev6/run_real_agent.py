"""Replay of a staged REAL-order agent log (Exgentic, real per-call timestamps) through the rev3/rev4/rev5 layout harness.
usage: python -I code/eab_rev6/run_real_agent.py <tag> [--groups zstd,parquet,ch,pg,model] [--out DIR]
N codes: 0 = real timestamp order; 1 = bulk (session-grouped); N > 1 = synthetic Exp(1) slot model at the N whose mean active sessions matches the real order.
Outputs: <out>/arrival_bytes.csv, arrival_stats.csv, arrival_model.csv, mechanism/scope_direct.csv, modes.csv."""
from __future__ import annotations
import argparse, csv, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
ap = argparse.ArgumentParser()
ap.add_argument("tag"); ap.add_argument("--groups", default="zstd,parquet,ch,pg,model"); ap.add_argument("--out", default=None)
ap.add_argument("--workload", default="exgentic")
a = ap.parse_args()
from eab_arrival import core as C  # noqa: E402
OUT = a.out or os.path.join(C.ROOT, "results", "eab", "rev6", "real_agent", a.tag)
os.makedirs(os.path.join(OUT, "mechanism"), exist_ok=True)
os.environ["ARR_OUT"] = OUT; C.RES = OUT
from eab_arrival import run_arrival as RA  # noqa: E402
from eab_rev4 import realorder as RO  # noqa: E402
ws0 = C.WS(a.workload, a.tag); S = len(ws0.sids)
MODE = {0: lambda: RO.real_order(ws0)}
orig = C.arrival_order
C.arrival_order = lambda n_req, N, seed=C.SEED: MODE[N]() if N in MODE else orig(n_req, N, seed)
mean_act = float(MODE[0]()[2].mean())
lo, hi, best = 1, S, 1
for _ in range(16):
    mid = (lo + hi) // 2
    m = float(orig(ws0.n_req, mid)[2].mean())
    if abs(m - mean_act) < abs(float(orig(ws0.n_req, best)[2].mean()) - mean_act): best = mid
    if m < mean_act: lo = mid + 1
    else: hi = mid - 1
    if lo > hi: break
with open(os.path.join(OUT, "modes.csv"), "a", newline="") as fh:
    w = csv.writer(fh)
    if fh.tell() == 0: w.writerow(["workload", "tag", "N_code", "label", "mean_active_sessions", "matched_synthetic_N"])
    w.writerow([a.workload, a.tag, 0, "real", round(mean_act, 3), best])
Ns = [1] + ([best] if best != 1 else []) + [0]
print("real mean active", mean_act, "matched N", best, "run", Ns, flush=True)
RA.run(a.workload, a.tag, Ns, set(a.groups.split(",")), [16, 128])
from eab_arrival import mech_scope as MS  # noqa: E402
MS.run(a.workload, a.tag, Ns)
