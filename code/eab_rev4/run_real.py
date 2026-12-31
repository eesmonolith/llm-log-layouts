"""Real-timestamp replay (review W4) of a staged workload with real per-request event times (StudyChat).
usage: python -I code/eab_rev4/run_real.py <workload> <tag> [--groups zstd,parquet,ch,pg,model] [--out DIR]
N codes written to the N column:  0 = real timestamp order;  -1,-2,-3,-4 = real trace folded with period 28 d / 7 d / 1 d / 1 h
(semi-synthetic, see realorder.folded_ts);  N > 0 = synthetic Exp(1) slot model of eab_arrival/core.py, run at the N whose
mean number of active sessions matches each real/folded mode, plus N = 1 (bulk, session-grouped) as the reference.
Outputs (appended): <out>/arrival_bytes.csv, arrival_stats.csv, arrival_model.csv, mechanism/scope_direct.csv, scope_dist_hist.csv,
modes.csv (N code -> label, mean active sessions)."""
from __future__ import annotations
import argparse, csv, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(HERE)
sys.path.insert(0, CODE)
import numpy as np  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("workload"); ap.add_argument("tag")
ap.add_argument("--groups", default="zstd,parquet,ch,model")
ap.add_argument("--out", default=None)
ap.add_argument("--folds", default="28d,7d,1d,1h")
ap.add_argument("--no-scope", action="store_true")
a = ap.parse_args()

from eab_arrival import core as C  # noqa: E402
OUT = a.out or os.path.join(C.ROOT, "results", "eab", "rev4", "real")
os.makedirs(os.path.join(OUT, "mechanism"), exist_ok=True)
os.environ["ARR_OUT"] = OUT          # read by run_arrival at import
C.RES = OUT                          # read by mech_scope at import (OUT/mechanism)
from eab_arrival import run_arrival as RA  # noqa: E402
from eab_rev4 import realorder as RO  # noqa: E402

PERIODS = {"28d": 28 * 86400, "7d": 7 * 86400, "1d": 86400, "1h": 3600}
ws0 = C.WS(a.workload, a.tag)
S = len(ws0.sids)
MODE = {0: lambda: RO.real_order(ws0)}
labels = {0: "real"}
for k, f in enumerate(a.folds.split(","), start=1):
    MODE[-k] = (lambda f=f: RO.real_order(ws0, RO.folded_ts(ws0, PERIODS[f])))
    labels[-k] = f"fold_{f}"
orig = C.arrival_order


def patched(n_req, N, seed=C.SEED):
    if N in MODE:
        return MODE[N]()
    return orig(n_req, N, seed)


C.arrival_order = patched
mean_act = {N: float(MODE[N]()[2].mean()) for N in MODE}


def match_N(target):
    lo, hi = 1, S
    best = None
    for _ in range(16):
        mid = (lo + hi) // 2
        m = float(orig(ws0.n_req, mid)[2].mean())
        best = mid if best is None or abs(m - target) < abs(float(orig(ws0.n_req, best)[2].mean()) - target) else best
        if m < target:
            lo = mid + 1
        else:
            hi = mid - 1
        if lo > hi:
            break
    return best


matched = {}
for N, m in mean_act.items():
    nn = match_N(m)
    matched[N] = nn
Ns = [1] + sorted(set(matched.values()) - {1}) + [0] + [n for n in MODE if n != 0]
with open(os.path.join(OUT, "modes.csv"), "a", newline="") as fh:
    w = csv.writer(fh)
    if fh.tell() == 0:
        w.writerow(["workload", "tag", "N_code", "label", "mean_active_sessions", "matched_synthetic_N"])
    for N in MODE:
        w.writerow([a.workload, a.tag, N, labels[N], round(mean_act[N], 3), matched[N]])
print("modes", {labels[N]: (round(mean_act[N], 2), matched[N]) for N in MODE}, "run order", Ns, flush=True)
RA.run(a.workload, a.tag, Ns, set(a.groups.split(",")), [16, 128])
if not a.no_scope:
    from eab_arrival import mech_scope as MS  # noqa: E402
    MS.run(a.workload, a.tag, Ns)
