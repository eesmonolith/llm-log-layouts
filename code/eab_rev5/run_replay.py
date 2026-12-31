"""Semi-synthetic content-bearing replay under a real agent arrival process (rev5, W1).
Content: a public agent workload (SWE-agent trajectories, staged in processed/eab/<workload>/<tag>). Arrival: intra-session request gaps
are the REAL gap sequences of GitHub-Copilot agent sessions (GHCP trace, 1 s resolution): every workload session with n requests
takes the n-1 consecutive gaps of a randomly chosen real GHCP session with at least n calls (heavy tail and bursts kept). Session start
times are a Poisson process whose rate is bisected so that the replay hits a target mean number of active sessions N_a (same definition as
core.arrival_order). The start process is SYNTHETIC and N_a is a controlled parameter, because the staged workload has only 2,097 sessions.
SEMI-SYNTHETIC: content and session lengths come from SWE-agent trajectories, timing from GHCP.
usage: python -I code/eab_rev5/run_replay.py <workload> <tag> --targets 25,100,400 [--groups zstd,parquet,ch,pg,model] [--out DIR] [--seed 1]
N codes: -1,-2,... = the targets in order. N=1 (bulk) is NOT rerun here: use results/eab/rev4/arrival_swe_agent3g (same code, same data).
"""
from __future__ import annotations
import argparse, csv, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(HERE)
sys.path.insert(0, CODE)
import numpy as np  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("workload"); ap.add_argument("tag")
ap.add_argument("--targets", default="25,100,400")
ap.add_argument("--groups", default="zstd,parquet,ch,pg,model")
ap.add_argument("--out", default=None)
ap.add_argument("--seed", type=int, default=1)
ap.add_argument("--no-scope", action="store_true")
ap.add_argument("--ghcp", default=None)
a = ap.parse_args()

from eab_arrival import core as C  # noqa: E402
OUT = a.out or os.path.join(C.ROOT, "results", "eab", "rev5", "replay_" + a.workload)
os.makedirs(os.path.join(OUT, "mechanism"), exist_ok=True)
os.environ["ARR_OUT"] = OUT
C.RES = OUT
from eab_arrival import run_arrival as RA  # noqa: E402
from eab_rev4 import realorder as RO  # noqa: E402

ws0 = C.WS(a.workload, a.tag)
S = len(ws0.sids)
nreq = np.asarray(ws0.n_req, dtype=np.int64)
off = ws0.off

# real GHCP gap sequences (clean sessions only: all calls inside [day, day+2d), valid prompt)
g = np.load(a.ghcp or os.path.join(C.ROOT, "processed", "eab_rev5", "ghcp_0601.npz"))
t, sess, P = g["t"], g["sess"].astype(np.int64), g["prompt"]
day = 1780272000.0  # 2026-06-01 00:00:00 UTC
keep = (P > 0) & (t >= day) & (t < day + 2 * 86400)
bad = np.unique(sess[(t < day) | (t >= day + 2 * 86400)])
keep &= ~np.isin(sess, bad)
idx = np.flatnonzero(keep)
o = np.lexsort((idx, t[idx], sess[idx]))
idx = idx[o]
ss, tt = sess[idx], t[idx]
cut = np.flatnonzero(np.diff(ss) != 0) + 1
seqs = [np.diff(x) for x in np.split(tt, cut) if len(x) >= 2]
lens = np.array([len(x) + 1 for x in seqs])
print("GHCP gap sequences", len(seqs), "calls per session median", int(np.median(lens)), "max", int(lens.max()), flush=True)
rng = np.random.default_rng(a.seed)
gaps = []
for s in range(S):
    n = int(nreq[s])
    need = n - 1
    if need <= 0:
        gaps.append(np.zeros(0)); continue
    ok = np.flatnonzero(lens >= n)
    if len(ok):
        gaps.append(seqs[int(rng.choice(ok))][:need].copy())
    else:                                  # longer than any real session: concatenate real sequences
        parts, tot = [], 0
        while tot < need:
            q = seqs[int(rng.integers(len(seqs)))]; parts.append(q); tot += len(q)
        gaps.append(np.concatenate(parts)[:need])
dur = np.array([x.sum() for x in gaps])
print("replay sessions", S, "requests", int(nreq.sum()), "real-gap session duration median s", float(np.median(dur)), "mean", float(dur.mean()), flush=True)
perm_s = rng.permutation(S)       # which session takes which start slot


def build_ts(rate):
    r2 = np.random.default_rng(a.seed + 1)
    starts = np.cumsum(r2.exponential(1.0 / rate, size=S))
    ts = np.zeros(int(nreq.sum()))
    for k, s in enumerate(perm_s):
        n = int(nreq[s]);
        if n == 0: continue
        ts[off[s]:off[s + 1]] = starts[k] + np.concatenate([[0.0], np.cumsum(gaps[s])])
    return ts


def mean_active(rate):
    return float(RO.real_order(ws0, build_ts(rate))[2].mean())


MODE, labels, info = {}, {}, {}
for k, tg in enumerate([float(x) for x in a.targets.split(",")], start=1):
    lo, hi = 1e-6, 1e3
    for _ in range(40):
        mid = (lo * hi) ** 0.5
        m = mean_active(mid)
        if m < tg: lo = mid
        else: hi = mid
    rate = (lo * hi) ** 0.5
    ts = build_ts(rate)
    MODE[-k] = (lambda ts=ts: RO.real_order(ws0, ts))
    labels[-k] = f"ghcpgap_Na{int(tg)}"
    info[-k] = (rate, float(RO.real_order(ws0, ts)[2].mean()))
orig = C.arrival_order
def patched(n_req, N, seed=C.SEED):
    return MODE[N]() if N in MODE else orig(n_req, N, seed)
C.arrival_order = patched
with open(os.path.join(OUT, "modes.csv"), "a", newline="") as fh:
    w = csv.writer(fh)
    if fh.tell() == 0:
        w.writerow(["workload", "tag", "N_code", "label", "start_rate_per_s", "mean_active_sessions", "seed"])
    for N in MODE:
        w.writerow([a.workload, a.tag, N, labels[N], info[N][0], round(info[N][1], 3), a.seed])
print("modes", {labels[N]: info[N] for N in MODE}, flush=True)
Ns = list(MODE.keys())
RA.run(a.workload, a.tag, Ns, set(a.groups.split(",")), [16, 128])
if not a.no_scope:
    from eab_arrival import mech_scope as MS  # noqa: E402
    MS.run(a.workload, a.tag, Ns)
