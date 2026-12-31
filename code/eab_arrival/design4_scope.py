"""Design-4 checks ((internal design note, not published), Sections 1 and 2). Request lengths only; no codec is run, no DB server.

For every (workload, tag, order) it rebuilds the per-copy distance d_t = |q_{t-1}| + G_t (weight w_t = |q_{t-1}|):
  - synthetic slot orders (core.arrival_order, same seed as the arrival runs), N in {1, 10, 100, 1000};
  - real-timestamp and folded orders (eab_rev4.realorder), and the matched synthetic orders of rev4 (real/modes.csv).
It writes
  scope_cells.csv   one row per order: Na, mbar, dbar0, Gbar_w, N_eff_w = 1 + Gbar_w/mbar, one-pass in-scope
                    fractions (window 2/8/128 MiB, soft block 64 KiB..2 MiB, ClickHouse time-key soft rule),
                    closed forms (geometric/deterministic size = design3, geometric/exponential size = design4,
                    mean-only), the Markov and Jensen bounds, and the required scope W*(eps), B*(eps).
  scope_need_curve.csv  W*(eps) and B*(eps) on an eps grid, for the growth exponents of Section 2.
usage: python -I code/eab_arrival/design4_scope.py <outdir>
"""
from __future__ import annotations

import math
import os
import sys

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival import core as C  # noqa: E402
from eab_rev4 import realorder as RO  # noqa: E402
from eab.common import PROCESSED, ROOT  # noqa: E402

MIB = 1 << 20
SYN = [("studychat", "smoke_v2"), ("wildchat", "smoke_v2"), ("swe_agent", "smoke_v2"),
       ("swe_rebench", "full3g_v2"), ("wildchat", "full3g_v2"), ("swe_agent", "full3g_r4")]
PER = {"28d": 28 * 86400, "7d": 7 * 86400, "1d": 86400, "1h": 3600}
REAL = [("studychat", "smoke_v2", ["28d", "7d", "1d", "1h"]), ("studychat", "full_pop", ["28d", "7d", "1d", "1h"]),
        ("wildchat", "real_week_20240331", ["1d"]), ("wildchat", "real_week_20230605", ["1d"]),
        ("wildchat", "real_day_20231029", ["1d"])]
EPS_GRID = np.array([0.3, 0.1, 0.03, 0.01, 0.003, 0.001])


class LW:
    """light workload: lengths, session offsets, turns, timestamps (no bodies kept in memory)"""

    def __init__(self, w, tag):
        d = os.path.join(PROCESSED, w, tag)
        pf = pq.ParquetFile(os.path.join(d, "api.parquet"))
        out = [pc.binary_length(b.column(0)).to_numpy(zero_copy_only=False)
               for b in pf.iter_batches(columns=["body"], batch_size=2048)]
        self.body_len = np.concatenate(out).astype(np.int64)
        self.n_req = np.asarray(pq.read_table(os.path.join(d, "sessions.parquet"), columns=["n_requests"])
                                .column(0).to_numpy(), dtype=np.int64)
        self.off = np.concatenate([[0], np.cumsum(self.n_req)]).astype(np.int64)
        self.req = pq.read_table(os.path.join(d, "requests.parquet"), columns=["turn", "ts"])
        self.req_turn = np.asarray(self.req.column("turn").to_numpy(), dtype=np.int64)
        self.sids = list(range(len(self.n_req)))


# ---------------------------------------------------------------- closed forms (per copy, then byte-weighted)
def cf_geo_det(x, Na, m):
    """design3: P(G <= x), G = K m, K ~ Geom on {0,1,..} with mean Na-1 (deterministic request size)"""
    x = np.asarray(x, float)
    if Na <= 1 + 1e-9:
        return (x >= 0).astype(float)
    q = 1 - 1 / Na
    return np.where(x >= 0, 1 - q ** (np.floor(np.maximum(x, 0) / m) + 1), 0.0)


def cf_geo_exp(x, Na, m):
    """design4: P(G <= x) when K ~ Geom(1/Na) on {0,1,..} and sizes ~ Exp(mean m): G = 0 w.p. 1/Na, else Exp(mean Na m)"""
    x = np.asarray(x, float)
    if Na <= 1 + 1e-9:
        return (x >= 0).astype(float)
    return np.where(x >= 0, 1 - (1 - 1 / Na) * np.exp(-np.maximum(x, 0) / (Na * m)), 0.0)


def block_geo_exp(d0, Na, m, B):
    """E[(1 - (d0+G)/B)^+] for the geometric/exponential G (exact under that sub-model)"""
    b = np.maximum(B - np.asarray(d0, float), 0)
    if Na <= 1 + 1e-9:
        return b / B
    return (b - (Na - 1) * m * (1 - np.exp(-b / (Na * m)))) / B


def wavg(v, w):
    return float((w * v).sum() / w.sum())


def wquant(d, w, p):
    o = np.argsort(d)
    cw = np.cumsum(w[o]) / w.sum()
    return float(d[o][min(np.searchsorted(cw, p), len(d) - 1)])


def block_need(d, w, eps):
    """smallest B with E_w[min(1, d/B)] <= eps (bisection on log B); inf if not reached by 2^50"""
    f = lambda B: wavg(np.minimum(1.0, d / B), w)
    lo, hi = 1.0, float(2 ** 50)
    if f(hi) > eps:
        return float("inf")
    for _ in range(80):
        mid = math.sqrt(lo * hi)
        lo, hi = (mid, hi) if f(mid) > eps else (lo, mid)
    return hi


def analyse(lw, perm, active, w, tag, mode, ncode, U, R, rows, curve):
    pos = np.empty(len(perm), dtype=np.int64)
    pos[perm] = np.arange(len(perm))
    cb = np.concatenate([[0], np.cumsum(lw.body_len[perm])])
    r = np.nonzero(lw.req_turn > 0)[0]
    G = (cb[pos[r]] - cb[pos[r - 1] + 1]).astype(float)
    K = (pos[r] - pos[r - 1] - 1).astype(float)
    d0 = lw.body_len[r - 1].astype(float)
    wt = d0
    d = d0 + G
    Na = float(active.mean())
    m = float(lw.body_len.mean())
    dbar0 = wavg(d0, wt)
    Gw = wavg(G, wt)
    Neff = 1 + Gw / m
    rec = dict(workload=w, tag=tag, mode=mode, N_code=ncode, Na=Na, N_eff_w=Neff, Kbar_w=wavg(K, wt), mbar=m,
               dbar0_w=dbar0, Gbar_w=Gw, dbar_w=dbar0 + Gw, U=U, R=R, F_minus_1=R / U)
    for nm, W in (("2M", 2 * MIB), ("8M", 8 * MIB), ("128M", 128 * MIB)):
        rec[f"onepass_w{nm}"] = wavg(d <= W, wt)
        for lab, Nx in (("Na", Na), ("Neff", Neff)):
            rec[f"cfdet_w{nm}_{lab}"] = wavg(cf_geo_det(W - d0, Nx, m), wt)
            rec[f"cfexp_w{nm}_{lab}"] = wavg(cf_geo_exp(W - d0, Nx, m), wt)
        rec[f"meanonly_w{nm}"] = (1 - math.exp(-max(W - dbar0, 0) / ((Na - 1) * m))) if Na > 1 else float(dbar0 <= W)
        # Markov: P(d > W) <= E[d]/W, per order (exact for the measured d), and the per-copy stationary version
        rec[f"markov_lb_w{nm}"] = max(0.0, 1 - (dbar0 + Gw) / W)
    for nm, B in (("64K", 65536), ("256K", 262144), ("1M", MIB), ("2M", 2 * MIB)):
        rec[f"onepass_b{nm}"] = wavg(np.clip(1 - d / B, 0, None), wt)
        rec[f"jensen_lb_b{nm}"] = max(0.0, 1 - (dbar0 + Gw) / B)          # exact-mean Jensen bound (any order)
        rec[f"lin_b{nm}_Na"] = max(0.0, 1 - (dbar0 + (Na - 1) * m) / B)   # draft-3 linear form with Na
        rec[f"cfexp_b{nm}_Na"] = wavg(block_geo_exp(d0, Na, m, B), wt)
        rec[f"trunc_term_b{nm}"] = wavg(np.maximum(d - B, 0), wt) / B      # c_B - c_lin = E_w[(d-B)^+]/B
    rec["onepass_tk_soft"] = wavg(np.where(d <= 2 * MIB, np.clip(1 - d / MIB, 0, None), 0), wt)
    # required scope for the request view to stay within X of the message view (first order, theta = 1)
    for X in (0.10, 0.25):
        eps = X * U / R
        rec[f"eps_X{int(X*100)}"] = eps
        rec[f"Wstar_X{int(X*100)}"] = wquant(d, wt, 1 - eps)
        rec[f"Bstar_X{int(X*100)}"] = block_need(d, wt, eps)
        rec[f"Bstar_over_Wstar_X{int(X*100)}"] = rec[f"Bstar_X{int(X*100)}"] / max(rec[f"Wstar_X{int(X*100)}"], 1.0)
    for e in EPS_GRID:
        curve.append(dict(workload=w, tag=tag, mode=mode, N_code=ncode, Na=Na, eps=e,
                          Wstar=wquant(d, wt, 1 - e), Bstar=block_need(d, wt, e), dbar_w=dbar0 + Gw))
    rows.append(rec)
    print(w, tag, mode, ncode, f"Na={Na:.1f} Neff={Neff:.1f}", {k: round(v, 3) for k, v in rec.items()
                                                                  if k.startswith("onepass_w2M") or k.startswith("cfexp_w2M")}, flush=True)


def UR(lw):
    r = np.nonzero(lw.req_turn > 0)[0]
    R = float(lw.body_len[r - 1].sum())
    return float(lw.body_len.sum()) - R, R


def main(outdir):
    os.makedirs(outdir, exist_ok=True)
    rows, curve = [], []
    for w, tag in SYN:
        lw = LW(w, tag)
        U, R = UR(lw)
        for N in (1, 10, 100, 1000):
            perm, _, act = C.arrival_order(lw.n_req, N)
            analyse(lw, perm, act, w, tag, "synthetic", N, U, R, rows, curve)
    modes = pd.read_csv(os.path.join(ROOT, "results", "eab", "rev4", "real", "modes.csv"))
    for w, tag, folds in REAL:
        lw = LW(w, tag)
        U, R = UR(lw)
        perm, _, act = C.arrival_order(lw.n_req, 1)
        analyse(lw, perm, act, w, tag, "bulk", 1, U, R, rows, curve)
        ts = np.asarray(lw.req.column("ts").to_numpy(), dtype=np.float64)
        perm, _, act = RO.real_order(lw, ts)
        analyse(lw, perm, act, w, tag, "real", 0, U, R, rows, curve)
        for k, f in enumerate(folds, 1):
            perm, _, act = RO.real_order(lw, RO.folded_ts(lw, PER[f]))
            analyse(lw, perm, act, w, tag, f"fold_{f}", -k, U, R, rows, curve)
        for _, mrow in modes[(modes.workload == w) & (modes.tag == tag)].iterrows():
            Nm = int(mrow.matched_synthetic_N)
            perm, _, act = C.arrival_order(lw.n_req, Nm)
            analyse(lw, perm, act, w, tag, "synthetic_matched", Nm, U, R, rows, curve)
    pd.DataFrame(rows).to_csv(os.path.join(outdir, "scope_cells.csv"), index=False)
    pd.DataFrame(curve).to_csv(os.path.join(outdir, "scope_need_curve.csv"), index=False)


if __name__ == "__main__":
    main(sys.argv[1])
