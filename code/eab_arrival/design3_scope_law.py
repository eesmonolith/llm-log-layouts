"""Design-3 checks ((internal design note, not published), items 2c and 3). Light-weight: request lengths only, no codec runs.

Part A (Prop. 3, copy distance under the slot arrival model):
  For each (workload, tag, N) of the rev3 arrival study, rebuild the arrival permutation with the same seed
  (core.arrival_order) and compute, from request body lengths only,
    d_t = |r_{t-1}| + G_t,   G_t = bytes of requests of other sessions that arrive between r_{t-1} and r_t,
  then compare (i) the simulated byte-weighted in-scope fraction (weight |r_{t-1}|) with the direct message-level
  measurement of mech_scope.py (scope_direct.csv), and (ii) the closed-form prediction
    P(G <= x) = 1 - (1 - 1/N_a)^(x / m + 1),  m = mean request bytes,  N_a = mean active sessions,
  i.e. K ~ Geometric(mean N_a - 1) intervening requests of mean size m.
  Also E[G] vs (N_a - 1) m and median intervening requests vs ln2 (N_a - 1).

Part B (decision rules) on the 210 arrival cells (results/eab/rev3/arrival/arrival_summary.csv) and on the existing
1,058 / 103 sorted-order pairs (results/eab_model/decision_pairs.csv).

usage: python -I code/eab_arrival/design3_scope_law.py   -> results go to the scratch/design3 dir given as argv[1]
(the script never writes into results/; pass an output directory)
"""
from __future__ import annotations

import json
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
from eab.common import PROCESSED, ROOT  # noqa: E402

MIB = 1 << 20
RES = os.path.join(ROOT, "results", "eab", "rev3")
PAIRS = [("studychat", "smoke_v2"), ("wildchat", "smoke_v2"), ("swe_agent", "smoke_v2"),
         ("swe_rebench", "full3g_v2"), ("wildchat", "full3g_v2")]
NS = [1, 10, 100, 1000]


def body_lengths(w, tag):
    d = os.path.join(PROCESSED, w, tag)
    pf = pq.ParquetFile(os.path.join(d, "api.parquet"))
    out = []
    for b in pf.iter_batches(columns=["body"], batch_size=4096):
        out.append(pc.binary_length(b.column(0)).to_numpy(zero_copy_only=False))
    n_req = np.asarray(pq.read_table(os.path.join(d, "sessions.parquet"), columns=["n_requests"])
                       .column(0).to_numpy(), dtype=np.int64)
    turn = np.asarray(pq.read_table(os.path.join(d, "requests.parquet"), columns=["turn"]).column(0).to_numpy(),
                      dtype=np.int64)
    return np.concatenate(out).astype(np.int64), n_req, turn


def p_gap_le(x, Na, m):
    """closed form P(G <= x), G = K * m, K ~ Geometric on {0,1,..} with mean Na - 1"""
    x = np.asarray(x, dtype=float)
    out = np.zeros_like(x)
    ok = x >= 0
    if Na <= 1.0 + 1e-9:
        out[ok] = 1.0
        return out
    q = 1.0 - 1.0 / Na
    out[ok] = 1.0 - q ** (np.floor(x[ok] / m) + 1.0)
    return out


def block_cov_closed(d0, Na, m, B, cap=2 * MIB):
    """E[(1 - d/B)+ * [d <= cap]] with d = d0 + K m (closed form, summed over K up to B/m)"""
    if Na <= 1.0 + 1e-9:
        d = d0.astype(float)
        return np.where(d <= cap, np.clip(1 - d / B, 0, None), 0.0)
    q = 1.0 - 1.0 / Na
    kmax = int(B / m) + 2
    k = np.arange(kmax)
    pk = (1 - q) * q ** k
    d = d0[:, None].astype(float) + k[None, :] * m
    v = np.where(d <= cap, np.clip(1 - d / B, 0, None), 0.0)
    return (v * pk[None, :]).sum(1)


def part_a(outdir):
    rows = []
    sd = pd.read_csv(os.path.join(RES, "mechanism", "scope_direct.csv"))
    for w, tag in PAIRS:
        bl, n_req, turn = body_lengths(w, tag)
        off = np.concatenate([[0], np.cumsum(n_req)])
        m = float(bl.mean())
        r = np.nonzero(turn > 0)[0]
        d0 = bl[r - 1]
        wt = d0.astype(float)
        dbar0 = float((wt * d0).sum() / wt.sum())
        for N in NS:
            perm, _, active = C.arrival_order(n_req, N)
            pos = np.empty(len(perm), dtype=np.int64)
            pos[perm] = np.arange(len(perm))
            cb = np.concatenate([[0], np.cumsum(bl[perm])])
            G = cb[pos[r]] - cb[pos[r - 1] + 1]
            K = pos[r] - pos[r - 1] - 1
            d = d0 + G
            Na = float(active.mean())
            rec = dict(workload=w, tag=tag, N=N, N_eff=min(N, len(n_req)), N_active_mean=Na, mean_req=m,
                       dbar0_bytew=dbar0,
                       G_mean=float(G.mean()), G_pred_mean=(Na - 1) * m,
                       K_mean=float(K.mean()), K_p50=float(np.median(K)), K_pred_p50=math.log(2) * max(Na - 1, 0),
                       dbar_bytew=float((wt * d).sum() / wt.sum()), dbar_pred=dbar0 + (Na - 1) * m)
            for name, W in (("z2M", 2 * MIB), ("z128M", 128 * MIB)):
                rec[f"sim_{name}"] = float((wt * (d <= W)).sum() / wt.sum())
                rec[f"closed_{name}"] = float((wt * p_gap_le(W - d0, Na, m)).sum() / wt.sum())
                # nominal-N version (operator knows N but not the drain/cap effect)
                rec[f"closedNnom_{name}"] = float((wt * p_gap_le(W - d0, float(min(N, len(n_req))), m)).sum() / wt.sum())
                # mean-only version: exponential tail at the mean distance only (no d0 distribution)
                rec[f"meanonly_{name}"] = float(1 - math.exp(-max(W - dbar0, 0) / max((Na - 1) * m, 1e-9))) if Na > 1 else float(dbar0 <= W)
            rec["sim_tk_soft"] = float((wt * np.where(d <= 2 * MIB, np.clip(1 - d / MIB, 0, None), 0)).sum() / wt.sum())
            rec["closed_tk_soft"] = float((wt * block_cov_closed(d0, Na, m, MIB)).sum() / wt.sum())
            x = sd[(sd.workload == w) & (sd.tag == tag) & (sd.N == N)]
            if len(x):
                rec["direct_z2M"] = float(x.inscope_z2M.iloc[0])
                rec["direct_z128M"] = float(x.inscope_z128M.iloc[0])
                rec["direct_tk_soft"] = float(x.inscope_tk_soft.iloc[0])
                rec["direct_pq16"] = float(x.inscope_pq16.iloc[0])
            rows.append(rec)
            print(w, tag, N, {k: round(v, 3) for k, v in rec.items() if isinstance(v, float) and ("z2M" in k or "tk" in k)}, flush=True)
    a = pd.DataFrame(rows)
    a.to_csv(os.path.join(outdir, "design3_copydist.csv"), index=False)
    return a


# ------------------------------------------------------------------ Part B
def metrics(y, yhat, r_obs, X):
    y, yhat = np.asarray(y, bool), np.asarray(yhat, bool)
    tp = int((y & yhat).sum()); fp = int((~y & yhat).sum()); fn = int((y & ~yhat).sum()); tn = int((~y & ~yhat).sum())
    tpr = tp / (tp + fn) if tp + fn else float("nan")
    tnr = tn / (tn + fp) if tn + fp else float("nan")
    prec = tp / (tp + fp) if tp + fp else float("nan")
    f1 = 2 * prec * tpr / (prec + tpr) if tp else 0.0
    ok = np.asarray(r_obs)[yhat]
    return dict(n=len(y), base_rate_ok=float(y.mean()), acc=float((y == yhat).mean()),
                bal_acc=float(np.nanmean([tpr, tnr])), f1_ok=f1, tp=tp, fp=fp, fn=fn, tn=tn,
                said_ok_max_ratio=float(ok.max()) if len(ok) else float("nan"),
                said_ok_p90_ratio=float(np.percentile(ok, 90)) if len(ok) else float("nan"),
                violations_gt_tol=int((ok > 1 + X).sum()),
                majority_acc=float(max(y.mean(), 1 - y.mean())))


def part_b(outdir, a):
    s = pd.read_csv(os.path.join(RES, "arrival", "arrival_summary.csv"))
    h2 = pd.read_csv(os.path.join(RES, "mechanism", "h2_workload.csv")).set_index(["workload", "tag"])
    a = a.set_index(["workload", "tag", "N"])

    def inscope(row, use, N=None):
        """predicted in-scope fraction of re-sent bytes for a layout at N, from closed form (use='closed')
        or from the simulated permutation (use='sim'); None if N-independent"""
        k = (row.workload, row.tag, row.N if N is None else N)
        lay, cfg, st = row.layout, row.config, row.state
        if lay == "zstd_stream":
            if cfg == "z3_default":
                return a.loc[k, f"{use}_z2M"]
            if cfg == "z3_long27":
                return a.loc[k, f"{use}_z128M"]
            return 1.0  # 2 GiB window > every log here
        if lay == "parquet":
            return a.loc[k, f"{use}_z2M"]  # file >> window; scope = zstd-3 window
        if lay == "clickhouse" and cfg == "timekey":
            return a.loc[k, f"{use}_tk_soft"]
        return None  # PG (value scope) and CH sidkey: N-independent (premerge handled separately)

    recs = []
    for _, row in s.iterrows():
        U = h2.loc[(row.workload, row.tag), "msg_bytes_unique_in_session"]
        R = h2.loc[(row.workload, row.tag), "resent_bytes"]
        out = dict(row)
        for use in ("closed", "sim"):
            if row.layout == "clickhouse" and row.config == "sidkey" and row.state == "premerge":
                # parts cut in arrival order, sorted inside: in scope iff previous request in the same insert batch
                # (<= 4 MiB): block coverage with B = 4 MiB, no window cap (adjacent after sort)
                k = (row.workload, row.tag, row.N)
                Na, m, d0 = a.loc[k, "N_active_mean"], a.loc[k, "mean_req"], a.loc[k, "dbar0_bytew"]
                kN1 = (row.workload, row.tag, 1)
                p = lambda dd: max(0.0, 1 - dd / (4 * MIB))
                inN = p(d0 + (Na - 1) * m)
                in1 = p(a.loc[kN1, "dbar0_bytew"])
            else:
                inN = inscope(row, use)
                in1 = inscope(row, use, N=1) if inN is not None else None
            if inN is None:
                pred = 1.0
            else:
                pred = (U + (1 - inN) * R) / (U + (1 - in1) * R)
            out[f"pred_infl_{use}"] = pred
        # N* rule (critical concurrency, window/mean request), scope per layout
        scope = {"z3_default": 2 * MIB, "z3_long27": 128 * MIB, "z3_long31": 2048 * MIB,
                 "F16MiB": 2 * MIB, "F128MiB": 2 * MIB}.get(row.config, None)
        if row.layout == "clickhouse" and row.config == "timekey":
            scope = MIB
        if row.layout == "clickhouse" and row.config == "sidkey":
            scope = 4 * MIB if row.state == "premerge" else float("inf")
        if row.layout == "postgresql":
            scope = float("inf")
        m = h2.loc[(row.workload, row.tag), "mean_req_bytes"]
        out["nstar"] = scope / m
        out["mean_active"] = a.loc[(row.workload, row.tag, row.N), "N_active_mean"]
        recs.append(out)
    b = pd.DataFrame(recs)
    b.to_csv(os.path.join(outdir, "design3_rule_cells.csv"), index=False)

    res = {}
    for X in (0.10, 0.25, 0.50):
        # D1: is the arrival-order request view within X of its sorted (N=1) size?
        y1 = b.api_inflation_vs_N1 <= 1 + X
        for nm, yhat in {
            "D1_law_closed": b.pred_infl_closed <= 1 + X,
            "D1_law_sim": b.pred_infl_sim <= 1 + X,
            "D1_nstar": (b.N_eff <= b.nstar) | (b.N == 1),
            "D1_orderblind(always ok)": pd.Series(True, index=b.index),
            "D1_never_ok": pd.Series(False, index=b.index),
        }.items():
            res[f"X={X}|{nm}|all"] = metrics(y1, yhat, b.api_inflation_vs_N1, X)
            msk = b.N > 1
            res[f"X={X}|{nm}|N>1"] = metrics(y1[msk], yhat[msk], b.api_inflation_vs_N1[msk], X)
        # D2: keep the request view (API/msg <= 1+X)? operator measured the ratio at N=1 on a sorted sample
        y2 = b.api_over_msg <= 1 + X
        r1 = b.api_stored_N1 / b.msg_stored_N1
        for nm, yhat in {
            "D2_sortedratio_x_law": r1 * b.pred_infl_closed <= 1 + X,
            "D2_sortedratio_only(orderblind)": r1 <= 1 + X,
            "D2_always_normalize": pd.Series(False, index=b.index),
        }.items():
            res[f"X={X}|{nm}|all"] = metrics(y2, yhat, b.api_over_msg, X)
            msk = b.N > 1
            res[f"X={X}|{nm}|N>1"] = metrics(y2[msk], yhat[msk], b.api_over_msg[msk], X)

    # sorted-order pairs of draft 2
    p = pd.read_csv(os.path.join(ROOT, "results", "eab_model", "decision_pairs.csv"))
    public = p.workload.isin({workload for workload, _ in PAIRS})
    for X in (0.10, 0.25):
        y = p.r_obs <= 1 + X
        for nm, yhat in {"closed": p.closed <= X, "model": p.r_pred <= 1 + X,
                         "always_normalize": pd.Series(False, index=p.index)}.items():
            for sub, msk in {"all1058": p.index == p.index, "public": public, "matrix103": p.source == "matrix",
                             "matrix_public": (p.source == "matrix") & public}.items():
                res[f"sorted|X={X}|{nm}|{sub}"] = metrics(y[msk], yhat[msk], p.r_obs[msk], X)
    with open(os.path.join(outdir, "design3_rules.json"), "w") as f:
        json.dump(res, f, indent=1)
    for k, v in res.items():
        print(k, {kk: (round(vv, 3) if isinstance(vv, float) else vv) for kk, vv in v.items()
                  if kk in ("n", "base_rate_ok", "acc", "majority_acc", "bal_acc", "f1_ok", "said_ok_max_ratio",
                            "violations_gt_tol", "tp", "fp", "fn")})
    return b, res


if __name__ == "__main__":
    outdir = sys.argv[1]
    os.makedirs(outdir, exist_ok=True)
    ca = os.path.join(outdir, "design3_copydist.csv")
    a = pd.read_csv(ca) if os.path.exists(ca) and "--reuse" in sys.argv else part_a(outdir)
    part_b(outdir, a)
