"""Closed-form in-scope fraction (design_draft3 Statement 3) vs the exact single-pass in-scope fraction, on the real-timestamp order,
folded real orders and synthetic slot orders of matched mean concurrency. No compression is run.
exact   = sum_t w_t [d_t <= W] / sum_t w_t,  d_t = |q_{t-1}| + bytes of other sessions' requests between q_{t-1} and q_t, w_t = |q_{t-1}|
cf_mean = 1 - exp(-(W - dbar0) / ((Na-1) mbar))          (the architect's mean-only closed form; dbar0 byte-weighted mean of |q_{t-1}|)
cf_dist = sum_t w_t P(G <= W - |q_{t-1}|) / sum w, G geometric (design3_scope_law.p_gap_le)
Na = mean number of active sessions (core.arrival_order definition). W = 2 MiB.
usage: closed_form_real.py <out.csv>"""
import csv, os, sys, math
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np
from eab_arrival import core as C
from eab_arrival.design3_scope_law import p_gap_le
from eab_rev4 import realorder as RO
W = 2 << 20
PER = {"28d": 28 * 86400, "7d": 7 * 86400, "1d": 86400, "1h": 3600}
CASES = [("studychat", "smoke_v2", ["28d", "7d", "1d", "1h"]), ("studychat", "full_pop", ["28d", "7d", "1d", "1h"]),
         ("wildchat", "real_week_20240331", ["1d"]), ("wildchat", "real_week_20230605", ["1d"]), ("wildchat", "real_day_20231029", ["1d"])]


def match_N(ws, target):
    lo, hi, best = 1, len(ws.sids), 1
    for _ in range(20):
        mid = (lo + hi) // 2
        m = float(C.arrival_order(ws.n_req, mid)[2].mean())
        if abs(m - target) < abs(float(C.arrival_order(ws.n_req, best)[2].mean()) - target):
            best = mid
        lo, hi = (mid + 1, hi) if m < target else (lo, mid - 1)
        if lo > hi:
            break
    return best


def one(ws, perm, act, label, w, tag, Ncode):
    pos = np.empty(len(perm), dtype=np.int64); pos[perm] = np.arange(len(perm))
    cb = np.concatenate([[0], np.cumsum(ws.body_len[perm])])
    r = np.nonzero(ws.req_turn > 0)[0]
    G = cb[pos[r]] - cb[pos[r - 1] + 1]
    d0 = ws.body_len[r - 1].astype(float); wt = d0
    exact = float((wt * ((d0 + G) <= W)).sum() / wt.sum())
    Na = float(act.mean()); m = float(ws.body_len.mean()); dbar0 = float((wt * d0).sum() / wt.sum())
    cf_mean = float(1 - math.exp(-max(W - dbar0, 0) / ((Na - 1) * m))) if Na > 1 else float(dbar0 <= W)
    cf_dist = float((wt * p_gap_le(W - d0, Na, m)).sum() / wt.sum())
    Gbar = float((wt * G).sum() / wt.sum())
    return dict(workload=w, tag=tag, order=label, N_code=Ncode, Na=round(Na, 3), mbar=round(m), dbar0=round(dbar0),
                Gbar_over_pred=round(Gbar / ((Na - 1) * m), 3) if Na > 1 else "", exact=round(exact, 4),
                cf_mean=round(cf_mean, 4), cf_dist=round(cf_dist, 4),
                abs_err_mean=round(abs(cf_mean - exact), 4), abs_err_dist=round(abs(cf_dist - exact), 4),
                ratio_mean=round(cf_mean / exact, 3) if exact > 0 else "")


rows = []
for w, tag, folds in CASES:
    if not os.path.exists(os.path.join(C.PROCESSED, w, tag, "api.parquet")):
        print("skip", w, tag); continue
    ws = C.WS(w, tag)
    orders = [("real", 0, RO.real_order(ws))]
    for k, f in enumerate(folds, 1):
        orders.append((f"fold_{f}", -k, RO.real_order(ws, RO.folded_ts(ws, PER[f]))))
    for lab, code, (perm, tt, act) in orders:
        rows.append(one(ws, perm, act, lab, w, tag, code))
        N = match_N(ws, float(act.mean()))
        p2, _, a2 = C.arrival_order(ws.n_req, N)
        rows.append(one(ws, p2, a2, f"synthetic_matched_N{N}", w, tag, N))
        print(rows[-2]["order"], rows[-2]["Na"], rows[-2]["exact"], rows[-2]["cf_mean"], "|", rows[-1]["order"], rows[-1]["exact"], rows[-1]["cf_mean"], flush=True)
    # synthetic at nominal N with finite-population drain (reference for the 2.1x claim)
    for N in (100, 1000):
        p2, _, a2 = C.arrival_order(ws.n_req, N)
        rows.append(one(ws, p2, a2, f"synthetic_N{N}", w, tag, N))
with open(sys.argv[1], "w", newline="") as fh:
    wr = csv.DictWriter(fh, list(rows[0].keys())); wr.writeheader(); wr.writerows(rows)
