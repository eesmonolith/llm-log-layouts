"""design5: block x window scope model tested against the Add-on A block sweep (results/eab/rev5/blocks/block_sweep.csv).

For SWE-rebench full3g_v2, bulk (N=1) and slot-model N=1000 (same seed/order as block_sweep.py), compute per re-sent copy the
copy distance d (start of earlier copy to start of later copy in the body-column byte stream; weight = |q_{t-1}|) and the
in-scope fraction under three scope models for every (codec, B) cell of the sweep:
  block   : pi = (1 - d/B)^+                       (block alone; draft-4 model)
  minBW   : pi = (1 - d/min(B,W))^+                (block of size min(B, W))
  product : pi = 1[d <= W] (1 - d/B)^+             (independent block at random phase AND zstd window W inside the block)
W per codec: ZSTD(3) -> 2 MiB (windowLog 21), ZSTD(19) -> 8 MiB (windowLog 23), ZSTD(3, 27) -> 128 MiB; capped at B (a frame never
has a window larger than its input). Also: the miss decomposition of the product model,
  miss = P_w(d > W)  [tail term, set by the window]  +  E_w[1[d<=W] min(1, d/B)]  [boundary term, ~ mean distance / B].
Then (i) Eq. 5 prediction of the N=1000/N=1 ratio at each (codec, B) with theta = 1 and mu = 1 against the measured ratio;
(ii) per codec, least-squares fit bytes = a + b * miss * R over both orders and all B, R^2 for each scope model.
usage: python3 -I code/eab_rev5/design5_blockwindow.py   (writes results/eab/rev5/design5/)"""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, pandas as pd
from eab_arrival import core as C
from eab_arrival.design4_scope import LW, wavg

MIB = 1 << 20
ROOT = C.ROOT
OUT = os.path.join(ROOT, "results", "eab", "rev5", "design5"); os.makedirs(OUT, exist_ok=True)
WIN = {"ZSTD(3)": 2 * MIB, "ZSTD(19)": 8 * MIB, "ZSTD(3, 27)": 128 * MIB}


def distances(lw, perm):
    pos = np.empty(len(perm), dtype=np.int64); pos[perm] = np.arange(len(perm))
    cb = np.concatenate([[0], np.cumsum(lw.body_len[perm])])
    r = np.nonzero(lw.req_turn > 0)[0]
    d0 = lw.body_len[r - 1].astype(float)
    d = cb[pos[r]].astype(float) - cb[pos[r - 1]].astype(float)  # start-to-start distance = d0 + G
    return d, d0


def models(d, w, B, W):
    Weff = min(W, B)
    blk = wavg(np.clip(1 - d / B, 0, None), w)
    mbw = wavg(np.clip(1 - d / min(B, Weff), 0, None), w)
    inw = d <= Weff
    prod = wavg(np.where(inw, np.clip(1 - d / B, 0, None), 0.0), w)
    tail = wavg(~inw, w)
    bnd = wavg(np.where(inw, np.minimum(1.0, d / B), 0.0), w)
    return dict(in_block=blk, in_minBW=mbw, in_product=prod, miss_tail=tail, miss_boundary=bnd, W_eff_MiB=Weff / MIB)


def main():
    lw = LW("swe_rebench", "full3g_v2")
    r = np.nonzero(lw.req_turn > 0)[0]
    R = float(lw.body_len[r - 1].sum()); U = float(lw.body_len.sum()) - R
    sw = pd.read_csv(os.path.join(ROOT, "results", "eab", "rev5", "blocks", "block_sweep.csv"))
    sw = sw[(sw.kind == "ch") & (sw.key == "timekey")].copy()
    D = {}
    for N in (1, 1000):
        perm = np.arange(len(lw.body_len)) if N == 1 else C.arrival_order(lw.n_req, N)[0]
        D[N] = distances(lw, perm)
    rows = []
    for _, x in sw.iterrows():
        B = float(x.block_MiB) * MIB; W = WIN[x.codec]
        d, w = D[int(x.N)]
        rec = dict(N=int(x.N), codec=x.codec, block_MiB=x.block_MiB, final_bytes=int(x.final_bytes),
                   body_col_compressed=int(x.body_col_compressed), q1_p50_ms=x.q1_p50_ms, q1_p95_ms=x.q1_p95_ms)
        rec.update(models(d, w, B, W)); rows.append(rec)
    df = pd.DataFrame(rows)
    # stats of the distance distributions
    st = []
    for N, (d, w) in D.items():
        st.append(dict(N=N, U=U, R=R, F=(U + R) / U, Ew_d_MiB=wavg(d, w) / MIB,
                       **{f"P_w(d<={k}MiB)": wavg(d <= k * MIB, w) for k in (1, 2, 8, 16, 32, 64, 128, 512)}))
    pd.DataFrame(st).to_csv(os.path.join(OUT, "swe_rebench_distance_stats.csv"), index=False)
    # (i) Eq. 5 ratio N=1000 / N=1 per (codec, B), theta = 1, mu = 1
    pr = []
    for (cod, B), g in df.groupby(["codec", "block_MiB"]):
        if set(g.N) != {1, 1000}:
            continue
        a, b = g[g.N == 1].iloc[0], g[g.N == 1000].iloc[0]
        rec = dict(codec=cod, block_MiB=B, measured_ratio=b.final_bytes / a.final_bytes)
        for m in ("block", "minBW", "product"):
            m1, mN = 1 - a[f"in_{m}"], 1 - b[f"in_{m}"]
            rec[f"pred_{m}"] = (U + mN * R) / (U + m1 * R)
        pr.append(rec)
    pr = pd.DataFrame(pr)
    for m in ("block", "minBW", "product"):
        pr[f"relerr_{m}"] = pr[f"pred_{m}"] / pr.measured_ratio - 1
    pr.to_csv(os.path.join(OUT, "eq5_ratio_blockwindow.csv"), index=False)
    # (ii) linear fit of stored bytes on miss*R per codec (both orders, all B)
    fit = []
    for cod, g in df.groupby("codec"):
        y = g.final_bytes.values.astype(float)
        for m in ("block", "minBW", "product"):
            x = (1 - g[f"in_{m}"].values) * R
            A = np.vstack([np.ones_like(x), x]).T
            coef, *_ = np.linalg.lstsq(A, y, rcond=None)
            yh = A @ coef; r2 = 1 - ((y - yh) ** 2).sum() / ((y - y.mean()) ** 2).sum()
            fit.append(dict(codec=cod, model=m, n=len(y), intercept_MB=coef[0] / 1e6, theta_rho=coef[1], R2=r2,
                            max_abs_relerr=float(np.max(np.abs(yh / y - 1)))))
    pd.DataFrame(fit).to_csv(os.path.join(OUT, "fit_bytes_vs_miss.csv"), index=False)
    df.to_csv(os.path.join(OUT, "blockwindow_cells.csv"), index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_columns", 30)
    print(pd.DataFrame(st).round(4).to_string()); print(df.round(4).to_string()); print(pr.round(3).to_string()); print(pd.DataFrame(fit).round(4).to_string())


if __name__ == "__main__":
    main()
