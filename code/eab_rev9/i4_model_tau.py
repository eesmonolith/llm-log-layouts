"""rev9 item 4 (W6): per-window Kendall tau_b between predicted and measured layout rankings (8 layouts of rev8/model/model_xsess.csv), for the old model (old_pred_repro),
the message-hash model (new_pred) and the chunk g=64 model (chunk_pred), per view. Two rankings: (i) inflation = real-order bytes / session-order bytes (the quantity the model predicts),
(ii) real-order bytes = predicted inflation x MEASURED session-order bytes (rev7 matrix_all.csv; the model predicts only the ratio, so the bulk bytes are the measured ones).
Also: does the model pick the same winner of the pair (zstd-3 default stream vs CH session key FINAL) in real order, and is its ordering of all 28 layout pairs concordant (fraction).
Ties in the predictions (many layouts predicted exactly 1.0) are handled by tau_b. usage: python -I code/eab_rev9/i4_model_tau.py"""
import os, itertools
import numpy as np, pandas as pd
from scipy.stats import kendalltau
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); R = os.path.join(ROOT, "results/eab"); OUT = os.path.join(R, "rev9/i4_model_tau"); os.makedirs(OUT, exist_ok=True)
INDEP = ["v2d0224", "v2d0128", "v2d0503", "v2d0423", "v2r0125", "v2r0412", "v2r0421", "ohs21"]
D = pd.read_csv(os.path.join(R, "rev8/model/model_xsess.csv")); M = pd.read_csv(os.path.join(R, "rev7/matrix_all.csv"))
bulk = {(r.tag, r.view, r.layout): r.MB for r in M[M.order == "bulk"].itertuples()}
D["blind"] = 1.0   # order-blind predictor: inflation 1 for every layout (the bulk ranking itself)
MODELS = {"blind": "blind", "old": "old_pred_repro", "old_paper": "old_pred_paper", "msghash": "new_pred", "chunk64": "chunk_pred"}
ZD, CS = "zstd-3 default (2 MiB)", "CH session key, OPTIMIZE FINAL"
rows = []
def conc(p, m):
    n = len(p); c = d = 0
    for i, j in itertools.combinations(range(n), 2):
        a = (p[i] - p[j]); b = (m[i] - m[j])
        if b == 0: continue
        if a * b > 0: c += 1
        elif a * b < 0: d += 1
    return c / max(1, c + d)
for (tag, view), g in D.groupby(["tag", "view"]):
    g = g.reset_index(drop=True); meas_i = g.measured.values; b = np.array([bulk[(tag, view, l)] for l in g.layout]); meas_real = meas_i * b
    for mn, col in MODELS.items():
        p = g[col].values; t_i, _ = kendalltau(p, meas_i); t_r, _ = kendalltau(p * b, meas_real)
        iz, ic = list(g.layout).index(ZD), list(g.layout).index(CS)
        pw = lambda x: x[iz] < x[ic]       # default stream smaller than CH session key in real order
        rows.append(dict(tag=tag, view=view, model=mn, tau_inflation=round(float(t_i), 4), tau_real_bytes=round(float(t_r), 4), pairs_concordant_inflation=round(conc(p, meas_i), 3), pairs_concordant_real_bytes=round(conc(p * b, meas_real), 3),
                         winner_zstd_vs_chsess_real_measured=int(pw(meas_real)), winner_zstd_vs_chsess_real_pred=int(pw(p * b)), pred_over_meas_stream=round(float(p[iz] / meas_i[iz]), 3)))
T = pd.DataFrame(rows); T.to_csv(os.path.join(OUT, "model_tau_per_window.csv"), index=False)
S = []
for view in ("req", "msg"):
    for mn in MODELS:
        for ws_, tags in (("indep8", INDEP), ("all11", sorted(D.tag.unique()))):
            t = T[(T.view == view) & (T.model == mn) & (T.tag.isin(tags))]
            S.append(dict(view=view, model=mn, windows=ws_, n=len(t), n_tau_inflation_undefined=int(t.tau_inflation.isna().sum()), tau_infl_median=round(t.tau_inflation.median(), 3), tau_infl_min=t.tau_inflation.min(), tau_infl_max=t.tau_inflation.max(), tau_realB_median=round(t.tau_real_bytes.median(), 3), tau_realB_min=t.tau_real_bytes.min(),
                          concordant_infl_median=round(t.pairs_concordant_inflation.median(), 3), concordant_infl_min=t.pairs_concordant_inflation.min(), concordant_realB_median=round(t.pairs_concordant_real_bytes.median(), 3), concordant_realB_min=t.pairs_concordant_real_bytes.min(),
                          winner_zstd_vs_chsess_agree=int((t.winner_zstd_vs_chsess_real_measured == t.winner_zstd_vs_chsess_real_pred).sum()),
                          measured_stream_beats_chsess_real=int(t.winner_zstd_vs_chsess_real_measured.sum())))
S = pd.DataFrame(S); S.to_csv(os.path.join(OUT, "model_tau_summary.csv"), index=False); print(S.drop(columns=['concordant_infl_median','concordant_infl_min']).to_string())
print('tau undefined (constant prediction, e.g. old model on the message view = 1.0 everywhere) is NaN and skipped by median/min')
