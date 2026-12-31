"""rev8 item 2: aggregate the jitter rows (mean +- std over 3 seeds per J) and express them as inflation (stored bytes / session-order bytes of rev7 matrix_all.csv) and as change against J=0.
usage: python -I code/eab_rev8/i2_summarize.py"""
import os, numpy as np, pandas as pd
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); R = os.path.join(ROOT, "results/eab")
d = pd.read_csv(os.path.join(R, "rev8/i2_jitter/jitter_rows.csv")); M = pd.read_csv(os.path.join(R, "rev7/matrix_all.csv"))
def bulk(tag, view, lay): return float(M[(M.tag == tag) & (M.view == view) & (M.order == "bulk") & (M.layout == lay)].MB.iloc[0]) * 1e6
def real(tag, view, lay): return float(M[(M.tag == tag) & (M.view == view) & (M.order == "real") & (M.layout == lay)].MB.iloc[0]) * 1e6
CELL = [("req_zstd_default_B", "req", "zstd-3 default (2 MiB)"), ("req_parquet16_B", "req", "Parquet 16 MiB"), ("msg_ch_timekey_final_B", "msg", "CH time key, OPTIMIZE FINAL")]
rows = []
for tag, g in d.groupby("tag"):
    base = g[g.J_s == 0].iloc[0]
    for J, gj in g.groupby("J_s"):
        r = dict(tag=tag, J_s=J, n_seeds=len(gj), mean_active=round(gj.mean_active.mean(), 3), frac_requests_rank_changed=round(gj.frac_requests_rank_changed.mean(), 3),
                 loadavg_max=gj.loadavg_cell_start.max())
        for k in ("inscope_z2M", "inscope_pq16", "inscope_tk_hard"):
            r[k + "_mean"] = round(gj[k].mean(), 4); r[k + "_std"] = round(gj[k].std(ddof=1), 4) if len(gj) > 1 else 0.0; r[k + "_delta_vs_J0"] = round(gj[k].mean() - base[k], 4)
        for col, view, lay in CELL:
            m = gj[col].mean(); s = gj[col].std(ddof=1) if len(gj) > 1 else 0.0
            r[col.replace("_B", "_MB_mean")] = round(m / 1e6, 3); r[col.replace("_B", "_MB_std")] = round(s / 1e6, 3)
            r[col.replace("_B", "_change_vs_J0_pct")] = round(100 * (m / base[col] - 1), 2)
            r[col.replace("_B", "_inflation_mean")] = round(m / bulk(tag, view, lay), 3); r[col.replace("_B", "_inflation_J0")] = round(base[col] / bulk(tag, view, lay), 3); r[col.replace("_B", "_inflation_rev7")] = round(real(tag, view, lay) / bulk(tag, view, lay), 3)
        rows.append(r)
o = pd.DataFrame(rows); o.to_csv(os.path.join(R, "rev8/i2_jitter/jitter_summary.csv"), index=False)
pd.set_option("display.width", 250); print(o[["tag", "J_s", "n_seeds", "mean_active", "inscope_z2M_mean", "inscope_z2M_delta_vs_J0", "inscope_pq16_mean", "inscope_tk_hard_mean", "req_zstd_default_inflation_mean", "req_zstd_default_change_vs_J0_pct",
              "req_parquet16_inflation_mean", "req_parquet16_change_vs_J0_pct", "msg_ch_timekey_final_inflation_mean", "msg_ch_timekey_final_change_vs_J0_pct"]].to_string())
