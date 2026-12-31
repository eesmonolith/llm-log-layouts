"""rev9 item 2 summary: from results/eab/rev9/i2_caps/caps_cells.csv (dedup: last row per cell and state) and the staged windows' session spans.
Outputs in results/eab/rev9/i2_caps/: caps_summary.csv (one row per window, view, cfg, variant, state: real-order bytes, bulk-order bytes under the SAME settings, inflation real/bulk,
inflation vs the unpartitioned uncapped session-order baseline (same cfg, bulk, base, same state), parts, partitions, spread p50/p95/max/mean, mean part bytes),
session_spans.csv (per window: sessions, window duration, session duration p50/p95/max, requests per session, compressed bytes per session (base final real)),
condition_fit.csv (per-cell predicted spread = 1 + L_bar / T_part with T_part = window duration x mean_part_bytes / total bytes versus measured mean spread, and inflation vs spread).
usage: python -I code/eab_rev9/i2_summarize.py"""
import os
import numpy as np, pandas as pd, pyarrow.parquet as pq
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); R9 = os.path.join(ROOT, "results/eab/rev9/i2_caps")
WL = {"v2d0224": "exgentic", "v2d0423": "exgentic", "v2r0421": "exgentic", "ohs21": "openhands"}
D = pd.read_csv(os.path.join(R9, "caps_cells.csv")).drop_duplicates(["tag", "view", "order", "cfg", "variant", "state"], keep="last")
D["server_background_pool"] = [2 if pd.to_timedelta(t).total_seconds() < 4 * 3600 else 16 for t in D.time]   # rows stamped 00:xx-03:xx were produced after the 2-thread restart (Nov 4); all others with the default pool of 16
key = ["tag", "view", "cfg", "variant", "state"]
re_ = D[D.order == "real"].set_index(key); bu = D[D.order == "bulk"].set_index(key)
base = D[(D.order == "bulk") & (D.variant == "base")].set_index(["tag", "view", "cfg", "state"])
rows = []
for k, r in re_.iterrows():
    tag, view, cfg, var, st = k; row = dict(tag=tag, view=view, cfg=cfg, variant=var, state=st, real_MB=round(r.bytes / 1e6, 3), parts=r.parts, big_table_parts=r.big_table_parts, partitions=r.partitions, mean_part_MB=round(r.big_table_mean_part_B / 1e6, 3),
                                           spread_p50=r.spread_p50, spread_p95=r.spread_p95, spread_max=r.spread_max, spread_mean=r.spread_mean, server_background_pool=r.server_background_pool)
    if k in bu.index: b = bu.loc[k]; row.update(bulk_MB_same_settings=round(b.bytes / 1e6, 3), inflation_real_over_bulk_same=round(r.bytes / b.bytes, 3), bulk_parts=b.parts, bulk_spread_p95=b.spread_p95, bulk_spread_mean=b.spread_mean)
    bk = (tag, view, cfg, st)
    if bk in base.index: row.update(infl_vs_unpartitioned_session_order=round(r.bytes / base.loc[bk].bytes, 3))
    rows.append(row)
S = pd.DataFrame(rows); S.to_csv(os.path.join(R9, "caps_summary.csv"), index=False)
# session spans
sp = []
for tag, w in WL.items():
    c = pq.read_table(os.path.join(ROOT, "processed/eab", w, tag, "calls.parquet"), columns=["sid", "ts"]).to_pandas(); g = c.groupby("sid").ts.agg(["min", "max", "count"]); dur = g["max"] - g["min"]
    fin = D[(D.tag == tag) & (D.order == "real") & (D.cfg == "default") & (D.variant == "base") & (D.state == "final")]
    byv = {v: float(fin[fin.view == v].bytes.iloc[0]) / len(g) for v in ("req", "msg") if len(fin[fin.view == v])}
    sp.append(dict(tag=tag, sessions=len(g), requests=len(c), window_s=round(float(c.ts.max() - c.ts.min()), 1), sess_dur_mean_s=round(float(dur.mean()), 1), sess_dur_p50_s=round(float(dur.median()), 1), sess_dur_p95_s=round(float(dur.quantile(.95)), 1), sess_dur_max_s=round(float(dur.max()), 1),
                   req_per_sess_mean=round(float(g["count"].mean()), 1), bytes_per_session_final_default_req=round(byv.get("req", np.nan)), bytes_per_session_final_default_msg=round(byv.get("msg", np.nan))))
SP = pd.DataFrame(sp); SP.to_csv(os.path.join(R9, "session_spans.csv"), index=False)
# condition fit: predicted spread = 1 + L / T_part ; T_part = window x (mean part bytes / total bytes of the view's big table at that state)
fit = []
for r in S.itertuples():
    if r.state == "premerge": continue
    s = SP[SP.tag == r.tag].iloc[0]; tot = r.real_MB / 1.0
    big_total = r.mean_part_MB * r.big_table_parts            # bytes of the big table (arr_api / arr_msg)
    Tpart = s.window_s * r.mean_part_MB / big_total if big_total > 0 else np.nan     # = window / parts when parts are uniform in size
    pred = 1 + s.sess_dur_mean_s / Tpart if Tpart and Tpart > 0 else np.nan
    fit.append(dict(tag=r.tag, view=r.view, cfg=r.cfg, variant=r.variant, state=r.state, big_table_parts=r.big_table_parts, T_part_s=round(Tpart, 1), L_mean_s=s.sess_dur_mean_s, L_p95_s=s.sess_dur_p95_s, pred_spread_mean=round(pred, 2), meas_spread_mean=r.spread_mean,
                    inflation_real_over_bulk_same=getattr(r, "inflation_real_over_bulk_same", np.nan)))
F = pd.DataFrame(fit); F.to_csv(os.path.join(R9, "condition_fit.csv"), index=False)
print(S[(S.view == "req") | (S.view == "msg")].to_string()); print(SP.to_string())
