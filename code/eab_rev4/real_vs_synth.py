"""Real-timestamp replay vs synthetic slot arrival at matched mean concurrency. Inputs: results/eab/rev4/real/{arrival_summary,arrival_model_error,
arrival_stats,modes}.csv (after eab_arrival/analyze.py on that dir) and real/mechanism/scope_direct.csv. Outputs (results/eab/rev4/):
  real_vs_synthetic.csv   one row per (workload, tag, mode, layout/config/state): API-view / message-view stored bytes, inflation vs bulk (N=1),
                          the same for the matched synthetic order, ratio real/synthetic
  real_inscope.csv        in-scope fraction (direct, byte-weighted) and copy-distance quantiles per order
  real_model_mape.csv     copy-scope model MAPE per order class (real, folded real, matched synthetic)
usage: python -I code/eab_rev4/real_vs_synth.py [dir=results/eab/rev4/real]"""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, pandas as pd
from eab.common import ROOT
D = sys.argv[1] if len(sys.argv) > 1 else os.path.join(ROOT, "results", "eab", "rev4", "real")
OUT = os.path.join(ROOT, "results", "eab", "rev4")
tag_out = sys.argv[2] if len(sys.argv) > 2 else ""
s = pd.read_csv(os.path.join(D, "arrival_summary.csv"))
modes = pd.read_csv(os.path.join(D, "modes.csv"))
e = pd.read_csv(os.path.join(D, "arrival_model_error.csv"))
st = pd.read_csv(os.path.join(D, "arrival_stats.csv")).drop_duplicates(["workload", "tag", "N"])
sd = pd.read_csv(os.path.join(D, "mechanism", "scope_direct.csv")).drop_duplicates(["workload", "tag", "N"])
KEYS = ["workload", "tag", "layout", "config", "state"]
rows = []
for (w, tag), mm in modes.groupby(["workload", "tag"]):
    for _, m in mm.iterrows():
        code, ms = int(m.N_code), int(m.matched_synthetic_N)
        a = s[(s.workload == w) & (s.tag == tag) & (s.N == code)].set_index(KEYS[2:])
        b = s[(s.workload == w) & (s.tag == tag) & (s.N == ms)].set_index(KEYS[2:])
        for k in a.index:
            if k not in b.index:
                continue
            ra, rb = a.loc[k], b.loc[k]
            rows.append(dict(workload=w, tag=tag, mode=m.label, mean_active=m.mean_active_sessions, matched_N=ms, layout=k[0], config=k[1], state=k[2],
                             api_real=ra.api_stored, msg_real=ra.msg_stored, api_infl_real=ra.api_inflation_vs_N1, msg_infl_real=ra.msg_inflation_vs_N1,
                             api_synth=rb.api_stored, msg_synth=rb.msg_stored, api_infl_synth=rb.api_inflation_vs_N1, msg_infl_synth=rb.msg_inflation_vs_N1,
                             api_real_over_synth=ra.api_stored / rb.api_stored, msg_real_over_synth=ra.msg_stored / rb.msg_stored))
pd.DataFrame(rows).round(4).to_csv(os.path.join(OUT, f"real_vs_synthetic{tag_out}.csv"), index=False)
# in-scope + copy distance
r2 = []
for (w, tag), mm in modes.groupby(["workload", "tag"]):
    for _, m in mm.iterrows():
        for kind, code in (("real_or_fold", int(m.N_code)), ("synthetic_matched", int(m.matched_synthetic_N))):
            x = st[(st.workload == w) & (st.tag == tag) & (st.N == code)]; y = sd[(sd.workload == w) & (sd.tag == tag) & (sd.N == code)]
            if x.empty or y.empty:
                continue
            x, y = x.iloc[0], y.iloc[0]
            r2.append(dict(workload=w, tag=tag, mode=m.label, order=kind, N_code=code, mean_active=x.mean_active_sessions,
                           gap_bytes_wp50=x.gap_bytes_wp50, gap_bytes_wp90=x.gap_bytes_wp90, frac_requests_gap_le_2MiB=x.frac_gap_le_2MiB,
                           **{c: y[c] for c in y.index if c.startswith("inscope_")}, resent_frac=y.resent_frac))
pd.DataFrame(r2).round(4).to_csv(os.path.join(OUT, f"real_inscope{tag_out}.csv"), index=False)
# model MAPE by class
cls = {}
for (w, tag), mm in modes.groupby(["workload", "tag"]):
    for _, m in mm.iterrows():
        cls[(w, tag, int(m.N_code))] = "real" if m.label == "real" else "folded_real"
        cls.setdefault((w, tag, int(m.matched_synthetic_N)), "synthetic_matched")
e["class"] = [cls.get((r.workload, r.tag, int(r.N)), "bulk_or_other") for r in e.itertuples()]
e["ape"] = e.err.abs(); e["ape_ob"] = e.err_order_blind.abs()
out = []
for (w, tag, c), g in e.groupby(["workload", "tag", "class"]):
    out.append(dict(workload=w, tag=tag, order_class=c, n=len(g), MAPE=g.ape.mean(), median_APE=g.ape.median(), max_APE=g.ape.max(), MAPE_order_blind=g.ape_ob.mean(),
                    MAPE_excl_ch_premerge=g[~((g.layout == "clickhouse") & (g.state == "premerge"))].ape.mean()))
    if c == "real":
        for lay, gg in g.groupby("layout"):
            out.append(dict(workload=w, tag=tag, order_class="real/" + lay, n=len(gg), MAPE=gg.ape.mean(), median_APE=gg.ape.median(), max_APE=gg.ape.max(), MAPE_order_blind=gg.ape_ob.mean()))
pd.DataFrame(out).round(4).to_csv(os.path.join(OUT, f"real_model_mape{tag_out}.csv"), index=False)
print(pd.DataFrame(out).round(3).to_string())
