"""rev9 item 1: per-window table (MB, FINAL state) of stream default, stream long27, default CH sess, tuned CH sess (3) and (3,27), tuned CH time (3,27); bulk and real order, both views.
Output results/eab/rev9/i1_tuned/headline_table.csv. usage: python -I code/eab_rev9/i1_table.py"""
import os, pandas as pd
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); O = os.path.join(ROOT, "results/eab/rev9/i1_tuned")
X = pd.read_csv(os.path.join(O, "matrix_with_tuned.csv"))
L = {"stream_default": "zstd-3 default (2 MiB)", "stream_long27": "zstd-3 long27", "parquet16": "Parquet 16 MiB", "chsess_default": "CH session key, OPTIMIZE FINAL", "chtime_default": "CH time key, OPTIMIZE FINAL",
     "chsess_tuned_z3": "CH sess tuned ZSTD(3), FINAL", "chsess_tuned_z327": "CH sess tuned ZSTD(3,27), FINAL", "chtime_tuned_z327": "CH time tuned ZSTD(3,27), FINAL"}
INDEP = ["v2d0224", "v2d0128", "v2d0503", "v2d0423", "v2r0125", "v2r0412", "v2r0421", "ohs21"]; rows = []
for view in ("req", "msg"):
    for t in INDEP:
        for o in ("bulk", "real"):
            r = dict(view=view, tag=t, order=o)
            for k, l in L.items(): r[k] = float(X[(X.tag == t) & (X.view == view) & (X.order == o) & (X.layout == l)].MB.iloc[0])
            r["stream_default_over_chsess_tuned_z327"] = round(r["stream_default"] / r["chsess_tuned_z327"], 2); r["stream_default_over_chsess_default"] = round(r["stream_default"] / r["chsess_default"], 2)
            r["chsess_default_over_tuned_z327"] = round(r["chsess_default"] / r["chsess_tuned_z327"], 2); rows.append(r)
T = pd.DataFrame(rows); T.to_csv(os.path.join(O, "headline_table.csv"), index=False)
pd.set_option("display.width", 250); print(T.round(2).to_string())
