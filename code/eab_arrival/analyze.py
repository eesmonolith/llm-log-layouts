"""Aggregates results/eab/rev3/arrival/*.csv -> arrival_summary.csv, arrival_model_error.csv, arrival_model_summary.csv.
usage: python -I code/eab_arrival/analyze.py [dir with arrival_bytes/stats/model.csv]"""
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival.core import RES  # noqa: E402

D = sys.argv[1] if len(sys.argv) > 1 else os.path.join(RES, "arrival")   # optional dir (rev4 runs); default = rev3
KEY = ["workload", "tag", "N", "N_eff", "layout", "config", "state"]


def main():
    b = pd.read_csv(os.path.join(D, "arrival_bytes.csv"))
    b = b[b["bytes"] > 0]
    st = pd.read_csv(os.path.join(D, "arrival_stats.csv")).drop_duplicates(["workload", "tag", "N"])
    # one row per (workload, N, layout, config, state): bytes of the API view, of the message view, ratio, inflation
    a = b[b.view == "api"].drop(columns=["view"]).rename(columns={"bytes": "api_stored"})
    n = b[b.view == "norm"].drop(columns=["view"]).rename(columns={"bytes": "msg_stored"})
    s = a[KEY + ["api_stored", "api_bytes"]].merge(n[KEY + ["msg_stored"]], on=KEY, how="outer")
    s["api_over_msg"] = s.api_stored / s.msg_stored
    base = s[s.N == 1].set_index(["workload", "tag", "layout", "config", "state"])[["api_stored", "msg_stored"]]
    s = s.join(base, on=["workload", "tag", "layout", "config", "state"], rsuffix="_N1")
    s["api_inflation_vs_N1"] = s.api_stored / s.api_stored_N1
    s["msg_inflation_vs_N1"] = s.msg_stored / s.msg_stored_N1
    s["api_x_logical"] = s.api_bytes / s.api_stored        # compression factor w.r.t. the API view
    s = s.merge(st[["workload", "tag", "N", "mean_active_sessions", "gap_bytes_wp50", "gap_bytes_wp90", "frac_gap_le_2MiB"]],
                on=["workload", "tag", "N"], how="left")
    s = s.sort_values(["workload", "layout", "config", "state", "N"])
    s.to_csv(os.path.join(D, "arrival_summary.csv"), index=False)

    p = pd.read_csv(os.path.join(D, "arrival_model.csv"))
    p = p[p.get("error").isna()] if "error" in p.columns else p
    m = p.merge(b[KEY[:3] + ["view", "layout", "config", "state", "bytes"]] if False else
                b[["workload", "tag", "N", "view", "layout", "config", "state", "bytes"]],
                on=["workload", "tag", "N", "view", "layout", "config", "state"], how="inner")
    m["err"] = m.pred_bytes / m.bytes - 1
    m["err_order_blind"] = m.pred_bulk_bytes / m.bytes - 1
    m["ape"] = m.err.abs()
    m["ape_order_blind"] = m.err_order_blind.abs()
    # effect of interleaving: observed vs predicted inflation relative to N = 1
    b1 = m[m.N == 1].set_index(["workload", "tag", "view", "layout", "config", "state"])[["bytes", "pred_bytes"]]
    m = m.join(b1, on=["workload", "tag", "view", "layout", "config", "state"], rsuffix="_N1")
    m["obs_inflation"] = m.bytes / m.bytes_N1
    m["pred_inflation"] = m.pred_bytes / m.pred_bytes_N1
    m["inflation_err"] = m.pred_inflation / m.obs_inflation - 1
    cols = ["workload", "tag", "N", "N_eff", "view", "layout", "config", "state", "features_order", "bytes", "pred_bytes",
            "err", "pred_bulk_bytes", "err_order_blind", "obs_inflation", "pred_inflation", "inflation_err",
            "coverage", "scope_eff"]
    m = m.sort_values(["workload", "layout", "config", "state", "view", "N"])
    m[cols].to_csv(os.path.join(D, "arrival_model_error.csv"), index=False)

    def agg(g):
        gi = g[g.N > 1]
        return pd.Series({"n": len(g), "MAPE": g.ape.mean(), "median_APE": g.ape.median(), "max_APE": g.ape.max(),
                          "signed_median": g.err.median(),
                          "MAPE_order_blind": g.ape_order_blind.mean(),
                          "n_N>1": len(gi), "MAPE_N>1": gi.ape.mean() if len(gi) else np.nan,
                          "MAPE_order_blind_N>1": gi.ape_order_blind.mean() if len(gi) else np.nan,
                          "inflation_MAPE_N>1": gi.inflation_err.abs().mean() if len(gi) else np.nan})
    out = []
    for name, g in [("all", m)] + [(f"layout={k}", g) for k, g in m.groupby("layout")] + \
            [(f"workload={k[0]}/{k[1]}", g) for k, g in m.groupby(["workload", "tag"])] + [(f"workload={k}", g) for k, g in m.groupby("workload")] + \
            [(f"layout={k[0]}/view={k[1]}", g) for k, g in m.groupby(["layout", "view"])]:
        r = agg(g)
        r["group"] = name
        out.append(r)
    pd.DataFrame(out).set_index("group").to_csv(os.path.join(D, "arrival_model_summary.csv"))
    pd.set_option("display.width", 250)
    print(pd.DataFrame(out).set_index("group").round(3).to_string())


if __name__ == "__main__":
    main()
