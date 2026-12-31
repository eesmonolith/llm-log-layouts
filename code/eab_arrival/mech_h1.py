"""H1/H2/H3 tables: joins arrival_summary (observed stored bytes), arrival_model (model coverage = byte-weighted fraction of
re-sent bytes whose copy is inside the model scope) and mechanism/scope_direct.csv (direct measurement).
-> results/eab/rev3/mechanism/h1_scope_vs_inflation.csv, h1_fit.csv, h2_workload.csv"""
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival.core import RES  # noqa: E402

A = os.path.join(RES, "arrival")
M = os.path.join(RES, "mechanism")
KEY = ["workload", "tag", "N", "layout", "config", "state"]
DIRECT = {("zstd_stream", "z3_default", "stream"): "z2M", ("zstd_stream", "z3_long27", "stream"): "z128M",
          ("zstd_stream", "z3_long31", "stream"): "z2G", ("parquet", "F16MiB", "files"): "pq16",
          ("parquet", "F128MiB", "files"): "pq128", ("clickhouse", "sidkey", "premerge"): "chb",
          ("clickhouse", "timekey", "premerge"): "tk_soft", ("clickhouse", "timekey", "merged"): "tk_soft",
          ("clickhouse", "timekey", "final"): "tk_soft"}


def main():
    s = pd.read_csv(os.path.join(A, "arrival_summary.csv"))
    mod = pd.read_csv(os.path.join(A, "arrival_model.csv"))
    mod = mod[(mod.view == "api")].dropna(subset=["pred_bytes"])[KEY + ["coverage", "scope_eff", "pred_bytes"]]
    d = pd.read_csv(os.path.join(M, "scope_direct.csv"))
    x = s.merge(mod, on=KEY, how="left").merge(d[["workload", "tag", "N", "resent_frac", "msg_bytes_unique_in_session",
                                                   "resent_bytes", "F_api_over_msg"] + [c for c in d.columns if c.startswith("inscope_")]],
                                               on=["workload", "tag", "N"], how="left")
    x["direct_inscope"] = [r.get("inscope_" + DIRECT[(r["layout"], r["config"], r["state"])]) if (r["layout"], r["config"], r["state"]) in DIRECT else np.nan
                           for r in x.to_dict("records")]
    x["inscope"] = x.direct_inscope.fillna(x.coverage)
    x["inscope_source"] = np.where(x.direct_inscope.notna(), "direct", np.where(x.coverage.notna(), "model_coverage", ""))
    x["miss"] = 1 - x.inscope
    # first-order cost model: stored ~ a * (U + miss * R), a cancels in the ratio; U, R in message bytes of the same stream
    U, R = x.msg_bytes_unique_in_session, x.resent_bytes
    # N = 1 reference of the same cell
    ref = x[x.N == 1].set_index(["workload", "tag", "layout", "config", "state"])["miss"].rename("miss_N1")
    x = x.join(ref, on=["workload", "tag", "layout", "config", "state"])
    x["pred_inflation_UR"] = (U + x.miss * R) / (U + x.miss_N1 * R)
    x["excess_obs"] = x.api_inflation_vs_N1 - 1
    keep = ["workload", "tag", "N", "layout", "config", "state", "api_stored", "api_stored_N1", "api_inflation_vs_N1",
            "msg_inflation_vs_N1", "inscope", "inscope_source", "direct_inscope", "coverage", "scope_eff", "miss", "miss_N1",
            "frac_gap_le_2MiB", "pred_inflation_UR", "resent_frac", "F_api_over_msg"]
    x = x[keep]
    x.to_csv(os.path.join(M, "h1_scope_vs_inflation.csv"), index=False)
    print(len(x), x.inscope_source.value_counts().to_dict())
    # characterise
    rows = []
    def add(name, g):
        g = g.dropna(subset=["inscope", "api_inflation_vs_N1", "pred_inflation_UR"])
        if len(g) < 3:
            return
        m = g.miss - g.miss_N1
        e = g.api_inflation_vs_N1 - 1
        r_all = np.corrcoef(g.miss, g.api_inflation_vs_N1)[0, 1]
        r_d = np.corrcoef(m, e)[0, 1] if m.std() > 0 else np.nan
        slope = float((m * e).sum() / (m * m).sum()) if (m * m).sum() > 0 else np.nan
        ape = (g.pred_inflation_UR / g.api_inflation_vs_N1 - 1).abs()
        rows.append(dict(group=name, n=len(g), pearson_miss_vs_inflation=r_all, pearson_dmiss_vs_excess=r_d,
                         slope_excess_per_dmiss=slope, UR_pred_MAPE=ape.mean(), UR_pred_median_APE=ape.median(),
                         UR_pred_signed_median=(g.pred_inflation_UR / g.api_inflation_vs_N1 - 1).median()))
    add("all (inscope known, N>1)", x[x.N > 1])
    for k, g in x[x.N > 1].groupby("workload"):
        add(f"workload={k}", g)
    for k, g in x[x.N > 1].groupby("layout"):
        add(f"layout={k}", g)
    for k, g in x[x.N > 1].groupby(["layout", "config", "state"]):
        add("cell=" + "/".join(k), g)
    for k, g in x[x.N > 1].groupby(["workload", "layout"]):
        add("wl_layout=" + "/".join(k), g)
    f = pd.DataFrame(rows)
    f.to_csv(os.path.join(M, "h1_fit.csv"), index=False)
    pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
    print(f.round(3).to_string())
    # H2
    h = d[d.N == 1][["workload", "tag", "sessions", "requests", "api_body_bytes", "mean_req_per_session", "mean_msgs_per_session",
                     "resent_frac", "F_api_over_msg", "msg_bytes_unique_in_session", "resent_bytes"]].copy()
    h["mean_req_bytes"] = h.api_body_bytes / h.requests
    h["N_star_2MiB_over_mean_req"] = (2 << 20) / h.mean_req_bytes        # concurrency at which N * mean request size reaches the 2 MiB window
    h["R_over_U"] = h.resent_bytes / h.msg_bytes_unique_in_session
    h["bound_1_plus_R_over_U"] = 1 + h.R_over_U
    mx = x[(x.N > 1)].groupby(["workload", "tag"]).api_inflation_vs_N1.max().rename("max_api_inflation_any_cell")
    mz = x[(x.layout == "zstd_stream") & (x.config == "z3_default") & (x.N == 1000)].set_index(["workload", "tag"])["api_inflation_vs_N1"].rename("zstd_default_N1000_inflation")
    mp = x[(x.layout == "parquet") & (x.config == "F128MiB") & (x.N == 1000)].set_index(["workload", "tag"])["api_inflation_vs_N1"].rename("parquet128_N1000_inflation")
    h = h.join(mx, on=["workload", "tag"]).join(mz, on=["workload", "tag"]).join(mp, on=["workload", "tag"])
    h["zstd_infl_over_bound"] = h.zstd_default_N1000_inflation / h.bound_1_plus_R_over_U
    h.to_csv(os.path.join(M, "h2_workload.csv"), index=False)
    print(h.round(3).T.to_string())


if __name__ == "__main__":
    main()


def theta_fit():
    """one-parameter version of the cost model: stored ~ U + theta * miss * R (theta = cost of an out-of-scope re-sent byte
    relative to a novel byte), fitted per workload on zstd (2 MiB, 128 MiB) + Parquet cells, and on ClickHouse time-key cells"""
    from scipy.optimize import minimize_scalar
    x = pd.read_csv(os.path.join(M, "h1_scope_vs_inflation.csv"))
    d = pd.read_csv(os.path.join(M, "scope_direct.csv"))
    x = x.merge(d[["workload", "tag", "N", "msg_bytes_unique_in_session", "resent_bytes"]], on=["workload", "tag", "N"])
    x = x[(x.layout.isin(["zstd_stream", "parquet"]) & (x.config != "z3_long31")) | ((x.layout == "clickhouse") & (x.config == "timekey"))]
    x = x.dropna(subset=["inscope", "miss_N1"])
    out = []

    def pred(g, th):
        U, R = g.msg_bytes_unique_in_session, g.resent_bytes
        return (U + th * g.miss * R) / (U + th * g.miss_N1 * R)
    for sel, name in [(x.layout.isin(["zstd_stream", "parquet"]), "zstd+parquet"), (x.layout == "clickhouse", "clickhouse_timekey")]:
        for k, g in x[sel & (x.N > 1)].groupby("workload"):
            f = lambda th: np.mean(np.abs(np.log(pred(g, th) / g.api_inflation_vs_N1)))
            r = minimize_scalar(f, bounds=(0.01, 5), method="bounded")
            ape = (pred(g, r.x) / g.api_inflation_vs_N1 - 1).abs()
            out.append(dict(layouts=name, workload=k, n=len(g), theta=r.x, MAPE=ape.mean(), max_APE=ape.max(),
                            MAPE_theta1=(pred(g, 1.0) / g.api_inflation_vs_N1 - 1).abs().mean()))
    o = pd.DataFrame(out)
    o.to_csv(os.path.join(M, "h1_theta_fit.csv"), index=False)
    print(o.round(3).to_string())


if __name__ == "__main__":
    theta_fit()
