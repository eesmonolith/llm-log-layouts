"""H6: decompose the residual model error. Reads arrival_model_error.csv (fixed join), arrival_bytes.csv (n_parts), scope_dist_hist.csv,
h1_theta_fit.csv. Per cell: observed premerge/final byte ratio and parts (cause a), mass of re-sent bytes within a factor 2 of the
scope (cause b), and the error that a one-parameter cost of out-of-scope re-sent bytes would remove (cause c).
-> results/eab/rev3/mechanism/h6_top20_errors.csv, h6_error_by_cause.csv"""
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival.core import RES  # noqa: E402

A, M = os.path.join(RES, "arrival"), os.path.join(RES, "mechanism")


def main():
    e = pd.read_csv(os.path.join(A, "arrival_model_error.csv"))
    e["ape"] = e.err.abs()
    b = pd.read_csv(os.path.join(A, "arrival_bytes.csv"))
    b = b[b.bytes > 0]
    k = ["workload", "tag", "N", "view", "layout", "config"]
    ch = b[b.layout == "clickhouse"]
    fin = ch[ch.state == "final"].set_index(k).bytes.rename("bytes_final")
    pre = ch[ch.state == "premerge"].set_index(k + ["state"])[["n_parts", "n_inserts", "bytes"]]
    e = e.join(fin, on=k)
    e = e.merge(ch[ch.state == "premerge"][k + ["n_parts", "n_inserts"]], on=k, how="left")
    e.loc[e.state != "premerge", ["n_parts", "n_inserts"]] = np.nan
    e["premerge_over_final_obs"] = np.where((e.layout == "clickhouse") & (e.state == "premerge"), e.bytes / e.bytes_final, np.nan)
    e["pred_over_obs"] = e.pred_bytes / e.bytes
    # boundary mass
    h = pd.read_csv(os.path.join(M, "scope_dist_hist.csv"))
    tot = h.groupby(["workload", "tag", "N"]).resent_bytes.sum().rename("tot")
    def bmass(r):
        W = r["scope_eff"]
        if not W or W != W:
            return np.nan
        lo = int(np.log2(W)) - 1
        g = h[(h.workload == r["workload"]) & (h.tag == r["tag"]) & (h.N == r["N"]) & h.log2_d_bin.isin([lo, lo + 1])]
        return g.resent_bytes.sum() / tot[(r["workload"], r["tag"], r["N"])]
    e["boundary_mass_within_2x_of_scope"] = [bmass(r) for r in e.to_dict("records")]
    th = pd.read_csv(os.path.join(M, "h1_theta_fit.csv"))
    thc = th[th.layouts == "clickhouse_timekey"].set_index("workload").theta
    e["theta_ch_timekey"] = [thc.get(r["workload"], np.nan) if (r["layout"] == "clickhouse" and r["config"] == "timekey") else np.nan for r in e.to_dict("records")]

    def cause(r):
        if r.layout == "clickhouse" and r.state == "premerge" and r.err < -0.2:
            return "a_premerge_small_parts(model underpredicts)"
        if r.layout == "clickhouse" and r["view"] == "api" and r.err > 0.2:
            return "c_outscope_bytes_cheaper_than_novel(model overpredicts)"
        if r.boundary_mass_within_2x_of_scope == r.boundary_mass_within_2x_of_scope and r.boundary_mass_within_2x_of_scope > 0.2 and r.layout != "clickhouse":
            return "b_boundary"
        return "d_other"
    e["cause"] = e.apply(cause, axis=1)
    top = e.sort_values("ape", ascending=False).head(20)
    cols = ["workload", "N", "view", "layout", "config", "state", "bytes", "pred_bytes", "err", "err_order_blind", "coverage", "n_parts",
            "n_inserts", "premerge_over_final_obs", "pred_over_obs", "boundary_mass_within_2x_of_scope", "theta_ch_timekey", "cause"]
    top[cols].to_csv(os.path.join(M, "h6_top20_errors.csv"), index=False)
    pd.set_option("display.width", 300); pd.set_option("display.max_columns", 40)
    print(top[cols].round(3).to_string())
    # population view
    rows = []
    for name, g in [("all", e), ("CH premerge", e[(e.layout == "clickhouse") & (e.state == "premerge")]),
                    ("CH merged+final", e[(e.layout == "clickhouse") & (e.state != "premerge")]),
                    ("CH premerge api", e[(e.layout == "clickhouse") & (e.state == "premerge") & (e.view == "api")]),
                    ("CH premerge norm", e[(e.layout == "clickhouse") & (e.state == "premerge") & (e.view == "norm")]),
                    ("CH timekey merged+final api", e[(e.layout == "clickhouse") & (e.config == "timekey") & (e.state != "premerge") & (e.view == "api")]),
                    ("zstd+parquet", e[e.layout.isin(["zstd_stream", "parquet"])]), ("PG", e[e.layout == "postgresql"])]:
        rows.append(dict(group=name, n=len(g), MAPE=g.ape.mean(), median=g.ape.median(), signed_median=g.err.median()))
    # error vs boundary mass among window layouts
    w = e[e.layout.isin(["zstd_stream", "parquet"]) & (e.config != "z3_long31") & (e.N > 1)].dropna(subset=["boundary_mass_within_2x_of_scope"])
    w2 = e[(e.layout == "clickhouse") & (e.state != "premerge") & (e.N > 1)].dropna(subset=["boundary_mass_within_2x_of_scope"])
    for name, g in (("window layouts N>1", w), ("CH merged/final N>1", w2)):
        rows.append(dict(group=f"corr(APE, boundary mass) {name}", n=len(g),
                         MAPE=np.corrcoef(g.ape, g.boundary_mass_within_2x_of_scope)[0, 1] if len(g) > 2 else np.nan))
    cc = e.sort_values("ape", ascending=False).head(20).cause.value_counts()
    for kk, v in cc.items():
        rows.append(dict(group=f"top20 cause {kk}", n=int(v)))
    o = pd.DataFrame(rows)
    o.to_csv(os.path.join(M, "h6_error_by_cause.csv"), index=False)
    print(o.round(3).to_string())
    # premerge detail
    pm = e[(e.layout == "clickhouse") & (e.state == "premerge")]
    print(pm.groupby(["workload", "view", "config"])[["n_parts", "premerge_over_final_obs", "pred_over_obs", "ape"]].mean().round(3).to_string())


main()
