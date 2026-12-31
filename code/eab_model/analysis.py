"""Decision rule (API view vs normalized view) and figures, from results/eab_model/predictions.csv.

Rules, all evaluated leave-one-workload-out on (API cell, normalized cell) pairs that share engine, codec level
and scope parameters; truth = observed API bytes <= (1 + X) * observed normalized bytes:
  R_model     API is acceptable iff the model's LOWO prediction gives api/norm <= 1 + X
  R_deficit   fit-free: uncovered repeated bytes per novel byte, (1 - coverage) * R / U <= X
  R_quantile  API is acceptable iff effective scope >= k * d90 (byte-weighted p90 copy distance of the API
              stream); k is chosen on the training workloads (grid), applied to the held-out workload
Run: python -m eab_model.analysis
"""
from __future__ import annotations

import json
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.ticker  # noqa: E402,F401
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from eab_model.streams import OUT_RES  # noqa: E402

FIG = os.path.join(OUT_RES, "figs")
KEY = ["workload", "tag", "source", "family", "level", "ldm", "scope_kind", "scope_bytes", "param", "system_fam"]
KGRID = [0.25, 0.5, 1, 1.5, 2, 3, 4, 6, 8, 12, 16, 32, 64, 128, 256, 1024]


def pairs(p):
    p = p.copy()
    p["system_fam"] = p["system"].fillna("").str.replace("_api", "").str.replace("_norm", "")
    for c in KEY:
        p[c] = p[c].fillna(-1 if p[c].dtype != object else "")
    a = p[p["view"] == "api"].set_index(KEY)
    n = p[p["view"] == "norm"].set_index(KEY)
    j = a.join(n, lsuffix="_a", rsuffix="_n", how="inner").reset_index()
    j["r_obs"] = j["bytes_total_a"] / j["bytes_total_n"]
    j["r_pred"] = j["pred_lowo_a"] / j["pred_lowo_n"]
    j["deficit"] = (1 - j["coverage_a"].clip(0, 1)) * j["R_a"] / j["U_a"]
    j["F"] = j["S_a"] / j["U_a"]
    prm = json.load(open(os.path.join(OUT_RES, "model_params.json")))["lowo"]
    cblk = j["workload"].map(lambda w: prm[w]["c_blk"])
    zf = j["family"].isin(["zstd_stream", "zstd_block", "clickhouse", "parquet_arrow", "parquet_duckdb"])
    j["kappa"] = np.where(zf, cblk / (128 * 1024 * j["rho_a"]), 0.0)
    lam = [prm[w]["lam"].get(f"L{int(l)}_ldm{int(d) if d != -1 else 1}", 1.0) if f == "zstd_stream" else 1.0
           for w, f, l, d in zip(j["workload"], j["family"], j["level"], j["ldm"])]
    neff = (np.array(lam) * j["lat_a"] + (1 - np.array(lam)) * j["ren_a"]) / j["rho_a"]
    j["coverage_eff"] = np.where(j["R_a"] > 0, 1 - (neff - j["U_a"]) / j["R_a"], 1.0)
    j["closed"] = (1 - j["coverage_eff"].clip(0, 1)) * (j["F"] - 1) + j["kappa"] * j["F"]
    return j


def eval_rules(j, X):
    truth = j["r_obs"] <= 1 + X
    out = {}
    pred_q = np.zeros(len(j), dtype=bool)
    ks = {}
    for w in j["workload"].unique():
        tr, te = j["workload"] != w, j["workload"] == w
        best = max(KGRID, key=lambda k: ((j.loc[tr, "scope_eff_a"] >= k * j.loc[tr, "dq90_a"]) == truth[tr]).mean())
        ks[w] = best
        pred_q[te.to_numpy()] = (j.loc[te, "scope_eff_a"] >= best * j.loc[te, "dq90_a"]).to_numpy()
    pred_q = pd.Series(pred_q, index=j.index)
    for name, pr in (("R_model", j["r_pred"] <= 1 + X), ("R_closed", j["closed"] <= X),
                     ("R_deficit", j["deficit"] <= X), ("R_quantile", pred_q)):
        tp = int((pr & truth).sum()); fp = int((pr & ~truth).sum()); fn = int((~pr & truth).sum())
        out[name] = dict(accuracy=float((pr == truth).mean()), tp=tp, fp=fp, fn=fn, tn=int((~pr & ~truth).sum()),
                         precision_api_ok=tp / max(tp + fp, 1), recall_api_ok=tp / max(tp + fn, 1),
                         r_obs_when_ok_p50=float(j.loc[pr, "r_obs"].median()) if pr.any() else None,
                         r_obs_when_ok_max=float(j.loc[pr, "r_obs"].max()) if pr.any() else None,
                         per_workload_acc={w: float((pr[j.workload == w] == truth[j.workload == w]).mean())
                                           for w in sorted(j.workload.unique())})
    out["R_quantile"]["k_lowo"] = ks
    out["n_pairs"] = int(len(j))
    out["base_rate_api_ok"] = float(truth.mean())
    return out


COL = {"zstd_stream": "#1f77b4", "zstd_block": "#17becf", "clickhouse": "#d62728", "parquet_arrow": "#2ca02c",
       "parquet_duckdb": "#98df8a", "pg": "#9467bd", "value": "#c5b0d5"}
LAB = {"zstd_stream": "zstd stream", "zstd_block": "zstd blocks", "clickhouse": "ClickHouse",
       "parquet_arrow": "Parquet (Arrow)", "parquet_duckdb": "Parquet (DuckDB)", "pg": "PostgreSQL",
       "value": "per value"}


def fig_scatter(p, path, matrix_only=False):
    plt.rcParams.update({"font.size": 7, "axes.linewidth": 0.5, "pdf.fonttype": 42, "ps.fonttype": 42})
    fig, ax = plt.subplots(figsize=(3.5, 3.0))
    q = p[p["source"] == "matrix"] if matrix_only else p
    for fam, g in q.groupby("family"):
        mk = np.where(g["view"] == "api", "o", "s")
        for m in ("o", "s"):
            gg = g[mk == m]
            ax.scatter(gg["bytes_total"] / 1e6, gg["pred_lowo"] / 1e6, s=6 if not matrix_only else 12, marker=m,
                       facecolor="none" if m == "s" else COL[fam], edgecolor=COL[fam], linewidth=0.5,
                       alpha=0.8, label=LAB[fam] if m == "o" else None)
    lo, hi = q["bytes_total"].min() / 1e6 * 0.7, q["bytes_total"].max() / 1e6 * 1.4
    xs = np.array([lo, hi])
    ax.plot(xs, xs, "k-", lw=0.5)
    ax.plot(xs, xs * 1.25, "k:", lw=0.4)
    ax.plot(xs, xs / 1.25, "k:", lw=0.4)
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_xlim(lo, hi); ax.set_ylim(lo, hi)
    ax.set_xlabel("observed stored size (MB)")
    ax.set_ylabel("predicted size, leave-one-workload-out (MB)")
    ax.legend(frameon=False, fontsize=6, loc="upper left", handletextpad=0.2, markerscale=1.5)
    ape = np.abs(q["pred_lowo"] / q["bytes_total"] - 1)
    from scipy.stats import spearmanr
    ax.text(0.98, 0.03, f"n={len(q)}  MAPE={ape.mean():.1%}\nSpearman={spearmanr(q['bytes_total'], q['pred_lowo'])[0]:.3f}"
            "\nfilled: API view, open: normalized", transform=ax.transAxes, ha="right", va="bottom", fontsize=6)
    fig.tight_layout(pad=0.3)
    fig.savefig(path)
    plt.close(fig)


def fig_window(p, path, workloads):
    plt.rcParams.update({"font.size": 7, "axes.linewidth": 0.5, "pdf.fonttype": 42})
    fig, axs = plt.subplots(1, len(workloads), figsize=(3.5, 1.6), sharey=False)
    for ax, w in zip(axs, workloads):
        g = p[(p["family"] == "zstd_stream") & (p["workload"] == w) & (p["tag"] == "smoke") &
              (p["source"] == "sweep") & (p["ldm"].fillna(1) == 1)].copy()
        g["wlog"] = np.log2(g["scope_bytes"]).round().astype(int)
        for (view, lv), gg in g.groupby(["view", "level"]):
            gg = gg.sort_values("wlog")
            c = "#d62728" if view == "api" else "#1f77b4"
            ls = "-" if lv == 3 else "--"
            ax.plot(gg["wlog"], gg["pred_lowo"] / 1e6, ls, color=c, lw=0.8)
            ax.plot(gg["wlog"], gg["bytes_total"] / 1e6, "o" if lv == 3 else "^", ms=2.2, color=c, mfc="none", mew=0.5)
        ax.set_yscale("log")
        ax.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
        ax.yaxis.set_major_formatter(matplotlib.ticker.FormatStrFormatter("%g"))
        ax.yaxis.set_major_locator(matplotlib.ticker.LogLocator(subs=(1, 2, 5)))
        ax.set_title(w.replace("_", "-"), fontsize=7, pad=2)
        ax.set_xticks([17, 21, 25, 29])
        ax.set_xlabel("window log")
        ax.tick_params(labelsize=6, pad=1)
        d90 = g["dq90"].dropna()
    axs[0].set_ylabel("stored MB")
    from matplotlib.lines import Line2D
    h = [Line2D([], [], color="#d62728", lw=0.8, label="API"), Line2D([], [], color="#1f77b4", lw=0.8, label="normalized"),
         Line2D([], [], color="k", lw=0.8, ls="-", label="zstd-3"), Line2D([], [], color="k", lw=0.8, ls="--", label="zstd-19"),
         Line2D([], [], color="k", marker="o", ls="none", mfc="none", ms=2.5, label="observed")]
    fig.legend(handles=h, loc="upper center", ncol=5, frameon=False, fontsize=5.5, bbox_to_anchor=(0.5, 1.02),
               handlelength=1.5, columnspacing=0.8)
    fig.tight_layout(pad=0.3, rect=(0, 0, 1, 0.9))
    fig.savefig(path)
    plt.close(fig)


def fig_block(p, path, workloads):
    """bytes vs block/page size for ClickHouse, ideal zstd blocks and Parquet pages (API view, level 3)"""
    plt.rcParams.update({"font.size": 7, "axes.linewidth": 0.5, "pdf.fonttype": 42})
    fig, axs = plt.subplots(1, len(workloads), figsize=(3.5, 1.6))
    for ax, w in zip(axs, workloads):
        for fam, sk, c in (("zstd_block", "block", "#17becf"), ("clickhouse", "max_block", "#d62728"),
                           ("parquet_arrow", "page", "#2ca02c")):
            g = p[(p["family"] == fam) & (p["workload"] == w) & (p["scope_kind"] == sk) & (p["level"] == 3) &
                  (p["view"] == "api") & (p["tag"] == "smoke") & (p["source"] == "sweep")].sort_values("scope_bytes")
            x = np.log2(g["scope_bytes"])
            ax.plot(x, g["pred_lowo"] / 1e6, "-", color=c, lw=0.8, label=LAB[fam])
            ax.plot(x, g["bytes_total"] / 1e6, "o", ms=2.2, color=c, mfc="none", mew=0.5)
        ax.set_yscale("log"); ax.set_title(w.replace("_", "-"), fontsize=7, pad=2)
        ax.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
        ax.yaxis.set_major_formatter(matplotlib.ticker.FormatStrFormatter("%g"))
        ax.yaxis.set_major_locator(matplotlib.ticker.LogLocator(subs=(1, 2, 5)))
        ax.tick_params(labelsize=6, pad=1)
    axs[0].set_ylabel("stored MB (API view)")
    axs[1].set_xlabel("log2 of block / page / max_compress_block_size (bytes), zstd-3")
    axs[0].legend(frameon=False, fontsize=5.5, loc="upper right")
    fig.tight_layout(pad=0.3)
    fig.savefig(path)
    plt.close(fig)


def main():
    os.makedirs(FIG, exist_ok=True)
    p = pd.read_csv(os.path.join(OUT_RES, "predictions.csv"))
    j = pairs(p)
    rules = {f"X={x}": eval_rules(j, x) for x in (0.10, 0.25)}
    with open(os.path.join(OUT_RES, "decision_rule.json"), "w") as fh:
        json.dump(rules, fh, indent=1)
    j[["workload", "tag", "source", "family", "level", "ldm", "scope_kind", "scope_bytes", "param", "system_fam",
       "bytes_total_a", "bytes_total_n", "r_obs", "r_pred", "coverage_a", "coverage_eff", "F", "kappa", "closed", "deficit", "scope_eff_a", "dq90_a",
       "dq99_a"]].to_csv(os.path.join(OUT_RES, "decision_pairs.csv"), index=False)
    for x, r in rules.items():
        print(x, "pairs", r["n_pairs"], "base", round(r["base_rate_api_ok"], 3))
        for k in ("R_model", "R_closed", "R_deficit", "R_quantile"):
            v = r[k]
            print(f"  {k:10s} acc={v['accuracy']:.3f} prec={v['precision_api_ok']:.3f} rec={v['recall_api_ok']:.3f} "
                  f"r_obs|ok p50={v['r_obs_when_ok_p50']} max={v['r_obs_when_ok_max']}")
        print("  k_lowo", r["R_quantile"]["k_lowo"])
    fig_scatter(p, os.path.join(FIG, "pred_vs_obs.pdf"))
    fig_scatter(p, os.path.join(FIG, "pred_vs_obs_matrix.pdf"), matrix_only=True)
    fig_window(p, os.path.join(FIG, "bytes_vs_window.pdf"), ["swe_rebench", "wildchat", "nemotron"])
    fig_block(p, os.path.join(FIG, "bytes_vs_block.pdf"), ["swe_rebench", "wildchat", "nemotron"])


if __name__ == "__main__":
    main()
