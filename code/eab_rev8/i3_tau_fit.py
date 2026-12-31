"""rev8 item 3 (W1): (a) per-window Kendall tau between the layout ranking in session (bulk) order and in real arrival order, vs mean active sessions N_a;
(b) log-log fit of inflation vs N_a per layout family with bootstrap CI over windows, and whether N_a or peak concurrency explains inflation better.
Inputs: results/eab/rev7/matrix_all.csv (stored MB per tag, order, view, layout), N_a from rev6 modes.csv / rev7 run_meta.json, peak concurrency recomputed from calls.parquet
(active = sessions started and not finished at each request, the definition of eab_rev4/realorder.py), rev5 replay_swe_agent/replay_inflation.csv (GHCP-gap timed replay of the
swe_agent text, semi-synthetic, measured).  usage: python -I code/eab_rev8/i3_tau_fit.py"""
import os, sys, json, csv
import numpy as np, pandas as pd, pyarrow.parquet as pq
from scipy.stats import kendalltau, spearmanr
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); R = os.path.join(ROOT, "results/eab"); OUT = os.path.join(R, "rev8/i3_tau"); os.makedirs(OUT, exist_ok=True)
FIG = os.path.join(R, "rev8/figs"); os.makedirs(FIG, exist_ok=True)
WL = {"d0224": "exgentic", "d0128": "exgentic", "v2d0224": "exgentic", "v2d0503": "exgentic", "v2d0423": "exgentic", "v2d0128": "exgentic", "v2r0125": "exgentic", "v2r0412": "exgentic",
      "v2r0421": "exgentic", "ohs21": "openhands", "ohs22": "openhands"}
INDEP = ["v2d0224", "v2d0128", "v2d0503", "v2d0423", "v2r0125", "v2r0412", "v2r0421", "ohs21"]   # see i1_overlap: d0224 is contained in v2d0224, d0128 overlaps v2d0128 in 53% of its sessions, ohs22 = same tasks as ohs21
def na_peak(tag):
    c = pq.read_table(os.path.join(ROOT, "processed/eab", WL[tag], tag, "calls.parquet"), columns=["sid", "ts"]).to_pandas()
    g = c.groupby("sid").ts.agg(["min", "max"]); t = np.sort(c.ts.values)
    started = np.searchsorted(np.sort(g["min"].values), t, side="right"); finished = np.searchsorted(np.sort(g["max"].values), t, side="left")
    act = started - finished
    return float(act.mean()), int(act.max()), float(np.median(act)), float(np.mean(np.sort(act)[-max(1, len(act) // 20):]))   # mean, peak, median, mean of top 5%
rep = {}
for tag in WL:
    for p in (f"rev6/real_agent/{tag}/modes.csv",):
        if os.path.exists(os.path.join(R, p)): rep[tag] = float(pd.read_csv(os.path.join(R, p)).mean_active_sessions.iloc[0])
    p = os.path.join(R, f"rev7/matrix/{tag}/run_meta.json")
    if os.path.exists(p): rep[tag] = json.load(open(p))["mean_active"]
rows = []
for tag in WL:
    m, pk, med, top = na_peak(tag); rows.append(dict(tag=tag, N_a_reported=round(rep[tag], 3), N_a_recomputed_calls_ts=round(m, 3), peak_concurrency=pk, median_active=med, top5pct_active=round(top, 2)))
cc = pd.DataFrame(rows); cc.to_csv(os.path.join(OUT, "concurrency.csv"), index=False); print(cc.to_string())
M = pd.read_csv(os.path.join(R, "rev7/matrix_all.csv"))
SETS = {"distinct8": ["zstd-3 default (2 MiB)", "zstd-3 long27", "zstd-3 long31", "Parquet 16 MiB", "Parquet 128 MiB", "CH session key, OPTIMIZE FINAL", "CH time key, OPTIMIZE FINAL", "PostgreSQL pglz"],
        "stores5": ["Parquet 16 MiB", "Parquet 128 MiB", "CH session key, OPTIMIZE FINAL", "CH time key, OPTIMIZE FINAL", "PostgreSQL pglz"],
        "all12": sorted(M.layout.unique())}
def val(tag, view, order, lay): return float(M[(M.tag == tag) & (M.view == view) & (M.order == order) & (M.layout == lay)].MB.iloc[0])
trow = []
for sname, S in SETS.items():
    for view in ("req", "msg"):
        for tag in WL:
            b = np.array([val(tag, view, "bulk", l) for l in S]); r = np.array([val(tag, view, "real", l) for l in S])
            tau, _ = kendalltau(b, r); n = len(S); disc = sum(1 for i in range(n) for j in range(i + 1, n) if (b[i] - b[j]) * (r[i] - r[j]) < 0); tot = n * (n - 1) // 2
            first_b = S[int(np.argmin(b))]; first_r = S[int(np.argmin(r))]
            # decision-relevant pair (paper Sec VI-B): default zstd stream vs session-keyed merged CH
            d = {}
            if "zstd-3 default (2 MiB)" in S and "CH session key, OPTIMIZE FINAL" in S:
                d = dict(default_vs_chsess_bulk=val(tag, view, "bulk", "zstd-3 default (2 MiB)") / val(tag, view, "bulk", "CH session key, OPTIMIZE FINAL"),
                         default_vs_chsess_real=val(tag, view, "real", "zstd-3 default (2 MiB)") / val(tag, view, "real", "CH session key, OPTIMIZE FINAL"))
                d["pair_reversed"] = int((d["default_vs_chsess_bulk"] < 1) != (d["default_vs_chsess_real"] < 1))
            trow.append(dict(set=sname, view=view, tag=tag, N_a=rep[tag], n_layouts=n, kendall_tau_b=round(float(tau), 4), discordant_pairs=disc, pairs=tot, best_bulk=first_b, best_real=first_r, **{k: round(v, 4) for k, v in d.items()}))
T = pd.DataFrame(trow); T.to_csv(os.path.join(OUT, "kendall_tau_per_window.csv"), index=False)
rng = np.random.default_rng(20261103); B = 4000
def boot_corr(x, y, fn):
    n = len(x); est = fn(x, y); bs = []
    for _ in range(B):
        i = rng.integers(0, n, n)
        if len(set(x[i])) < 2 or len(set(y[i])) < 2: continue
        bs.append(fn(x[i], y[i]))
    return est, np.nanpercentile(bs, 2.5), np.nanpercentile(bs, 97.5)
crow = []
for sname in ("distinct8", "stores5"):
    for view in ("req", "msg"):
        for wset, tags in (("all11", list(WL)), ("indep8", INDEP)):
            t = T[(T.set == sname) & (T.view == view) & (T.tag.isin(tags))]; x = t.N_a.values; y = t.kendall_tau_b.values
            e, lo, hi = boot_corr(x, y, lambda a, b: spearmanr(a, b)[0]); crow.append(dict(set=sname, view=view, windows=wset, n=len(t), spearman_tau_vs_Na=round(e, 3), ci_lo=round(lo, 3), ci_hi=round(hi, 3),
                                                                                         tau_min=t.kendall_tau_b.min(), tau_median=round(float(t.kendall_tau_b.median()), 3), pairs_reversed_default_vs_chsess=(int(t.pair_reversed.sum()) if "pair_reversed" in t and sname == "distinct8" else "")))
pd.DataFrame(crow).to_csv(os.path.join(OUT, "kendall_tau_vs_Na_summary.csv"), index=False); print(pd.DataFrame(crow).to_string())
# ------------------------------------------------------------------ (b) inflation fits
FAM = {"zstd default (2 MiB)": "zstd-3 default (2 MiB)", "zstd long27": "zstd-3 long27", "zstd long31": "zstd-3 long31", "Parquet 16 MiB": "Parquet 16 MiB", "Parquet 128 MiB": "Parquet 128 MiB",
       "CH sess pre-merge": "CH session key, pre-merge", "CH sess merged (bg)": "CH session key, merged", "CH sess FINAL": "CH session key, OPTIMIZE FINAL", "CH time pre-merge": "CH time key, pre-merge",
       "CH time merged (bg)": "CH time key, merged", "CH time FINAL": "CH time key, OPTIMIZE FINAL", "PG pglz": "PostgreSQL pglz"}
def infl(tag, view, lay): return val(tag, view, "real", lay) / val(tag, view, "bulk", lay)
cc = cc.set_index("tag"); frows = []
def fit(x, y):      # log y = a + b log x
    A = np.vstack([np.ones_like(x), np.log(x)]).T; coef, *_ = np.linalg.lstsq(A, np.log(y), rcond=None); res = np.log(y) - A @ coef
    ss = ((np.log(y) - np.log(y).mean()) ** 2).sum(); r2 = 1 - (res ** 2).sum() / ss if ss > 0 else np.nan; return coef, r2, res
def loo_rmse(x, y):
    e = []
    for k in range(len(x)):
        m = np.arange(len(x)) != k; c, _, _ = fit(x[m], y[m]); e.append(np.log(y[k]) - (c[0] + c[1] * np.log(x[k])))
    return float(np.sqrt(np.mean(np.square(e))))
for view in ("req", "msg"):
    for fam, lay in FAM.items():
        for wset, tags in (("all11", list(WL)), ("indep8", INDEP)):
            na = np.array([cc.loc[t, "N_a_reported"] for t in tags]); pk = np.array([cc.loc[t, "peak_concurrency"] for t in tags], dtype=float); y = np.array([infl(t, view, lay) for t in tags])
            if np.ptp(y) < 0.03 and y.max() < 1.08:       # flat family (no inflation): report, do not fit slopes
                frows.append(dict(view=view, family=fam, windows=wset, n=len(tags), infl_min=round(y.min(), 3), infl_max=round(y.max(), 3), note="flat (max < 1.08)")); continue
            c1, r1, _ = fit(na, y); c2, r2, _ = fit(pk, y); l1, l2 = loo_rmse(na, y), loo_rmse(pk, y)
            bsb, bsr, bsd, bsp10, bsp30 = [], [], [], [], []
            for _ in range(B):
                i = rng.integers(0, len(tags), len(tags))
                if len(set(na[i])) < 3: continue
                ca, ra, _ = fit(na[i], y[i]); cb, rb, _ = fit(pk[i], y[i]); bsb.append(ca[1]); bsr.append(ra); bsd.append(ra - rb); bsp10.append(np.exp(ca[0] + ca[1] * np.log(10))); bsp30.append(np.exp(ca[0] + ca[1] * np.log(30)))
            sp_na, sp_pk = spearmanr(na, y)[0], spearmanr(pk, y)[0]
            frows.append(dict(view=view, family=fam, windows=wset, n=len(tags), infl_min=round(y.min(), 3), infl_max=round(y.max(), 3), slope_b=round(c1[1], 3), slope_ci_lo=round(np.percentile(bsb, 2.5), 3), slope_ci_hi=round(np.percentile(bsb, 97.5), 3),
                              intercept_a=round(c1[0], 3), R2_Na=round(r1, 3), R2_Na_ci_lo=round(np.percentile(bsr, 2.5), 3), R2_Na_ci_hi=round(np.percentile(bsr, 97.5), 3), R2_peak=round(r2, 3), dR2_Na_minus_peak=round(r1 - r2, 3),
                              dR2_ci_lo=round(np.percentile(bsd, 2.5), 3), dR2_ci_hi=round(np.percentile(bsd, 97.5), 3), loo_rmse_log_Na=round(l1, 3), loo_rmse_log_peak=round(l2, 3), spearman_Na=round(sp_na, 3), spearman_peak=round(sp_pk, 3),
                              pred_infl_at_Na10=round(float(np.exp(c1[0] + c1[1] * np.log(10))), 3), pred10_ci=f"{np.percentile(bsp10, 2.5):.2f}-{np.percentile(bsp10, 97.5):.2f}", pred_infl_at_Na30=round(float(np.exp(c1[0] + c1[1] * np.log(30))), 3), pred30_ci=f"{np.percentile(bsp30, 2.5):.2f}-{np.percentile(bsp30, 97.5):.2f}"))
F = pd.DataFrame(frows); F.to_csv(os.path.join(OUT, "inflation_vs_Na_fits.csv"), index=False); print(F.to_string())
# pooled with the measured GHCP-gap replay (semi-synthetic) for the default zstd request view
rp = pd.read_csv(os.path.join(R, "rev5/replay_swe_agent/replay_inflation.csv"))
RL = {"zstd-3 default (2 MiB)": ("zstd_stream", "z3_default", "stream"), "Parquet 16 MiB": ("parquet", "F16MiB", "files"), "CH time key, OPTIMIZE FINAL": ("clickhouse", "timekey", "final"), "CH session key, OPTIMIZE FINAL": ("clickhouse", "sidkey", "final"), "zstd-3 long27": ("zstd_stream", "z3_long27", "stream")}
prow = []
for lay, (a, b, c) in RL.items():
    for view, vn in (("req", "api"), ("msg", "norm")):
        q = rp[(rp.view == vn) & (rp.layout == a) & (rp.config == b) & (rp.state == c)]
        for _, r in q.iterrows(): prow.append(dict(layout=lay, view=view, label=r.label, N_a=r.mean_active, inflation=round(r.inflation, 3)))
pd.DataFrame(prow).to_csv(os.path.join(OUT, "ghcp_gap_replay_points.csv"), index=False)
pool = []
for view in ("req", "msg"):
    for lay in ("zstd-3 default (2 MiB)", "Parquet 16 MiB", "CH time key, OPTIMIZE FINAL"):
        na = [cc.loc[t, "N_a_reported"] for t in INDEP]; y = [infl(t, view, lay) for t in INDEP]
        for p in prow:
            if p["layout"] == lay and p["view"] == view: na.append(p["N_a"]); y.append(p["inflation"])
        na = np.array(na); y = np.array(y); c1, r1, _ = fit(na, y); bs = []
        for _ in range(B):
            i = rng.integers(0, len(na), len(na));
            if len(set(na[i])) > 2: bs.append(fit(na[i], y[i])[0][1])
        pool.append(dict(view=view, layout=lay, n_points=len(na), slope_b=round(c1[1], 3), ci_lo=round(np.percentile(bs, 2.5), 3), ci_hi=round(np.percentile(bs, 97.5), 3), R2=round(r1, 3), note="indep8 real windows + 3 GHCP-gap replay points (semi-synthetic, measured)"))
pd.DataFrame(pool).to_csv(os.path.join(OUT, "inflation_fit_with_replay.csv"), index=False); print(pd.DataFrame(pool).to_string())
# ------------------------------------------------------------------ figures
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
plt.rcParams.update({"font.size": 7, "axes.labelsize": 7, "legend.fontsize": 6, "xtick.labelsize": 6, "ytick.labelsize": 6, "pdf.fonttype": 42, "axes.linewidth": .6})
OI = ["#0072B2", "#D55E00", "#009E73", "#CC79A7", "#E69F00", "#56B4E9", "#000000"]
fig, ax = plt.subplots(figsize=(3.5, 2.1))
for view, mk, col in (("req", "o", OI[0]), ("msg", "s", OI[1])):
    t = T[(T.set == "distinct8") & (T.view == view)]
    ax.scatter(t.N_a, t.kendall_tau_b, marker=mk, c=col, s=14, label=f"{'request' if view == 'req' else 'message'} view, 8 layouts", edgecolor="k", linewidth=.3)
    for _, r in t[t.tag.isin(["d0224", "v2d0224", "v2r0125", "d0128"])].iterrows(): 
        if view == "req": ax.annotate(r.tag, (r.N_a, r.kendall_tau_b), fontsize=5, xytext=(2, -7), textcoords="offset points")
ax.set_xscale("log"); ax.set_xlabel("mean active sessions $N_a$ (real order)"); ax.set_ylabel("Kendall $\\tau_b$ (bulk vs arrival)"); ax.axhline(1, c="gray", lw=.4); ax.legend(frameon=False, loc="lower left"); ax.set_ylim(None, 1.03)
fig.tight_layout(pad=.3); fig.savefig(os.path.join(FIG, "fig_tau_vs_Na.pdf")); plt.close(fig)
fig, axs = plt.subplots(1, 2, figsize=(3.5, 2.2), sharey=False)
for ax, view in zip(axs, ("req", "msg")):
    for (fam, lay), col, mk in zip([("zstd default", "zstd-3 default (2 MiB)"), ("Parquet 16", "Parquet 16 MiB"), ("CH time FINAL", "CH time key, OPTIMIZE FINAL"), ("CH sess FINAL", "CH session key, OPTIMIZE FINAL"), ("zstd long27", "zstd-3 long27")], OI, "osd^v"):
        x = np.array([cc.loc[t, "N_a_reported"] for t in WL]); y = np.array([infl(t, view, lay) for t in WL]); ax.scatter(x, y, c=col, marker=mk, s=9, label=fam, edgecolor="k", linewidth=.2)
        xs = np.geomspace(2, 35, 20); f = F[(F.view == view) & (F.family == {"zstd default": "zstd default (2 MiB)", "Parquet 16": "Parquet 16 MiB", "CH time FINAL": "CH time FINAL", "CH sess FINAL": "CH sess FINAL", "zstd long27": "zstd long27"}[fam]) & (F.windows == "all11")]
        if len(f) and "slope_b" in f and not np.isnan(f.slope_b.iloc[0]): ax.plot(xs, np.exp(f.intercept_a.iloc[0] + f.slope_b.iloc[0] * np.log(xs)), c=col, lw=.7)
    ax.set_xscale("log"); ax.set_yscale("log"); ax.set_xlabel("$N_a$"); ax.set_title("request view" if view == "req" else "message view", fontsize=7); ax.axhline(1, c="gray", lw=.4)
axs[0].set_ylabel("inflation (real / bulk)"); axs[0].legend(frameon=False, loc="upper left", fontsize=5)
fig.tight_layout(pad=.3); fig.savefig(os.path.join(FIG, "fig_inflation_vs_Na.pdf")); plt.close(fig)
print("done")
