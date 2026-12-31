"""rev9 item 1 (W1) analysis: adds the tuned ClickHouse cells (results/eab/rev9/i1_tuned/tuned_cells.csv, dedup: last row per cell/state) to the rev7 matrix (matrix_all.csv) and recomputes
(a) per-window Kendall tau_b between the layout ranking in session (bulk) order and in real arrival order, for layout sets
    distinct8 (rev8 set), distinct8+tuned (8 + tuned CH sess/time ZSTD(3,27), FINAL), distinct8+tuned4 (also tuned ZSTD(3)), stores5 (queryable: Parquet 16/128, CH sess/time default FINAL, PG),
    stores5+tuned (+ tuned CH sess/time ZSTD(3,27)), stores5+tuned4;
(b) Spearman(tau_b, N_a) with 4000-resample bootstrap 95% CI over windows (indep8, all11) per set and view;
(c) pairwise reversals: a pair (A, B) is reversed in a window if sign(MB_A - MB_B) differs between bulk and real order. N_a from rev8/i3_tau/concurrency.csv (N_a_reported).
Tuned = 128 MiB min=max compress block, ZSTD(3, 27) (primary, the rev5 sorted_tuned best cell) or ZSTD(3); states: FINAL (OPTIMIZE FINAL), also merged (background) in the _merged sensitivity sets.
usage: python -I code/eab_rev9/i1_tau.py [--windows indep8|all11] """
import os, sys, itertools
import numpy as np, pandas as pd
from scipy.stats import kendalltau, spearmanr
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); R = os.path.join(ROOT, "results/eab"); OUT = os.path.join(R, "rev9/i1_tuned"); os.makedirs(OUT, exist_ok=True)
INDEP = ["v2d0224", "v2d0128", "v2d0503", "v2d0423", "v2r0125", "v2r0412", "v2r0421", "ohs21"]; ALL = INDEP + ["d0224", "d0128", "ohs22"]
if os.environ.get("I1_TEST_WINS"): INDEP = ALL = os.environ["I1_TEST_WINS"].split(",")   # smoke test on partial data only
M = pd.read_csv(os.path.join(R, "rev7/matrix_all.csv")); Na = pd.read_csv(os.path.join(R, "rev8/i3_tau/concurrency.csv")).set_index("tag").N_a_reported.to_dict()
Tc = pd.read_csv(os.path.join(OUT, "tuned_cells.csv")).drop_duplicates(["tag", "view", "order", "key", "codec", "state"], keep="last")
ST = {"final": "FINAL", "merged": "merged", "premerge": "pre-merge"}; rows = []
for r in Tc.itertuples():
    cz = "ZSTD(3,27)" if "27" in r.codec else "ZSTD(3)"
    rows.append(dict(tag=r.tag, order=r.order, view=r.view, layout=f"CH {'sess' if r.key == 'sess' else 'time'} tuned {cz}, {ST[r.state]}", MB=r.bytes / 1e6))
X = pd.concat([M, pd.DataFrame(rows)], ignore_index=True); X.to_csv(os.path.join(OUT, "matrix_with_tuned.csv"), index=False)
V = {(r.tag, r.view, r.order, r.layout): r.MB for r in X.itertuples()}
have = lambda tag, lay: all((tag, v, o, lay) in V for v in ("req", "msg") for o in ("bulk", "real"))
D8 = ["zstd-3 default (2 MiB)", "zstd-3 long27", "zstd-3 long31", "Parquet 16 MiB", "Parquet 128 MiB", "CH session key, OPTIMIZE FINAL", "CH time key, OPTIMIZE FINAL", "PostgreSQL pglz"]
S5 = ["Parquet 16 MiB", "Parquet 128 MiB", "CH session key, OPTIMIZE FINAL", "CH time key, OPTIMIZE FINAL", "PostgreSQL pglz"]
T27 = ["CH sess tuned ZSTD(3,27), FINAL", "CH time tuned ZSTD(3,27), FINAL"]; T3 = ["CH sess tuned ZSTD(3), FINAL", "CH time tuned ZSTD(3), FINAL"]
M27 = [x.replace("FINAL", "merged") for x in T27]
SETS = {"distinct8": D8, "distinct8+tuned": D8 + T27, "distinct8+tuned4": D8 + T27 + T3, "distinct8+tuned_merged": D8 + M27, "stores5": S5, "stores5+tuned": S5 + T27, "stores5+tuned4": S5 + T27 + T3, "stores5+tuned_merged": S5 + M27,
        "stores5_sessonly_tuned": [x for x in S5 if "time key" not in x] + ["CH sess tuned ZSTD(3,27), FINAL"]}
wins = [t for t in ALL if all(have(t, l) for l in T27 + T3)]; print("windows with all tuned cells:", wins)
trow = []
for sn, S in SETS.items():
    for view in ("req", "msg"):
        for tag in wins:
            b = np.array([V[(tag, view, "bulk", l)] for l in S]); r = np.array([V[(tag, view, "real", l)] for l in S]); tau = kendalltau(b, r)[0]; n = len(S)
            disc = sum(1 for i in range(n) for j in range(i + 1, n) if (b[i] - b[j]) * (r[i] - r[j]) < 0)
            trow.append(dict(set=sn, view=view, tag=tag, N_a=Na[tag], n_layouts=n, kendall_tau_b=round(float(tau), 4), discordant_pairs=disc, pairs=n * (n - 1) // 2, best_bulk=S[int(np.argmin(b))], best_real=S[int(np.argmin(r))]))
T = pd.DataFrame(trow); T.to_csv(os.path.join(OUT, "kendall_tau_per_window_tuned.csv"), index=False)
rng = np.random.default_rng(20261104); B = 4000
def boot(x, y):
    e = spearmanr(x, y)[0]; bs = []
    for _ in range(B):
        i = rng.integers(0, len(x), len(x))
        if len(set(x[i])) < 2 or len(set(y[i])) < 2: continue
        bs.append(spearmanr(x[i], y[i])[0])
    return e, np.nanpercentile(bs, 2.5), np.nanpercentile(bs, 97.5)
c = []
for sn in SETS:
    for view in ("req", "msg"):
        for wn, tags in (("indep8", INDEP), ("all11", ALL)):
            t = T[(T.set == sn) & (T.view == view) & (T.tag.isin(tags))]
            if len(t) < len(tags): continue
            e, lo, hi = boot(t.N_a.values, t.kendall_tau_b.values)
            c.append(dict(set=sn, view=view, windows=wn, n=len(t), spearman_tau_vs_Na=round(e, 3), ci_lo=round(lo, 3), ci_hi=round(hi, 3), tau_median=round(float(t.kendall_tau_b.median()), 3), tau_min=t.kendall_tau_b.min(), tau_max=t.kendall_tau_b.max(),
                          tau_lt_1_windows=int((t.kendall_tau_b < 0.999).sum())))
C = pd.DataFrame(c); C.to_csv(os.path.join(OUT, "kendall_tau_vs_Na_summary_tuned.csv"), index=False); print(C.to_string())
# ---- pairs
ZD, ZL, CSD, CTD, P16, P128, PG = "zstd-3 default (2 MiB)", "zstd-3 long27", "CH session key, OPTIMIZE FINAL", "CH time key, OPTIMIZE FINAL", "Parquet 16 MiB", "Parquet 128 MiB", "PostgreSQL pglz"
PAIRS = [("stream default vs tuned CH sess (3,27)", ZD, "CH sess tuned ZSTD(3,27), FINAL"), ("stream default vs tuned CH sess (3)", ZD, "CH sess tuned ZSTD(3), FINAL"), ("stream default vs default CH sess", ZD, CSD),
         ("stream default vs tuned CH sess (3,27) bg-merged", ZD, "CH sess tuned ZSTD(3,27), merged"), ("stream long27 vs tuned CH sess (3,27)", ZL, "CH sess tuned ZSTD(3,27), FINAL"),
         ("tuned CH sess (3,27) vs Parquet16", "CH sess tuned ZSTD(3,27), FINAL", P16), ("tuned CH sess (3) vs Parquet16", "CH sess tuned ZSTD(3), FINAL", P16), ("tuned CH sess (3,27) vs Parquet128", "CH sess tuned ZSTD(3,27), FINAL", P128),
         ("tuned CH sess (3,27) vs tuned CH time (3,27)", "CH sess tuned ZSTD(3,27), FINAL", "CH time tuned ZSTD(3,27), FINAL"), ("tuned CH sess (3) vs tuned CH time (3)", "CH sess tuned ZSTD(3), FINAL", "CH time tuned ZSTD(3), FINAL"),
         ("tuned CH sess (3,27) vs default CH time", "CH sess tuned ZSTD(3,27), FINAL", CTD), ("tuned CH sess (3,27) vs PostgreSQL", "CH sess tuned ZSTD(3,27), FINAL", PG),
         ("default CH sess vs Parquet16", CSD, P16), ("default CH sess vs default CH time", CSD, CTD), ("default CH sess vs Parquet128", CSD, P128), ("default CH sess vs PostgreSQL", CSD, PG),
         ("Parquet16 vs default CH time", P16, CTD), ("Parquet16 vs PostgreSQL", P16, PG), ("Parquet128 vs default CH time", P128, CTD), ("tuned CH time (3,27) vs Parquet16", "CH time tuned ZSTD(3,27), FINAL", P16),
         ("tuned CH time (3,27) vs default CH sess", "CH time tuned ZSTD(3,27), FINAL", CSD)]
pr = []
for view in ("req", "msg"):
    for name, a, b in PAIRS:
        for wn, tags in (("indep8", INDEP), ("all11", ALL)):
            tg = [t for t in tags if t in wins]
            if len(tg) < len(tags): continue
            rev, a_bulk, a_real, rat_b, rat_r = [], 0, 0, [], []
            for t in tg:
                db = V[(t, view, "bulk", a)] - V[(t, view, "bulk", b)]; dr = V[(t, view, "real", a)] - V[(t, view, "real", b)]
                rev.append((db < 0) != (dr < 0)); a_bulk += db < 0; a_real += dr < 0
                rat_b.append(V[(t, view, "bulk", a)] / V[(t, view, "bulk", b)]); rat_r.append(V[(t, view, "real", a)] / V[(t, view, "real", b)])
            pr.append(dict(view=view, pair=name, A=a, B=b, windows=wn, n=len(tg), reversed_windows=int(sum(rev)), A_smaller_bulk=int(a_bulk), A_smaller_real=int(a_real), ratioAB_bulk_min=round(min(rat_b), 3), ratioAB_bulk_max=round(max(rat_b), 3),
                           ratioAB_real_min=round(min(rat_r), 3), ratioAB_real_max=round(max(rat_r), 3), reversed_tags=",".join(t for t, x in zip(tg, rev) if x)))
P = pd.DataFrame(pr); P.to_csv(os.path.join(OUT, "pair_reversals_tuned.csv"), index=False)
print(P[P.windows == "indep8"][["view", "pair", "n", "reversed_windows", "A_smaller_bulk", "A_smaller_real", "ratioAB_bulk_min", "ratioAB_bulk_max", "ratioAB_real_min", "ratioAB_real_max"]].to_string())
