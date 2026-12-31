"""Design-4 re-evaluation of the keep-or-normalize rule ((internal design note, not published) Section 3; review W8).
Existing measurements only (no codec run, no DB server):
  cells   rev3 arrival (synthetic slots; wildchat full3g_v2 taken from rev4 arrival_wildchat3g_all, which adds CH/PG),
          rev4 arrival_swe_agent3g (synthetic slots, never seen when the rule was designed),
          rev4 real/arrival_summary.csv (real-timestamp order N=0, folded orders N<0, matched synthetic N>1);
  r1      sampled bulk-order ratio from rev4 r1_sample.csv (1%, 2%, 5% session samples; draws);
  scope   per-order in-scope fractions from design4_scope.py (scope_cells.csv: one-pass and closed forms).
Label: observed request/message stored ratio of the cell <= 1+X ("keep the request view").
Rule:  keep iff r1_hat * (U + theta (1-c_N) R) / (U + theta (1-c_1) R) <= 1+X   (c = in-scope fraction of the layout).
r1 sampling: r1_sample.csv measured r1 only for zstd-3 default and --long=31 streams on four workloads. For a cell we use
  factor = r1_sample / r1_full of the same draw (default-window factor for every layout except --long=27/31, which use
  the long31 factor) and r1_hat = factor * r1_full(cell). Cells of a workload other than the sampled tag take the
  factor of the sampled tag of the same source (column r1_source = measured | transferred). swe_rebench has no 1%/2%
  samples (300 sessions); its 5% draws are used for every fraction (flagged).
usage: python -I code/eab_arrival/design4_rules.py <outdir>   (needs <outdir>/scope_cells.csv)
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab.common import ROOT  # noqa: E402

MIB = 1 << 20
EAB = os.path.join(ROOT, "results", "eab")
SAMPLED_TAG = {"studychat": "full_pop", "swe_agent": "full3g_r4", "swe_rebench": "full3g_v2", "wildchat": "full3g_v2"}
FRACS = (0.01, 0.02, 0.05)
NDRAW = 10
THETAS = np.round(np.arange(0.10, 1.2001, 0.05), 2)


def load_cells():
    a = pd.read_csv(os.path.join(EAB, "rev3", "arrival", "arrival_summary.csv"))
    a = a[~((a.workload == "wildchat") & (a.tag == "full3g_v2"))]
    b = pd.read_csv(os.path.join(EAB, "rev4", "arrival_wildchat3g_all", "arrival_summary.csv"))
    c = pd.read_csv(os.path.join(EAB, "rev4", "arrival_swe_agent3g", "arrival_summary.csv"))
    syn = pd.concat([a, b, c], ignore_index=True)
    syn["set"] = "synthetic"
    syn["mode"] = "synthetic"
    r = pd.read_csv(os.path.join(EAB, "rev4", "real", "arrival_summary.csv"))
    modes = pd.read_csv(os.path.join(EAB, "rev4", "real", "modes.csv"))
    lab = {(m.workload, m.tag, int(m.N_code)): m.label for m in modes.itertuples()}
    r["mode"] = [lab.get((w, t, int(n)), "synthetic_matched" if n > 1 else "bulk")
                 for w, t, n in zip(r.workload, r.tag, r.N)]
    r["mode"] = r["mode"].str.replace("fold_", "fold_", regex=False)
    r["set"] = np.where(r.N == 0, "real", np.where(r.N < 0, "folded", np.where(r.N > 1, "synthetic_matched", "bulk")))
    cells = pd.concat([syn, r], ignore_index=True)
    cells = cells[cells.N != 1].copy()
    cells["group"] = cells.workload
    cells["r1_full"] = cells.api_stored_N1 / cells.msg_stored_N1
    return cells.reset_index(drop=True)


def attach_scope(cells, sc):
    sc = sc.copy()
    key = lambda w, t, m, n: (w, t, m, int(n))
    idx = {key(r.workload, r.tag, r.mode, r.N_code): r for r in sc.itertuples()}
    bulk = {(r.workload, r.tag): r for r in sc.itertuples() if int(r.N_code) == 1}
    out = []
    for c in cells.itertuples():
        mode = c.mode if c.set != "synthetic" else "synthetic"
        if c.set == "synthetic_matched":
            mode = "synthetic_matched"
        s = idx[key(c.workload, c.tag, mode, c.N)]
        s1 = bulk[(c.workload, c.tag)]
        out.append((s, s1))
    return out


def inscope(lay, cfg, state, s, use):
    """in-scope fraction for one layout given a scope row s; None = order-independent layout"""
    if lay == "zstd_stream":
        if cfg == "z3_default":
            return getattr(s, "onepass_w2M" if use == "onepass" else "cfdet_w2M_Na")
        if cfg == "z3_long27":
            return getattr(s, "onepass_w128M" if use == "onepass" else "cfdet_w128M_Na")
        return 1.0
    if lay == "parquet":
        return getattr(s, "onepass_w2M" if use == "onepass" else "cfdet_w2M_Na")
    if lay == "clickhouse" and cfg == "timekey":
        return getattr(s, "onepass_tk_soft" if use == "onepass" else "cfexp_b1M_Na")
    if lay == "clickhouse" and cfg == "sidkey" and state == "premerge":
        # parts = insert batches of <= 4 MiB in arrival order, sorted inside (linear block form, both modes)
        return max(0.0, 1 - (s.dbar0_w + (s.Na - 1) * s.mbar) / (4 * MIB))
    return None


def law_factor(cells, pairs, use, theta):
    f = np.ones(len(cells))
    for i, (c, (s, s1)) in enumerate(zip(cells.itertuples(), pairs)):
        cN = inscope(c.layout, c.config, c.state, s, use)
        if cN is None:
            continue
        c1 = inscope(c.layout, c.config, c.state, s1, use)
        U, R = s.U, s.R
        f[i] = (U + theta * (1 - cN) * R) / (U + theta * (1 - c1) * R)
    return f


def r1_factors(cells):
    """dict (frac, draw) -> array of r1_hat/r1_full per cell, and the r1_source column"""
    rs = pd.read_csv(os.path.join(EAB, "rev4", "r1_sample.csv"))
    full = {(r.workload, r.tag): r for r in rs[rs.frac == 1.0].itertuples()}
    src = np.where([(w, t) == (w, SAMPLED_TAG.get(w)) and lay == "zstd_stream" and cfg in ("z3_default", "z3_long31")
                    for w, t, lay, cfg in zip(cells.workload, cells.tag, cells.layout, cells.config)],
                   "measured", "transferred")
    out = {}
    for f in FRACS:
        for d in range(NDRAW):
            fac = np.ones(len(cells))
            for i, c in enumerate(cells.itertuples()):
                st = SAMPLED_TAG[c.workload]
                ff = f if c.workload != "swe_rebench" else 0.05
                x = rs[(rs.workload == c.workload) & (rs.tag == st) & (np.isclose(rs.frac, ff)) & (rs.draw == d)]
                col = "r1_z3_long31" if c.config in ("z3_long27", "z3_long31") else "r1_z3_default"
                fac[i] = float(x[col].iloc[0]) / getattr(full[(c.workload, st)], col)
            out[(f, d)] = fac
    return out, src


def metrics(y, yhat, ratio, X):
    y, yhat = np.asarray(y, bool), np.asarray(yhat, bool)
    tp = int((y & yhat).sum()); fp = int((~y & yhat).sum()); fn = int((y & ~yhat).sum()); tn = int((~y & ~yhat).sum())
    tpr = tp / (tp + fn) if tp + fn else float("nan")
    tnr = tn / (tn + fp) if tn + fp else float("nan")
    kept = np.asarray(ratio)[yhat]
    return dict(n=len(y), positives=int(y.sum()), acc=float((y == yhat).mean()),
                bal_acc=float(np.nanmean([tpr, tnr])) if not (np.isnan(tpr) and np.isnan(tnr)) else float("nan"),
                false_accepts=fp, false_rejects=fn, kept=int(yhat.sum()),
                worst_kept_ratio=float(kept.max()) if len(kept) else float("nan"))


def fit_theta(y, r1, lawf_by_theta, X):
    best, bt = -1, 1.0
    for th in THETAS:
        yhat = r1 * lawf_by_theta[th] <= 1 + X
        m = metrics(y, yhat, np.ones(len(y)), X)
        score = m["bal_acc"] if not np.isnan(m["bal_acc"]) else m["acc"]
        if score > best + 1e-12 or (abs(score - best) <= 1e-12 and th > bt):
            best, bt = score, th
    return bt


def main(outdir):
    cells = load_cells()
    sc = pd.read_csv(os.path.join(outdir, "scope_cells.csv"))
    pairs = attach_scope(cells, sc)
    law = {u: law_factor(cells, pairs, u, 1.0) for u in ("onepass", "closed")}
    law_th = {th: law_factor(cells, pairs, "onepass", th) for th in THETAS}
    fac, src = r1_factors(cells)
    cells["r1_source"] = src
    cells["law_onepass"] = law["onepass"]
    cells["law_closed"] = law["closed"]
    cells.to_csv(os.path.join(outdir, "rule_cells.csv"), index=False)

    sets = {"synthetic(N>1)": cells.set == "synthetic", "real": cells.set == "real", "folded": cells.set == "folded",
            "real+folded": cells.set.isin(["real", "folded"]), "synthetic_matched": cells.set == "synthetic_matched",
            "all": np.ones(len(cells), bool)}
    rows = []
    r1f = cells.r1_full.values
    ratio = cells.api_over_msg.values
    for X in (0.10, 0.25):
        y = ratio <= 1 + X
        # LOWO theta: fitted on the other workloads (full r1, one-pass law), all sets pooled
        th_lowo = {}
        for g in sorted(cells.group.unique()):
            tr = (cells.group != g).values
            th_lowo[g] = fit_theta(y[tr], r1f[tr], {t: v[tr] for t, v in law_th.items()}, X)
        lowo_f = np.array([law_th[th_lowo[g]][i] for i, g in enumerate(cells.group)])
        rules_full = {"always_normalize": np.zeros(len(cells), bool), "r1_only[full r1]": r1f <= 1 + X,
                      "law_closed[full r1]": r1f * law["closed"] <= 1 + X,
                      "law_onepass[full r1]": r1f * law["onepass"] <= 1 + X}
        for sn, msk in sets.items():
            msk = np.asarray(msk)
            if not msk.any():
                continue
            for rn, yhat in rules_full.items():
                rows.append(dict(X=X, set=sn, rule=rn, r1="full", frac=1.0, draws=1, theta="1" if "law" in rn else "",
                                 **metrics(y[msk], yhat[msk], ratio[msk], X)))
            for f in FRACS:
                for rn, lf in (("r1_only[sample]", None), ("law_closed[sample]", law["closed"]),
                               ("law_onepass[sample]", law["onepass"]), ("law_onepass_thetaLOWO[sample]", lowo_f)):
                    ms = []
                    for d in range(NDRAW):
                        r1h = r1f * fac[(f, d)]
                        yhat = r1h <= 1 + X if lf is None else r1h * lf <= 1 + X
                        ms.append(metrics(y[msk], yhat[msk], ratio[msk], X))
                    rows.append(dict(X=X, set=sn, rule=rn, r1="sample", frac=f, draws=NDRAW,
                                     theta=("LOWO" if "LOWO" in rn else ("1" if "law" in rn else "")),
                                     n=ms[0]["n"], positives=ms[0]["positives"],
                                     acc=float(np.mean([m["acc"] for m in ms])),
                                     bal_acc=float(np.nanmean([m["bal_acc"] for m in ms])),
                                     false_accepts=float(np.mean([m["false_accepts"] for m in ms])),
                                     false_accepts_max=int(max(m["false_accepts"] for m in ms)),
                                     false_rejects=float(np.mean([m["false_rejects"] for m in ms])),
                                     kept=float(np.mean([m["kept"] for m in ms])),
                                     worst_kept_ratio=float(np.nanmax([m["worst_kept_ratio"] for m in ms]))))
        # leave-one-workload-out table (held-out group = workload; theta=1 has nothing fitted)
        for g in sorted(cells.group.unique()):
            msk = (cells.group == g).values
            for rn, lf in (("r1_only[sample]", None), ("law_onepass[sample]", law["onepass"]),
                           ("law_closed[sample]", law["closed"]), ("law_onepass_thetaLOWO[sample]", lowo_f)):
                ms = []
                for d in range(NDRAW):
                    r1h = r1f * fac[(0.02, d)]
                    yhat = r1h <= 1 + X if lf is None else r1h * lf <= 1 + X
                    ms.append(metrics(y[msk], yhat[msk], ratio[msk], X))
                rows.append(dict(X=X, set=f"heldout:{g}", rule=rn, r1="sample", frac=0.02, draws=NDRAW,
                                 theta=(f"LOWO={th_lowo[g]}" if "LOWO" in rn else ("1" if "law" in rn else "")),
                                 n=ms[0]["n"], positives=ms[0]["positives"],
                                 acc=float(np.mean([m["acc"] for m in ms])),
                                 bal_acc=float(np.nanmean([m["bal_acc"] for m in ms])),
                                 false_accepts=float(np.mean([m["false_accepts"] for m in ms])),
                                 false_accepts_max=int(max(m["false_accepts"] for m in ms)),
                                 false_rejects=float(np.mean([m["false_rejects"] for m in ms])),
                                 kept=float(np.mean([m["kept"] for m in ms])),
                                 worst_kept_ratio=float(np.nanmax([m["worst_kept_ratio"] for m in ms]))))
            rows.append(dict(X=X, set=f"heldout:{g}", rule="always_normalize", r1="", frac="", draws=1, theta="",
                             **metrics(y[msk], np.zeros(msk.sum(), bool), ratio[msk], X)))
        with open(os.path.join(outdir, f"theta_lowo_X{int(X*100)}.json"), "w") as fh:
            json.dump(th_lowo, fh, indent=1)
    res = pd.DataFrame(rows)
    res.to_csv(os.path.join(outdir, "rules_eval.csv"), index=False)
    # false accepts of the main rule (one-pass, 2% sample, draw 0) for the note
    fa = []
    for X in (0.10, 0.25):
        r1h = r1f * fac[(0.02, 0)]
        yhat = r1h * law["onepass"] <= 1 + X
        bad = yhat & (ratio > 1 + X)
        for i in np.nonzero(bad)[0]:
            c = cells.iloc[i]
            fa.append(dict(X=X, set=c.set, workload=c.workload, tag=c.tag, N=c.N, layout=c.layout, config=c.config,
                           state=c.state, observed=c.api_over_msg, r1_full=c.r1_full, r1_hat=r1h[i],
                           law=law["onepass"][i], predicted=r1h[i] * law["onepass"][i], r1_source=c.r1_source))
    pd.DataFrame(fa).to_csv(os.path.join(outdir, "rules_false_accepts.csv"), index=False)
    print(res[res.set.isin(["synthetic(N>1)", "real", "folded", "real+folded"]) & res.frac.isin([1.0, 0.02])]
          [["X", "set", "rule", "frac", "n", "positives", "acc", "bal_acc", "false_accepts", "worst_kept_ratio"]]
          .round(3).to_string())


if __name__ == "__main__":
    main(sys.argv[1])
