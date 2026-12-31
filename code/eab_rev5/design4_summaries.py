"""Script the closed-form error table and the sweep summaries of (internal design note, not published) section 2.3 (add-on E).
Inputs (read only): results/eab/rev5/design4/scope_cells.csv, results/eab_model/sweep.csv, results/eab/rev3/mechanism/h3_{ch_block,parquet_page}.csv.
Outputs: results/eab/rev5/design4/{closed_form_error_script.csv, sweep_slopes.csv, sweep_min_scope_25pct.csv, h3_pearson.csv, design4_summaries.log}
usage: python -I code/eab_rev5/design4_summaries.py
Definitions (stated because the note does not give them): excess(scope) = bytes(API view at the scope) - bytes(message view at the same scope), both
import os as _os
from the same sweep family / level / ldm; slope = least-squares slope of log excess on log scope over the listed scope range; min scope within 25% =
smallest scope in the sweep with API bytes <= 1.25 x message-view bytes at the same scope."""
import csv, collections, math, os, sys
import numpy as np
ROOT = _os.environ.get("EAB_ROOT", ".") + "/"
D4 = ROOT + "results/eab/rev5/design4/"
log = open(D4 + "design4_summaries.log", "w")
def P(*a):
    s = " ".join(str(x) for x in a); print(s); log.write(s + "\n")

# ---------------- closed-form error (one-pass vs forms), by mode set
cells = list(csv.DictReader(open(D4 + "scope_cells.csv")))
def fl(r, k):
    v = r.get(k); return float(v) if v not in (None, "") else float("nan")
FORMS = [("window2M cf_det(Na) [draft3]", "cfdet_w2M_Na", "onepass_w2M", False), ("window2M cf_exp(Na)", "cfexp_w2M_Na", "onepass_w2M", False),
         ("window2M cf_exp(Neff_w)", "cfexp_w2M_Neff", "onepass_w2M", False), ("window2M mean-only", "meanonly_w2M", "onepass_w2M", False),
         ("window2M Markov LB (measured mean)", "markov_lb_w2M", "onepass_w2M", True),
         ("block1M linear(Na) [draft3]", "lin_b1M_Na", "onepass_b1M", False), ("block1M cf_exp(Na)", "cfexp_b1M_Na", "onepass_b1M", False),
         ("block1M Jensen LB (measured mean)", "jensen_lb_b1M", "onepass_b1M", True)]
by = collections.defaultdict(list)
for r in cells:    # sets of the note: synthetic = slot-model orders (nominal + matched) with N > 1 (34); real (5); folded real (11); bulk (N=1, 5) kept separate
    m = r["mode"]
    k = "synthetic" if (m in ("synthetic", "synthetic_matched") and r["N_code"] != "1") else ("folded" if m.startswith("fold_") else ("bulk_or_N1" if m in ("bulk",) or r["N_code"] == "1" else m))
    by[k].append(r)
out = []
for mode, rs in sorted(by.items()):
    for name, f, o, lb in FORMS:
        e = np.array([fl(r, f) - fl(r, o) for r in rs]); e = e[~np.isnan(e)]
        if len(e) == 0: continue
        out.append(dict(set=mode, form=name, n=len(e), mean_signed=e.mean(), mae=np.abs(e).mean(), max_abs=np.abs(e).max(), bound_violations=int((e > 1e-9).sum()) if lb else ""))
with open(D4 + "closed_form_error_script.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, list(out[0].keys())); w.writeheader(); w.writerows(out)
P("modes in scope_cells.csv:", {k: len(v) for k, v in by.items()})
ref = {(r["set"], r["form"]): r for r in csv.DictReader(open(D4 + "closed_form_error.csv"))}
maxdiff = 0.0
for r in out:
    k = (r["set"], r["form"])
    if k in ref:
        maxdiff = max(maxdiff, abs(float(ref[k]["mae"]) - r["mae"]), abs(float(ref[k]["mean_signed"]) - r["mean_signed"]))
P("closed_form_error: rows regenerated", len(out), "rows in architect's file", len(ref), "max |diff| of mae / signed over matching (set, form) rows", round(maxdiff, 6),
  "(sets of the script: " + ",".join(sorted(by)) + ")")

# ---------------- sweep slopes and minimal scope
rows = list(csv.DictReader(open(ROOT + "results/eab_model/sweep.csv")))
def series(fam, lvl, ldm, wl, tag):
    s = collections.defaultdict(dict)
    for r in rows:
        if r["family"] == fam and r["level"] == lvl and (ldm is None or r["ldm"] == ldm) and r["workload"] == wl and r["tag"] == tag:
            s[r["view"]][float(r["scope_bytes"])] = float(r["bytes_total"])
    return s
def slope(xs, ys):
    xs, ys = np.log(xs), np.log(ys)
    return float(np.polyfit(xs, ys, 1)[0])
wls = sorted({(r["workload"], r["tag"]) for r in rows if r["tag"] == "smoke"})
sl, mn = [], []
for fam, lvl, ldm, lo, hi, nm in (("zstd_block", "3", None, 256 << 10, 4 << 20, "block 256KiB-4MiB lvl3"), ("zstd_block", "19", None, 256 << 10, 4 << 20, "block 256KiB-4MiB lvl19"),
                                   ("zstd_stream", "3", "1.0", 512 << 10, 32 << 20, "window 512KiB-32MiB lvl3 ldm")):
    for wl, tag in wls:
        s = series(fam, lvl, ldm, wl, tag)
        if "api" not in s or "norm" not in s: continue
        sc = sorted(x for x in s["api"] if lo <= x <= hi and x in s["norm"])
        ex = [(x, s["api"][x] - s["norm"][x]) for x in sc]
        ex = [(x, e) for x, e in ex if e > 0]
        if len(ex) >= 3:
            sl.append(dict(series=nm, workload=wl, tag=tag, points=len(ex), slope_lsq=slope([x for x, _ in ex], [e for _, e in ex]),
                           slope_endpoints=math.log(ex[-1][1] / ex[0][1]) / math.log(ex[-1][0] / ex[0][0])))
        full = sorted(x for x in s["api"] if x in s["norm"])
        ok = [x for x in full if s["api"][x] <= 1.25 * s["norm"][x]]
        mn.append(dict(series=nm.split(" ")[0] + " lvl" + lvl + (" ldm" if ldm else ""), workload=wl, tag=tag, min_scope_MiB=(min(ok) / (1 << 20)) if ok else "none within sweep", sweep_max_MiB=max(full) / (1 << 20)))
with open(D4 + "sweep_slopes.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, list(sl[0].keys())); w.writeheader(); w.writerows(sl)
with open(D4 + "sweep_min_scope_25pct.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, list(mn[0].keys())); w.writeheader(); w.writerows(mn)
for nm in sorted({r["series"] for r in sl}):
    v = [r for r in sl if r["series"] == nm]
    P(nm, "n", len(v), "LSQ slope range", round(min(r["slope_lsq"] for r in v), 2), round(max(r["slope_lsq"] for r in v)), "in [-0.96,-0.83]:", sum(-0.96 <= r["slope_lsq"] <= -0.83 for r in v),
      "| endpoint slope in [-0.96,-0.83]:", sum(-0.96 <= r["slope_endpoints"] <= -0.83 for r in v), "| steeper than -1.0:", sum(r["slope_lsq"] <= -1.0 for r in v))
for nm in sorted({r["series"] for r in mn}):
    v = [r for r in mn if r["series"] == nm]
    got = [r["min_scope_MiB"] for r in v if r["min_scope_MiB"] != "none within sweep"]
    P(nm, "n", len(v), "reach 25%:", len(got), "none within sweep:", len(v) - len(got), "range MiB", (min(got), max(got)) if got else None)

# ---------------- Pearson of stored bytes vs in-scope (h3 controls)
pe = []
for f, col, nm in (("h3_parquet_page.csv", "stored_bytes", "parquet page (StudyChat smoke, N=100)"), ("h3_ch_block.csv", "final_bytes", "clickhouse block (StudyChat smoke, N=100)")):
    rr = list(csv.DictReader(open(ROOT + "results/eab/rev3/mechanism/" + f)))
    key = "inscope_page_2MiB" if "page" in f else "inscope_soft"
    x = np.array([float(r[key]) for r in rr]); y = np.array([float(r[col]) for r in rr])
    pe.append(dict(control=nm, n=len(x), pearson=float(np.corrcoef(x, y)[0, 1])))
with open(D4 + "h3_pearson.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, list(pe[0].keys())); w.writeheader(); w.writerows(pe)
for r in pe: P(r)
