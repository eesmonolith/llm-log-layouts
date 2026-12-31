"""Summarise results/eab/rev5/r1_sample_slices.csv: median / max absolute relative error of the sampled r1 vs the full-population r1 per workload and sampling fraction."""
import os as _os
import csv, collections, os, sys, statistics as st
R = _os.environ.get("EAB_ROOT", ".") + "/results/eab/rev5/"
rows = list(csv.DictReader(open(R + "r1_sample_slices.csv")))
full = {(r["workload"], r["tag"]): r for r in rows if float(r["frac"]) == 1.0}
g = collections.defaultdict(list)
for r in rows:
    if float(r["frac"]) < 1.0: g[(r["workload"], r["tag"], r["frac"])].append(r)
out = []
for (w, t, f), xs in g.items():
    fu = full[(w, t)]
    row = dict(workload=w, tag=t, frac=f, sessions=xs[0]["sessions"], draws=len(xs), full_sessions=fu["sessions"])
    for c in ("r1_z3_default", "r1_z3_long31"):
        e = [float(x[c]) / float(fu[c]) - 1 for x in xs]
        row[c + "_full"] = round(float(fu[c]), 3)
        row[c + "_med_abs_err"] = round(st.median(abs(v) for v in e), 4)
        row[c + "_max_abs_err"] = round(max(abs(v) for v in e), 4)
        row[c + "_signed_med"] = round(st.median(e), 4)
    e = [float(x["F_raw"]) / float(fu["F_raw"]) - 1 for x in xs]
    row["F_full"] = round(float(fu["F_raw"]), 2); row["F_med_abs_err"] = round(st.median(abs(v) for v in e), 4); row["F_max_abs_err"] = round(max(abs(v) for v in e), 4)
    out.append(row)
with open(R + "r1_sample_slices_summary.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, list(out[0].keys())); w.writeheader(); w.writerows(out)
for r in out: print(r["workload"], r["tag"], r["frac"], "n_sess", r["sessions"], "z3 full", r["r1_z3_default_full"], "med|err|", r["r1_z3_default_med_abs_err"], "max", r["r1_z3_default_max_abs_err"], "long31 med", r["r1_z3_long31_med_abs_err"], "F med|err|", r["F_med_abs_err"])
