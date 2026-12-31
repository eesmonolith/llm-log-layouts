#!/usr/bin/env python3
"""Summaries from e1_cells.csv, raw/e3_timing.csv and e7 raw cells -> results/pvldb_che/{e1_summary,e2_msg_cells,e3_ratios,e3_timing_summary}.csv and prints compact tables."""
import os as _os
import csv, collections, statistics as st
ROOT = _os.environ.get("EAB_ROOT") or str(__import__("pathlib").Path(__file__).resolve().parents[2]); R = ROOT + "/results/pvldb_che/"
cells = list(csv.DictReader(open(R + "e1_cells.csv")))
def cls(c):   # config class
    if c["cfg"] in ("B128_W2", "B128w0", "W2", "ZSTD3_B128") and c["family"] != "e7": return "W2 (ZSTD(3) default window, 128 MiB block)"
    if c["family"] == "rev14" and c["cfg"] == "default": return "stock default block"
    return "explicit window / other"
def summ(rows, key):
    d = [abs(float(r[key])) for r in rows]; s = [float(r[key]) for r in rows]
    return dict(n=len(rows), median_abs=round(st.median(d), 2), max_abs=round(max(d), 2), mean_signed=round(st.mean(s), 2), n_gt5=sum(x > 5 for x in d))
out = []
groups = collections.OrderedDict()
for c in cells:
    for g in (("family", c["family"], c["dataset"], c["view"]), ("family", c["family"], c["dataset"], "all"), ("ALL", "ALL", "ALL", c["view"]), ("ALL", "ALL", "ALL", "all")):
        groups.setdefault(g, []).append(c)
    groups.setdefault(("class", cls(c), "ALL", c["view"]), []).append(c)
for g, rows in groups.items():
    a = summ(rows, "all_dev_pct"); b = summ(rows, "big_dev_pct")
    out.append(dict(level=g[0], group=g[1], dataset=g[2], view=g[3], n=a["n"], all_median_abs_pct=a["median_abs"], all_max_abs_pct=a["max_abs"], all_mean_signed_pct=a["mean_signed"], all_n_gt5=a["n_gt5"],
                    big_median_abs_pct=b["median_abs"], big_max_abs_pct=b["max_abs"], big_mean_signed_pct=b["mean_signed"], big_n_gt5=b["n_gt5"]))
with open(R + "e1_summary.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(out[0])); w.writeheader(); w.writerows(out)
for o in out: print(o)
print("\n== cells >5% (all-column estimate)")
for c in cells:
    if abs(float(c["all_dev_pct"])) > 5: print(c["family"], c["dataset"], c["order"], c["view"], c["key"], c["cfg"], c["measured_final_B"], c["est_all_B"], c["all_dev_pct"])
with open(R + "e2_msg_cells.csv", "w", newline="") as f:
    m = [c for c in cells if c["view"] == "msg"]; w = csv.DictWriter(f, fieldnames=list(m[0])); w.writeheader(); w.writerows(m)
# ---- E3 ratios: time/sess
E3 = {}
for c in cells:
    if c["family"] == "e7": E3[(c["tag"], c["order"], c["view"], c["key"], c["cfg"])] = c
rat = []
for (tag, o, v, k, w), c in sorted(E3.items()):
    if k != "time": continue
    s = E3[(tag, o, v, "sess", w)]
    mt, ms = int(c["measured_final_B"]), int(s["measured_final_B"]); et, es = int(c["est_all_B"]), int(s["est_all_B"])
    rat.append(dict(dataset=c["dataset"], order=o, view=v, W=w, meas_sess_B=ms, meas_time_B=mt, meas_ratio=round(mt / ms, 3), est_sess_B=es, est_time_B=et, est_ratio=round(et / es, 3),
                    ratio_err_pct=round(100 * ((et / es) / (mt / ms) - 1), 2), est_time_dev_pct=c["all_dev_pct"], est_sess_dev_pct=s["all_dev_pct"]))
with open(R + "e3_ratios.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rat[0])); w.writeheader(); w.writerows(rat)
print("\n== E3 ratios")
for r in rat: print(r["dataset"], r["order"], r["view"], r["W"], r["meas_ratio"], r["est_ratio"], r["ratio_err_pct"])
# ---- E3 timing
tim = collections.defaultdict(list)
for r in csv.DictReader(open(R + "raw/e3_timing.csv")): tim[(r["tag"], r["order"], r["view"], r["key"], r["W"])].append(float(r["wall_s"]))
orig = {}
for s in (0, 1, 2):
    t = collections.defaultdict(dict)
    for r in csv.DictReader(open(ROOT + f"/results/eab/rev10/e7/e7_cells_slot{s}.csv")):
        k = (r["tag"], r["order"], r["view"], r["key"], r["cfg_name"])
        if r["state"] == "premerge": t[k]["ingest"] = float(r["ingest_s"])
        if r["state"] == "merged": t[k]["settle"] = float(r["settle_s"] or 0)
        if r["state"] == "final": t[k]["opt"] = float(r["optimize_s"] or 0)
    for k, d in t.items(): orig[k] = d
ts = []
for k, v in sorted(tim.items()):
    o = orig.get(k, {}); tot = sum(o.get(x, 0) for x in ("ingest", "settle", "opt")) if o else None
    ts.append(dict(tag=k[0], order=k[1], view=k[2], key=k[3], W=k[4], che_wall_median_s=round(st.median(v), 2), che_wall_max_s=round(max(v), 2), orig_ingest_s=o.get("ingest"), orig_settle_s=o.get("settle"), orig_optimize_s=o.get("opt"),
                   orig_total_s=(round(tot, 1) if tot is not None else None), speedup=(round(tot / st.median(v), 1) if tot else None)))
with open(R + "e3_timing_summary.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(ts[0])); w.writeheader(); w.writerows(ts)
for tg in ("full3g_r4", "full3g_v2"):
    for vw in ("req", "msg"):
        x = [r for r in ts if r["tag"] == tg and r["view"] == vw]
        print(tg, vw, "n", len(x), "CH-E wall median over points", round(st.median(r["che_wall_median_s"] for r in x), 2), "max", max(r["che_wall_max_s"] for r in x),
              "orig total median", st.median(r["orig_total_s"] for r in x if r["orig_total_s"]), "max", max(r["orig_total_s"] for r in x if r["orig_total_s"]))
