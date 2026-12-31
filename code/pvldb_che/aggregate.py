#!/usr/bin/env python3
"""Join measured cells with per-column CH-E estimates -> results/pvldb_che/e1_cells.csv (all measured cells with an estimate)
est_big_B = CH-E on the large column only (body for req, content for msg), est_all_B = sum over all stored columns of all tables of the view (req: arr_api; msg: arr_msg + arr_req).
e7 cells come from raw/est_columns_e3.csv (first rep)."""
import os as _os
import csv, collections, sys, os, statistics
ROOT = _os.environ.get("EAB_ROOT") or str(__import__("pathlib").Path(__file__).resolve().parents[2]); R = ROOT + "/results/pvldb_che/"
cells = list(csv.DictReader(open(R + "cells_measured.csv")))
est = collections.defaultdict(float); nrows = {}
def load(path, rep_only=None):
    if not os.path.exists(path): return
    for r in csv.DictReader(open(path)):
        if rep_only is not None and int(r["rep"]) != rep_only: continue
        order = r["order"] if r["key"] == "time" else ""
        est[(r["family"], r["tag"], order, r["table"], r["key"], r["cfg"], r["col"])] = float(r["est_B"])
        nrows[(r["family"], r["tag"], order, r["table"], r["key"])] = int(r["nrows"])
load(R + "raw/est_columns.csv"); load(R + "raw/est_columns_e3.csv", 0)
COLS = {"api": ["sid","turn","tenant","ts","tokens","body","layout_ts","seq"], "msg": ["sid","ord","parent","role","content","tool_name","tokens","ts","usr","extra","layout_ts","seq"], "req": ["sid","turn","ts","tokens","ords","layout_ts","seq"]}
out = []
for c in cells:
    key = c["key"]; order = c["order"] if key == "time" else ""
    tbls = ["api"] if c["view"] == "req" else ["msg", "req"]
    big = ("api", "body") if c["view"] == "req" else ("msg", "content")
    k0 = (c["family"], c["tag"], order)
    def e(t, col): return est.get(k0 + (t, key, c["cfg"], col))
    if e(*big) is None: continue
    ea = sum(v for t in tbls for col in COLS[t] if (v := e(t, col)) is not None)
    m = int(c["measured_final_B"]); eb = e(*big)
    rows_est = sum(nrows[k0 + (t, key)] for t in tbls)
    out.append(dict(c, est_big_B=round(eb), est_all_B=round(ea), big_over_measured=round(eb / m, 4), all_over_measured=round(ea / m, 4),
                    all_dev_pct=round(100 * (ea / m - 1), 2), big_dev_pct=round(100 * (eb / m - 1), 2), rows_est=rows_est))
with open(R + "e1_cells.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(out[0])); w.writeheader(); w.writerows(out)
print(len(out), "cells with estimate of", len(cells))
