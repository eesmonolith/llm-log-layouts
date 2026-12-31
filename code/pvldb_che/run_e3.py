#!/usr/bin/env python3
"""E3: interleaving what-if by SQL for the measured e7 grid (SWE-agent 3 GB: bulk, na25, na100, na400; SWE-rebench 3 GB: bulk, n1000; W21/24/27 at 128 MiB blocks).
Per grid point (tag, order, view, key, W): the table rows are reordered inside ClickHouse by INNER JOIN with the exported schedule (processed/pvldb_che/orders, produced by
gen_orders.py from the original generators/seeds) + ORDER BY seq, then CH-E is run on every stored column. 1 untimed warm-up scan, then REPS=3 repetitions per grid point.
Outputs: raw/est_columns_e3.csv (per column, per rep), raw/e3_timing.csv (wall per grid point and rep, SQL reorder + CH-E all columns of the view's tables)."""
import sys, os, csv, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from che_lib import *
REPS = 3
cells = [r for r in csv.DictReader(open(OUTDIR + "/cells_measured.csv")) if r["family"] == "e7"]
if len(sys.argv) > 1: cells = [r for r in cells if r["tag"] == sys.argv[1]]
pts = sorted({(r["tag"], r["order"], r["view"], r["key"], r["cfg"]) for r in cells})
WBITS = {"W21": 21, "W24": 24, "W27": 27}
DIR = {"full3g_r4": STAGED["swe_agent"] + "full3g_r4/", "full3g_v2": STAGED["swe_rebench"] + "full3g_v2/"}
OUT = OUTDIR + "/raw/est_columns_e3.csv"; TIM = OUTDIR + "/raw/e3_timing.csv"
def point(tag, order, view, key, w, rep):
    spec = (f"ZSTD(3, {WBITS[w]})", 128 * MIB); wall = 0.0
    for t in (["api"] if view == "req" else ["msg", "req"]):
        assert free_gb() > 8, "free disk < 8 GB"
        n, dt = run_group("e7", tag, order, t, "rev10", key, DIR[tag], {w: spec}, OUT, rep=rep); wall += dt
    return wall
# warm-up (untimed, rows go to rep -1)
point("full3g_r4", "bulk", "req", "sess", "W27", -1)
new = not os.path.exists(TIM)
f = open(TIM, "a", newline=""); tw = csv.DictWriter(f, fieldnames=["tag", "order", "view", "key", "W", "rep", "wall_s", "free_gb"])
if new: tw.writeheader()
for (tag, order, view, key, w) in pts:
    for rep in range(REPS):
        wall = point(tag, order, view, key, w, rep)
        tw.writerow(dict(tag=tag, order=order, view=view, key=key, W=w, rep=rep, wall_s=round(wall, 2), free_gb=round(free_gb(), 1))); f.flush()
    print(tag, order, view, key, w, "done", flush=True)
