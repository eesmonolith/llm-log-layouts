#!/usr/bin/env python3
"""Diagnostic for the largest CH-E deviation (ZSTD(3) default window at 128 MiB blocks): CH-E ratio of the body column (ohs21, session order) for
explicit windows and block sizes. Compare with measured: ohs21 req sess ZSTD(3) 128 MiB = 17,590,332 B (e2 B128w0), B4/W22 = 32,914,705, B1/W20 = 106,830,619, B16/W24 = 13,379,419, B128/W27 = 7,159,545.
Output results/pvldb_che/diag_w2.csv"""
import sys, os, csv
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from che_lib import *
SRC = PROC + "openhands/ohs21/api.parquet"
q = f"SELECT CAST(body AS String) AS body FROM file('{SRC}', Parquet) ORDER BY sid, turn"
rows = []
for codec, blk in [("ZSTD(3)", 128), ("ZSTD(3, 21)", 128), ("ZSTD(3, 22)", 128), ("ZSTD(3, 24)", 128), ("ZSTD(3, 27)", 128), ("ZSTD(3)", 4), ("ZSTD(3)", 16), ("ZSTD(3)", 1), ("ZSTD(3, 21)", 4), ("ZSTD(3, 21)", 1)]:
    n, res, dt = est_query(q, [("body", "String")], {"c": {"*": (codec, blk * MIB)}})
    e = res[("c", "body")]; rows.append(dict(codec=codec, block_MiB=blk, est_body_B=round(e["est_B"]), ratio=round(e["ratio"], 3), wall_s=round(dt, 1))); print(rows[-1], flush=True)
with open(OUTDIR + "/diag_w2.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
