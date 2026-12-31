"""E8 (follow-up of item 7): ClickHouse tuned scope (128 MiB blocks) at zstd level 3 / 19 / 22 (window 2^27), session key, real order, FINAL, against tuned Parquet (level 19 / 22, 128 MiB pages).
usage: python -I summarize_e8.py <rev10 dir>. Writes e8/e8_vs_parquet.csv and README.md"""
import csv, glob, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mdlib import *
D = sys.argv[1]
rows = [r for f in sorted(glob.glob(os.path.join(D, "e8", "e2_cells_slot?.csv"))) for r in csv.DictReader(open(f)) if r["state"] == "final"]
r9 = {(r["tag"], r["view"]): int(r["bytes"]) for r in csv.DictReader(open(os.path.join(D, "..", "rev9", "i1_tuned", "tuned_cells.csv"))) if r["order"] == "real" and r["state"] == "final" and r["key"] == "sess" and r["codec"] == "ZSTD(3, 27)" and r["block_MiB"] == "128"}
pq = {(r["tag"], r["view"], r["cfg"]): int(r["bytes"]) for r in csv.DictReader(open(os.path.join(D, "parquet", "parquet_tuned.csv"))) if r["order"] == "sess"}
F = {(r["tag"], r["view"], r["cfg_name"]): r for r in rows}; out = []
for (t, v, c), r in sorted(F.items()):
    if c != "B128l19": continue
    r22 = F.get((t, v, "B128l22"))
    base = r9.get((t, v))
    o = dict(tag=t, view=v, ch_l3_B=base, ch_l19_B=int(r["bytes"]), ch_l22_B=int(r22["bytes"]) if r22 else "", pq_l19_B=pq.get((t, v, "p128l19")), pq_l22_B=pq.get((t, v, "p128l22")))
    o.update(ch_l19_over_l3=round(o["ch_l19_B"] / base, 3), ch_l22_over_l3=round(o["ch_l22_B"] / base, 3) if r22 else "", pq_l19_over_ch_l19=round(o["pq_l19_B"] / o["ch_l19_B"], 3), pq_l22_over_ch_l22=round(o["pq_l22_B"] / o["ch_l22_B"], 3) if r22 else "",
             ch_l19_peak_GiB=round(float(r["merge_peak_all_B"]) / 2**30, 2), ch_l22_peak_GiB=round(float(r22["merge_peak_all_B"]) / 2**30, 2) if r22 else "", ch_l19_optimize_s=r["optimize_s"], ch_l22_optimize_s=r22["optimize_s"] if r22 else "", failed=int(float(r["failed_all"])) + (int(float(r22["failed_all"])) if r22 else 0))
    out.append(o)
if out:
    w = csv.DictWriter(open(os.path.join(D, "e8", "e8_vs_parquet.csv"), "w", newline=""), list(out[0])); w.writeheader(); w.writerows(out)
    s = """# E8: ClickHouse at higher zstd levels versus tuned Parquet (follow-up of item 7)
Script `code/eab_rev10/e2_sweep.py --cfgs B128l19,B128l22 --keys sess` (cells `B128l19` = 128 MiB blocks, every column `ZSTD(19, 27)`; `B128l22` = `ZSTD(22, 27)`), real order, batch protocol, FINAL; summary `summarize_e8.py`. Same server settings as E2 (pool 4, zero thresholds, 30 GiB per lane, three lanes in parallel, query limit 24 GB). Level-3 reference: rev9 `tuned_cells.csv` (reproduced by E2 within 0.04%). Parquet: `parquet/parquet_tuned.csv` (`p128l19`, `p128l22`).

""" + md(out, ["tag", "view", "ch_l3_B", "ch_l19_B", "ch_l22_B", "pq_l19_B", "pq_l22_B", "ch_l19_over_l3", "ch_l22_over_l3", "pq_l19_over_ch_l19", "pq_l22_over_ch_l22", "ch_l19_peak_GiB", "ch_l22_peak_GiB", "ch_l22_optimize_s", "failed"],
                  ["window", "view", "CH (3,27) B", "CH (19,27)", "CH (22,27)", "Parquet l19", "Parquet l22", "CH l19 / l3", "CH l22 / l3", "Parquet l19 / CH l19", "Parquet l22 / CH l22", "CH l19 peak GiB", "CH l22 peak GiB", "CH l22 OPTIMIZE s", "failed merges"]) + """
Reading: see REPORT.md. Timings in this table are informational (three concurrent lanes). Failed merges are counted over both cells.
"""
    open(os.path.join(D, "e8", "README.md"), "w").write(s)
    for o in out: print(*o.values(), sep=" | ")
