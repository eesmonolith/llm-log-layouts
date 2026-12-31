"""Parquet (item 7) and E4 summaries. usage: python -I summarize_pq_e4.py <rev10 dir>. Needs parquet/parquet_tuned.csv, e2/e2_final.csv (tuned CH references), e4/e4_cells_slot*.csv. Writes parquet/parquet_vs_ch.csv and e4/e4_matrix.csv."""
import csv, glob, os, sys
D = sys.argv[1]
p = os.path.join(D, "parquet", "parquet_tuned.csv")
if os.path.exists(p):
    rows = list(csv.DictReader(open(p))); ref = "ref_tuned_ch_sess_B128 (rev9 tuned_cells.csv, FINAL, real order; independent of order for the session key)"
    r9 = {(r["tag"], r["view"]): int(r["bytes"]) for r in csv.DictReader(open(os.path.join(D, "..", "rev9", "i1_tuned", "tuned_cells.csv"))) if r["order"] == "real" and r["state"] == "final" and r["key"] == "sess" and r["codec"] == "ZSTD(3, 27)" and r["block_MiB"] == "128"}
    out = []
    for r in rows:
        c = r9.get((r["tag"], r["view"])); out.append(dict(tag=r["tag"], view=r["view"], order=r["order"], cfg=r["cfg"], parquet_MB=round(int(r["bytes"]) / 1e6, 3), tuned_ch_sess_MB=round(c / 1e6, 3) if c else "", parquet_over_ch=round(int(r["bytes"]) / c, 3) if c else "", verified=r["verified"], write_s=r["write_s"]))
    w = csv.DictWriter(open(os.path.join(D, "parquet", "parquet_vs_ch.csv"), "w", newline=""), list(out[0])); w.writeheader(); w.writerows(out)
    print("== parquet / tuned CH (session key, 128 MiB, ZSTD(3,27))")
    for o in out: print(*o.values(), sep=" | ")
e4 = [r for f in sorted(glob.glob(os.path.join(D, "e4", "e4_cells_slot?.csv"))) for r in csv.DictReader(open(f)) if r["state"] == "final"]
if e4:
    F = {(r["tag"], r["deployed_key"], r["scope"]): r for r in e4}; out = []
    for (t, k, s), r in sorted(F.items()):
        if s != "default": continue
        tu = F.get((t, k, "tuned"))
        out.append(dict(tag=t, key=k, default_MB=round(int(r["bytes"]) / 1e6, 2), tuned_percol_MB=round(int(tu["bytes"]) / 1e6, 2) if tu else "", gain=round(int(r["bytes"]) / int(tu["bytes"]), 2) if tu else "", parts=r["parts"], partitions=r["partitions"], merge_peak_default_GiB=round(float(r["merge_peak_all_B"]) / 2**30, 2), merge_peak_tuned_GiB=round(float(tu["merge_peak_all_B"]) / 2**30, 2) if tu else ""))
    w = csv.DictWriter(open(os.path.join(D, "e4", "e4_matrix.csv"), "w", newline=""), list(out[0])); w.writeheader(); w.writerows(out)
    print("== E4")
    for o in out: print(*o.values(), sep=" | ")
