"""E5 summary. usage: python -I summarize_e5.py <e5 dir>. Per (tag, key, scope): table bytes, Q1 p50/p95, and for Q4a / Q4b and each range kind the median over the 3 anchors of the per-anchor p50 (ms), the max p95, median read_bytes and selected marks. Writes e5_summary.csv"""
import csv, os, sys, statistics as st
D = sys.argv[1]; rows = list(csv.DictReader(open(os.path.join(D, "e5_queries.csv")))); tb = {(r["tag"], r["key"], r["scope"]): r for r in csv.DictReader(open(os.path.join(D, "e5_tables.csv")))}
G = {}
for r in rows: G.setdefault((r["tag"], r["key"], r["scope"]), []).append(r)
out = []
for k, rs in sorted(G.items()):
    o = dict(tag=k[0], key=k[1], scope=k[2], table_bytes=tb[k]["bytes"], parts=tb[k]["parts"], unverified=sum(r["verified"] == "0" for r in rs))
    for r in rs:
        if r["query"] == "q1": o.update(q1_p50_ms=r["p50_ms"], q1_p95_ms=r["p95_ms"], q1_read_rows=r["read_rows"], q1_marks=r["selected_marks"])
    RN = [x for x in dict.fromkeys(r.get("range") for r in rs if r.get("range")) if x != "whole"] + ["whole"]
    for q in ("q4a", "q4b"):
        for rn in RN:
            xs = [r for r in rs if r["query"].startswith(f"{q}_{rn}_") and r["p50_ms"] and int(r["rows_in_range"]) > 0]   # empty ranges (sparse windows) are excluded from the aggregate; their count is in n_empty_anchors
            o[f"{q}_{rn}_n_empty_anchors"] = sum(1 for r in rs if r["query"].startswith(f"{q}_{rn}_") and int(r["rows_in_range"]) == 0)
            if xs: o.update({f"{q}_{rn}_p50_ms": round(st.median(float(r["p50_ms"]) for r in xs), 2), f"{q}_{rn}_p95max_ms": max(float(r["p95_ms"]) for r in xs), f"{q}_{rn}_read_MB": round(st.median(float(r["read_bytes"]) for r in xs) / 1e6, 1),
                             f"{q}_{rn}_marks": int(st.median(float(r["selected_marks"]) for r in xs)), f"{q}_{rn}_rows_in_range": int(st.median(float(r["rows_in_range"]) for r in xs))})
    out.append(o)
keys = []
for o in out:
    for c in o:
        if c not in keys: keys.append(c)
w = csv.DictWriter(open(os.path.join(D, "e5_summary.csv"), "w", newline=""), keys); w.writeheader(); w.writerows(out)
for o in out: print(*[o.get(c, "") for c in keys], sep=" | ")
print(keys)
