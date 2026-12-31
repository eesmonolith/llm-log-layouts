"""Latency summary. usage: python -I summarize_latency.py <latency dir>. Writes latency_summary.csv (pivot: tag, view, scope x mode rows) and tuned_over_default.csv (p50 ratio tuned / default per tag, view, query, mode)."""
import csv, os, sys, statistics as st
D = sys.argv[1]; rows = list(csv.DictReader(open(os.path.join(D, "latency.csv"))))
F = {(r["tag"], r["view"], r["scope"], r["query"], r["mode"]): r for r in rows}; out = []
for (t, v, sc, q, m), r in sorted(F.items()):
    if sc != "tuned": continue
    d = F.get((t, v, "default", q, m))
    if d and r["p50_ms"] and d["p50_ms"]:
        out.append(dict(tag=t, view=v, query=q, mode=m, default_p50_ms=d["p50_ms"], tuned_p50_ms=r["p50_ms"], p50_ratio=round(float(r["p50_ms"]) / float(d["p50_ms"]), 2), default_p95_ms=d["p95_ms"], tuned_p95_ms=r["p95_ms"],
                        p95_ratio=round(float(r["p95_ms"]) / float(d["p95_ms"]), 2), default_mem_max_MB=round(float(d.get("mem_max_B") or 0) / 1e6, 1), tuned_mem_max_MB=round(float(r.get("mem_max_B") or 0) / 1e6, 1),
                        default_read_MB=round(float(d.get("read_bytes_p50") or 0) / 1e6, 1), tuned_read_MB=round(float(r.get("read_bytes_p50") or 0) / 1e6, 1)))
if out:
    w = csv.DictWriter(open(os.path.join(D, "tuned_over_default.csv"), "w", newline=""), list(out[0])); w.writeheader(); w.writerows(out)
for o in out: print(*o.values(), sep=" | ")
print("unverified rows:", sum(r["verified"] == "0" for r in rows), "of", len(rows))
cp = os.path.join(D, "concurrent_q1.csv")
if os.path.exists(cp):
    print("== concurrent Q1")
    for r in csv.DictReader(open(cp)): print(*[r[k] for k in ("tag", "view", "scope", "threads", "ops_per_s", "p50_ms", "p95_ms", "errors", "peak_rss_B", "peak_tracking_B", "max_query_mem_B")], sep=" | ")
