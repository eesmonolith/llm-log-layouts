"""Cross-session redundancy of a staged window: message bytes that are distinct within each session (what Eq. 5 calls U) versus distinct across the whole window (same role and content).
Eq. 5 only models re-sends inside a session; a large gap between the two numbers means shared system prompts / tool schemas / task text that a compressor in bulk order exploits and an interleaved order loses.
usage: python -I code/eab_rev6/cross_session.py <out_csv> <workload:tag> [<workload:tag> ...]"""
import sys, csv, os
import pyarrow.parquet as pq
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.environ.get("EAB_ROOT") or os.path.dirname(os.path.dirname(HERE))
rows = []
for wt in sys.argv[2:]:
    w, t = wt.split(":")
    m = pq.read_table(os.path.join(ROOT, "processed", "eab", w, t, "messages.parquet"), columns=["role", "content"]).to_pylist()
    seen = set(); g = tot = 0
    for r in m:
        c = r["content"] or ""; b = len(c.encode()); tot += b; k = (r["role"], c)
        if k not in seen: seen.add(k); g += b
    rows.append(dict(window=wt, per_session_distinct_MB=round(tot / 1e6, 1), globally_distinct_MB=round(g / 1e6, 1), ratio=round(g / tot, 3)))
    print(rows[-1])
with open(sys.argv[1], "w", newline="") as fh:
    wr = csv.DictWriter(fh, list(rows[0])); wr.writeheader(); wr.writerows(rows)
