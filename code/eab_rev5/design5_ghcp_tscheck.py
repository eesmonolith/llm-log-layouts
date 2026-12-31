"""design5: GHCP timestamp semantics check (start vs end of an LLM call).
For consecutive LLM calls a, b of one session (sorted by `timestamp`): if `timestamp` were the call START, sequential calls give
t_b - t_a - dur_a >= 0; if it were the call END, they give t_b - t_a - dur_b >= 0. The share of pairs violating each by more than 1 s
(the timestamp resolution) decides. Parallel calls violate both, so the smaller share identifies the semantics.
Reads the public GHCP shards (gzip JSONL, read only). usage: python3 -I code/eab_rev5/design5_ghcp_tscheck.py <shard dir>...
Output: results/eab/rev5/design5/ghcp_timestamp_semantics.csv"""
import os as _os
import datetime, glob, gzip, json, os, sys
import numpy as np
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
def ts(s): return datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
rows = []
for d in sys.argv[1:]:
    A, B = [], []
    for p in sorted(glob.glob(os.path.join(d, "**", "*.jsonl.gz"), recursive=True)):
        for line in gzip.open(p, "rt"):
            r = json.loads(line)
            calls = sorted([c for t in r["turns"] for c in t.get("llm_calls", []) if c.get("timestamp")], key=lambda c: c["timestamp"])
            for a, b in zip(calls, calls[1:]):
                try: g = ts(b["timestamp"]) - ts(a["timestamp"])
                except Exception: continue
                A.append(g - (a.get("duration_ms") or 0) / 1000); B.append(g - (b.get("duration_ms") or 0) / 1000)
    A, B = np.array(A), np.array(B)
    rows.append(dict(source=os.path.relpath(d, _os.environ.get("EAB_DATA", "data") + ""), pairs=len(A),
                     viol_start_semantics=float((A < -1).mean()), viol_end_semantics=float((B < -1).mean()),
                     q01_end=float(np.quantile(B, .01)), q50_end=float(np.quantile(B, .5))))
    print(rows[-1], flush=True)
import csv
out = os.path.join(ROOT, "results", "eab", "rev5", "design5", "ghcp_timestamp_semantics.csv")
with open(out, "w", newline="") as fh:
    w = csv.DictWriter(fh, rows[0].keys()); w.writeheader(); w.writerows(rows)
