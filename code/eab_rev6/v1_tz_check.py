"""Is the +2 h offset of some v1 timestamps tied to naive (no zone) strings? Match v1/v2 spans by gen_ai.response.id; tabulate v1.start - v2.end (rounded to 0.5 h) by v1 string kind (aware / naive) and by session.
usage: python -I code/eab_rev6/v1_tz_check.py <v1_dir> <v2_dir> <out_csv>"""
import glob, sys, csv, collections
import numpy as np, pyarrow.parquet as pq
from datetime import datetime, timezone
v1d, v2d, out = sys.argv[1:4]
def P(s):
    d = datetime.fromisoformat(s)
    if d.tzinfo is None: d = d.replace(tzinfo=timezone.utc)
    return d.timestamp()
v1 = {}
for f in sorted(glob.glob(v1d + "/data/*.parquet")):
    pf = pq.ParquetFile(f)
    for rg in range(pf.metadata.num_row_groups):
        for r in pf.read_row_group(rg, columns=["session_id", "harness", "benchmark", "spans"]).to_pylist():
            for s in r["spans"]:
                rid = s["attributes"].get("gen_ai.response.id")
                if rid and s["status"]["code"] == 1:
                    v1[rid] = (P(s["start_time"]), "aware" if "+" in s["start_time"][10:] or s["start_time"].endswith("Z") else "naive", r["session_id"], r["harness"])
cnt = collections.Counter(); per_sess = collections.defaultdict(list)
for f in sorted(glob.glob(v2d + "/data/train/*.parquet")):
    pf = pq.ParquetFile(f)
    for rg in range(pf.metadata.num_row_groups):
        for r in pf.read_row_group(rg, columns=["session_id", "spans"]).to_pylist():
            for s in r["spans"]:
                rid = s["attributes"].get("gen_ai.response.id")
                if rid in v1 and v1[rid][2] == r["session_id"]:
                    a, kind, sid, h = v1[rid]
                    d = a - P(s["end_time"])
                    cls = "within60s" if abs(d) < 60 else ("+2h" if abs(d - 7200) < 60 else "other")
                    cnt[(kind, cls)] += 1; per_sess[sid].append((kind, cls, h))
for k, v in sorted(cnt.items()): print(k, v)
mixed = sum(1 for v in per_sess.values() if len({c for _, c, _ in v if c != "other"}) > 1)
print("sessions with matched spans", len(per_sess), "sessions mixing within60s and +2h spans", mixed)
sh = collections.Counter()
for sid, v in per_sess.items():
    c = collections.Counter(x[1] for x in v); sh[(v[0][2], "has_+2h" if c["+2h"] else "no_+2h")] += 1
for k, v in sorted(sh.items()): print("harness", k, v)
with open(out, "w", newline="") as fh:
    w = csv.writer(fh); w.writerow(["v1_string_kind", "class", "spans"]); [w.writerow([k[0], k[1], v]) for k, v in sorted(cnt.items())]
