"""Which instant does a v1 span timestamp denote? Match spans of v1 and v2 by gen_ai.response.id (same LLM response) and compare v1.start_time with v2.start_time / v2.end_time.
usage: python -I code/eab_rev6/v1_v2_timing_check.py <v1_dir> <v2_dir> <out_csv>"""
import glob, sys, csv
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
        for r in pf.read_row_group(rg, columns=["session_id", "spans"]).to_pylist():
            for s in r["spans"]:
                rid = s["attributes"].get("gen_ai.response.id")
                if rid and s["status"]["code"] == 1: v1[rid] = (P(s["start_time"]), P(s["end_time"]), r["session_id"])
rows = []
for f in sorted(glob.glob(v2d + "/data/train/*.parquet")):
    pf = pq.ParquetFile(f)
    for rg in range(pf.metadata.num_row_groups):
        for r in pf.read_row_group(rg, columns=["session_id", "spans"]).to_pylist():
            for s in r["spans"]:
                rid = s["attributes"].get("gen_ai.response.id")
                if rid in v1:
                    a, b, sid = v1[rid]
                    rows.append((rid, sid == r["session_id"], a, b, P(s["start_time"]), P(s["end_time"])))
print("matched spans", len(rows), "same session id", sum(r[1] for r in rows))
if rows:
    A = np.array([r[2:] for r in rows], dtype=float)
    d_s = A[:, 0] - A[:, 2]; d_e = A[:, 0] - A[:, 3]; dur2 = A[:, 3] - A[:, 2]; dur1 = A[:, 1] - A[:, 0]
    q = lambda x: [round(float(v), 3) for v in np.quantile(x, [0.05, 0.5, 0.95])]
    print("v1.start - v2.start q05/50/95", q(d_s)); print("v1.start - v2.end   q05/50/95", q(d_e)); print("v2 duration q", q(dur2)); print("v1 duration q", q(dur1))
    print("share |v1.start - v2.end| < 1 s:", float((np.abs(d_e) < 1).mean()), " |v1.start - v2.start| < 1 s:", float((np.abs(d_s) < 1).mean()))
with open(out, "w", newline="") as fh:
    w = csv.writer(fh); w.writerow("response_id same_session v1_start v1_end v2_start v2_end".split()); w.writerows(rows)
