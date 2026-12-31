"""Scan Exgentic v2: per-session start/end (aware ISO strings, UTC), ok-span counts, estimated API bytes, span-duration classes (instant <= 10 ms vs measured) per harness; string-kind check.
usage: python -I code/eab_rev6/v2_scan.py <v2_dir> <sessions_csv> <summary_txt>"""
import glob, sys, csv, collections, json
import numpy as np, pyarrow.parquet as pq
from datetime import datetime, timezone
root, out, summ = sys.argv[1:4]
def P(s):
    d = datetime.fromisoformat(s)
    if d.tzinfo is None: raise ValueError("naive")
    return d.timestamp()
rows = []; kind = collections.Counter(); dur = collections.defaultdict(list); fails = collections.Counter()
for f in sorted(glob.glob(root + "/data/train/*.parquet")):
    pf = pq.ParquetFile(f)
    for rg in range(pf.metadata.num_row_groups):
        for r in pf.read_row_group(rg, columns=["run_id", "session_id", "harness", "benchmark", "spans"]).to_pylist():
            sp = r["spans"]; a = []; ok = 0; ib = 0; tb = 0
            for s in sp:
                try: t0 = P(s["start_time"]); t1 = P(s["end_time"]); kind["aware"] += 1
                except ValueError: kind["naive"] += 1; t0 = datetime.fromisoformat(s["start_time"]).replace(tzinfo=timezone.utc).timestamp(); t1 = t0
                a.append(t0); dur[r["harness"]].append(t1 - t0)
                at = s["attributes"]
                st = s["status"]
                code = st.get("code") if isinstance(st, dict) else None
                good = at.get("gen_ai.input.messages") and at.get("gen_ai.output.messages") and code == 1
                if good: ok += 1; ib += len(at["gen_ai.input.messages"]) + len(at.get("gen_ai.tool.definitions") or "") + len(at.get("gen_ai.system_instructions") or "")
                else: fails["fail_or_empty"] += 1
            rows.append((r["run_id"], r["session_id"], r["harness"], r["benchmark"], min(a), max(a), len(sp), ok, ib))
with open(out, "w", newline="") as fh:
    w = csv.writer(fh); w.writerow("run_id sid harness benchmark t_first t_last_start n_spans n_ok api_bytes_est".split()); w.writerows(rows)
with open(summ, "w") as fh:
    fh.write(f"string kinds {dict(kind)}; fail/empty spans {dict(fails)}; sessions {len(rows)}; est api GB {sum(r[8] for r in rows)/1e9:.2f}\n")
    for h, d in dur.items():
        d = np.array(d); fh.write(f"{h}: spans {len(d)} share duration<=10ms {np.mean(d<=0.01):.3f} median {np.median(d):.4f} p95 {np.quantile(d,0.95):.2f}\n")
print(open(summ).read())
