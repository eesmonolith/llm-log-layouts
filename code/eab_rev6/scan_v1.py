"""Scan Exgentic v1: per-session start/end (UTC, naive timestamps taken as UTC), ok-span count, estimated API-view bytes (input messages JSON + tool defs) -> CSV."""
import pyarrow.parquet as pq,glob,sys,collections,json,csv
from datetime import datetime,timezone
root,out=sys.argv[1],sys.argv[2]
def P(s):
    d=datetime.fromisoformat(s)
    if d.tzinfo is None: d=d.replace(tzinfo=timezone.utc)
    return d.timestamp()
roles=collections.Counter(); rows=[]
for f in sorted(glob.glob(root+"/data/*.parquet")):
    p=pq.ParquetFile(f)
    for rg in range(p.metadata.num_row_groups):
        for r in p.read_row_group(rg,columns=["session_id","harness","benchmark","spans"]).to_pylist():
            sp=r["spans"]; ok=[s for s in sp if s["status"]["code"]==1 and s["attributes"]["gen_ai.input.messages"] and s["attributes"]["gen_ai.output.messages"]]
            a=[P(s["start_time"]) for s in sp]
            tb=len(sp[0]["attributes"].get("gen_ai.tool.definitions") or "")
            ib=0
            for s in ok:
                im=s["attributes"]["gen_ai.input.messages"]; ib+=len(im)+tb
                for m in json.loads(im): roles[m["role"]]+=1
            rows.append((r["session_id"],r["harness"],r["benchmark"],min(a),max(a),len(sp),len(ok),tb,ib))
print(roles)
with open(out,"w",newline="") as fh:
    w=csv.writer(fh); w.writerow("sid harness benchmark t_first t_last_start n_spans n_ok tool_bytes api_bytes_est".split()); w.writerows(rows)
