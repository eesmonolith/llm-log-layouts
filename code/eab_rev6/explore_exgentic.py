import pyarrow.parquet as pq,glob,sys,json,collections
import numpy as np
from datetime import datetime
root=sys.argv[1]
rows=[]
for f in sorted(glob.glob(root+"/data/*.parquet")):
    p=pq.ParquetFile(f)
    for rg in range(p.metadata.num_row_groups):
        t=p.read_row_group(rg,columns=["harness","benchmark","session_id","models","spans"]).to_pylist()
        for r in t:
            sp=r["spans"]
            st=[s["start_time"] for s in sp]; en=[s["end_time"] for s in sp]
            rows.append(dict(sid=r["session_id"],h=r["harness"],b=r["benchmark"],n=len(sp),
              t0=min(st),t1=max(en),first=st[:2],types=collections.Counter(s["name"]+"|"+str(s["attributes"].get("gen_ai.operation.name")) for s in sp)))
print(len(rows))
print(rows[0]); 
def P(s): return datetime.fromisoformat(s.replace("Z","+00:00")).timestamp()
ts=[(P(r["t0"]),P(r["t1"]),r) for r in rows]
print("min",min(a for a,_,_ in ts),"max",max(b for _,b,_ in ts))
import datetime as d
print(d.datetime.utcfromtimestamp(min(a for a,_,_ in ts)),d.datetime.utcfromtimestamp(max(b for _,b,_ in ts)))
ev=[]
for a,b,_ in ts: ev+= [(a,1),(b,-1)]
ev.sort(); c=0;m=0
for t,x in ev: c+=x; m=max(m,c)
print("max concurrent",m)
dur=np.array([b-a for a,b,_ in ts]); print("dur quantiles",np.quantile(dur,[.05,.5,.95]))
pref=collections.Counter(r["sid"].split("_")[0] for _,_,r in ts); print(len(pref),pref.most_common(5))
print(collections.Counter(r["h"] for _,_,r in ts)); 
tc=collections.Counter()
for _,_,r in ts: tc.update(r["types"])
print(tc)
