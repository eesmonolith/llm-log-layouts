import pyarrow.parquet as pq,glob,sys,collections
import numpy as np
from datetime import datetime,timezone
root=sys.argv[1]
def P(s):
    d=datetime.fromisoformat(s)
    if d.tzinfo is None: d=d.replace(tzinfo=timezone.utc)
    return d.timestamp()
nz=collections.Counter(); S=[]
for f in sorted(glob.glob(root+"/data/*.parquet")):
    p=pq.ParquetFile(f)
    for rg in range(p.metadata.num_row_groups):
        for r in p.read_row_group(rg,columns=["harness","benchmark","session_id","spans"]).to_pylist():
            sp=r["spans"]
            for s in sp: nz[("aware" if "+" in s["start_time"][10:] else "naive")]+=1
            a=[P(s["start_time"]) for s in sp]; b=[P(s["end_time"]) for s in sp]
            mono=all(a[i]<=a[i+1] for i in range(len(a)-1))
            S.append((min(a),max(b),r["session_id"],r["harness"],r["benchmark"],len(sp),mono,sum(1 for s in sp if s["status"]["code"]==2)))
print(nz); print("sessions",len(S),"monotone start",sum(s[6] for s in S),"spans",sum(s[5] for s in S),"failed spans",sum(s[7] for s in S))
S.sort()
ev=[]
for s in S: ev+=[(s[0],1),(s[1],-1)]
ev.sort(); c=0;m=0;mt=0
for t,x in ev:
    c+=x
    if c>m:m=c;mt=t
print("max concurrent",m,datetime.fromtimestamp(mt,timezone.utc))
dur=np.array([s[1]-s[0] for s in S]); print("dur q",np.quantile(dur,[0,.05,.5,.95,1]))
# by run prefix
byrun=collections.defaultdict(list)
for s in S: byrun[s[2].split("_")[0]].append(s)
rows=[]
for k,v in byrun.items():
    e=[];
    for s in v: e+=[(s[0],1),(s[1],-1)]
    e.sort();c=0;mm=0
    for t,x in e: c+=x;mm=max(mm,c)
    rows.append((len(v),mm,datetime.fromtimestamp(min(s[0] for s in v),timezone.utc).isoformat()[:16],datetime.fromtimestamp(max(s[1] for s in v),timezone.utc).isoformat()[:16],collections.Counter(s[3]+"/"+s[4] for s in v).most_common(2)))
rows.sort(reverse=True)
for r in rows[:15]: print(r)
