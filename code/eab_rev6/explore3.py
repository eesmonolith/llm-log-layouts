import pyarrow.parquet as pq,glob,sys,collections,json
import numpy as np
from datetime import datetime,timezone
root=sys.argv[1]
def P(s):
    d=datetime.fromisoformat(s)
    if d.tzinfo is None: d=d.replace(tzinfo=timezone.utc)
    return d.timestamp()
S=[];dd=[];nres=collections.Counter();sysi=0;nsp=0
for f in sorted(glob.glob(root+"/data/train/*.parquet")):
    p=pq.ParquetFile(f)
    for rg in range(p.metadata.num_row_groups):
        for r in p.read_row_group(rg,columns=["run_id","session_id","harness","benchmark","spans"]).to_pylist():
            sp=r["spans"]
            a=[P(s["start_time"]) for s in sp]; b=[P(s["end_time"]) for s in sp]
            dd+= [y-x for x,y in zip(a,b)]
            nsp+=len(sp); sysi+=sum(1 for s in sp if s["attributes"].get("gen_ai.system_instructions") not in (None,"None",""))
            S.append((min(a),max(b),r["session_id"],r["run_id"],r["harness"],r["benchmark"],len(sp)))
print("sessions",len(S),"spans",nsp,"with system_instr",sysi)
dd=np.array(dd);print("span dur q",np.quantile(dd,[0,.05,.5,.95,1]))
ev=[]
for s in S: ev+=[(s[0],1),(s[1],-1)]
ev.sort();c=m=0
for t,x in ev:
    c+=x; m=max(m,c)
print("max concurrent",m)
print("t range",datetime.fromtimestamp(min(s[0] for s in S),timezone.utc),datetime.fromtimestamp(max(s[1] for s in S),timezone.utc))
