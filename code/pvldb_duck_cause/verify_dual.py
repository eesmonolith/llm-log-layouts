"""Independent post-run accounting and export of within-table controls."""
from collections import defaultdict
from pathlib import Path
import csv
import hashlib
import json
import shutil
import sys

ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/'results/pvldb_duck_cause'
RUN=BASE/sys.argv[1]
OUT=BASE/sys.argv[2]
assert not sys.flags.optimize

def js(f): return json.loads((RUN/f).read_text())
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def read(f):
    with (RUN/f).open() as f:
        return list(csv.DictReader(f))

obs=read("obs.csv")
assert js("complete.json")==dict(calls=1350,digest=sha(RUN/'obs.csv'))
assert len(obs)==1350
for filename,h in js("environment.json")["code"].items():
    assert sha(Path(__file__).parent/filename)==h
assert js('physical.json')['body_columns']==[['body_p','Uncompressed',1,2024],['body_z','ZSTD',1,2024]]
assert js('physical.json')['matched']==2024
by=defaultdict(list)
payload={}
for o in obs:
    assert o['oracle_ok']=='1'
    assert int(o["total_ns"])==sum(int(o[f+'_ns']) for f in ("execute","fetch","codec","assemble","residual"))
    k=(o['mode'],o['source'])
    by[k].append(o)
    if o['mode']!='direct':
        key=o["probe"],o["source"]=="msg"
        b=int(o["response_B"])
        assert b==payload.setdefault(key,b) and b>0
assert len(payload)==100
summary=read("summary.csv")
assert len(summary)==len(by)==9
groups=[]
for r in summary:
    rows=by[r['mode'],r['source']]
    assert len(rows)==150 and {(int(x['run']),int(x['probe'])) for x in rows}=={(i,j) for i in (1,2,3) for j in range(50)}
    for k in ('execute','fetch','codec','assemble','residual','total'):
        value=sum(int(row[k+'_ns']) for row in rows)/(len(rows)*1e6)
        assert abs(value-float(r[k+'_ms']))<.000000501
    for j in (1,2,3):
        groups.append(dict(mode=r['mode'],source=r['source'],run=j,mean_ms=sum(int(row['total_ns']) for row in rows if int(row['run'])==j)/50e6))
rank_check=[]
for j in (1,2,3):
    for mode in ('direct','codec','http'):
        values={r['source']:r['mean_ms'] for r in groups if r['mode']==mode and r['run']==j}
        rank_check.append(values['body_p']<values['msg']<values['body_z'])
with (OUT/'dual_run_means.csv').open('w',newline='') as f:
    wr=csv.DictWriter(f,fieldnames=groups[0].keys())
    wr.writeheader()
    wr.writerows(groups)
for f in ['summary.csv','physical.json']:
    shutil.copyfile(RUN/f,OUT/('dual_'+f))
record=dict(run=RUN.name, oracle_timed=len(obs), passed_byte_checks=2024,
            all_mode_run_ranks_match=all(rank_check), rank_comparisons=len(rank_check),
            observations_per_mean=150, payload_consistency=True,
            source_sha256={f.name:sha(f) for f in RUN.iterdir() if f.is_file()},
            verifier_sha256=sha(Path(__file__)))
(OUT/'dual_checks.json').write_text(json.dumps(record,indent=2)+'\n')
print({k:v for k,v in record.items() if type(v) in (int,bool)})
