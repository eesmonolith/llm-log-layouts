"""Stage the K longest sessions (by API-view bytes) of a public workload, one staged
directory per session under $EAB_JROOT (default processed/eab_rev4/long_<workload>). Then run
  EAB_JROOT=<root> EAB_SCALE_OUT=results/eab/rev4/long_<workload> python -I code/eabcli.py scale3 jlong
usage: public_long_stage.py <workload> [K=29]"""
import json, os, random, sys
CODE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, CODE)
import pandas as pd
from eab import loaders as L, stage as ST, scale3 as S3
from eab.common import PROCESSED

w = sys.argv[1]
K = int(sys.argv[2]) if len(sys.argv) > 2 else 29
root = os.environ.get("EAB_JROOT") or os.path.join(PROCESSED, "..", "eab_rev4", f"long_{w}")
os.makedirs(root, exist_ok=True)
idx = pd.read_parquet(os.path.join(PROCESSED, w, "index.parquet")).sort_values(["api", "sid"], ascending=[False, True])
top = idx.head(K)
want = {s: i for i, s in enumerate(top["sid"].tolist())}
found = 0
tot = 0
for s in L.load(w):
    i = want.get(s["sid"])
    if i is None:
        continue
    d = os.path.join(root, f"s{i:02d}")
    os.makedirs(d, exist_ok=True)
    wm = S3._BW(os.path.join(d, "messages.parquet"), ST.MSG_SCHEMA)
    wr = S3._BW(os.path.join(d, "requests.parquet"), ST.REQ_SCHEMA, max_rows=50000)
    ws = S3._BW(os.path.join(d, "sessions.parquet"), ST.SES_SCHEMA)
    P = ST.Profiler()
    P.add(s, keep_index=False)
    S3._session_rows(s, s["sid"], wm, wr, ws)
    wm.close(); wr.close(); ws.close()
    summ = P.summary()
    json.dump({k: summ[k] for k in S3.ADDITIVE}, open(os.path.join(d, "subset_stats.json"), "w"))
    rng = random.Random(7)
    n = summ["requests"]
    json.dump({"q1_turns": sorted(rng.sample(range(n), min(12, n)))}, open(os.path.join(d, "params.json"), "w"))
    tot += summ["api_view_bytes"]
    found += 1
info = {"workload": w, "selected": K, "staged": found, "api_view_bytes_total": int(tot),
        "rule": "K longest sessions by API-view bytes of the full public population (index.parquet), ties by sid"}
json.dump(info, open(os.path.join(root, "stage_info.json"), "w"))
print(info)
