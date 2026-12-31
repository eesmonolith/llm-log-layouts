"""Stage a 3 GB (API view) hash-priority subset of a public workload (same rule as the full3g subsets: cap 3e9 B, max_frac 0.05)
as processed/eab/<workload>/<tag>. usage: stage_public_3g.py <workload> <tag> [cap_bytes=3e9] [max_frac=0.05]  (smoke subsets of the paper used cap 2e8, max_frac 0.25)"""
import json, os, sys
CODE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, CODE)
from eab import stage as ST
w, tag = sys.argv[1], sys.argv[2]
cap = float(sys.argv[3]) if len(sys.argv) > 3 else 3e9
mf = float(sys.argv[4]) if len(sys.argv) > 4 else 0.05
sids, sel = ST.select(w, cap, mf)
summ, params = ST.stage(w, tag, sids=sids)
d = ST.wdir(w, tag)
sel["staged"] = {k: summ[k] for k in ("sessions", "requests", "messages", "api_view_bytes", "message_view_bytes")}
json.dump(sel, open(os.path.join(d, "selection.json"), "w"), indent=1)
ST.materialize_api(d)
print(w, tag, sel["staged"])
