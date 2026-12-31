"""Write the JSON-lines inputs for CLP (clp-s) from a staged public workload, same line formats as the zstd stream layouts (layouts.zstd_api / zstd_norm).
usage: python -I code/eab_rev5/clp_export.py <workload> <tag> <N> <outdir>
files: req.jsonl  = {"sid","t","messages":[...]} per request in arrival order (request view)
       msg.jsonl  = {"sid","ord","m":{...}} per new message in order of first occurrence (message view, per-session dedup)
       idx.jsonl  = {"sid","t","ts","tok","ords":[...]} per request (request index of the message view)
Also writes oracle sets for Q2-sub: q2_sub_sids.json (sorted list of sids) and the pattern used. N = 1 bulk; N > 1 slot model (synthetic)."""
import json, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np
from eab_arrival import core as C
from eab import stage as ST
from eab.run2 import oracle_v2
w, tag, N, out = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
os.makedirs(out, exist_ok=True)
ws = C.WS(w, tag)
perm = np.arange(ws.api.num_rows) if N == 1 else C.arrival_order(ws.n_req, N)[0]
msg_order, newc = ws.message_order(perm)
mj, _, _ = ws.mj()
sid = ws.api.column("sid"); body = ws.api.column("body"); import pyarrow as pa
with open(os.path.join(out, "req.jsonl"), "w", encoding="utf-8") as f:
    for i in range(0, len(perm), 2000):
        idx = pa.array(perm[i:i + 2000]); sids = sid.take(idx).to_pylist(); bodies = body.take(idx).to_pylist(); turns = ws.req_turn[perm[i:i + 2000]].tolist()
        f.write("".join('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(s, ensure_ascii=False), t, b) for s, t, b in zip(sids, turns, bodies)))
msid = ws.msg.column("sid").to_pylist()
with open(os.path.join(out, "msg.jsonl"), "w", encoding="utf-8") as f:
    f.write("".join('{"sid":%s,"ord":%d,"m":%s}\n' % (json.dumps(msid[m], ensure_ascii=False), int(ws.msg_ord[m]), mj[m]) for m in msg_order.tolist()))
rsid = ws.req.column("sid").to_pylist(); rts = ws.req.column("ts").to_pylist(); rtok = ws.req.column("tokens").to_pylist()
with open(os.path.join(out, "idx.jsonl"), "w", encoding="utf-8") as f:
    f.write("".join(json.dumps({"sid": rsid[r], "t": int(ws.req_turn[r]), "ts": rts[r], "tok": rtok[r], "ords": ws.ords[r]}, ensure_ascii=False, separators=(",", ":")) + "\n" for r in perm.tolist()))
d0 = os.path.join(C.PROCESSED, w, tag); params = ST.load_params(d0); exp = oracle_v2(d0, params)
json.dump(dict(pattern=params["q2_pat"], sids=sorted(set(exp["pre"]["q2_sub"]))), open(os.path.join(out, "q2_sub_oracle.json"), "w"))
for fn in ("req", "msg", "idx"): print(fn, os.path.getsize(os.path.join(out, fn + ".jsonl")))
print("q2_sub pattern length", len(params["q2_pat"]), "oracle sessions", len(set(exp["pre"]["q2_sub"])))
