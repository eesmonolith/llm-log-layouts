"""W2 check: is the bulk-order stored-size ratio r1 = S(request view) / S(message view) (design_draft3 Section 3) measurable on a small session sample?
For each workload: r1 on ALL sessions (bulk order = staged session order) and on random session samples of fraction f (K draws each, bulk order of the sample).
Layouts: zstd-3 stream default window, zstd-3 --long=31 (eab_arrival/layouts.py, same bytes as arrival_bytes.csv at N=1). Also the raw ratio F = API bytes / message bytes.
usage: r1_sample.py <workload> <tag> <fracs,comma> <draws> <out.csv>"""
import csv, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np
from eab_arrival import core as C, layouts as LY
w, tag, fracs, K, out = sys.argv[1], sys.argv[2], [float(x) for x in sys.argv[3].split(",")], int(sys.argv[4]), sys.argv[5]
ws = C.WS(w, tag)
S = len(ws.sids)
cfgs = ["z3_default", "z3_long31"]


def measure(sess):
    sess = np.sort(sess)
    perm = np.concatenate([np.arange(ws.off[s], ws.off[s + 1]) for s in sess]).astype(np.int64)
    msg_order, newc = ws.message_order(perm)
    parts = ws.partitions(perm, 16 << 20)
    za, raw = LY.zstd_api(ws, perm, parts, cfgs)
    zn, rawn = LY.zstd_norm(ws, perm, parts, msg_order, newc, cfgs)
    res = {"sessions": len(sess), "api_raw": int(ws.body_len[perm].sum()), "msg_raw": int(rawn)}
    res["F_raw"] = res["api_raw"] / res["msg_raw"]
    for c in cfgs:
        res["r1_" + c] = za[c] / sum(zn[c])
    return res


rows = []
t0 = time.time()
full = measure(np.arange(S))
rows.append(dict(workload=w, tag=tag, frac=1.0, draw=0, **full))
print("full", full, round(time.time() - t0), "s", flush=True)
rng = np.random.default_rng(20261028)
for f in fracs:
    k = max(2, int(round(f * S)))
    for d in range(K):
        sess = rng.choice(S, size=k, replace=False)
        r = measure(sess)
        rows.append(dict(workload=w, tag=tag, frac=f, draw=d, **r))
    sub = [x for x in rows if x["frac"] == f]
    errs = [abs(x["r1_z3_default"] / full["r1_z3_default"] - 1) for x in sub]
    print(f, "sessions", k, "median|err| z3_default", round(float(np.median(errs)), 3), "max", round(max(errs), 3), flush=True)
with open(out, "a", newline="") as fh:
    wr = csv.DictWriter(fh, list(rows[0].keys()))
    if fh.tell() == 0:
        wr.writeheader()
    wr.writerows(rows)
