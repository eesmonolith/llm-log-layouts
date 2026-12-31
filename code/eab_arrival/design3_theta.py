"""Design-3 check of the theta interpretation ((internal design note, not published), Statement 2):
theta < 1 iff a re-sent byte whose own-session copy is out of scope still has a nearer copy in another session
(system prompt, tool schemas, shared boilerplate). Proxy: s = R-weighted fraction of re-sent message bytes whose
exact (role, tool, content) occurs in >= 2 sessions; predicted theta ~ 1 - s.
usage: python -I code/eab_arrival/design3_theta.py <outdir>
"""
import collections
import hashlib
import os
import sys

import pandas as pd
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab.common import PROCESSED  # noqa: E402

PAIRS = [("studychat", "smoke_v2"), ("wildchat", "smoke_v2"), ("swe_agent", "smoke_v2"), ("swe_rebench", "full3g_v2")]
rows = []
for w, tag in PAIRS:
    d = os.path.join(PROCESSED, w, tag)
    m = pq.read_table(os.path.join(d, "messages.parquet"), columns=["sid", "ord", "role", "tool_name", "content"])
    sid, ordc, role, tool, cont = (m.column(c).to_pylist() for c in ("sid", "ord", "role", "tool_name", "content"))
    key = [hashlib.blake2b(f"{role[i]}\x00{tool[i]}\x00{cont[i]}".encode("utf-8", "replace"), digest_size=12).digest()
           for i in range(len(sid))]
    nses = collections.defaultdict(set)
    for i, k in enumerate(key):
        nses[k].add(sid[i])
    idx = {(sid[i], ordc[i]): i for i in range(len(sid))}
    r = pq.read_table(os.path.join(d, "requests.parquet"), columns=["sid", "ords"])
    occ = collections.Counter()
    for s, ords in zip(r.column("sid").to_pylist(), r.column("ords").to_pylist()):
        for o in ords:
            occ[idx[(s, o)]] += 1
    R = Rs = 0
    for i, c in occ.items():
        if c > 1:
            b = len((cont[i] or "").encode("utf-8", "replace")) * (c - 1)
            R += b
            if len(nses[key[i]]) >= 2:
                Rs += b
    rows.append(dict(workload=w, tag=tag, R_content_bytes=R, R_shared_bytes=Rs, s=Rs / R if R else 0,
                     theta_pred=1 - Rs / R if R else 1))
    print(rows[-1], flush=True)
out = pd.DataFrame(rows)
fit = pd.read_csv(os.path.join(PROCESSED, "..", "..", "results", "eab", "rev3", "mechanism", "h1_theta_fit.csv"))
out = out.merge(fit.pivot(index="workload", columns="layouts", values="theta").reset_index(), on="workload", how="left")
out.to_csv(os.path.join(sys.argv[1], "design3_theta.csv"), index=False)
print(out.round(3).to_string())
