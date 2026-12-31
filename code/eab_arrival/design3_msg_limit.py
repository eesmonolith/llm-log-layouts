"""Design-3 check of Statement 4 (message view order sensitivity), (internal design note, not published).
For the message view (canonical message JSON lines), compare zstd level 3 (default 2 MiB window, no LDM) on
  sorted  : staged order (session, ord)          -> the N = 1 order
  arrival : first-occurrence order under the slot model at N (core.arrival_order + WS.message_order)
  shuffled: uniformly random message order       -> the N -> infinity limit (no locality left)
The shuffled/sorted ratio bounds the order sensitivity of a window codec over the message view from above
(empirically); the residual is sub-message redundancy between distinct messages.
Also reports u = U / #requests (new bytes per request), the message-view analogue of the mean request size.
usage: python -I code/eab_arrival/design3_msg_limit.py <outdir>
"""
import os
import sys

import numpy as np
import pandas as pd
import zstandard as zstd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival import core as C  # noqa: E402
from eab_arrival.mech_scope import Lite  # noqa: E402

PAIRS = [("studychat", "smoke_v2"), ("wildchat", "smoke_v2"), ("swe_agent", "smoke_v2"), ("swe_rebench", "full3g_v2")]


def z3(lines):
    c = zstd.ZstdCompressor(level=3)
    return len(c.compress(b"\n".join(lines)))


rows = []
for w, tag in PAIRS:
    ws = Lite(w, tag)
    mj, _, _ = ws.mj()
    enc = [m.encode("utf-8") for m in mj]
    U = sum(len(e) for e in enc)
    base = z3(enc)
    rec = dict(workload=w, tag=tag, msg_bytes=U, requests=len(ws.ords), u_per_req=U / len(ws.ords),
               nstar_msg_2MiB=(2 << 20) / (U / len(ws.ords)), sorted_z3=base)
    for N in (10, 100, 1000):
        perm, _, _ = C.arrival_order(ws.n_req, N)
        order, _ = ws.message_order(perm)
        rec[f"arrival_N{N}_ratio"] = z3([enc[i] for i in order.tolist()]) / base
    rng = np.random.default_rng(1)
    rec["shuffled_ratio"] = z3([enc[i] for i in rng.permutation(len(enc)).tolist()]) / base
    rows.append(rec)
    print({k: (round(v, 4) if isinstance(v, float) else v) for k, v in rec.items()}, flush=True)
pd.DataFrame(rows).to_csv(os.path.join(sys.argv[1], "design3_msg_limit.csv"), index=False)
