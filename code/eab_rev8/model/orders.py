"""Session order (bulk, N = 1) and real arrival order exactly as the rev6/rev7 matrix runs used them:
rev6 windows (d0224, d0128, v2d0224, v2d0503, ohs21, ohs22) ordered by requests.parquet ts (rev6/run_real_agent.py: RO.real_order(ws0));
rev7 windows (v2d0423, v2d0128, v2r0125, v2r0412, v2r0421) ordered by calls.parquet ts (rev7/run_matrix.py)."""
import os
import numpy as np
import pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO

REV6 = {"d0224", "d0128", "v2d0224", "v2d0503", "ohs21", "ohs22"}
WINDOWS = [("exgentic", "d0224"), ("exgentic", "d0128"), ("exgentic", "v2d0224"), ("exgentic", "v2d0503"), ("openhands", "ohs21"), ("openhands", "ohs22"),
           ("exgentic", "v2d0423"), ("exgentic", "v2d0128"), ("exgentic", "v2r0125"), ("exgentic", "v2r0412"), ("exgentic", "v2r0421")]


def orders(win):
    bulk = C.arrival_order(win.n_req, 1)[0]
    if win.tag in REV6:
        perm, _, act = RO.real_order(win)
    else:
        ts = np.asarray(pq.read_table(os.path.join(win.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
        perm, _, act = RO.real_order(win, ts)
    win.mean_active = float(act.mean())
    return {"bulk": bulk, "real": perm}
