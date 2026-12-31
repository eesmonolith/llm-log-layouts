"""rev7 item 2: thread structure of every window (alt_views.thread_assign): threads per session, requests that start a new thread, and stored message rows of the sess / thread / glob views (counts only, no compression).
usage: python -I code/eab_rev7/thread_stats.py [workload/tag ...]  -> results/eab/rev7/thread_stats.csv"""
import csv, os, sys, hashlib
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
import numpy as np
from eab_arrival import mech_scope as MS
import alt_views as AV
W = sys.argv[1:] or ["exgentic/d0224", "exgentic/d0128", "exgentic/v2d0224", "exgentic/v2d0503", "exgentic/v2d0423", "exgentic/v2d0128", "openhands/ohs21", "openhands/ohs22", "exgentic/v2r0125", "exgentic/v2r0412", "exgentic/v2r0421"]
rows = []
for wt in W:
    w, tag = wt.split("/"); ws = MS.Lite(w, tag)
    par, lcp = AV.thread_assign(ws); first = ws.req_turn == 0
    newthr = (par < 0) & ~first
    ext_prev = (par == np.arange(len(par)) - 1) & ~first
    n_thr = int(first.sum() + newthr.sum()); tm_rows = int(sum(len(ws.ords[r]) - lcp[r] for r in range(len(ws.ords))))
    cont, role, tool, ext = (ws.msg.column(c).to_pylist() for c in ("content", "role", "tool_name", "extra"))
    glob = len({hashlib.blake2b(f"{role[i]}\x00{tool[i]}\x00{cont[i]}\x00{ext[i]}".encode("utf-8", "surrogatepass"), digest_size=8).digest() for i in range(ws.msg.num_rows)})
    rows.append(dict(window=wt, sessions=len(ws.sids), requests=len(ws.ords), threads=n_thr, threads_per_session=round(n_thr / len(ws.sids), 3), requests_new_thread=int(newthr.sum()),
                     frac_requests_extend_previous=round(float(ext_prev.sum() / max(1, (~first).sum())), 4), sess_rows=ws.msg.num_rows, thread_rows=tm_rows, glob_rows=glob, thread_over_sess_rows=round(tm_rows / ws.msg.num_rows, 4), glob_over_sess_rows=round(glob / ws.msg.num_rows, 4)))
    print(rows[-1], flush=True)
p = os.path.join(env7.OUT, "thread_stats.csv"); new = not os.path.exists(p)
with open(p, "a", newline="") as fh:
    w_ = csv.DictWriter(fh, list(rows[0]));
    if new: w_.writeheader()
    w_.writerows(rows)
