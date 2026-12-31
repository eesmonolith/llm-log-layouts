#!/usr/bin/env python3
"""Reproduce, with the ORIGINAL generators, the insertion orders behind the measured time-key cells and export them as small Parquet files
(processed/pvldb_che/orders/<tag>__<order>__{req,msg}.parquet):
  req: sid, turn, seq            (seq = position of the request in the log order = value of the stored `seq` column)
  msg: sid, ord, mseq, mpos      (mseq = seq of the arrival that first introduced the message; mpos = position in message first-occurrence order, tie-break)
Orders: 'real' = timestamps of calls.parquet (code/eab_rev4/realorder.py), 'bulk' = arrival_order(n_req, 1), 'naK' = GHCP-gap replay with Poisson starts bisected to mean
K active sessions (code/eab_rev5/replay_ts.py build(..., seed=1)), 'n1000' = arrival_order(n_req, 1000) (seed 20261027 in code/eab_arrival/core.py).
Also writes orders_check.csv with n_inserts (batches) and mean active sessions for comparison with the logged e7 values.  Reads processed/eab (read-only)."""
import os as _os
import os, sys, csv, time
CODE = str(__import__("pathlib").Path(__file__).resolve().parents[1])   # PACKAGE PATCH: code directory of this file (EAB_ROOT is the data work tree)
sys.path.insert(0, CODE)
os.environ.setdefault("EAB_ROOT", _os.environ.get("EAB_ROOT") or str(__import__("pathlib").Path(__file__).resolve().parents[2]))
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO
from eab_rev5 import replay_ts as RT
ROOT = os.environ["EAB_ROOT"]
OUT = ROOT + "/processed/pvldb_che/orders"; os.makedirs(OUT, exist_ok=True)
NPZ = ROOT + "/processed/eab_rev5/ghcp_0601.npz"
JOBS = {"ohs21": ("openhands", ["real", "bulk"]), "ohs22": ("openhands", ["real", "bulk"]),
        "full3g_r4": ("swe_agent", ["bulk", "na25", "na100", "na400"]), "full3g_v2": ("swe_rebench", ["bulk", "n1000"])}
sel = sys.argv[1:] or list(JOBS)
chk = []
for tag in sel:
    wl, orders = JOBS[tag]; t0 = time.time()
    ws = C.WS(wl, tag)
    TS = None
    cp = os.path.join(ws.d, "calls.parquet")
    if os.path.exists(cp): TS = np.asarray(pq.read_table(cp, columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
    print(tag, "loaded", round(time.time() - t0, 1), "s; requests", len(ws.req_sess), "messages", ws.msg.num_rows, flush=True)
    for o in orders:
        act = None
        if o == "real": perm = RO.real_order(ws, TS)[0]
        elif o == "bulk": perm = C.arrival_order(ws.n_req, 1)[0]
        elif o.startswith("na"):
            ts = RT.build(ws, RO, float(o[2:]), 1, NPZ); perm, _, a = RO.real_order(ws, ts); act = float(a.mean())
        else: perm = C.arrival_order(ws.n_req, int(o[1:]))[0]
        mo, newc = ws.message_order(perm)
        n_ins = len(ws.batches(perm))
        # request side
        sids_arr = np.array(ws.sids, dtype=object)
        rs = sids_arr[ws.req_sess[perm]]
        pq.write_table(pa.table({"sid": pa.array(rs.tolist(), pa.string()), "turn": pa.array(ws.req_turn[perm].astype(np.int32)), "seq": pa.array(np.arange(len(perm), dtype=np.uint64))}),
                       f"{OUT}/{tag}__{o}__req.parquet")
        # message side
        sess_of_msg = np.repeat(np.arange(len(ws.sids)), ws.n_msg)
        ms = sids_arr[sess_of_msg[mo]]; mord = (mo - ws.moff[sess_of_msg[mo]]).astype(np.int32)
        mseq = np.repeat(np.arange(len(perm), dtype=np.uint64), newc)
        pq.write_table(pa.table({"sid": pa.array(ms.tolist(), pa.string()), "ord": pa.array(mord), "mseq": pa.array(mseq), "mpos": pa.array(np.arange(len(mo), dtype=np.int64))}),
                       f"{OUT}/{tag}__{o}__msg.parquet")
        chk.append(dict(tag=tag, order=o, requests=len(perm), n_inserts=n_ins, mean_active=("" if act is None else round(act, 2)), msgs_in_order=len(mo), msgs_in_parquet=ws.msg.num_rows))
        print(chk[-1], flush=True)
    del ws
with open(ROOT + "/results/pvldb_che/orders_check%s.csv" % ("" if not sys.argv[1:] else "_" + "_".join(sys.argv[1:])), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(chk[0])); w.writeheader(); w.writerows(chk)
