"""E7: crossover of tuned time key vs tuned session key at high concurrency. SEMI-SYNTHETIC: content and session lengths from public SWE trajectories, timing either GHCP intra-session gaps with a
Poisson session-start process bisected to a mean number of active sessions N_a (rev5 replay, eab_rev5/replay_ts.py, seed 1, ghcp_0601.npz) or the synthetic slot model N = 1000 (eab_arrival.core.arrival_order).
Cells: workload x order in {bulk, na25, na100, na400 | n1000} x view {req,msg} x key {sess,time} x window W in {2^21, 2^24, 2^27} (ZSTD(3, W), 128 MiB blocks every column). bulk only at W = 2^27.
Batch protocol (merges stopped during load, released, OPTIMIZE FINAL) as rev9 / E2, states premerge / merged / final.
usage: EAB10_SLOT=k python -I e7_crossover.py <workload>:<tag> <orders comma list> [--views] [--keys] [--wins 21,24,27]"""
import os, sys, argparse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common10 import *
ap = argparse.ArgumentParser(); ap.add_argument("wl"); ap.add_argument("orders"); ap.add_argument("--views", default="req,msg"); ap.add_argument("--keys", default="sess,time"); ap.add_argument("--wins", default="27,24,21"); ap.add_argument("--out", default="e7"); a = ap.parse_args()
wl, tag = a.wl.split(":"); WINDOWS[tag] = wl
start(); LY = patch(); OUT = os.path.join(RES, a.out); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, f"e7_cells_slot{SLOT}.csv")
from eab_rev5 import replay_ts as RT
NPZ = os.path.join(ROOT, "processed", "eab_rev5", "ghcp_0601.npz")
W = Win(tag, orders=())
info = {}
for o in a.orders.split(","):
    if o == "bulk": perm = W.C.arrival_order(W.ws.n_req, 1)[0]
    elif o.startswith("na"):
        ts = RT.build(W.ws, W.RO, float(o[2:]), 1, NPZ); perm, _, act = W.RO.real_order(W.ws, ts); info[o] = dict(mean_active=round(float(act.mean()), 2), span_s=round(float(ts.max() - ts.min()), 1))
    elif o.startswith("n"): perm = W.C.arrival_order(W.ws.n_req, int(o[1:]))[0]; info[o] = dict(slot_N=int(o[1:]))
    else: raise SystemExit("bad order " + o)
    W.add_order(o, perm); log("order", o, info.get(o))
for o in a.orders.split(","):
    done = done_keys(CSV, ["tag", "view", "order", "key", "cfg_name", "state"])
    for view in a.views.split(","):
        for key in a.keys.split(","):
            for wlog in [int(x) for x in a.wins.split(",")]:
                if o == "bulk" and wlog != 27: continue
                cfg = dict(name=f"W{wlog}", codec=f"ZSTD(3, {wlog})", block_MiB=128)
                if (tag, view, o, key, cfg["name"], "final") in done: continue
                rows = None
                for attempt in range(2):
                    try: rows = run_cell(LY, W, o, view, key, cfg, CSV, dict(workload=wl, mean_active=info.get(o, {}).get("mean_active", ""), semi_synthetic=1)); break
                    except Exception as e: log("RETRY", o, view, key, wlog, attempt, repr(e)[:300]); time.sleep(10)
                log(tag, o, view, key, cfg["name"], [(r["state"], r["bytes"], r["parts"]) for r in rows] if rows else "FAILED")
print("DONE", a.wl, a.orders, flush=True)
