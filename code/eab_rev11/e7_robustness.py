"""Bounded E7 robustness: public content x seed x Na x key, fixed B128/W27.

No rev10 cells are silently reused: old cells have no permutation or input
fingerprint. Run one workload per invocation, on an explicitly isolated slot.
Byte measurements only; simultaneous lanes must not be used for timing claims.

Example (root chooses server slot/cpus and launches remotely):
 EAB10_SLOT=7 EAB10_POOL=4 EAB10_POOL_ZERO=1 EAB10_MEMGB=30 \
 python -I code/eab_rev11/e7_robustness.py swe_agent:full3g_r4
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e7_orders as O


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("workload", help="staged workload:tag")
    ap.add_argument("--seeds", default="1,2,3")
    ap.add_argument("--targets", default="100,400")
    ap.add_argument("--views", default="req", choices=("req", "msg", "req,msg"))
    ap.add_argument("--skip-bulk", action="store_true", help="omit bulk cells; model validation is relative unless a matching bulk is supplied")
    ap.add_argument("--ghcp", default=str(O.ROOT / "processed/eab_rev5/ghcp_0601.npz"))
    ap.add_argument("--out", default=str(O.REPO / "results/eab/rev11/e7"))
    ap.add_argument("--plan-only", action="store_true", help="inspect staged row counts; no CH server started")
    ap.add_argument("--max-cells", type=int, default=32)
    a = ap.parse_args()
    workload, tag = a.workload.split(":", 1)
    seeds = list(dict.fromkeys(map(int, a.seeds.split(","))))
    targets = list(dict.fromkeys(map(float, a.targets.split(","))))
    views = a.views.split(",")
    files = O.stage_paths(workload, tag)
    import pyarrow.parquet as pq
    import numpy as np
    nr = np.asarray(pq.read_table(files["sessions"], columns=["n_requests"])["n_requests"].to_numpy())
    nonempty = int((nr > 0).sum())
    if any(not 0 < n <= nonempty for n in targets):
        raise SystemExit(f"Infeasible targets {targets}: only {nonempty} nonempty sessions in {workload}:{tag}")
    cells = (len(seeds) * len(targets) + int(not a.skip_bulk)) * len(views) * 2
    if cells > a.max_cells:
        raise SystemExit(f"{cells} planned cells exceeds explicit bound {a.max_cells}")
    print(json.dumps(dict(workload=workload, tag=tag, sessions=nonempty,
                          requests=int(nr.sum()), cells=cells, seeds=seeds,
                          targets=targets, views=views, block_MiB=128,
                          codec="ZSTD(3, 27)", semi_synthetic=True)), flush=True)
    if a.plan_only:
        return
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("EAB10_OUT", str(out.parent))
    os.environ.setdefault("EAB10_SLOT", "7")
    import common10 as H
    # Hold a slot-wide lock for this script's complete lifetime. Never kill jobs.
    Path(H.R10).mkdir(parents=True, exist_ok=True)
    lock = open(Path(H.R10) / "rev11_e7.lock", "a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit(f"Another rev11 E7 run owns slot {H.SLOT}")
    manifest = O.source_manifest(workload, tag, a.ghcp)
    input_fingerprint = O.hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    manifest.update(seeds=seeds, targets=targets, views=views, block_MiB=128,
                    codec="ZSTD(3, 27)", script_sha256=O.sha256(__file__))
    fingerprint = O.hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    mf = out / f"e7_manifest_{tag}_slot{H.SLOT}.json"
    if mf.exists() and json.loads(mf.read_text()) != manifest:
        raise SystemExit(f"Manifest differs from previous invocation: {mf}; choose another output directory")
    mf.write_text(json.dumps(manifest, indent=2) + "\n")
    H.WINDOWS[tag] = workload
    W = H.Win(tag, orders=())
    H.start()
    LY = H.patch()
    csv_path = str(out / f"e7_cells_slot{H.SLOT}.csv")
    existing = H.done_keys(csv_path, ["tag", "view", "order", "key", "cfg_name", "state", "run_fingerprint"])
    for perm, info in O.make_orders(W.ws, seeds, targets, a.ghcp, not a.skip_bulk):
        order = info["order"]
        W.add_order(order, perm)
        H.append_csv(str(out / f"e7_orders_slot{H.SLOT}.csv"), dict(tag=tag, workload=workload, **info, run_fingerprint=fingerprint))
        for view in views:
            for key in ("sess", "time"):
                done = (tag, view, order, key, "W27", "final", fingerprint)
                if done in existing:
                    H.log("SKIP fingerprinted final", done)
                    continue
                cfg = dict(name="W27", codec="ZSTD(3, 27)", block_MiB=128)
                extra = dict(workload=workload, **{k: v for k, v in info.items() if k not in ("order", "requests")},
                             semi_synthetic=int(order != "bulk"), run_fingerprint=fingerprint,
                             input_fingerprint=input_fingerprint)
                # No unbounded retries, and explicit failure records survive interruption.
                try:
                    rows = H.run_cell(LY, W, order, view, key, cfg, csv_path, extra)
                    H.log("FINAL", tag, order, view, key, rows[-1]["bytes"])
                except Exception as e:
                    H.append_csv(str(out / f"e7_failures_slot{H.SLOT}.csv"),
                                 dict(tag=tag, workload=workload, order=order, view=view,
                                      key=key, cfg_name="W27", run_fingerprint=fingerprint,
                                      error_type=type(e).__name__,
                                      time=time.strftime("%Y-%m-%d %H:%M:%S %Z")))
                    raise
        # Large order auxiliary arrays are bounded to the current order.
        del W.orders[order]
    print("DONE", a.workload, flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Driver errors may contain payload values; export only their type.
        print(json.dumps(dict(failed=True, error_type=type(exc).__name__)), file=sys.stderr, flush=True)
        sys.exit(1)
