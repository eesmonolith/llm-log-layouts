"""Frozen rev10 E7 replay construction, shared by measurements and Eq.5 analysis.

No raw content, timestamps, identifiers, or permutations are exported. Fingerprints
are aggregate provenance. Inputs are staged public data; no materialization occurs.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
CODE = HERE.parent
REPO = CODE.parent
ROOT = Path(os.environ.get("EAB_ROOT", str(REPO)))
os.environ.setdefault("EAB_ROOT", str(ROOT))
for directory in (CODE, CODE / "eab_rev10"):
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(4 << 20), b""):
            h.update(block)
    return h.hexdigest()


def stage_paths(workload, tag):
    directory = ROOT / "processed" / "eab" / workload / tag
    files = {name: directory / (name + ".parquet")
             for name in ("sessions", "messages", "requests", "api")}
    missing = [str(path) for path in files.values() if not path.is_file()]
    if missing:
        raise FileNotFoundError("Missing staged inputs (no automatic staging): " + ", ".join(missing))
    return files


def source_manifest(workload, tag, ghcp):
    files = stage_paths(workload, tag)
    files["ghcp_gaps"] = Path(ghcp)
    if not files["ghcp_gaps"].is_file():
        raise FileNotFoundError(str(ghcp))
    return {
        "workload": workload, "tag": tag,
        "inputs": {name: {"bytes": path.stat().st_size, "sha256": sha256(path)}
                   for name, path in files.items()},
        "replay_source_sha256": sha256(CODE / "eab_rev5" / "replay_ts.py"),
        "real_order_source_sha256": sha256(CODE / "eab_rev4" / "realorder.py"),
        "order_construction": "rev5 GHCP gaps, Poisson starts, 40-step rate bisection; rev10 E7 algorithm",
        "timing_label": "semi-synthetic, not production arrival",
    }


def build_order(ws, target, seed, ghcp):
    import numpy as np
    from eab_arrival import core as C
    from eab_rev4 import realorder as RO
    from eab_rev5 import replay_ts as RT

    if target is None:
        perm = C.arrival_order(ws.n_req, 1)[0]
        info = {"order": "bulk", "seed": 0, "target_Na": "", "mean_active": 1.0,
                "span_s": "", "timing_label": "session order"}
    else:
        n_sessions = int((np.asarray(ws.n_req) > 0).sum())
        if not 0 < target <= n_sessions:
            raise ValueError(f"Na={target} infeasible with {n_sessions} nonempty sessions")
        ts = RT.build(ws, RO, float(target), int(seed), str(ghcp))
        perm, _, active = RO.real_order(ws, ts)
        actual = float(active.mean())
        if abs(actual / float(target) - 1.0) > 0.02:
            raise ValueError(f"Replay target Na={target} not reached: measured {actual:.4f}")
        info = {"order": f"na{target:g}_s{seed}", "seed": int(seed),
                "target_Na": float(target), "mean_active": actual,
                "span_s": float(ts.max() - ts.min()), "timing_label": "semi-synthetic GHCP-gap replay"}
    perm = np.asarray(perm, dtype=np.int64)
    info.update(requests=len(perm), sessions=len(ws.n_req),
                permutation_sha256=hashlib.sha256(perm.astype("<i8").tobytes()).hexdigest())
    return perm, info


def make_orders(ws, seeds, targets, ghcp, include_bulk=True):
    if include_bulk:
        yield build_order(ws, None, 0, ghcp)
    for seed in seeds:
        for target in targets:
            yield build_order(ws, target, seed, ghcp)

