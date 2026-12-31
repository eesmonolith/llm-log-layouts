"""Decompose frozen E7's copy loss into finite-window and frame-boundary terms.

This is a model reach calculation, not a measurement of ClickHouse's offsets or
codec matches. Positions use the unchanged rev8 JSON-stream surrogate; finite
frames assume a uniformly random block phase. Public staged bodies stay local.
Only aggregate byte weights, coverage, fingerprints and model assumptions leave
the machine. No compression, database startup, fitting, or content export occurs.

At W=B=128 MiB, for repeated-copy weight D:
  window_outside = D - C_W
  frame_boundary = C_W - C_BW
  total_uncovered = D - C_BW = window_outside + frame_boundary
Both scope probabilities are computed from the SAME pass/distances. Primary is
the unchanged chunk64 pass; same-session prefix is a declared comparator.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import sys
import time

HERE = Path(__file__).resolve().parent
CODE = HERE.parent
sys.path.insert(0, str(CODE / "eab_rev11"))
import e7_orders as O

MIB = 1 << 20
WIDTH = 128 * MIB
NO_FRAME = "reach12_W128_no_frame"
FINITE = "reach12_B128_W128"
SCOPES = (NO_FRAME, FINITE)


def read_csv(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def write_csv(path, rows):
    if not rows:
        return
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    keys = list(dict.fromkeys(k for r in rows for k in r))
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", newline="") as f:
        w = csv.DictWriter(f, keys)
        w.writeheader()
        w.writerows(rows)
    temporary.replace(path)


def fingerprint(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()


def close(a, b, label):
    if not math.isclose(float(a), float(b), rel_tol=1e-12, abs_tol=1e-5):
        raise ValueError(f"Frozen aggregate differs: {label}; {a} versus {b}")


def decompose(T, D, C_W, C_BW):
    """Deterministic algebra, with coverage denominators explicitly named."""
    T, D, C_W, C_BW = map(float, (T, D, C_W, C_BW))
    eps = max(1e-5, T * 1e-12)
    if not (-eps <= C_BW <= C_W + eps and C_W <= D + eps and D <= T + eps):
        raise ValueError("Invalid reach weights: require 0 <= C_BW <= C_W <= D <= T")
    outside = max(0.0, D - C_W)
    boundary = max(0.0, C_W - C_BW)
    total = max(0.0, D - C_BW)
    close(outside + boundary, total, "loss decomposition closure")
    share = lambda value, denom: value / denom if denom else 0.0
    return dict(
        T_bytes=T, repeated_copy_bytes=D, no_frame_in_scope_bytes=C_W,
        finite_frame_in_scope_bytes=C_BW,
        c128_copy_coverage=share(C_W, D),
        finite_B128_copy_coverage=share(C_BW, D),
        window_outside_bytes=outside, frame_boundary_loss_bytes=boundary,
        total_uncovered_copy_bytes=total,
        window_outside_fraction_of_copies=share(outside, D),
        frame_boundary_fraction_of_copies=share(boundary, D),
        window_outside_fraction_of_uncovered=share(outside, total),
        frame_boundary_fraction_of_uncovered=share(boundary, total),
        no_frame_residual_bytes=T - C_W,
        finite_frame_residual_bytes=T - C_BW,
    )


def apply_memory_cap(gib):
    """Linux address-space guard; no claim that address space equals RSS."""
    if gib <= 0:
        raise ValueError("memory cap must be positive")
    if sys.platform.startswith("linux"):
        _, old_hard = resource.getrlimit(resource.RLIMIT_AS)
        cap = int(gib * (1 << 30))
        if old_hard != resource.RLIM_INFINITY:
            cap = min(cap, old_hard)
        resource.setrlimit(resource.RLIMIT_AS, (cap, old_hard))
        return dict(guard="Linux RLIMIT_AS", address_space_cap_bytes=cap)
    return dict(guard="occurrence count only; RLIMIT_AS not changed on this OS",
                requested_address_space_cap_GiB=gib)


def reference_map(files):
    refs = {}
    for path in files:
        for r in read_csv(path):
            if r["view"] != "req" or r["model"] not in ("chunk64", "session_prefix") or r["window_log"] != "27":
                continue
            key = (r["tag"], r["order"], r["model"])
            if key in refs and refs[key] != r:
                raise ValueError(f"Conflicting frozen references for {key}")
            refs[key] = r
    return refs


def check_reference(ref, info, input_hash, result, pred, required):
    if ref is None:
        if required:
            raise ValueError(f"No frozen W27 prediction for {info['order']}")
        return "not_supplied"
    for name, actual in (("permutation_sha256", info["permutation_sha256"]),
                         ("input_fingerprint", input_hash)):
        if ref[name] != actual:
            raise ValueError(f"Frozen {name} mismatch for {info['order']}")
    close(ref["T"], result["T"], "T")
    close(ref["copy_bytes"], result["copy_bytes"], "D")
    close(ref["C_order"], result["C"][FINITE], "finite coverage C")
    close(ref["predicted_inflation"], pred, "finite inflation")
    return "matched_input_order_and_finite_prediction"


def run(a):
    guard = apply_memory_cap(a.memory_cap_gib)
    import numpy as np
    sys.path.insert(0, str(O.CODE / "eab_rev8" / "model"))
    import xsess as X
    import xchunk as XC
    X.SCOPES[NO_FRAME] = (WIDTH, None, None)
    X.SCOPES[FINITE] = (WIDTH, WIDTH, None)
    workload, tag = a.workload.split(":", 1)
    seeds = list(dict.fromkeys(map(int, a.seeds.split(","))))
    targets = list(dict.fromkeys(map(float, a.targets.split(","))))
    refs = reference_map(a.reference_predictions)
    input_manifest = O.source_manifest(workload, tag, a.ghcp)
    input_hash = fingerprint(input_manifest)
    manifest = dict(
        schema="reach-decomposition-v1", **input_manifest,
        input_fingerprint=input_hash, seeds=seeds, target_Na=targets,
        view="req", primary="chunk64", comparator="session_prefix", theta=1,
        chunk_target_mean_bytes=64, chunk_rule="unchanged rev8 rolling hash, no retuning",
        window_bytes=WIDTH, block_bytes=WIDTH,
        scope_no_frame="1[d <= W]", scope_finite="1[d <= W] * max(1 - d/B, 0)",
        position_assumption="unchanged rev8 serialized JSON request stream surrogate",
        phase_assumption="uniform random frame phase; not actual ClickHouse column offsets",
        copy_denominator="byte weight of occurrences with a nearest earlier copy under the named key family",
        event_time_assumption="semi-synthetic GHCP gaps and Poisson starts, not provider arrival",
        outputs="aggregate coverage/loss and relative Eq5 inflation; no compressed bytes prediction",
        source_reach_sha256=O.sha256(__file__), source_orders_sha256=O.sha256(O.__file__),
        source_xsess_sha256=O.sha256(X.__file__), source_xchunk_sha256=O.sha256(XC.__file__),
        reference_prediction_files={Path(p).name: O.sha256(p) for p in a.reference_predictions},
        require_reference=a.require_reference, max_chunk_occurrences=a.max_occurrences,
        memory_guard=guard,
    )
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    mf = out / f"reach_manifest_{tag}.json"
    if mf.exists() and json.loads(mf.read_text()) != manifest:
        raise SystemExit(f"Manifest changed; use a new output directory: {mf}")
    mf.write_text(json.dumps(manifest, indent=2) + "\n")
    output_path = out / f"reach_decomposition_{tag}.csv"
    rows = read_csv(output_path) if output_path.exists() else []
    done = {(r["order"], r["model"]) for r in rows}
    t0 = time.monotonic()
    win = X.Win(workload, tag)
    print(json.dumps(dict(phase="loaded", tag=tag, requests=len(win.ords), unique_message_MB=win.U / 1e6)), flush=True)
    cs = XC.chunk_window(win, 64)
    counts = np.diff(cs["cstart"])
    occurrence_count = sum(int(counts[win.moff[win.req_sess[r]] + ords].sum()) for r, ords in enumerate(win.ords))
    if occurrence_count > a.max_occurrences:
        raise SystemExit(f"{occurrence_count} expanded chunk occurrences exceed cap {a.max_occurrences}")
    print(json.dumps(dict(phase="chunked", tag=tag, chunk_occurrences=occurrence_count, chunk_s=cs["t_chunk"])), flush=True)
    bulk = {}
    for perm, info in O.make_orders(win, seeds, targets, a.ghcp, True):
        order = info["order"]
        for model in ("chunk64", "session_prefix"):
            if order != "bulk" and (order, model) in done:
                continue
            result = (XC.vector_pass(win, cs, perm, "req", scopes=SCOPES) if model == "chunk64"
                      else X.scope_pass(win, perm, "req", "sess", scopes=SCOPES))
            if order == "bulk":
                bulk[model] = dict(T=result["T"], D=result["copy_bytes"], C=dict(result["C"]))
            b = bulk[model]
            close(result["T"], b["T"], "order invariant T")
            close(result["copy_bytes"], b["D"], "order invariant D")
            pred = {}
            for scope in SCOPES:
                denom = b["T"] - b["C"][scope]
                if denom <= 0:
                    raise ValueError("Nonpositive frozen Eq5 denominator")
                pred[scope] = (result["T"] - result["C"][scope]) / denom
            ref = refs.get((tag, order, model))
            checked = check_reference(ref, info, input_hash, result, pred[FINITE], a.require_reference)
            if (order, model) not in done:
                row = dict(workload=workload, tag=tag, view="req", model=model,
                           primary=int(model == "chunk64"), **info,
                           input_fingerprint=input_hash, window_bytes=WIDTH, block_bytes=WIDTH,
                           **decompose(result["T"], result["copy_bytes"], result["C"][NO_FRAME], result["C"][FINITE]),
                           predicted_inflation_no_frame=pred[NO_FRAME],
                           predicted_inflation_finite_frame=pred[FINITE],
                           frozen_reference_check=checked, pass_s=result["t_pass"],
                           elapsed_s=time.monotonic() - t0,
                           phase_model="uniform random phase; JSON surrogate; not actual CH offsets")
                rows.append(row)
                done.add((order, model))
                write_csv(output_path, rows)
            print(json.dumps(dict(phase="decomposed", tag=tag, order=order, model=model,
                                  frozen_reference=checked, elapsed_s=round(time.monotonic() - t0, 2))), flush=True)
    ru = resource.getrusage(resource.RUSAGE_SELF)
    peak_rss = int(ru.ru_maxrss * (1 if sys.platform == "darwin" else 1024))
    runtime = dict(workload=workload, tag=tag, elapsed_s=time.monotonic() - t0,
                   chunk_occurrences=occurrence_count, peak_process_RSS_bytes=peak_rss,
                   n_rows=len(rows), guard=guard)
    (out / f"reach_runtime_{tag}.json").write_text(json.dumps(runtime, indent=2) + "\n")
    print(json.dumps(dict(phase="DONE", **runtime)), flush=True)


def self_test():
    import numpy as np
    # Hand-computable distances include an interior copy, the exact boundary,
    # and a copy outside the window: expected losses are 1 outside + 1.25 boundary.
    d = np.array([WIDTH / 4, WIDTH, WIDTH * 2], dtype=float)
    cw = float((d <= WIDTH).sum())
    cbw = float(((d <= WIDTH) * np.clip(1 - d / WIDTH, 0, 1)).sum())
    r = decompose(5, 3, cw, cbw)
    close(r["window_outside_bytes"], 1, "hand-computed outside")
    close(r["frame_boundary_loss_bytes"], 1.25, "hand-computed boundary")
    close(r["total_uncovered_copy_bytes"], 2.25, "hand-computed total")
    close(r["c128_copy_coverage"], 2 / 3, "copy denominator")
    # Independent tiny-window enumeration of EVERY phase verifies (1-d/B)+.
    for tiny_B in (4, 8):
        for distance in range(1, tiny_B + 2):
            exact = sum((p // tiny_B) == ((p + distance) // tiny_B) for p in range(tiny_B)) / tiny_B
            close(exact, max(1 - distance / tiny_B, 0), "enumerated random phase")
    zero = decompose(10, 0, 0, 0)
    close(zero["c128_copy_coverage"], 0, "zero-copy case")
    print("PASS independently enumerated phase probabilities and exact loss decomposition")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("workload", nargs="?", help="staged workload:tag")
    ap.add_argument("--seeds", default="1,2,3")
    ap.add_argument("--targets", default="100,400")
    ap.add_argument("--ghcp", default=str(O.ROOT / "processed/eab_rev5/ghcp_0601.npz"))
    ap.add_argument("--out", default=str(O.ROOT / "results/eab/rev12/reach"))
    ap.add_argument("--reference-predictions", nargs="*", default=[])
    ap.add_argument("--require-reference", action="store_true")
    ap.add_argument("--max-occurrences", type=int, default=160_000_000)
    ap.add_argument("--memory-cap-gib", type=float, default=48)
    ap.add_argument("--self-test", action="store_true")
    a = ap.parse_args()
    if a.self_test:
        self_test()
    elif a.workload:
        run(a)
    else:
        ap.error("provide workload:tag or --self-test")


if __name__ == "__main__":
    main()
