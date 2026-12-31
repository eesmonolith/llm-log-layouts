"""Frozen Eq.5 validation for exact E7 replay orders. No ClickHouse is started.

Primary model: original rev8 keyed pass, content-defined chunks g=64, theta=1.
Secondary descriptive checks: whole-message hash and same-session-prefix model.
Block phase is uniform; B=128MiB, W is specified before measurement (default W27).
No fitting or choosing a model after seeing outcomes. Positions/serialization are
the original rev8 model's JSON stream surrogate, not exact CH column offsets.

Predict exports only aggregate T/C/inflation and fingerprints. It reads staged
message bodies on the VM. Summarize reads these aggregates and measurement CSVs.
Absolute time/sess prediction requires measured bulk sizes and is explicitly
calibrated, with session-key invariance checked separately. Without bulk it
validates the time-key bytes change Na400/Na100, where the bulk denominator
cancels and no session-key invariance assumption is needed. It never labels
measured-baseline prediction compression-free.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import statistics
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e7_orders as O


def write_csv(path, rows):
    if not rows:
        return
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(dict.fromkeys(k for row in rows for k in row))
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fields)
        w.writeheader()
        w.writerows(rows)


def load_csv(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def inflation(T, C_order, C_bulk):
    if T <= C_bulk or C_order > T + 1e-5 or C_bulk > T + 1e-5:
        raise ValueError("Invalid Eq.5 aggregate: denominator nonpositive or covered bytes > T")
    return (T - C_order) / (T - C_bulk)


def predict(a):
    import numpy as np
    modeldir = O.CODE / "eab_rev8" / "model"
    sys.path.insert(0, str(modeldir))
    import xsess as X
    import xchunk as XC
    workload, tag = a.workload.split(":", 1)
    seeds = list(dict.fromkeys(map(int, a.seeds.split(","))))
    targets = list(dict.fromkeys(map(float, a.targets.split(","))))
    wins = list(dict.fromkeys(map(int, a.wins.split(","))))
    if any(w not in (21, 24, 27) for w in wins):
        raise SystemExit("Frozen scope family permits Wlog21,24,27 only")
    # Nothing is refitted; adding these scope names leaves original implementations unchanged.
    scopes = tuple(f"e7_B128_W{w}" for w in wins)
    for name, w in zip(scopes, wins):
        X.SCOPES[name] = (1 << w, 128 << 20, None)
    manifest = O.source_manifest(workload, tag, a.ghcp)
    input_fingerprint = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    manifest.update(primary="chunk64", theta=1, chunk_mean_bytes=64,
                    secondary_models=["message_hash", "session_prefix"],
                    wins=wins, block_MiB=128, seeds=seeds, targets=targets,
                    source_xsess_sha256=O.sha256(X.__file__),
                    source_xchunk_sha256=O.sha256(XC.__file__),
                    source_model_driver_sha256=O.sha256(__file__),
                    representation="frozen rev8 JSON stream surrogate; not exact CH column offsets",
                    output="inflation only, no compression; bulk-calibrated bytes are separate")
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    manifest_path = out / f"model_manifest_{tag}.json"
    if manifest_path.exists() and json.loads(manifest_path.read_text()) != manifest:
        raise SystemExit(f"Frozen manifest differs: {manifest_path}; choose a new output directory")
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    t0 = time.monotonic()
    win = X.Win(workload, tag)
    print(json.dumps(dict(phase="loaded", tag=tag, requests=len(win.ords),
                          message_rows=len(win.mlen), unique_message_MB=win.U / 1e6)), flush=True)
    cs = XC.chunk_window(win, 64)
    # Fail before expanding per-request chunk occurrences beyond the memory budget.
    cc = np.diff(cs["cstart"])
    occurrence_count = sum(int(cc[win.moff[win.req_sess[r]] + ords].sum()) for r, ords in enumerate(win.ords))
    if occurrence_count > a.max_occurrences:
        raise SystemExit(f"{occurrence_count} chunk occurrences exceed bound {a.max_occurrences}; no pass executed")
    print(json.dumps(dict(phase="chunked", tag=tag, chunk_occurrences=occurrence_count,
                          chunk_distinct=cs["n_ids"], chunk_s=cs["t_chunk"])), flush=True)
    path = out / f"model_predictions_{tag}.csv"
    rows = load_csv(path) if path.exists() else []
    done = {(r["order"], r["view"], r["model"], r["scope"]) for r in rows}
    base = {}
    for perm, info in O.make_orders(win, seeds, targets, a.ghcp, True):
        order = info["order"]
        for view in a.views.split(","):
            for model, mode in (("chunk64", None), ("message_hash", "glob"), ("session_prefix", "sess")):
                # Bulk must be computed even on resume, to retain exact denominator.
                if order != "bulk" and all((order, view, model, scope) in done for scope in scopes):
                    continue
                if model == "chunk64":
                    result = XC.vector_pass(win, cs, perm, view, scopes=scopes)
                else:
                    result = X.scope_pass(win, perm, view, mode, scopes=scopes)
                if order == "bulk":
                    for scope in scopes:
                        base[(view, model, scope)] = (result["T"], result["C"][scope])
                for scope, w in zip(scopes, wins):
                    key = (order, view, model, scope)
                    if key in done:
                        continue
                    T, C_bulk = base[(view, model, scope)]
                    if not math.isclose(T, result["T"], rel_tol=1e-10):
                        raise RuntimeError("View logical bytes changed across order")
                    rows.append(dict(workload=workload, tag=tag, view=view, **info,
                                     model=model, primary=int(model == "chunk64"), theta=1,
                                     block_MiB=128, window_log=w, scope=scope,
                                     T=T, C_order=result["C"][scope], C_bulk=C_bulk,
                                     copy_bytes=result["copy_bytes"],
                                     predicted_inflation=inflation(T, result["C"][scope], C_bulk),
                                     pass_s=result["t_pass"], input_fingerprint=input_fingerprint,
                                     prediction_kind="compression-free inflation; JSON-stream surrogate"))
                    done.add(key)
                write_csv(path, rows)
                print(json.dumps(dict(phase="predicted", tag=tag, order=order,
                                      view=view, model=model, elapsed_s=round(time.monotonic() - t0, 2))), flush=True)
    print("DONE", str(path), flush=True)


def summarize(a):
    predictions = [r for f in a.predictions for r in load_csv(f)]
    # New exact-order cells only. Any duplicate/retry that disagrees is rejected.
    cells = {}
    for f in a.cells:
        for r in load_csv(f):
            if r.get("state") != "final":
                continue
            k = (r["tag"], r["order"], r["view"], r["key"], r["cfg_name"])
            if k in cells and cells[k]["bytes"] != r["bytes"]:
                raise SystemExit(f"Conflicting final rows for {k}; choose validated attempt explicitly")
            cells[k] = r
    pairs = []
    for k, sess in sorted(cells.items()):
        tag, order, view, key, cfg = k
        if key != "sess":
            continue
        timed = cells.get((tag, order, view, "time", cfg))
        if timed is None:
            continue
        for field in ("permutation_sha256", "input_fingerprint"):
            if not sess.get(field) or sess.get(field) != timed.get(field):
                raise SystemExit(f"Missing or mismatched {field} for pair {k}")
        pairs.append(dict(tag=tag, order=order, view=view, cfg=cfg, seed=sess["seed"],
                          target_Na=sess["target_Na"], mean_active=sess["mean_active"],
                          sess_bytes=int(sess["bytes"]), time_bytes=int(timed["bytes"]),
                          measured_time_over_sess=int(timed["bytes"]) / int(sess["bytes"]),
                          failed_merges=int(sess["failed_all"]) + int(timed["failed_all"]),
                          permutation_sha256=sess["permutation_sha256"], input_fingerprint=sess["input_fingerprint"]))
    pmap = {(p["tag"], p["order"], p["view"], p["cfg"]): p for p in pairs}
    joined = []
    for r in predictions:
        cfg = "W" + r["window_log"]
        p = pmap.get((r["tag"], r["order"], r["view"], cfg))
        if not p:
            continue
        if r["permutation_sha256"] != p["permutation_sha256"] or r["input_fingerprint"] != p["input_fingerprint"]:
            raise SystemExit("Prediction and measured order/input fingerprints differ")
        row = dict(p, model=r["model"], primary=r["primary"], predicted_inflation=float(r["predicted_inflation"]))
        bulk = pmap.get((r["tag"], "bulk", r["view"], cfg))
        if bulk:
            row.update(measured_time_inflation=p["time_bytes"] / bulk["time_bytes"],
                       measured_sess_inflation=p["sess_bytes"] / bulk["sess_bytes"],
                       bulk_calibration_time_over_sess=bulk["measured_time_over_sess"],
                       calibrated_predicted_time_over_sess=float(r["predicted_inflation"]) * bulk["measured_time_over_sess"],
                       calibrated_kind="Eq5 inflation times measured bulk time/sess bytes ratio")
            row["calibrated_pred_over_measured"] = row["calibrated_predicted_time_over_sess"] / p["measured_time_over_sess"]
        joined.append(row)
    relative = []
    groups = {}
    for row in joined:
        if row["order"] == "bulk":
            continue
        groups.setdefault((row["tag"], row["view"], row["seed"], row["cfg"], row["model"]), {})[float(row["target_Na"])] = row
    for (tag, view, seed, cfg, model), targets in sorted(groups.items()):
        if 100.0 not in targets or 400.0 not in targets:
            continue
        low, high = targets[100.0], targets[400.0]
        pred = high["predicted_inflation"] / low["predicted_inflation"]
        meas = high["time_bytes"] / low["time_bytes"]
        relative.append(dict(tag=tag, view=view, seed=seed, cfg=cfg, model=model,
                             primary=high["primary"], predicted_ratio_400_over_100=pred,
                             measured_ratio_400_over_100=meas, pred_over_measured=pred / meas,
                             measured_sess_bytes_400_over_100=high["sess_bytes"] / low["sess_bytes"],
                             measured_time_over_sess_ratio_400_over_100=high["measured_time_over_sess"] / low["measured_time_over_sess"],
                             comparison_kind="time-key bytes change Na400/Na100; no bulk calibration or sess-key invariance assumption",
                             failed_merges=low["failed_merges"] + high["failed_merges"]))
    out = Path(a.out)
    write_csv(out / "model_e7_pairs.csv", pairs)
    write_csv(out / "model_e7_validation.csv", joined)
    write_csv(out / "model_e7_relative.csv", relative)
    stats = []
    for tag, view, cfg in sorted({(r["tag"], r["view"], r["cfg"]) for r in pairs}):
        for target in (100.0, 400.0):
            rr = [r for r in pairs if r["target_Na"] != "" and float(r["target_Na"]) == target
                  and (r["tag"], r["view"], r["cfg"]) == (tag, view, cfg)]
            if rr:
                ratios = [r["measured_time_over_sess"] for r in rr]
                stats.append(dict(tag=tag, view=view, cfg=cfg, target_Na=target, n=len(rr),
                                  ratio_min=min(ratios), ratio_median=statistics.median(ratios), ratio_max=max(ratios)))
    write_csv(out / "model_e7_seed_summary.csv", stats)
    print(json.dumps(dict(pairs=len(pairs), validated_rows=len(joined), relative_rows=len(relative),
                          outputs=str(out), seed_summary=stats), indent=2))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("predict")
    p.add_argument("workload")
    p.add_argument("--seeds", default="1,2,3")
    p.add_argument("--targets", default="100,400")
    p.add_argument("--wins", default="27")
    p.add_argument("--views", default="req", choices=("req", "msg", "req,msg"))
    p.add_argument("--ghcp", default=str(O.ROOT / "processed/eab_rev5/ghcp_0601.npz"))
    p.add_argument("--out", default=str(O.ROOT / "results/eab/rev11/model_e7"))
    p.add_argument("--max-occurrences", type=int, default=200_000_000)
    p.set_defaults(func=predict)
    p = sp.add_parser("summarize")
    p.add_argument("--predictions", nargs="+", required=True)
    p.add_argument("--cells", nargs="+", required=True)
    p.add_argument("--out", required=True)
    p.set_defaults(func=summarize)
    a = ap.parse_args()
    a.func(a)


if __name__ == "__main__":
    main()
