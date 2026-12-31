"""Arrival-order ingest experiment (review W4). usage:
  python -I code/eab_arrival/run_arrival.py <workload> <tag> <N,N,..> [--groups zstd,parquet,ch,pg,model] [--F 16,128]
Results (appended, one row per measurement): results/eab/rev3/arrival/arrival_bytes.csv, arrival_stats.csv,
arrival_model.csv. Layout definitions: layouts.py; arrival model: core.py; model application: model_pred.py.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import numpy as np  # noqa: E402

from eab_arrival import core as C  # noqa: E402
from eab_arrival import layouts as LY  # noqa: E402

OUT = os.environ.get("ARR_OUT") or os.path.join(C.RES, "arrival")
os.makedirs(OUT, exist_ok=True)
MIB = 1 << 20


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


FIELDS = {
    "arrival_bytes.csv": ["workload", "tag", "sessions", "requests", "api_bytes", "N", "N_eff", "view", "layout", "config",
                          "state", "bytes", "raw_bytes", "n_files", "n_parts", "ingest_s", "merge_wait_s", "optimize_s",
                          "n_inserts", "note"],
    "arrival_stats.csv": None,
    "arrival_model.csv": ["workload", "tag", "sessions", "requests", "api_bytes", "N", "N_eff", "view", "layout", "config",
                          "state", "features_order", "pred_bytes", "pred_bulk_bytes", "coverage", "scope_eff", "error"],
}


def append(name, rows):
    if not rows:
        return
    p = os.path.join(OUT, name)
    new = not os.path.exists(p)
    keys = FIELDS[name] or list(rows[0].keys())
    if not new:
        with open(p) as fh:
            keys = next(csv.reader(fh))
    with open(p, "a", newline="") as fh:
        w = csv.DictWriter(fh, keys, extrasaction="raise")
        if new:
            w.writeheader()
        w.writerows(rows)


def sid_rank(ws):
    order = sorted(range(len(ws.sids)), key=lambda i: ws.sids[i])
    rk = np.empty(len(ws.sids), dtype=np.int64)
    rk[order] = np.arange(len(order))
    return rk


def sorted_orders(ws, rk, perm, msg_order, a, b, m0, m1):
    """(requests, messages) of arrival slice [a, b) sorted by key (sid, turn) / (sid, ord)"""
    rows = perm[a:b]
    ro = rows[np.lexsort((ws.req_turn[rows], rk[ws.req_sess[rows]]))]
    ms = msg_order[m0:m1]
    msess = np.searchsorted(ws.moff, ms, side="right") - 1
    mo = ms[np.lexsort((ws.msg_ord[ms], rk[msess]))]
    return ro, mo


def run(w, tag, Ns, groups, Fs):
    ws = C.WS(w, tag)
    S = len(ws.sids)
    base = {"workload": w, "tag": tag, "sessions": S, "requests": len(ws.ords), "api_bytes": int(ws.body_len.sum())}
    log(w, tag, "sessions", S, "requests", len(ws.ords), "api bytes", base["api_bytes"])
    rk = sid_rank(ws)
    wl_cache = {}
    for N in Ns:
        Neff = min(N, S)
        perm, times, active = C.arrival_order(ws.n_req, N)
        st = C.arrival_stats(ws, perm, active)
        append("arrival_stats.csv", [dict(base, N=N, N_eff=Neff, **st)])
        msg_order, newc = ws.message_order(perm)
        parts16 = ws.partitions(perm, 16 * MIB)
        batches = ws.batches(perm)
        b = dict(base, N=N, N_eff=Neff)
        log("N", N, "gap_bytes_wp50", round(st["gap_bytes_wp50"]), "frac<=2MiB", round(st["frac_gap_le_2MiB"], 3))
        if "zstd" in groups:
            t0 = time.time()
            za, raw = LY.zstd_api(ws, perm, parts16, list(LY.ZCFG))
            zn, rawn = LY.zstd_norm(ws, perm, parts16, msg_order, newc, list(LY.ZCFG))
            rows = []
            for cfg in LY.ZCFG:
                rows.append(dict(b, view="api", layout="zstd_stream", config=cfg, state="stream", bytes=za[cfg],
                                 raw_bytes=raw))
                rows.append(dict(b, view="norm", layout="zstd_stream", config=cfg, state="stream",
                                 bytes=sum(zn[cfg]), raw_bytes=rawn))
            append("arrival_bytes.csv", rows)
            log("zstd done", round(time.time() - t0, 1), "s")
        if "parquet" in groups:
            for F in Fs:
                t0 = time.time()
                parts = ws.partitions(perm, F * MIB)
                pr = LY.parquet_sizes(ws, perm, parts, msg_order, newc, f"pq_{w}_{N}_{F}")
                append("arrival_bytes.csv", [dict(b, view=v, layout="parquet", config=f"F{F}MiB", state="files",
                                                  bytes=pr[v][0], n_files=pr[v][1]) for v in ("api", "norm")])
                log("parquet F", F, "done", round(time.time() - t0, 1), "s")
        if "ch" in groups:
            for key in ("sidkey", "timekey"):
                for view in ("api", "norm"):
                    t0 = time.time()
                    try:
                        res, tm = LY.ch_run(ws, perm, batches, msg_order, newc, key, view)
                    except Exception as e:
                        log("CH FAILED", key, view, repr(e)[:300])
                        append("arrival_bytes.csv", [dict(b, view=view, layout="clickhouse", config=key,
                                                          state="error", bytes=-1, note=repr(e)[:200])])
                        continue
                    append("arrival_bytes.csv", [dict(b, view=view, layout="clickhouse", config=key, state=s,
                                                      bytes=v[0], n_parts=v[1], **tm) for s, v in res.items()])
                    log("ch", key, view, {s: v for s, v in res.items()}, tm, round(time.time() - t0, 1), "s")
        if "pg" in groups:
            t0 = time.time()
            d = LY.write_arrival_dir(ws, perm, msg_order, f"pg_{w}_{N}")
            r = LY.pg_run(d)
            import shutil
            shutil.rmtree(d, ignore_errors=True)
            append("arrival_bytes.csv", [dict(b, view=v, layout="postgresql", config="pglz", state="heap+toast+index",
                                              bytes=r[v]) for v in ("api", "norm")])
            log("pg", r, round(time.time() - t0, 1), "s")
        if "model" in groups:
            t0 = time.time()
            try:
                model_N(ws, rk, perm, msg_order, newc, batches, b, wl_cache, Fs)
            except Exception:
                log("MODEL FAILED", traceback.format_exc()[-1500:])
            log("model done", round(time.time() - t0, 1), "s")
        del perm, msg_order, newc


def feats_for(ws, which, req_order, msg_order, tag):
    from eab_arrival import model_pred as MP
    row, arrs = {}, {}
    for name in which:
        wr = MP.build_arrays(ws, name, req_order, msg_order)
        r, a = MP.stream_feats(wr, name)
        row.update(r)
        arrs.update(a)
        del wr
    return row, arrs


def make_wl(ws, which, req_order, msg_order, tag):
    from eab_arrival import model_pred as MP
    row, arrs = feats_for(ws, which, req_order, msg_order, tag)
    row.update(workload=ws.w, tag=tag, requests=len(ws.ords), messages=ws.msg.num_rows)
    return MP.WLX(row, arrs, ws)


def model_N(ws, rk, perm, msg_order, newc, batches, b, wl_cache, Fs):
    from eab_arrival import model_pred as MP
    N = b["N"]
    # sorted order (N independent) once per workload
    if "sorted" not in wl_cache:
        allr = np.arange(len(ws.ords))
        ro = allr[np.lexsort((ws.req_turn, rk[ws.req_sess]))]
        msess = np.repeat(np.arange(len(ws.sids)), ws.n_msg)
        allm = np.arange(ws.msg.num_rows)
        mo = allm[np.lexsort((ws.msg_ord, rk[msess]))]
        wl_cache["sorted"] = make_wl(ws, ["api_col", "norm_col"], ro, mo, "sorted")
        log("sorted-order features done")
    wl_sorted = wl_cache["sorted"]
    wl_arr = make_wl(ws, ["api_jsonl", "norm_jsonl", "api_col", "norm_col"], perm, msg_order, f"arrival_N{N}")
    cnew = np.concatenate([[0], np.cumsum(newc)])
    ro_l, mo_l = [], []
    for (a, bb) in batches:
        ro, mo = sorted_orders(ws, rk, perm, msg_order, a, bb, int(cnew[a]), int(cnew[bb]))
        ro_l.append(ro)
        mo_l.append(mo)
    wl_bs = make_wl(ws, ["api_col", "norm_col"], np.concatenate(ro_l), np.concatenate(mo_l), f"batchsorted_N{N}")
    if "bulk" not in wl_cache:       # N=1 features (session-grouped order) used as the order-blind prediction
        wl_cache["bulk"] = wl_arr if N == 1 else None
    wl_bulk = wl_cache.get("bulk")
    nparts = {F: len(ws.partitions(perm, F * MIB)) for F in Fs}

    def cells():
        for view in ("api", "norm"):
            for cfg, (W, ldm) in {"z3_default": (1 << 21, 0), "z3_long27": (1 << 27, 1), "z3_long31": (1 << 31, 1)}.items():
                yield (dict(family="zstd_stream", view=view, level=3, scope_kind="window", scope_bytes=float(W), ldm=ldm),
                       "zstd_stream", cfg, "stream", wl_arr, "arrival")
            for F in Fs:
                s = wl_arr.st["api_col"] if view == "api" else None
                if view == "api":
                    B = wl_arr.st["api_col"].S / nparts[F]
                else:
                    B = float(wl_arr.vs[1].sum()) / nparts[F]
                yield (dict(family="parquet_duckdb", view=view, level=3, scope_kind="rowgroup_rows", block_override=B),
                       "parquet", f"F{F}MiB", "files", wl_arr, "arrival")
            chc = dict(family="clickhouse", view=view, level=3, scope_kind="max_block", minb=64 << 10, maxb=1 << 20,
                       gran=8192, granb=10 << 20)
            yield chc, "clickhouse", "sidkey", "premerge", wl_bs, "batch_sorted"
            yield chc, "clickhouse", "sidkey", "merged", wl_sorted, "sorted"
            yield chc, "clickhouse", "sidkey", "final", wl_sorted, "sorted"
            for st_ in ("premerge", "merged", "final"):
                yield chc, "clickhouse", "timekey", st_, wl_arr, "arrival"
            yield (dict(family="pg", view=view, level=0, scope_kind="value", param="pglz"), "postgresql", "pglz",
                   "heap+toast+index", wl_sorted, "sorted")

    rows = []
    for c, layout, cfg, state, wl, order in cells():
        row = dict(b, view=c["view"], layout=layout, config=cfg, state=state, features_order=order)
        c2 = dict(c, workload=ws.w, tag=ws.tag)
        try:
            pred, cov, scope = MP.predict_cell(wl, c2)
            row.update(pred_bytes=round(pred), coverage=round(cov, 4), scope_eff=scope)
            # order-blind prediction: the same cell with session-grouped (N=1) features
            wb = wl_bulk if wl_bulk is not None else wl_arr
            if layout in ("zstd_stream", "parquet") or (layout == "clickhouse" and cfg == "timekey"):
                pr, _, _ = MP.predict_cell(wb, c2)
                row.update(pred_bulk_bytes=round(pr))
            elif layout == "clickhouse" and state == "premerge":
                pr, _, _ = MP.predict_cell(wl_sorted, c2)
                row.update(pred_bulk_bytes=round(pr))
            else:
                row.update(pred_bulk_bytes=round(pred))
        except Exception as e:
            row.update(error=repr(e)[:200])
        rows.append(row)
    append("arrival_model.csv", rows)
    if N == 1:
        wl_cache["bulk"] = wl_arr


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("workload")
    ap.add_argument("tag")
    ap.add_argument("Ns")
    ap.add_argument("--groups", default="zstd,parquet,ch,pg,model")
    ap.add_argument("--F", default="16,128")
    a = ap.parse_args()
    run(a.workload, a.tag, [int(x) for x in a.Ns.split(",")], set(a.groups.split(",")),
        [int(x) for x in a.F.split(",")])


if __name__ == "__main__":
    main()
