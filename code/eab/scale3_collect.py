"""Collect results/eab/scale_v3/raw/*.json into
  scale_matrix.csv     one row per (workload, scale, system): bytes (real or chunked-sum estimate), ingest, RSS,
                       Q1/Q2-sub/Q3-session/Q3-role/Q4-E1 p50/p95 (warm), verification
  chunk_validation.csv real full-table bytes vs the sum of disjoint chunk tables (API layouts)
  long_sessions.csv    historical test sessions: per session and total per system (aggregates only)
  model_check.csv      codec-scope model (results/eab_model/model_params.json, constants NOT refitted) vs observed
  env.json
"""
from __future__ import annotations

import csv
import glob
import json
import os
import platform
import subprocess
import sys

import numpy as np

from .common import CODE, PROCESSED, RESULTS
from .scale3 import API_KEYS as _AK, JKEYS, NORM_KEYS, OUT, RAW, snapshot

API_KEYS = _AK + ["parquet_api_t1", "duckdb_api_t1"]

SCALES = {"swe_rebench": (300, [1, 2, 4, 8, 16]), "wildchat": (145647, [1, 2, 4, 8])}
QS = ["q1", "q2_sub", "q3_session", "q3_role"]


def _k(w, tag):
    S0 = SCALES[w][0]
    s = json.load(open(os.path.join(PROCESSED, w, tag, "subset_stats.json")))
    return s, s["sessions"] / S0


def _tags(w):
    out = []
    for d in sorted(glob.glob(os.path.join(PROCESSED, w, "scale_*"))):
        b = os.path.basename(d)
        if b in ("scale_blk", "scale_chunks") or not os.path.exists(os.path.join(d, "subset_stats.json")):
            continue
        out.append(b)
    return sorted(out, key=lambda t: _k(w, t)[1])


def _raw(w, tag, key):
    p = os.path.join(RAW, f"{w}__{tag}__{key}.json")
    return json.load(open(p)) if os.path.exists(p) else None


def _chunk_bytes(w, key):
    """bytes of each chunk table: h00, h01 (half-blocks) and bNN (1x blocks)"""
    out = {}
    for p in glob.glob(os.path.join(RAW, f"{w}__chunk_*__{key}.json")):
        o = json.load(open(p))
        name = os.path.basename(p).split("__")[1].replace("chunk_", "")
        if o.get("bytes_total") and not o.get("errors"):
            out[name] = (o["bytes_total"], o.get("build", {}).get("ingest_s"), o.get("api_view_bytes"))
    return out


def chunk_sum(w, key, k_units, unit):
    """unit 'h' -> half-blocks h00,h01 (1x only); 'b' -> 1x blocks b00..b(k-1). None if a chunk is missing"""
    cb = _chunk_bytes(w, key)
    names = ["h00", "h01"] if unit == "h" else [f"b{i:02d}" for i in range(k_units)]
    if not all(n in cb for n in names):
        return None, names
    return sum(cb[n][0] for n in names), names


def nblocks(w):
    info = json.load(open(os.path.join(PROCESSED, w, "scale_blk", "stage_info.json")))
    return (info["half_blocks"] + 1) // 2


def validation():
    rows = []
    for w in SCALES:
        if not os.path.exists(os.path.join(PROCESSED, w, "scale_blk", "stage_info.json")):
            continue
        for tag in _tags(w):
            s, k = _k(w, tag)
            for key in API_KEYS:
                o = _raw(w, tag, key)
                real = o.get("bytes_total") if o and not o.get("errors") else None
                if k <= 1.0001:
                    est, names = chunk_sum(w, key, 0, "h")
                    unit = "0.5x half-blocks"
                else:
                    nb = int(round(k)) if abs(k - round(k)) < 1e-6 else nblocks(w)
                    est, names = chunk_sum(w, key, nb, "b")
                    unit = "1x blocks"
                if real is None and est is None:
                    continue
                rows.append({"workload": w, "scale": tag, "k": round(k, 3), "system": key, "real_bytes": real,
                             "chunk_sum_bytes": est, "n_chunks": len(names), "chunk_unit": unit,
                             "rel_err": (round(est / real - 1, 5) if real and est else None)})
    return rows


def band(vrows, w, key):
    """uncertainty band for chunked-sum estimates: max |rel_err| over the validated scales (>= 2x preferred)"""
    e = [abs(r["rel_err"]) for r in vrows if r["workload"] == w and r["system"] == key and r["rel_err"] is not None]
    return max(e) if e else None


def scale_matrix(vrows):
    rows = []
    for w in SCALES:
        if not os.path.exists(os.path.join(PROCESSED, w, "scale_blk", "stage_info.json")):
            continue
        for tag in _tags(w):
            s, k = _k(w, tag)
            for key in NORM_KEYS + API_KEYS:
                o = _raw(w, tag, key)
                base = {"workload": w, "scale": tag, "k": round(k, 3), "sessions": s["sessions"],
                        "requests": s["requests"], "messages": s["messages"], "api_view_bytes": s["api_view_bytes"],
                        "message_view_bytes": s["message_view_bytes"], "system": key,
                        "layout": "api" if key in API_KEYS else "norm"}
                if o is None or o.get("skipped") or (o.get("errors") and not o.get("bytes_total")):
                    est = None
                    if key in API_KEYS:
                        nb = int(round(k)) if abs(k - round(k)) < 1e-6 else nblocks(w)
                        est, names = chunk_sum(w, key, nb, "b")
                    status = ("skipped: " + o["skipped"]) if o and o.get("skipped") else (
                        ("failed: " + "; ".join(o.get("errors", []))[:300]) if o else "not run (API real tables only at <= 4x, or the run stopped before this cell)")
                    if est is not None:
                        b = band(vrows, w, key)
                        rows.append(dict(base, bytes_total=est, bytes_source="chunked_sum_estimate",
                                         chunk_err_band=b, x_vs_api_view=round(s["api_view_bytes"] / est, 2),
                                         status=status))
                    elif o is not None or key in API_KEYS:
                        rows.append(dict(base, bytes_source=None, status=status))
                    continue
                q = o.get("queries", {})
                r = dict(base, bytes_total=o.get("bytes_total"), bytes_source="real_table",
                         x_vs_api_view=round(s["api_view_bytes"] / o["bytes_total"], 2) if o.get("bytes_total") else None,
                         ingest_s=o.get("build", {}).get("ingest_s"), ingest_MBps=o.get("ingest_MBps"),
                         client_peak_rss=o.get("client_peak_rss"), server_peak_rss_build=o.get("server_peak_rss_build"),
                         server_peak_rss_queries=o.get("server_peak_rss_queries"))
                ok = True
                for qq in QS:
                    v = q.get(qq) or {}
                    r[f"{qq}_p50_ms"], r[f"{qq}_p95_ms"], r[f"{qq}_n"] = v.get("p50_ms"), v.get("p95_ms"), v.get("n")
                    r[f"{qq}_ok"] = v.get("verified")
                    if qq != "q1":
                        r[f"{qq}_single_run"] = v.get("single_run")
                    if v.get("error"):
                        r[f"{qq}_error"] = v["error"][:200]
                    ok &= bool(v.get("verified"))
                q4 = q.get("q4") or {}
                r["q4_e1_p50_ms"], r["q4_e1_p95_ms"], r["q4_n"] = q4.get("p50_ms"), q4.get("p95_ms"), q4.get("n")
                r["q4_ok"] = q4.get("verified")
                ok &= bool(q4.get("verified"))
                r["verified_all"] = ok
                missing = [qq for qq in QS + ["q4"] if qq not in q]
                r["status"] = ("partial: " + "; ".join(o["errors"])[:300]) if o.get("errors") else (
                    f"incomplete: cell interrupted before {','.join(missing)} (driver restart at 23:36; not re-run)"
                    if missing else "ok")
                rows.append(r)
            # API layouts without any real table at this scale but with chunk sums are added above
    return rows


def long_sessions():
    rows = []
    for key in JKEYS:
        p = os.path.join(RAW, f"long29__{key}.json")
        if not os.path.exists(p):
            continue
        o = json.load(open(p))
        ss = o.get("sessions", [])
        for r in ss:
            rows.append({"system": key, "session": r["session"], "api_view_bytes": r.get("api_view_bytes"),
                         "requests": r.get("requests"), "bytes": r.get("bytes"),
                         "x_vs_api_view": round(r["api_view_bytes"] / r["bytes"], 1) if r.get("bytes") else None,
                         "ingest_s": r.get("ingest_s"), "q1_p50_ms": r.get("p50_ms"), "q1_p95_ms": r.get("p95_ms"),
                         "q1_n": r.get("n"), "q1_verified": r.get("q1_verified"), "error": r.get("error")})
        good = [r for r in ss if r.get("bytes")]
        if good:
            api = sum(r["api_view_bytes"] for r in good)
            b = sum(r["bytes"] for r in good)
            p50 = [r["p50_ms"] for r in good if r.get("p50_ms") is not None]
            rows.append({"system": key, "session": "TOTAL", "api_view_bytes": api,
                         "requests": sum(r["requests"] for r in good), "bytes": b, "x_vs_api_view": round(api / b, 1),
                         "ingest_s": round(sum(r["ingest_s"] for r in good), 2),
                         "q1_p50_ms": round(float(np.median(p50)), 3) if p50 else None,
                         "q1_p95_ms": round(float(np.max([r["p95_ms"] for r in good if r.get("p95_ms") is not None])), 3) if p50 else None,
                         "q1_n": len(good), "q1_verified": all(r.get("q1_verified") for r in good),
                         "error": f"{len(ss) - len(good)} of {len(ss)} sessions failed" if len(good) < len(ss) else
                                  ("aborted: " + o["aborted"] if o.get("aborted") else None),
                         "note": "TOTAL: bytes and api summed over sessions (one table per session); q1_p50 = median "
                                 "of per-session p50; q1_p95 = max of per-session p95"})
    return rows


# ---------------------------------------------------------------- model check
MODEL_SYS = {
    "zstd3_long31_api": "zstd3_long31_api", "zstd3_long31_norm": "zstd3_long31_norm",
    "ch_api_zstd3": "ch_api_zstd3", "ch_api_zstd19": "ch_api_zstd19", "ch_norm_zstd3": "ch_norm_zstd3",
    "ch_norm_zstd19": "ch_norm_zstd19", "parquet_api_t2": "parquet_api_zstd", "parquet_api_t1": "parquet_api_zstd", "parquet_norm_t2": "parquet_norm_zstd",
    "pg_api_pglz": "pg_api_pglz", "pg_norm_pglz": "pg_norm_pglz", "ch_api_zstd3_b16m": None}


def model_check(matrix):
    sys.path.insert(0, CODE)
    import pandas as pd
    from eab_model import model as MD
    from .scale3_feat import patch_model
    patch_model()
    pj = json.load(open(os.path.join(RESULTS, "..", "eab_model", "model_params.json")))["all"]
    P = {"c": np.array([pj["c_blk"], pj["c_run"]]),
         "lam": {(int(k[1:k.index("_")]), int(k[-1])): v for k, v in pj["lam"].items()},
         "eng": {tuple(k.split("|")): np.array(v) for k, v in pj["eng"].items()}}
    feats = {}
    for p in glob.glob(os.path.join(OUT, "model_features", "*.json")):
        f = json.load(open(p))
        if "error" not in f and "requests" in f and os.path.basename(p).count("__") == 1:
            feats[(f["workload"], f["tag"])] = f
    rows = []
    for r in matrix:
        key = r["system"]
        if key not in MODEL_SYS or not r.get("bytes_total") or (r["workload"], r["scale"]) not in feats:
            continue
        wl = MD.WL(feats[(r["workload"], r["scale"])])
        if MODEL_SYS[key]:
            fam, view, lv, ex = MD.MATRIX_MAP[MODEL_SYS[key]]
        else:
            fam, view, lv, ex = ("clickhouse", "api", 3, {"scope_kind": "max_block", "minb": 64 << 10,
                                                         "maxb": 16 << 20, "gran": 8192, "granb": 10 << 20})
        c = dict(workload=r["workload"], tag=r["scale"], family=fam, view=view, level=lv, **ex)
        c["pgroup"] = c.get("param") if fam == "pg" else (c["scope_kind"] if fam == "parquet_arrow" else "")
        c["ldm"] = 1 if fam == "zstd_stream" else np.nan
        t = MD.core(wl, c)
        t["X"] = MD.design(wl, c, t["units"])
        df = pd.DataFrame([dict(c, **t)])
        pred = float(MD.predict(df, P)[0])
        rows.append({"workload": r["workload"], "scale": r["scale"], "k": r["k"], "system": key,
                     "observed_bytes": r["bytes_total"], "bytes_source": r["bytes_source"],
                     "chunk_err_band": r.get("chunk_err_band"), "predicted_bytes": round(pred),
                     "ape": round(abs(pred / r["bytes_total"] - 1), 4), "signed_err": round(pred / r["bytes_total"] - 1, 4),
                     "coverage": round(float(t["coverage"]), 4), "scope_eff": t["scope_eff"]})
    summ = []
    for name, sel in (("all scales", lambda x: True), ("1x", lambda x: x["k"] <= 1.0001),
                      ("2x-16x (out of fit)", lambda x: x["k"] > 1.0001)):
        for w in ["all"] + list(SCALES):
            g = [x for x in rows if sel(x) and (w == "all" or x["workload"] == w)]
            if g:
                summ.append({"workload": w, "scale": name, "system": "MAPE", "observed_bytes": None,
                             "predicted_bytes": None, "ape": round(float(np.mean([x["ape"] for x in g])), 4),
                             "signed_err": round(float(np.median([x["signed_err"] for x in g])), 4),
                             "bytes_source": f"n={len(g)}"})
    for k in sorted({x["k"] for x in rows}):
        g = [x for x in rows if x["k"] == k]
        summ.append({"workload": "all", "scale": f"k={k}", "system": "MAPE", "ape": round(float(np.mean([x["ape"] for x in g])), 4),
                     "signed_err": round(float(np.median([x["signed_err"] for x in g])), 4), "bytes_source": f"n={len(g)}"})
    return rows + summ


def _write(name, rows):
    if not rows:
        return
    keys = []
    for r in rows:
        for k in r:
            if k not in keys:
                keys.append(k)
    with open(os.path.join(OUT, name), "w", newline="") as fh:
        w = csv.DictWriter(fh, keys)
        w.writeheader()
        w.writerows(rows)


def env():
    from .run import env as env1
    e = env1()
    e.pop("duckdb_settings", None)
    e["scale_v3"] = {
        "duckdb": {"memory_limit": "4GB", "threads": 2, "preserve_insertion_order": False,
                   "parquet_row_group": "ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES 64MB", "compression": "zstd"},
        "postgresql_overrides": {"shared_buffers": "1GB", "work_mem": "64MB",
                                 "note": "other knobs as results/eab/tuning.md; restored to 2GB/256MB after the run"},
        "clickhouse": {"max_memory_usage": "4GB per query/insert (client settings)", "tables": "default MergeTree + "
                       "cleanup settings of phase 2; ch_api_zstd3_b16m adds min_compress_block_size=65536, "
                       "max_compress_block_size=16777216"},
        "zstd_stream": "python-zstandard, level 3, window_log 31, LDM, single-threaded; streaming E1 rewrite",
        "resource_rules": "serial cells; >= 6 GB free disk and <= 12 GB swap checked before each cell and by a "
                          "watchdog inside each cell",
        "snapshot_at_collect": snapshot()}
    for w in SCALES:
        p = os.path.join(PROCESSED, w, "scale_blk", "stage_info.json")
        if os.path.exists(p):
            e["scale_v3"][f"sampling_{w}"] = json.load(open(p))
    p = os.path.join(PROCESSED, "long_sessions", "stage_info.json")
    if os.path.exists(p):
        e["scale_v3"]["long_sessions"] = json.load(open(p))
    json.dump(e, open(os.path.join(OUT, "env.json"), "w"), indent=1, default=str)


def collect():
    v = validation()
    m = scale_matrix(v)
    _write("chunk_validation.csv", v)
    _write("scale_matrix.csv", m)
    _write("long_sessions.csv", long_sessions())
    try:
        _write("model_check.csv", model_check(m))
    except Exception as ex:  # report, do not hide
        import traceback
        print("model_check failed:", ex, traceback.format_exc()[-1500:])
    env()
    print("collected", len(m), "matrix rows,", len(v), "validation rows")
