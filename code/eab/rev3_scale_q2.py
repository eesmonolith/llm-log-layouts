"""W6a: ClickHouse Q2-sub on SWE-rebench at k = 1..16 sessions-scale, request view and message view under IDENTICAL
query settings. Same data, tables, engine settings and Q2-sub SQL as scale_v3 (code/eab/scale3.py, ch_api_zstd3 and
ch_norm_zstd3); only the query-time settings differ between the two configurations below, never between the views:
  default    max_memory_usage = 4 GB (the cap of scale_v3), everything else server default (12 threads, 65,505-row blocks)
  throttled  default + max_threads = 2 + max_block_size = 1024 (what scale_v3 applied to the request view only, after
             a memory-limit error)
  default_12g (only if default hits the 4 GB cap) the same default settings with max_memory_usage = 12 GB
Each configuration: 1 warm-up (answer checked against the oracle of results/eab/scale_v3 data) + 12 timed runs,
median and bootstrap 95% CI. Failures (error code 241, timeouts) are recorded, not retried with other settings.

usage: python -I code/eabcli.py rev3_scale_q2 <k,k,...>   -> results/eab/rev3/scale_q2/*.json, scale_q2.csv
"""
from __future__ import annotations

import csv
import json
import os
import sys
import time

import numpy as np

from .common import PROCESSED, RESULTS
from . import scale3 as S3
from . import stage as ST
from . import servers as SV
from .rev3 import pct_ci

OUT = os.path.join(RESULTS, "rev3", "scale_q2")
W = "swe_rebench"
S0 = 300
CFG = {"default": {"max_memory_usage": 4_000_000_000, "max_execution_time": 3600},
       "throttled": {"max_memory_usage": 4_000_000_000, "max_execution_time": 3600, "max_threads": 2,
                     "max_block_size": 1024},
       "default_12g": {"max_memory_usage": 12_000_000_000, "max_execution_time": 3600}}


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def timed(c, sql, pat, settings, expect, reps=12, budget=120.0):
    t0 = time.perf_counter()
    try:
        rows = c.query(sql, parameters={"p": pat}, settings=settings).result_rows
    except Exception as e:
        return {"error": f"{type(e).__name__}: {str(e)[:200]}", "failed_after_s": round(time.perf_counter() - t0, 2)}
    first = time.perf_counter() - t0
    ok = sorted({r[0] for r in rows}) == expect
    ts = []
    if first <= budget:
        for _ in range(reps):
            t1 = time.perf_counter()
            c.query(sql, parameters={"p": pat}, settings=settings)
            ts.append(time.perf_counter() - t1)
    else:
        ts = [first]
    return dict(pct_ci(ts), verified=bool(ok), warmup_ms=round(first * 1000, 2), single_run=first > budget)


def main():
    ks = [int(x) for x in sys.argv[1].split(",")]
    os.makedirs(OUT, exist_ok=True)
    SV.pg_start()
    SV.ch_start()
    import clickhouse_connect
    from .systems import ch as CH
    from .systems import v2 as V2
    from .systems.scale_sys import CH3Api
    from .run2 import oracle_v2
    for k in ks:
        rawp = os.path.join(OUT, f"{W}__scale_{k}x.json")
        tag, n = S3.scale_tag(W, k, S0)
        hbs = S3.hbs_for(W, k, S0)
        log(f"k={k} {tag} sessions={n}")
        d = S3.make_dir(W, tag, hbs)
        params = ST.load_params(d)
        exp = oracle_v2(d, params)
        expect = sorted(exp["pre"]["q2_sub"])
        pat = params["q2_pat"]
        out = {"workload": W, "tag": tag, "k": k, "sessions": n, "q2_pat_len": len(pat), "answer_sessions": len(expect),
               "settings": CFG, "cells": {}}
        ST.materialize_api(d)
        sub = json.load(open(os.path.join(d, "subset_stats.json")))
        out["api_view_bytes"], out["message_view_bytes"] = sub["api_view_bytes"], sub["message_view_bytes"]
        c = clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default", send_receive_timeout=7200,
                                          compress=False)
        api = CH3Api(level=3)       # same class, schema and ingest as ch_api_zstd3 of scale_v3
        nrm = V2.CH2Norm(level=3, variant="lwd")
        api.c = clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default", compress=False,
                                              send_receive_timeout=7200, settings={"max_memory_usage": 4_000_000_000})
        nrm.c = clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default", compress=False,
                                              send_receive_timeout=7200, settings={"max_memory_usage": 4_000_000_000})
        try:
            for name, o in (("norm", nrm), ("api", api)):
                t0 = time.time()
                b = o.build(d)
                out[f"build_{name}"] = {kk: round(v, 2) if isinstance(v, float) else v for kk, v in b.items()}
                out[f"bytes_{name}"] = int(sum(v for v in o.nbytes().values() if v))
                log(f"  {name} built {time.time() - t0:.0f}s bytes={out[f'bytes_{name}']}")
            sqls = {
                "api": f"""select distinct sid from {CH.DB}.{api.t} where position(body, {{p:String}}) > 0 and
                           arrayExists(x -> position(JSONExtractString(x, 'content'), {{p:String}}) > 0,
                                       JSONExtractArrayRaw(body))""",
                "norm": f"select distinct sid from {CH.DB}.{nrm.m} where position(content, {{p:String}}) > 0"}
            for cfg in ("default", "throttled"):
                for view in ("api", "norm"):
                    r = timed(c, sqls[view], pat, CFG[cfg], expect)
                    out["cells"][f"{view}__{cfg}"] = r
                    log(f"  {view:4s} {cfg:10s} p50={r.get('p50_ms')} ci=[{r.get('ci95_lo_ms')},{r.get('ci95_hi_ms')}] "
                        f"ok={r.get('verified')} {r.get('error', '')[:80]}")
            if any("error" in out["cells"][f"{v}__default"] for v in ("api", "norm")):
                for view in ("api", "norm"):
                    r = timed(c, sqls[view], pat, CFG["default_12g"], expect)
                    out["cells"][f"{view}__default_12g"] = r
                    log(f"  {view:4s} default_12g p50={r.get('p50_ms')} ok={r.get('verified')} {r.get('error', '')[:80]}")
        finally:
            for o in (api, nrm):
                try:
                    o.drop()
                except Exception as e:
                    out.setdefault("errors", []).append(str(e)[:200])
            c.close()
            S3.cleanup_dir(d, keep=("params.json", "subset_stats.json", "selection.json", "api_meta.json",
                                    "oracle_v2.json"))
        json.dump(out, open(rawp, "w"), indent=1)
    collect()


def collect():
    import glob
    rows = []
    for f in sorted(glob.glob(os.path.join(OUT, "*.json"))):
        o = json.load(open(f))
        for key, r in o["cells"].items():
            view, cfg = key.split("__")
            rows.append({"k": o["k"], "sessions": o["sessions"], "view": view, "settings": cfg,
                         "bytes": o.get(f"bytes_{view}"), **{kk: r.get(kk) for kk in (
                             "n", "p50_ms", "p95_ms", "std_ms", "ci95_lo_ms", "ci95_hi_ms", "verified", "warmup_ms",
                             "single_run", "error")}})
    rows.sort(key=lambda r: (r["k"], r["settings"], r["view"]))
    cols = ["k", "sessions", "view", "settings", "bytes", "n", "p50_ms", "ci95_lo_ms", "ci95_hi_ms", "p95_ms", "std_ms",
            "verified", "warmup_ms", "single_run", "error"]
    with open(os.path.join(RESULTS, "rev3", "scale_q2.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, cols)
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()
