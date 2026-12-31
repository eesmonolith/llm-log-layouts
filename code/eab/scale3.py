"""Session-count scaling and chunked-sum storage estimates on public inputs.
The codec-scope model is evaluated without refitting.

usage (always through the launcher, strictly serial):
  python -I code/eabcli.py scale3 stage   <w> <S0> <kmax>      hash-priority half-blocks -> processed/eab/<w>/scale_blk/hNN
  python -I code/eabcli.py scale3 scales  <w> <S0> <k,k,..>    real tables at k x S0 sessions (norm all; API per rule)
  python -I code/eabcli.py scale3 chunks  <w> <S0> <nblocks>   bytes-only API cells on half-blocks 0,1 and 1x blocks

  python -I code/eabcli.py scale3 jlong                         every layout, one session at a time (bytes + Q1)
  python -I code/eabcli.py scale3 collect                       -> results/eab/scale_v3/*.csv

Sampling: sessions of the workload's index are sorted by blake2b(sid) (stage.Profiler, the same hash priority as
stage.select) and the first k*S0 are taken, with NO size cap and no skipping. Half-block j holds hash ranks
[floor(j*S0/2), floor((j+1)*S0/2)); scale k = half-blocks 0..2k-1, so scales are nested and 1x block i = half-blocks
2i, 2i+1. Query parameters of each scale follow stage.stage() rules exactly (computed from per-block counters).

Engines and knobs (results/eab/tuning.md, with the resource caps of this study): DuckDB/Parquet memory_limit 4GB,
threads 2, 64 MB row groups, preserve_insertion_order=false; PostgreSQL shared_buffers 1GB, work_mem 64MB (other
tuned knobs unchanged); ClickHouse max_memory_usage 4GB per query/insert, default MergeTree settings, plus the
ZSTD(3) API variant with max_compress_block_size = 16 MiB (the setting results/eab_model found binding).
Erasure: E1 only (logical invisibility; CH lightweight DELETE, PG/DuckDB DELETE/UPDATE, Parquet and zstd streams
copy-on-write). No derived Q3-role tables, no planted markers.

Resource guard: before each cell the driver checks free disk (>= 6 GB + the cell's estimated footprint) and swap
(<= 12 GB); a watchdog thread in every child aborts the cell if free disk < 6 GB or swap > 12 GB.

"""
from __future__ import annotations

import collections
import glob
import json
import math
import os
import random
import re
import resource
import shutil
import subprocess
import sys
import threading
import time
import traceback

os.environ.setdefault("EAB_DUCK_MEM", "4GB")

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .common import CODE, PROCESSED, RESULTS, canonical_request_bytes, mjson
from . import stage as ST

OUT = os.environ.get("EAB_SCALE_OUT") or os.path.join(RESULTS, "scale_v3")  # env override: rev4 public long-session runs
RAW = os.path.join(OUT, "raw")
LOG = os.path.join(OUT, "logs")
MIN_FREE_GB = 6.0
MAX_SWAP_GB = 12.0
STOPFILE = os.path.join(OUT, "STOP")


# ============================================================================ resources
def disk_free_gb():
    return shutil.disk_usage(PROCESSED).free / 1e9


def swap_used_gb():
    s = subprocess.run(["sysctl", "-n", "vm.swapusage"], capture_output=True, text=True).stdout
    m = re.search(r"used = ([\d.]+)M", s)
    return float(m.group(1)) / 1024 if m else 0.0


def mem_free_pct():
    s = subprocess.run(["memory_pressure"], capture_output=True, text=True).stdout
    m = re.search(r"free percentage: (\d+)%", s)
    return int(m.group(1)) if m else None


def snapshot():
    return {"disk_free_gb": round(disk_free_gb(), 2), "swap_used_gb": round(swap_used_gb(), 2),
            "mem_free_pct": mem_free_pct(), "t": time.strftime("%H:%M:%S")}


class Watchdog(threading.Thread):
    def __init__(self, on_abort):
        super().__init__(daemon=True)
        self.on_abort = on_abort
        self.ev = threading.Event()
        self.min_disk = 1e9
        self.max_swap = 0.0

    def run(self):
        n = 0
        while not self.ev.is_set():
            f = disk_free_gb()
            self.min_disk = min(self.min_disk, f)
            if n % 5 == 0:
                self.max_swap = max(self.max_swap, swap_used_gb())
            n += 1
            if f < MIN_FREE_GB or self.max_swap > MAX_SWAP_GB:
                self.on_abort(f"resource abort: free disk {f:.2f} GB, swap {self.max_swap:.2f} GB")
                os._exit(3)
            time.sleep(1.0)


# ============================================================================ staging
class _BW:
    """byte-bounded parquet writer"""

    def __init__(self, path, schema, max_bytes=4 << 20, max_rows=20000):
        self.path, self.schema = path, schema
        self.w = None
        self.buf = collections.defaultdict(list)
        self.n = self.nb = 0
        self.max_bytes, self.max_rows = max_bytes, max_rows

    def add(self, nb=0, **kv):
        for k, v in kv.items():
            self.buf[k].append(v)
        self.n += 1
        self.nb += nb
        if self.n >= self.max_rows or self.nb >= self.max_bytes:
            self.flush()

    def flush(self):
        if not self.n:
            return
        if self.w is None:
            self.w = pq.ParquetWriter(self.path, self.schema, compression="zstd")
        self.w.write_table(pa.table({f.name: self.buf[f.name] for f in self.schema}, schema=self.schema))
        self.buf = collections.defaultdict(list)
        self.n = self.nb = 0

    def close(self):
        self.flush()
        if self.w is None:
            pq.ParquetWriter(self.path, self.schema, compression="zstd").close()
        else:
            self.w.close()


def blkdir(w, j):
    return os.path.join(PROCESSED, w, "scale_blk", f"h{j:02d}")


def _session_rows(s, sid, wm, wr, ws, verify=False):
    from .common import join_msg, split_msg
    msgs, mj, blen, parent, req_ords, _ = ST.assign(s)
    for o, m in enumerate(msgs):
        role, content, tool, tok, ts, user, extra = split_msg(m)
        if verify:
            assert mjson(join_msg(role, content, tool, tok, ts, user, extra)) == mj[o]
        wm.add(nb=blen[o], sid=sid, ord=o, parent=parent[o], role=role, content=content, tool_name=tool,
               tokens=tok, ts=ts, user=user, extra=extra)
    for t, r in enumerate(req_ords):
        last = msgs[r[-1]] if r else None
        wr.add(nb=4 * len(r), sid=sid, turn=t, ts=last["ts"] if last else float("nan"),
               tokens=sum(msgs[o]["tokens"] for o in r), ords=r)
    ws.add(sid=sid, tenant=s.get("tenant"), n_requests=len(req_ords))


def _counters(P):
    return {"tool_sess": dict(P.tool_sess), "user_sess": dict(P.user_sess), "user_msgs": dict(P.user_msgs)}


def stage_blocks(w, S0, kmax):
    from . import loaders as L
    idx = pq.read_table(os.path.join(PROCESSED, w, "index.parquet")).to_pandas().sort_values("h", kind="stable")
    N = min(int(kmax * S0), len(idx))
    sids = idx["sid"].tolist()[:N]
    rank = {s: i for i, s in enumerate(sids)}
    nhb = 0
    while math.floor(nhb * S0 / 2) < N:
        nhb += 1
    bounds = [math.floor(j * S0 / 2) for j in range(nhb + 1)]

    def hb_of(r):
        j = int(2 * r // S0)
        while bounds[j + 1] <= r:
            j += 1
        while bounds[j] > r:
            j -= 1
        return j
    W = {}
    for j in range(nhb):
        d = blkdir(w, j)
        os.makedirs(d, exist_ok=True)
        W[j] = (_BW(os.path.join(d, "messages.parquet"), ST.MSG_SCHEMA),
                _BW(os.path.join(d, "requests.parquet"), ST.REQ_SCHEMA, max_rows=50000),
                _BW(os.path.join(d, "sessions.parquet"), ST.SES_SCHEMA, max_rows=100000), ST.Profiler())
    seen = set()
    t0 = time.time()
    got = 0
    for s in L.load(w):
        sid = s["sid"]
        if sid in seen:
            k = 1
            while f"{sid}~{k}" in seen:
                k += 1
            sid = s["sid"] = f"{sid}~{k}"
        seen.add(sid)
        r = rank.get(sid)
        if r is None:
            continue
        j = hb_of(r)
        wm, wr, ws, P = W[j]
        P.add(s, keep_index=False)
        _session_rows(s, sid, wm, wr, ws)
        got += 1
    for j, (wm, wr, ws, P) in W.items():
        wm.close(); wr.close(); ws.close()
        meta = {"summary": P.summary(), "counters": _counters(P), "rank_lo": bounds[j], "rank_hi": bounds[j + 1]}
        json.dump(meta, open(os.path.join(blkdir(w, j), "meta.json"), "w"))
    info = {"workload": w, "S0": S0, "kmax": kmax, "population_sessions": len(idx),
            "population_api_bytes": int(idx["api"].sum()), "selected_sessions": N, "staged_sessions": got,
            "selected_api_bytes": int(idx["api"].iloc[:N].sum()), "half_blocks": nhb, "skipped_sessions": 0,
            "skipped_api_bytes": 0, "stage_s": round(time.time() - t0, 1),
            "rule": "first k*S0 sessions in blake2b(sid) order (stage.Profiler hash); no size cap, no skipping"}
    json.dump(info, open(os.path.join(PROCESSED, w, "scale_blk", "stage_info.json"), "w"), indent=1)
    print(json.dumps(info), flush=True)


ADDITIVE = ("sessions", "requests", "messages", "context_occurrences", "api_view_bytes", "message_view_bytes",
            "content_bytes", "mutated_requests", "dropped_tail_msgs", "tokens_distinct", "tokens_billed_context")


def _concat(srcs, dst, schema):
    w = pq.ParquetWriter(dst + ".tmp", schema, compression="zstd")
    for s in srcs:
        pf = pq.ParquetFile(s)
        for i in range(pf.num_row_groups):
            w.write_table(pf.read_row_group(i))
    w.close()
    os.replace(dst + ".tmp", dst)


def make_dir(w, tag, hbs, root=None):
    """concatenate half-blocks hbs into processed/eab/<w>/<tag>; write subset_stats/params/selection"""
    d = os.path.join(root or os.path.join(PROCESSED, w), tag)
    os.makedirs(d, exist_ok=True)
    for f, sch in (("messages.parquet", ST.MSG_SCHEMA), ("requests.parquet", ST.REQ_SCHEMA),
                   ("sessions.parquet", ST.SES_SCHEMA)):
        if not os.path.exists(os.path.join(d, f)):
            _concat([os.path.join(blkdir(w, j), f) for j in hbs], os.path.join(d, f), sch)
    metas = [json.load(open(os.path.join(blkdir(w, j), "meta.json"))) for j in hbs]
    summ = {k: int(sum(m["summary"][k] for m in metas)) for k in ADDITIVE}
    summ["api_over_msg"] = round(summ["api_view_bytes"] / max(summ["message_view_bytes"], 1), 2)
    tool_s, user_s, user_m = collections.Counter(), collections.Counter(), collections.Counter()
    for m in metas:
        tool_s.update(m["counters"]["tool_sess"])
        user_s.update(m["counters"]["user_sess"])
        user_m.update(m["counters"]["user_msgs"])
    # query parameters: stage.stage() rules
    from . import loaders as L
    ses = pq.read_table(os.path.join(d, "sessions.parquet"), columns=["sid", "n_requests"]).to_pydict()
    cum = np.cumsum([0] + ses["n_requests"])
    R = int(cum[-1])
    rng = random.Random(7)
    q1 = []
    for _ in range(55):
        x = rng.randrange(R)
        i = int(np.searchsorted(cum, x, side="right") - 1)
        q1.append([ses["sid"][i], int(x - cum[i])])
    S = summ["sessions"]
    tools = sorted(tool_s.items(), key=lambda kv: (abs(kv[1] - 0.2 * S), kv[0]))
    q2_tool = tools[0][0] if tools else None
    users = sorted(user_s.items(), key=lambda kv: (-kv[1], kv[0]))
    q4_users = [u for u, _ in users[3:7]] if len(users) >= 7 else [u for u, _ in users[:4]]
    wk = L.REGISTRY[w]
    params = {"q1_probes": q1, "q2_tool": q2_tool, "q2_tool_sessions": tool_s.get(q2_tool, 0),
              "q2_pat": wk.q2_pat, "q3_role": wk.q3_role, "q4_users": q4_users,
              "q4_user_sessions": [user_s[u] for u in q4_users], "q4_user_messages": [user_m[u] for u in q4_users]}
    json.dump(params, open(os.path.join(d, "params.json"), "w"))
    json.dump(summ, open(os.path.join(d, "subset_stats.json"), "w"), indent=1)
    json.dump({"half_blocks": list(hbs), "staged": summ}, open(os.path.join(d, "selection.json"), "w"), indent=1)
    return d


def cleanup_dir(d, keep=("params.json", "subset_stats.json", "selection.json", "api_meta.json")):
    for f in os.listdir(d):
        if f not in keep:
            p = os.path.join(d, f)
            if os.path.isdir(p):
                shutil.rmtree(p, ignore_errors=True)
            else:
                os.remove(p)


# ============================================================================ systems
def _patch_ch():
    import clickhouse_connect
    from .systems import ch as CH

    def client():
        return clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default",
                                             send_receive_timeout=7200, compress=False,
                                             settings={"max_memory_usage": 4_000_000_000})
    CH.client = client
    if getattr(CH._CH, "_lowmem_patched", False):
        return
    orig = CH._CH.q

    def q(self, sql, params=None):
        """a query that exceeds max_memory_usage (code 241) is re-run, and from then on always run, with
        max_threads=2, max_block_size=1024 (recorded per query in the raw output as ch_lowmem_queries)"""
        lm = self.__dict__.setdefault("_lowmem", set())
        if sql not in lm:
            try:
                return orig(self, sql, params)
            except Exception as e:
                if "241" not in str(e) and "MEMORY_LIMIT" not in str(e):
                    raise
                lm.add(sql)
        return self.c.query(sql, parameters=params, settings={"max_execution_time": 3600, "max_threads": 2,
                                                              "max_block_size": 1024}).result_rows
    CH._CH.q = q
    CH._CH._lowmem_patched = True


def make(key):
    from .systems import v2 as V2
    from .systems import ch as CH
    from .systems import zfile as ZF
    from .systems.scale_sys import CH3Api, Z3Api, Z3Norm
    if key.startswith("ch_"):
        _patch_ch()
    if key == "pg_api_pglz":
        o = V2.PG2Api("pglz")
    elif key == "pg_norm_pglz":
        o = V2.PG2Norm("pglz")
    elif key in ("ch_norm_zstd3", "ch_norm_zstd19"):
        o = V2.CH2Norm(level=int(key[-2:].lstrip("d")), variant="lwd")
    elif key in ("ch_api_zstd3", "ch_api_zstd19"):
        o = CH3Api(level=int(key[-2:].lstrip("d")))
    elif key == "ch_api_zstd3_b16m":
        o = CH3Api(level=3, maxb=16 << 20)
    elif key in ("parquet_api_t2", "duckdb_api_t2", "parquet_api_t1", "duckdb_api_t1"):
        o = V2.Duck2Api(kind=key.split("_")[0], threads=int(key[-1]))
    elif key in ("parquet_norm_t2", "duckdb_norm_t2"):
        o = V2.Duck2Norm(kind=key.split("_")[0], threads=2)
    elif key == "zstd3_long31_api":
        o = Z3Api(3, 31)
    elif key == "zstd3_long31_norm":
        o = Z3Norm(3, 31)
    elif key == "k1_D":
        from .systems.k1proto import K1
        o = K1(kind="k1_D")
    else:
        raise KeyError(key)
    o.key = key
    return o


NORM_KEYS = ["pg_norm_pglz", "ch_norm_zstd3", "ch_norm_zstd19", "parquet_norm_t2", "duckdb_norm_t2",
             "zstd3_long31_norm"]
API_KEYS = ["pg_api_pglz", "ch_api_zstd3", "ch_api_zstd19", "ch_api_zstd3_b16m", "parquet_api_t2", "duckdb_api_t2",
            "zstd3_long31_api"]
# API layouts that are also built as real tables above 4x (no global sort under the 4 GB DuckDB cap, small on disk)
T1_FALLBACK = {"parquet_api_t2": "parquet_api_t1", "duckdb_api_t2": "duckdb_api_t1"}
API_BIG_OK = ["ch_api_zstd3", "ch_api_zstd3_b16m", "zstd3_long31_api"]
# 1x footprint (GB) on full3g (results/eab/matrix_v2.csv) for the disk pre-check; x1.3 headroom
FOOT1 = {"swe_rebench": {"pg_api_pglz": 1.01, "pg_norm_pglz": 0.07, "ch_api_zstd3": 0.12, "ch_api_zstd19": 0.11,
                         "ch_api_zstd3_b16m": 0.12, "ch_norm_zstd3": 0.02, "ch_norm_zstd19": 0.02,
                         "parquet_api_t2": 3.0, "duckdb_api_t2": 3.0, "parquet_norm_t2": 0.1, "duckdb_norm_t2": 0.2,
                         "zstd3_long31_api": 0.0, "zstd3_long31_norm": 0.0, "k1_D": 0.0,
                         "parquet_api_t1": 3.0, "duckdb_api_t1": 3.0},
         "wildchat": {"pg_api_pglz": 1.7, "pg_norm_pglz": 1.0, "ch_api_zstd3": 0.4, "ch_api_zstd19": 0.4,
                      "ch_api_zstd3_b16m": 0.4, "ch_norm_zstd3": 0.35, "ch_norm_zstd19": 0.35,
                      "parquet_api_t2": 0.4, "duckdb_api_t2": 0.4, "parquet_norm_t2": 0.35, "duckdb_norm_t2": 1.35,
                      "zstd3_long31_api": 0.0, "zstd3_long31_norm": 0.0, "k1_D": 0.0,
                      "parquet_api_t1": 0.4, "duckdb_api_t1": 0.4}}


# ============================================================================ child: one cell
def _pct(xs):
    a = np.asarray(xs, dtype=np.float64) * 1000.0
    if a.size == 0:
        return {"n": 0}
    return {"n": int(a.size), "p50_ms": round(float(np.percentile(a, 50)), 3),
            "p95_ms": round(float(np.percentile(a, 95)), 3), "mean_ms": round(float(a.mean()), 3)}


def _norm(a):
    if isinstance(a, set):
        return sorted(a)
    if isinstance(a, dict):
        return {str(k): int(v) for k, v in a.items()}
    return a


def _timed_reps(fn, args, reps, budget, total_cap):
    t0 = time.perf_counter()
    got = fn(*args)
    first = time.perf_counter() - t0
    ts = []
    if first <= budget:
        tt = time.perf_counter()
        for _ in range(reps):
            t1 = time.perf_counter()
            fn(*args)
            ts.append(time.perf_counter() - t1)
            if ts[-1] > budget or time.perf_counter() - tt > total_cap:
                break
    else:
        ts = [first]
    return got, first, ts


def child(w, tag, key, mode, rawpath, budget=60.0):
    """mode: full (bytes, ingest, Q1/Q2/Q3/Q4-E1 warm) | bytes (build + bytes only)"""
    d = os.path.join(PROCESSED, w, tag) if not os.path.isabs(tag) else tag
    out = {"workload": w, "tag": os.path.basename(d), "system": key, "mode": mode, "errors": [],
           "res_start": snapshot(), "queries": {}}

    def dump():
        out["client_peak_rss"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        os.makedirs(os.path.dirname(rawpath), exist_ok=True)
        with open(rawpath, "w") as fh:
            json.dump(out, fh, indent=1, default=str)

    def abort(msg):
        out["errors"].append(msg)
        out["aborted"] = msg
        try:
            dump()
        except Exception:
            pass
    wd = Watchdog(abort)
    wd.start()
    from .run import Sampler
    sysobj = make(key)
    out["family"], out["layout"] = getattr(sysobj, "family", "?"), getattr(sysobj, "layout", "?")
    out["settings"] = getattr(sysobj, "settings_used", None)
    sub = json.load(open(os.path.join(d, "subset_stats.json")))
    out["api_view_bytes"] = sub["api_view_bytes"]
    out["sessions"] = sub["sessions"]
    sampler = Sampler(sysobj.server_pids)
    sampler.start()
    stage_ = "build"
    try:
        b = sysobj.build(d)
        out["build"] = {k: (round(v, 3) if isinstance(v, float) else v) for k, v in b.items()}
        out["server_peak_rss_build"] = sampler.reset()
        nb = sysobj.nbytes()
        out["bytes"] = nb
        out["bytes_total"] = int(sum(v for v in nb.values() if v))
        out["ingest_MBps"] = round(sub["api_view_bytes"] / 1e6 / b["ingest_s"], 2) if b.get("ingest_s") else None
        dump()
        if mode == "full":
            params = ST.load_params(d)
            from .run2 import oracle_v2
            exp = oracle_v2(d, params)
            probes = [tuple(x) for x in params["q1_probes"]]
            stage_ = "q1"
            lat, ok, tq = [], True, time.perf_counter()
            for i, (sid, t) in enumerate(probes):
                t0 = time.perf_counter()
                r = sysobj.q1(sid, t)
                dt = time.perf_counter() - t0
                ok &= r.decode("utf-8") == exp["q1_pre"][f"{sid}\t{t}"]
                if i >= 5:
                    lat.append(dt)
                if (time.perf_counter() - tq > 300 and len(lat) >= 3) or len(lat) >= 50:
                    break
            out["queries"]["q1"] = dict(_pct(lat), verified=ok)
            dump()
            qa = {"q2_sub": (params["q2_pat"],), "q3_session": (), "q3_role": (params["q3_role"],)}
            slow = {}
            for q, a in qa.items():
                stage_ = q
                try:
                    got, first, ts = _timed_reps(getattr(sysobj, q), a, 10, budget, 300)
                except Exception as e:
                    out["queries"][q] = {"error": f"{type(e).__name__}: {str(e)[:300]}"}
                    out["errors"].append(f"{q}: {type(e).__name__}")
                    dump()
                    continue
                slow[q] = first
                out["queries"][q] = dict(_pct(ts), verified=_norm(got) == exp["pre"][q], warmup_ms=round(first * 1000, 2),
                                         single_run=first > budget)
                dump()
            out["server_peak_rss_queries"] = sampler.reset()
            stage_ = "q4"
            users = params["q4_users"]
            recs, tq = [], time.perf_counter()
            for i, u in enumerate(users):
                t0 = time.perf_counter()
                st = sysobj.erase(u)
                e1 = time.perf_counter() - t0
                vis = sysobj.visible(u) if hasattr(sysobj, "visible") else None
                recs.append({"i": i, "e1_s": round(e1, 4), "visible_after": vis,
                             "stats": {k: v for k, v in st.items() if isinstance(v, (int, float))}})
                out["queries"]["q4_users"] = recs
                dump()
                if i >= 1 and time.perf_counter() - tq > 900:
                    break
            e1 = [r["e1_s"] for r in recs[1:]]
            q4 = dict(_pct(e1), users_erased=len(recs), all_invisible=all((r["visible_after"] in (0, None)) for r in recs))
            stage_ = "q4_verify"
            if len(recs) == len(users):
                vq = {}
                if slow.get("q3_session", 1e9) < budget:
                    vq["q3_session"] = _norm(sysobj.q3_session()) == exp["post"]["q3_session"]
                okp = True
                n = 0
                tv = time.perf_counter()
                for sid, t in probes[5:]:
                    if f"{sid}\t{t}" in exp["q1_post"]:
                        okp &= sysobj.q1(sid, t).decode("utf-8") == exp["q1_post"][f"{sid}\t{t}"]
                        n += 1
                    if time.perf_counter() - tv > 120 and n >= 3:
                        break
                vq["q1_post"] = okp
                vq["q1_post_n"] = n
                q4["verify_post"] = vq
                q4["verified"] = all(v for k, v in vq.items() if k != "q1_post_n") and q4["all_invisible"]
            else:
                q4["verified"] = q4["all_invisible"]
                q4["note"] = "stopped after the Q4 time cap; post-erasure oracle needs all 4 users"
            q4["bytes_after"] = int(sum(v for v in sysobj.nbytes().values() if v))
            q4["server_peak_rss"] = sampler.reset()
            out["queries"]["q4"] = q4
    except Exception as e:
        out["errors"].append(f"{stage_}: {type(e).__name__}: {str(e)[:400]}")
        out["failed_stage"] = stage_
        out["traceback"] = traceback.format_exc()[-3000:]
    finally:
        try:
            sysobj.drop()
        except Exception as e:
            out["errors"].append(f"drop: {e}")
        sampler.stop_ev.set()
    if getattr(sysobj, "_lowmem", None):
        out["ch_lowmem_queries"] = sorted(x.strip()[:90] for x in sysobj._lowmem)
    out["res_end"] = snapshot()
    out["watch_min_disk_gb"] = round(wd.min_disk, 2)
    out["watch_max_swap_gb"] = round(wd.max_swap, 2)
    wd.ev.set()
    dump()


# ============================================================================ driver helpers
class Stop(Exception):
    pass


def log(msg):
    os.makedirs(LOG, exist_ok=True)
    line = f"[{time.strftime('%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    with open(os.path.join(LOG, "driver.log"), "a") as fh:
        fh.write(line + "\n")


def gate(need_gb=0.0, what=""):
    """pre-cell resource check; waits up to 10 min for swap to recede, then stops the run"""
    if os.path.exists(STOPFILE):
        raise Stop("STOP file present")
    t0 = time.time()
    while True:
        s = snapshot()
        ok_disk = s["disk_free_gb"] >= MIN_FREE_GB + need_gb
        ok_swap = s["swap_used_gb"] <= MAX_SWAP_GB
        if ok_disk and ok_swap:
            return s
        if not ok_disk:
            return None  # caller skips this cell
        if time.time() - t0 > 600:
            raise Stop(f"swap {s['swap_used_gb']} GB > {MAX_SWAP_GB} GB for 10 min before {what}")
        time.sleep(30)


def cleanup_engines():
    """drop leftovers of an aborted child"""
    for p in glob.glob(os.path.join(PROCESSED, "tmp", "*")):
        shutil.rmtree(p, ignore_errors=True)
    try:
        import psycopg
        from .systems.pg import DSN
        with psycopg.connect(DSN, autocommit=True) as c:
            for (t,) in c.execute("select tablename from pg_tables where schemaname='public'").fetchall():
                c.execute(f"drop table if exists {t}")
    except Exception as e:
        log(f"  pg cleanup: {e}")
    try:
        _patch_ch()
        from .systems import ch as CH
        cl = CH.client()
        for (t,) in cl.query(f"select name from system.tables where database = '{CH.DB}'").result_rows:
            cl.command(f"drop table if exists {CH.DB}.{t} sync")
        cl.close()
    except Exception as e:
        log(f"  ch cleanup: {e}")


def run_cell(w, d, key, mode, rawpath, need_gb, timeout=6 * 3600):
    o = _run_cell(w, d, key, mode, rawpath, need_gb, timeout)
    if key in T1_FALLBACK and not o.get("bytes_total") and "OutOfMemory" in json.dumps(o.get("errors", [])):
        k1 = T1_FALLBACK[key]
        log(f"  {key} OOM under 4GB/2 threads -> fallback cell {k1}")
        o = _run_cell(w, d, k1, mode, rawpath.replace(key, k1), need_gb, timeout)
    return o


def _run_cell(w, d, key, mode, rawpath, need_gb, timeout=6 * 3600):
    if os.path.exists(rawpath):
        o = json.load(open(rawpath))
        if not o.get("aborted") and not o.get("errors") and o.get("bytes_total"):
            log(f"  {key:22s} {os.path.basename(d)} {mode}: exists, skipped")
            return o
    s = gate(need_gb, key)
    if s is None:
        o = {"workload": w, "tag": os.path.basename(d), "system": key, "mode": mode,
             "skipped": f"disk: free {disk_free_gb():.1f} GB < {MIN_FREE_GB} + est. {need_gb:.1f} GB"}
        json.dump(o, open(rawpath, "w"), indent=1)
        log(f"  {key:22s} {os.path.basename(d)} {mode}: SKIPPED ({o['skipped']})")
        return o
    t0 = time.time()
    cmd = [sys.executable, "-I", os.path.join(CODE, "eabcli.py"), "scale3", "child", w, d, key, mode, rawpath]
    try:
        p = subprocess.run(cmd, cwd=CODE, timeout=timeout, capture_output=True, text=True)
        rc, err = p.returncode, (p.stderr or "")[-800:]
    except subprocess.TimeoutExpired:
        rc, err = "timeout", ""
    o = json.load(open(rawpath)) if os.path.exists(rawpath) else {"workload": w, "tag": os.path.basename(d),
                                                                   "system": key, "mode": mode, "errors": []}
    if rc != 0:
        o.setdefault("errors", []).append(f"child rc={rc} {err[-300:]}")
        json.dump(o, open(rawpath, "w"), indent=1, default=str)
        cleanup_engines()
    qs = o.get("queries", {})
    summ = " ".join(f"{q}={v.get('p50_ms')}{'' if v.get('verified') else '!'}" for q, v in qs.items()
                    if isinstance(v, dict))
    log(f"  {key:22s} {os.path.basename(d)} {mode}: {time.time() - t0:7.1f}s bytes={o.get('bytes_total')} "
        f"ingest={o.get('build', {}).get('ingest_s')} rss={round((o.get('client_peak_rss') or 0) / 1e9, 2)}GB "
        f"{summ} {'ERR=' + str(o.get('errors'))[:200] if o.get('errors') else ''} "
        f"free={disk_free_gb():.1f}GB swap={swap_used_gb():.2f}GB")
    if o.get("aborted"):
        raise Stop(o["aborted"] + f" in {key} {os.path.basename(d)}")
    return o


def scale_tag(w, k, S0):
    pop = len(pq.read_table(os.path.join(PROCESSED, w, "index.parquet"), columns=["sid"]))
    return ("scale_all" if k * S0 >= pop else f"scale_{k}x"), min(k * S0, pop)


def hbs_for(w, k, S0):
    nhb = json.load(open(os.path.join(PROCESSED, w, "scale_blk", "stage_info.json")))["half_blocks"]
    return list(range(min(2 * k, nhb)))


def features_cell(w, tag):
    """model features (results/eab_model code, unchanged) for one scale, in a guarded child"""
    rawpath = os.path.join(OUT, "model_features", f"{w}__{tag}.json")
    if os.path.exists(rawpath):
        return
    s = gate(1.0, "features")
    if s is None:
        log(f"  features {w}/{tag}: skipped (disk)")
        return
    cmd = [sys.executable, "-I", os.path.join(CODE, "eabcli.py"), "scale3", "featchild", w, tag, rawpath]
    t0 = time.time()
    p = subprocess.run(cmd, cwd=CODE, capture_output=True, text=True, timeout=4 * 3600)
    if p.returncode != 0 and not os.path.exists(rawpath):
        json.dump({"workload": w, "tag": tag, "error": f"rc={p.returncode} {(p.stderr or '')[-400:]}"},
                  open(rawpath, "w"))
    log(f"  features {w}/{tag}: rc={p.returncode} {time.time() - t0:.0f}s")


def featchild(w, tag, rawpath):
    out = {"workload": w, "tag": tag}

    def abort(msg):
        out["error"] = msg
        json.dump(out, open(rawpath, "w"))

    class RssDog(threading.Thread):
        def run(self_):
            import psutil
            p = psutil.Process()
            while True:
                if p.memory_info().rss > 9e9:
                    abort("RSS > 9 GB: features not computed at this scale")
                    os._exit(4)
                time.sleep(0.5)
    Watchdog(abort).start()
    RssDog(daemon=True).start()
    sys.path.insert(0, CODE)
    t0 = time.time()
    if os.environ.get("EAB_FEAT_LEAN") == "1":
        from .scale3_feat import lean_one
        row = lean_one(w, tag)
        row["extractor"] = "lean (scale3_feat.lean_one)"
    else:
        from eab_model import features as F
        from eab_model import model as MD
        row = F.one((w, tag))
        MD.value_sizes(w, tag)
        row["extractor"] = "eab_model.features.one"
    row["feat_wall_s"] = round(time.time() - t0, 1)
    row["peak_rss"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    os.makedirs(os.path.dirname(rawpath), exist_ok=True)
    json.dump(row, open(rawpath, "w"), default=float)


def scales(w, S0, ks, with_features=True, norm_only=False):
    from .run2 import oracle_v2
    os.makedirs(RAW, exist_ok=True)
    for k in ks:
        tag, n = scale_tag(w, k, S0)
        hbs = hbs_for(w, k, S0)
        log(f"[{w}] {tag}: {n} sessions, half-blocks 0..{hbs[-1]} {snapshot()}")
        if gate(3.0, "make_dir") is None:
            raise Stop(f"disk too low to build {w}/{tag}")
        d = make_dir(w, tag, hbs)
        if with_features:
            features_cell(w, tag)
        t0 = time.time()
        oracle_v2(d, ST.load_params(d))
        log(f"  oracle {time.time() - t0:.0f}s")
        kk = n / S0
        for key in NORM_KEYS:
            run_cell(w, d, key, "full", os.path.join(RAW, f"{w}__{tag}__{key}.json"), 1.3 * kk * FOOT1[w][key] + 0.3)
        api_keys = [] if norm_only else [x for x in API_KEYS if k <= 4 or x in API_BIG_OK]
        if api_keys:
            if gate(0.5 * kk + 0.5, "materialize") is None:
                log(f"  API cells at {tag}: skipped (disk for api.parquet)")
            else:
                t0 = time.time()
                ST.materialize_api(d)
                log(f"  api.parquet {os.path.getsize(os.path.join(d, 'api.parquet')) / 1e6:.0f} MB {time.time() - t0:.0f}s")
                for key in api_keys:
                    run_cell(w, d, key, "full", os.path.join(RAW, f"{w}__{tag}__{key}.json"),
                             1.3 * kk * FOOT1[w][key] + 0.3)
        cleanup_dir(d, keep=("params.json", "subset_stats.json", "selection.json", "api_meta.json", "oracle_v2.json"))


def chunks(w, S0, nblocks, keys=None):
    keys = keys or API_KEYS
    root = os.path.join(PROCESSED, w, "scale_chunks")
    nhb = json.load(open(os.path.join(PROCESSED, w, "scale_blk", "stage_info.json")))["half_blocks"]
    units = [("h00", [0]), ("h01", [1])] + [(f"b{i:02d}", [2 * i, 2 * i + 1]) for i in range(nblocks)
                                            if 2 * i < nhb]
    for name, hbs in units:
        hbs = [j for j in hbs if j < nhb]
        d = make_dir(w, name, hbs, root=root)
        log(f"[{w}] chunk {name}: half-blocks {hbs} {snapshot()}")
        ST.materialize_api(d)
        for key in keys:
            run_cell(w, d, key, "bytes", os.path.join(RAW, f"{w}__chunk_{name}__{key}.json"),
                     1.3 * len(hbs) / 2 * FOOT1[w][key] + 0.3)
        cleanup_dir(d)


# Long sessions staged from public workloads
JROOT = os.environ.get("EAB_JROOT") or os.path.join(PROCESSED, "long_sessions")




def _j_expected(d):
    p = os.path.join(d, "q1_expected.json")
    if os.path.exists(p):
        return json.load(open(p))
    turns = set(json.load(open(os.path.join(d, "params.json")))["q1_turns"])
    exp = {}
    for b in ST.api_batches(d, n=200, max_bytes=64 << 20):
        for sid, t, body in zip(b["sid"], b["turn"], b["body"]):
            if t in turns:
                exp[str(t)] = body
    json.dump(exp, open(p, "w"))
    return exp


def jchild(key, rawpath):
    """Build, measure and drop one session at a time."""
    out = {"system": key, "sessions": [], "errors": [], "res_start": snapshot()}

    def dump():
        out["client_peak_rss"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        json.dump(out, open(rawpath, "w"), indent=1, default=str)

    def abort(msg):
        out["aborted"] = msg
        dump()
    Watchdog(abort).start()
    from .run import Sampler
    dirs = sorted(glob.glob(os.path.join(JROOT, "s[0-9][0-9]")))
    for d in dirs:
        rec = {"session": os.path.basename(d)}
        sub = json.load(open(os.path.join(d, "subset_stats.json")))
        rec["api_view_bytes"] = sub["api_view_bytes"]
        rec["requests"] = sub["requests"]
        sysobj = make(key)
        sampler = Sampler(sysobj.server_pids)
        sampler.start()
        try:
            exp = _j_expected(d)
            b = sysobj.build(d)
            rec["ingest_s"] = round(b["ingest_s"], 3)
            rec["server_peak_rss"] = sampler.reset()
            rec["bytes"] = int(sum(v for v in sysobj.nbytes().values() if v))
            sid = pq.read_table(os.path.join(d, "sessions.parquet"), columns=["sid"]).column(0)[0].as_py()
            turns = json.load(open(os.path.join(d, "params.json")))["q1_turns"]
            lat, ok = [], True
            for i, t in enumerate(turns):
                t0 = time.perf_counter()
                r = sysobj.q1(sid, t)
                dt = time.perf_counter() - t0
                ok &= r.decode("utf-8") == exp[str(t)]
                if i >= 2:
                    lat.append(dt)
            rec.update(_pct(lat))
            rec["q1_verified"] = ok
        except Exception as e:
            rec["error"] = f"{type(e).__name__}: {str(e)[:300]}"
            out["errors"].append(f"{rec['session']}: {type(e).__name__}")
        finally:
            try:
                sysobj.drop()
            except Exception as e:
                rec["drop_error"] = str(e)[:200]
            sampler.stop_ev.set()
        out["sessions"].append(rec)
        dump()
    out["res_end"] = snapshot()
    dump()


# DuckDB/Parquet API at threads=1: threads=2 runs out of memory under the 4 GB cap already on 3 GB of SWE-rebench
JKEYS = ["pg_norm_pglz", "ch_norm_zstd3", "ch_norm_zstd19", "parquet_norm_t2", "duckdb_norm_t2", "zstd3_long31_norm",
         "k1_D", "pg_api_pglz", "ch_api_zstd3", "ch_api_zstd19", "ch_api_zstd3_b16m", "parquet_api_t1", "duckdb_api_t1",
         "zstd3_long31_api"]


def jlong(keys=None):
    dirs = sorted(glob.glob(os.path.join(JROOT, "s[0-9][0-9]")))
    for d in dirs:
        if not os.path.exists(os.path.join(d, "api.parquet")):
            ST.materialize_api(d)
        _j_expected(d)
    log(f"Staged {len(dirs)} long sessions {snapshot()}")
    for key in (keys or JKEYS):
        rawpath = os.path.join(RAW, f"long29__{key}.json")
        if os.path.exists(rawpath) and not json.load(open(rawpath)).get("errors"):
            continue
        if gate(2.0, key) is None:
            log(f"  {key}: skipped (disk)")
            continue
        t0 = time.time()
        cmd = [sys.executable, "-I", os.path.join(CODE, "eabcli.py"), "scale3", "jchild", key, rawpath]
        p = subprocess.run(cmd, cwd=CODE, capture_output=True, text=True, timeout=8 * 3600)
        o = json.load(open(rawpath)) if os.path.exists(rawpath) else {"errors": [f"rc={p.returncode}"]}
        if p.returncode != 0:
            o.setdefault("errors", []).append(f"child rc={p.returncode} {(p.stderr or '')[-300:]}")
            json.dump(o, open(rawpath, "w"), indent=1)
            cleanup_engines()
        tb = sum(r.get("bytes", 0) for r in o.get("sessions", []))
        log(f"  {key:22s} long29: {time.time() - t0:.0f}s sessions={len(o.get('sessions', []))} bytes={tb} "
            f"errors={o.get('errors')[:3] if o.get('errors') else ''} free={disk_free_gb():.1f}GB swap={swap_used_gb():.2f}GB")
        if o.get("aborted"):
            raise Stop(o["aborted"])


# ============================================================================ main
def main():
    a = sys.argv[1:]
    cmd = a[0]
    if cmd == "child":
        child(a[1], a[2], a[3], a[4], a[5])
        return
    if cmd == "featchild":
        featchild(a[1], a[2], a[3])
        return
    if cmd == "jchild":
        jchild(a[1], a[2])
        return
    os.makedirs(OUT, exist_ok=True)
    try:
        if cmd == "stage":
            stage_blocks(a[1], int(a[2]), float(a[3]))
        elif cmd == "scales":
            scales(a[1], int(a[2]), [int(x) for x in a[3].split(",")],
                   with_features=(len(a) < 5 or "nofeat" not in a[4]), norm_only=(len(a) > 4 and "normonly" in a[4]))
        elif cmd == "chunks":
            chunks(a[1], int(a[2]), int(a[3]), a[4].split(",") if len(a) > 4 else None)
        elif cmd == "jlong":
            jlong(a[1].split(",") if len(a) > 1 else None)
        elif cmd == "features":
            features_cell(a[1], a[2])
        elif cmd == "featlean":
            # lean feature extraction for scales whose dir was cleaned: rebuild from half-blocks, extract, clean
            os.environ["EAB_FEAT_LEAN"] = "1"
            w, S0 = a[1], int(a[2])
            for k in [int(x) for x in a[3].split(",")]:
                tag, n = scale_tag(w, k, S0)
                suffix = a[4] if len(a) > 4 else ""
                d = make_dir(w, tag, hbs_for(w, k, S0))
                if suffix:   # equivalence check: write under another name, keep the original features file
                    rawpath = os.path.join(OUT, "model_features", f"{w}__{tag}{suffix}.json")
                    if not os.path.exists(rawpath):
                        subprocess.run([sys.executable, "-I", os.path.join(CODE, "eabcli.py"), "scale3", "featchild",
                                        w, tag, rawpath], cwd=CODE, env=dict(os.environ))
                else:
                    p = os.path.join(OUT, "model_features", f"{w}__{tag}.json")
                    if os.path.exists(p) and "error" in json.load(open(p)):
                        os.rename(p, p.replace(".json", ".failed_original_extractor.json"))
                    features_cell(w, tag)
                cleanup_dir(d, keep=("params.json", "subset_stats.json", "selection.json", "api_meta.json",
                                     "oracle_v2.json"))
                log(f"  featlean {w}/{tag}{suffix} done {snapshot()}")
        elif cmd == "collect":
            from .scale3_collect import collect
            collect()
    except Stop as e:
        log(f"STOP: {e} {snapshot()}")
        sys.exit(2)


if __name__ == "__main__":
    main()
