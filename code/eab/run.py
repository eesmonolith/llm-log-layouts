"""EAB harness: (workload x system x query) matrix.

usage (from anywhere; -I keeps untrusted-data runs isolated):
  python -I code/eabcli.py run --workloads oasst2,wildchat --systems all --tag smoke --cap-mb 200
  python -I code/eabcli.py run --collect            # rebuild results/eab/matrix.csv from raw/*.json

Per workload: profile (if missing) -> hash-priority subset under the API-view cap -> staged tables
(processed/eab/<w>/<tag>/) -> oracle answers (k1.model.Oracle over chunks of sessions) -> one child process
per system: build (ingest), bytes, verification of every query against the oracle, timed runs, Q4.

Timing protocol: Q1 = 5 warm-up probes + N timed probes (distinct random requests, each verified);
Q2/Q3 = 1 warm-up + R reps (R stops early when one rep exceeds --budget-s, recorded as reps);
Q4 = 1 warm-up user + 3 timed users (distinct users, erased in sequence; destructive), then Q1/Q2/Q3 are
re-verified against the oracle on the erased log. All runs are warm (OS cache and DB buffers not dropped).
Peak RSS: client = ru_maxrss of the child; server = max over 0.1 s samples of the summed RSS of server
processes (PostgreSQL: all postgres processes, so shared buffers are counted once per process that touched
them -- an upper bound; ClickHouse: the server process).
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
import math
import os
import platform
import resource
import shutil
import subprocess
import sys
import threading
import time
import traceback

import numpy as np

from .common import CODE, PROCESSED, RESULTS, canonical_request_bytes
from . import stage as ST
from . import loaders as L

RAW = os.path.join(RESULTS, "raw")

SYSTEMS = {
    "pg_api_pglz": ("pg", "PGApi", {"codec": "pglz"}),
    "pg_api_lz4": ("pg", "PGApi", {"codec": "lz4"}),
    "pg_norm_pglz": ("pg", "PGNorm", {"codec": "pglz"}),
    "pg_norm_lz4": ("pg", "PGNorm", {"codec": "lz4"}),
    "ch_api_zstd3": ("ch", "CHApi", {"level": 3}),
    "ch_api_zstd19": ("ch", "CHApi", {"level": 19}),
    "ch_norm_zstd3": ("ch", "CHNorm", {"level": 3}),
    "ch_norm_zstd19": ("ch", "CHNorm", {"level": 19}),
    "duckdb_api": ("duck", "DuckApi", {"kind": "duckdb"}),
    "duckdb_norm": ("duck", "DuckNorm", {"kind": "duckdb"}),
    "parquet_api_zstd": ("duck", "DuckApi", {"kind": "parquet"}),
    "parquet_norm_zstd": ("duck", "DuckNorm", {"kind": "parquet"}),
    "zstd3_long31_api": ("zfile", "ZApi", {"level": 3, "wlog": 31}),
    "zstd3_long31_norm": ("zfile", "ZNorm", {"level": 3, "wlog": 31}),
    "zstd19_long27_api": ("zfile", "ZApi", {"level": 19, "wlog": 27}),
    "zstd19_long31_api": ("zfile", "ZApi", {"level": 19, "wlog": 31}),
    "zstd19_long31_norm": ("zfile", "ZNorm", {"level": 19, "wlog": 31}),
    "k1_A": ("k1proto", "K1", {"kind": "k1_A"}),
    "k1_B": ("k1proto", "K1", {"kind": "k1_B"}),
    "k1_C": ("k1proto", "K1", {"kind": "k1_C"}),
    "k1_D": ("k1proto", "K1", {"kind": "k1_D"}),
}
GROUPS = {
    "db": [k for k in SYSTEMS if k.startswith(("pg_", "ch_", "duckdb_", "parquet_"))],
    "file": [k for k in SYSTEMS if k.startswith("zstd")],
    "k1": [k for k in SYSTEMS if k.startswith("k1_")],
}
GROUPS["all"] = GROUPS["db"] + GROUPS["file"] + GROUPS["k1"]
QUERIES = ["q1", "q2_tool", "q2_sub", "q3_session", "q3_day", "q3_role", "q4"]


def make_system(key):
    mod, cls, kw = SYSTEMS[key]
    m = __import__(f"eab.systems.{mod}", fromlist=[cls])
    return getattr(m, cls)(**kw)


# ----------------------------------------------------------------------------- oracle
def _norm_answer(q, a):
    if isinstance(a, set):
        return sorted(a)
    if isinstance(a, dict):
        return {str(k): int(v) for k, v in a.items()}
    return a


def oracle_answers(d, params, chunk=2000):
    """Expected answers via k1.model.Oracle on chunks of sessions (sessions are independent for all queries)."""
    p = os.path.join(d, "oracle.json")
    if os.path.exists(p):
        return json.load(open(p))
    from k1.model import Oracle
    from .systems.base import DAY
    probes = {tuple(x) for x in params["q1_probes"]}
    users = params["q4_users"]
    exp = {"pre": {"q2_tool": [], "q2_sub": [], "q3_session": {}, "q3_day": {}, "q3_role": {}},
           "post": {"q2_sub": [], "q3_session": {}, "q3_day": {}}, "q1_pre": {}, "q1_post": {}}

    def acc(dst, O, post=False):
        if not post and params["q2_tool"] is not None:
            dst["q2_tool"] += sorted(O.q2_tool(params["q2_tool"]))
        dst["q2_sub"] += sorted(O.q2_substring(params["q2_pat"]))
        for k, v in O.q3(by="session").items():
            dst["q3_session"][str(k)] = dst["q3_session"].get(str(k), 0) + v
        for k, v in O.q3(by="time", width=DAY).items():
            dst["q3_day"][str(k)] = dst["q3_day"].get(str(k), 0) + v
        if not post:
            for k, v in O.q3(by="session", role=params["q3_role"]).items():
                dst["q3_role"][str(k)] = dst["q3_role"].get(str(k), 0) + v

    def flush(S):
        O = Oracle(S)
        acc(exp["pre"], O)
        for sid, t in probes:
            if sid in O.sessions:
                exp["q1_pre"][f"{sid}\t{t}"] = canonical_request_bytes(O.q1(sid, t)).decode("utf-8")
        E = O
        for u in users:
            E = E.erased(u)
        acc(exp["post"], E, post=True)
        for sid, t in probes:
            if sid in E.sessions:
                exp["q1_post"][f"{sid}\t{t}"] = canonical_request_bytes(E.q1(sid, t)).decode("utf-8")

    S = []
    for s in ST.iter_stage(d):
        S.append(s)
        if len(S) >= chunk:
            flush(S)
            S = []
    if S:
        flush(S)
    for part in (exp["pre"], exp["post"]):
        for k in ("q2_tool", "q2_sub"):
            if k in part:
                part[k] = sorted(set(part[k]))
    json.dump(exp, open(p, "w"))
    return exp


# ----------------------------------------------------------------------------- child: one system
class Sampler(threading.Thread):
    def __init__(self, pids_fn):
        super().__init__(daemon=True)
        import psutil
        self.psutil = psutil
        self.pids_fn = pids_fn
        self.peak = 0
        self.stop_ev = threading.Event()

    def run(self):
        while not self.stop_ev.is_set():
            tot = 0
            for pid in self.pids_fn():
                try:
                    tot += self.psutil.Process(pid).memory_info().rss
                except Exception:
                    pass
            self.peak = max(self.peak, tot)
            time.sleep(0.1)

    def reset(self):
        p, self.peak = self.peak, 0
        return p


def _pct(xs):
    a = np.asarray(xs, dtype=np.float64) * 1000.0
    return {"n": int(a.size), "p50_ms": round(float(np.percentile(a, 50)), 3),
            "p95_ms": round(float(np.percentile(a, 95)), 3), "mean_ms": round(float(a.mean()), 3)}


def _cmp(q, got, exp):
    g = _norm_answer(q, got)
    return g == exp


def child(wl, tag, key, reps, budget, q1n):
    d = os.path.join(PROCESSED, wl, tag)
    params = ST.load_params(d)
    exp = oracle_answers(d, params)
    sysobj = make_system(key)
    out = {"workload": wl, "tag": tag, "system": key, "family": sysobj.family, "layout": sysobj.layout,
           "params": {k: v for k, v in params.items() if k not in ("q1_probes", "q4_users")},
           "queries": {}, "errors": []}
    if not L.REGISTRY[wl].public:
        out["params"].pop("q2_tool", None)
    sub = json.load(open(os.path.join(d, "subset_stats.json")))
    sampler = Sampler(sysobj.server_pids)
    sampler.start()
    try:
        b = sysobj.build(d)
        out["build"] = {k: (round(v, 3) if isinstance(v, float) else v) for k, v in b.items()}
        out["build"]["server_peak_rss"] = sampler.reset()
        nb = sysobj.nbytes()
        out["bytes"] = nb
        out["bytes_total"] = int(sum(nb.values()))
        api = sub["api_view_bytes"]
        out["build"]["logical_api_MBps"] = round(api / 1e6 / b["ingest_s"], 2) if b["ingest_s"] else None
        out["build"]["requests_per_s"] = round(sub["requests"] / b["ingest_s"], 1) if b["ingest_s"] else None
        out["x_vs_api_view"] = round(api / max(out["bytes_total"], 1), 2)
        # ---- Q1
        probes = [tuple(x) for x in params["q1_probes"]]
        lat, ok = [], True
        for i, (sid, t) in enumerate(probes[:5 + q1n]):
            t0 = time.perf_counter()
            r = sysobj.q1(sid, t)
            dtm = time.perf_counter() - t0
            if r.decode("utf-8") != exp["q1_pre"][f"{sid}\t{t}"]:
                ok = False
            if i >= 5:
                lat.append(dtm)
        out["queries"]["q1"] = dict(_pct(lat), verified=ok)
        # ---- Q2/Q3
        qargs = {"q2_tool": (params["q2_tool"],), "q2_sub": (params["q2_pat"],), "q3_session": (),
                 "q3_day": (), "q3_role": (params["q3_role"],)}
        for q, a in qargs.items():
            if not sysobj.supports(q) or (q == "q2_tool" and a[0] is None):
                continue
            fn = getattr(sysobj, q)
            t0 = time.perf_counter()
            try:
                got = fn(*a)
            except Exception as e:  # per-query failure (e.g. OOM under the memory cap): record, continue
                out["queries"][q] = {"error": f"{type(e).__name__}: {str(e)[:300]}",
                                     "failed_after_ms": round((time.perf_counter() - t0) * 1000, 1)}
                out["errors"].append(f"{q}: {type(e).__name__}")
                continue
            first = time.perf_counter() - t0
            ok = _cmp(q, got, exp["pre"][q])
            ts = []
            if first <= budget:
                for _ in range(reps):
                    t0 = time.perf_counter()
                    fn(*a)
                    ts.append(time.perf_counter() - t0)
                    if ts[-1] > budget and len(ts) >= 1:
                        break
            else:
                ts = [first]
            out["queries"][q] = dict(_pct(ts), verified=ok, warmup_ms=round(first * 1000, 3),
                                     answer_size=len(got))
        out["build"]["server_peak_rss_queries"] = sampler.reset()
        # ---- Q4 (a failure is recorded as the q4 entry, so collect() keeps the cell)
        if sysobj.supports("q4") and params["q4_users"]:
            try:
                users = params["q4_users"]
                ts, stats = [], []
                for i, u in enumerate(users):
                    t0 = time.perf_counter()
                    st = sysobj.erase(u)
                    dtm = time.perf_counter() - t0
                    stats.append(st)
                    if i >= 1:
                        ts.append(dtm)
                okq = {}
                for q in ("q2_sub", "q3_session", "q3_day"):
                    okq[q] = _cmp(q, getattr(sysobj, q)(*qargs[q]), exp["post"][q])
                okp = all(sysobj.q1(sid, t).decode("utf-8") == exp["q1_post"][f"{sid}\t{t}"]
                          for sid, t in probes if f"{sid}\t{t}" in exp["q1_post"])
                nb2 = sysobj.nbytes()
                out["queries"]["q4"] = dict(_pct(ts), verified=all(okq.values()) and okp, verify_detail=okq,
                                            q1_post_ok=okp, stats=stats, bytes_after=int(sum(nb2.values())),
                                            server_peak_rss=sampler.reset())
            except Exception as e:
                out["queries"]["q4"] = {"error": f"{type(e).__name__}: {str(e)[:300]}"}
                out["errors"].append(f"q4: {type(e).__name__}")
    except Exception as e:
        out["errors"].append(f"{type(e).__name__}: {e}")
        out["traceback"] = traceback.format_exc()[-4000:]
    finally:
        try:
            sysobj.drop()
        except Exception as e:
            out["errors"].append(f"drop: {e}")
        sampler.stop_ev.set()
    out["client_peak_rss"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss  # bytes on macOS
    os.makedirs(RAW, exist_ok=True)
    with open(os.path.join(RAW, f"{wl}__{tag}__{key}.json"), "w") as fh:
        json.dump(out, fh, indent=1)
    return out


# ----------------------------------------------------------------------------- driver
def ensure_stage(wl, tag, cap_mb, max_frac):
    d = os.path.join(PROCESSED, wl, tag)
    if os.path.exists(os.path.join(d, "api.parquet")):
        return d, json.load(open(os.path.join(d, "selection.json")))
    if not os.path.exists(os.path.join(PROCESSED, wl, "index.parquet")):
        ST.profile(wl)
    if cap_mb and cap_mb > 0:
        sids, sel = ST.select(wl, cap_mb * 1e6, max_frac)
    else:
        sids, sel = None, {"selected": "all"}
    os.makedirs(d, exist_ok=True)
    summ, params = ST.stage(wl, tag, sids)
    ST.materialize_api(d)
    sel["staged"] = {k: summ[k] for k in ("sessions", "requests", "messages", "api_view_bytes",
                                          "message_view_bytes")}
    json.dump(sel, open(os.path.join(d, "selection.json"), "w"), indent=1)
    return d, sel


def env():
    import duckdb, pyarrow, zstandard, psycopg, clickhouse_connect, psutil
    e = {"time": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "platform": platform.platform(),
         "machine": platform.machine(), "python": sys.version.split()[0],
         "cpu": subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True).stdout.strip(),
         "cores_logical": os.cpu_count(), "ram_bytes": psutil.virtual_memory().total,
         "os": subprocess.run(["sw_vers"], capture_output=True, text=True).stdout.strip().replace("\n", "; "),
         "disk_free_bytes": shutil.disk_usage(PROCESSED).free,
         "libs": {"duckdb": duckdb.__version__, "pyarrow": pyarrow.__version__, "zstandard": zstandard.__version__,
                  "zstd_lib": ".".join(map(str, zstandard.ZSTD_VERSION)), "psycopg": psycopg.__version__,
                  "clickhouse_connect": clickhouse_connect.__version__, "numpy": np.__version__}}
    try:
        from .systems import pg
        e["postgresql"] = {"version": pg.version(), "settings": pg.settings()}
    except Exception as ex:
        e["postgresql"] = f"unavailable: {ex}"
    try:
        from .systems import ch
        e["clickhouse"] = {"version": ch.version(), "mode": "server (local, single node), MergeTree, HTTP client"}
    except Exception as ex:
        e["clickhouse"] = f"unavailable: {ex}"
    e["duckdb_settings"] = ("default threads (all cores), preserve_insertion_order=true, memory_limit="
                            + os.environ.get("EAB_DUCK_MEM", "8GB") + " (smoke runs before 2026-10-25 22:xx used the default 80% of RAM)")
    e["protocol"] = "warm runs; Q1 5 warm-up + N probes; Q2/Q3 1 warm-up + R reps; Q4 1 warm-up + 3 users"
    return e


MCOLS = ["workload", "tag", "system", "family", "layout", "query", "n", "p50_ms", "p95_ms", "mean_ms",
         "verified", "bytes_total", "x_vs_api_view", "ingest_s", "logical_api_MBps", "requests_per_s",
         "client_peak_rss", "server_peak_rss_build", "server_peak_rss_queries", "error"]


EXPECTED_Q = ["q1", "q2_tool", "q2_sub", "q3_session", "q3_day", "q3_role", "q4"]


def collect(out_name="matrix.csv"):
    """one row per (cell, query). Failed cells are kept: a query that a cell with errors did not report
    (e.g. Q4 after an OOM that aborted the child before Q4 was recorded) gets a row with verified empty and
    the cell error in `error`."""
    rows = []
    for f in sorted(glob.glob(os.path.join(RAW, "*.json"))):
        o = json.load(open(f))
        b = o.get("build", {})
        base = {"workload": o["workload"], "tag": o["tag"], "system": o["system"], "family": o.get("family"),
                "layout": o.get("layout"), "bytes_total": o.get("bytes_total"), "x_vs_api_view": o.get("x_vs_api_view"),
                "ingest_s": b.get("ingest_s"), "logical_api_MBps": b.get("logical_api_MBps"),
                "requests_per_s": b.get("requests_per_s"), "client_peak_rss": o.get("client_peak_rss"),
                "server_peak_rss_build": b.get("server_peak_rss"),
                "server_peak_rss_queries": b.get("server_peak_rss_queries"),
                "error": "; ".join(o.get("errors", []))[:300]}
        if not o.get("queries"):
            rows.append(dict(base, query="build"))
        qs = o.get("queries", {})
        for q, r in qs.items():
            rows.append(dict(base, query=q, n=r.get("n"), p50_ms=r.get("p50_ms"), p95_ms=r.get("p95_ms"),
                             mean_ms=r.get("mean_ms"), verified=r.get("verified"),
                             error=r.get("error", "")))
        if o.get("errors") and qs:
            sysk = o["system"]
            exp_q = ["q1"] if sysk == "k1_C" else [q for q in EXPECTED_Q if not (q == "q4" and sysk in ("k1_A",))]
            for q in exp_q:
                if q not in qs and not (q == "q2_tool" and o.get("params", {}).get("q2_tool") is None):
                    rows.append(dict(base, query=q, verified=None, error="not recorded: " + base["error"]))
    with open(os.path.join(RESULTS, out_name), "w", newline="") as fh:
        w = csv.DictWriter(fh, MCOLS)
        w.writeheader()
        w.writerows(rows)
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workloads", default="")
    ap.add_argument("--systems", default="all")
    ap.add_argument("--tag", default="smoke")
    ap.add_argument("--cap-mb", type=float, default=200)
    ap.add_argument("--max-frac", type=float, default=0.1)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--q1n", type=int, default=50)
    ap.add_argument("--budget-s", type=float, default=60)
    ap.add_argument("--timeout-s", type=float, default=4 * 3600)
    ap.add_argument("--min-free-gb", type=float, default=7)
    ap.add_argument("--skip-existing", action="store_true")
    ap.add_argument("--collect", action="store_true")
    ap.add_argument("--out", default="matrix.csv")
    ap.add_argument("--child", nargs=3)
    a = ap.parse_args()
    if a.collect:
        collect(a.out)
        return
    if a.child:
        child(*a.child, a.reps, a.budget_s, a.q1n)
        return
    os.makedirs(RAW, exist_ok=True)
    json.dump(env(), open(os.path.join(RESULTS, "env.json"), "w"), indent=1)
    systems = []
    for s in a.systems.split(","):
        systems += GROUPS.get(s, [s])
    for wl in [w for w in a.workloads.split(",") if w]:
        d, sel = ensure_stage(wl, a.tag, a.cap_mb, a.max_frac)
        params = ST.load_params(d)
        t0 = time.time()
        oracle_answers(d, params)
        print(f"[{wl}/{a.tag}] staged {sel.get('staged')} oracle {time.time() - t0:.1f}s", flush=True)
        for key in systems:
            rawf = os.path.join(RAW, f"{wl}__{a.tag}__{key}.json")
            if a.skip_existing and os.path.exists(rawf):
                continue
            free = shutil.disk_usage(PROCESSED).free / 1e9
            if free < a.min_free_gb:
                print(f"  SKIP {key}: free disk {free:.1f} GB < {a.min_free_gb}", flush=True)
                continue
            t0 = time.time()
            cmd = [sys.executable, "-I", os.path.join(CODE, "eabcli.py"), "run", "--child", wl, a.tag, key,
                   "--reps", str(a.reps), "--budget-s", str(a.budget_s), "--q1n", str(a.q1n)]
            try:
                p = subprocess.run(cmd, cwd=CODE, timeout=a.timeout_s, capture_output=True, text=True)
                rc = p.returncode
                err = p.stderr[-1500:]
            except subprocess.TimeoutExpired:
                rc, err = "timeout", ""
                json.dump({"workload": wl, "tag": a.tag, "system": key, "errors": [f"timeout {a.timeout_s}s"]},
                          open(rawf, "w"))
            summ = ""
            if os.path.exists(rawf):
                o = json.load(open(rawf))
                qs = o.get("queries", {})
                summ = (f"bytes={o.get('bytes_total')} x={o.get('x_vs_api_view')} ingest={o.get('build', {}).get('ingest_s')}s "
                        + " ".join(f"{q}={v.get('p50_ms')}{'' if v.get('verified') else '!'}" for q, v in qs.items())
                        + (f" ERR={o['errors']}" if o.get("errors") else ""))
            elif rc != 0:
                summ = f"rc={rc} {err}"
            print(f"  {key:22s} {time.time() - t0:7.1f}s {summ}", flush=True)
        collect()


if __name__ == "__main__":
    main()
