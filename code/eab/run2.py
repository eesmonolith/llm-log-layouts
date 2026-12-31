"""Phase-2 EAB harness (fairness fixes of (internal design note, not published) W2, W5, W6, W7-p95, Q9-cold).

usage:
  python -I code/eabcli.py run2 --configs swe_rebench/smoke,... --systems pg,ch,duck,file,k1 [--mode full|cold]
  python -I code/eabcli.py run2 --collect
Data: planted copies processed/eab/<w>/<tag>_v2 (code/eab/plant.py). Raw: results/eab/raw_v2/<w>__<tag>__<sys>[__cold].json.
Output: results/eab/matrix_v2.csv (one row per cell x query, failed cells kept with an error column),
        results/eab/erasure_v2.csv (one row per cell x user x step), results/eab/cold_v2.csv.

Warm protocol ("full" mode): load average (1 min) must be <= 6 before a cell starts (polled every 60 s);
build -> bytes -> derived data for Q3-role (timed separately) -> Q1 5 warm-up + 50 probes -> Q2/Q3 1 warm-up +
10 reps (early stop if a rep exceeds the budget) -> marker scan (positive control) -> Q4 for 6 users
(user 0 = warm-up): E1 (timed) + derived maintenance (timed separately) + E1 check (visible(user) == 0)
-> each E2 step (timed) -> bytes and marker scan after each step -> after all users, every query is
re-verified against the oracle of the erased log (including Q3-role and the precomputed variants).
Cold protocol ("cold" mode): 5 reps per query class; before each rep: close client, stop server, invalidate
the page cache of every file of the data directory (mmap + msync(MS_INVALIDATE), residency checked with
mincore), restart server, reconnect; then one timed query. After each cold Q1/Q3 rep the same query is
repeated 5 times warm. Q4 cold = E1 of users 1..5.
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
import mmap
import os
import resource
import shutil
import subprocess
import sys
import time
import traceback

import numpy as np

from .common import CODE, PROCESSED, RESULTS, canonical_request_bytes
from . import loaders as L
from . import stage as ST
from . import servers as SV
from .plant import SUFFIX, marker_of
from .run import Sampler, _cmp, _norm_answer, _pct

RAW2 = os.path.join(RESULTS, "raw_v2")
LOAD_MAX = float(os.environ.get("EAB_LOAD_MAX", "6.0"))

S = {}
for c in ("pglz", "lz4"):
    S[f"pg_api_{c}"] = ("PG2Api", {"codec": c}, "full")
    S[f"pg_norm_{c}"] = ("PG2Norm", {"codec": c}, "full")
for z in (3, 19):
    S[f"ch_api_zstd{z}_lwd"] = ("CH2Api", {"level": z, "variant": "lwd", "mv": True}, "full")
    S[f"ch_norm_zstd{z}_lwd"] = ("CH2Norm", {"level": z, "variant": "lwd"}, "full")
    S[f"ch_api_zstd{z}_mut"] = ("CH2Api", {"level": z, "variant": "mut", "mv": False}, "q4only")
    S[f"ch_norm_zstd{z}_mut"] = ("CH2Norm", {"level": z, "variant": "mut"}, "q4only")
for th in (1, 2, 4, None):
    tt = f"t{th}" if th else "tall"
    for kind in ("duckdb", "parquet"):
        S[f"{kind}_api_{tt}"] = ("Duck2Api", {"kind": kind, "threads": th}, "full")
        S[f"{kind}_norm_{tt}"] = ("Duck2Norm", {"kind": kind, "threads": th}, "full")
# DuckDB/Parquet sensitivity cells (main configuration only)
S["parquet_api_p1"] = ("Duck2Api", {"kind": "parquet", "threads": None, "pio": True, "rg_bytes": None, "qstyle": "p1", "fallback": True}, "full")
S["duckdb_api_p1"] = ("Duck2Api", {"kind": "duckdb", "threads": None, "pio": True, "rg_bytes": None, "qstyle": "p1", "fallback": True}, "full")
S["parquet_api_p1_nofallback"] = ("Duck2Api", {"kind": "parquet", "threads": None, "pio": True, "rg_bytes": None, "qstyle": "p1"}, "full")
S["parquet_api_rg2000_t4"] = ("Duck2Api", {"kind": "parquet", "threads": 4, "rg_bytes": None}, "full")
S["parquet_api_rgb128_t4"] = ("Duck2Api", {"kind": "parquet", "threads": 4, "rg_bytes": "128MB"}, "full")
S["parquet_api_tall_p1q"] = ("Duck2Api", {"kind": "parquet", "threads": None, "qstyle": "p1"}, "full")
S["zstd3_long31_api"] = ("Z2Api", {"level": 3, "wlog": 31}, "q4only")
S["zstd3_long31_norm"] = ("Z2Norm", {"level": 3, "wlog": 31}, "q4only")
S["k1_D"] = ("K1", {"kind": "k1_D"}, "full")

GROUPS = {
    "pg": [k for k in S if k.startswith("pg_")],
    "ch": [k for k in S if k.startswith("ch_")],
    "duck": [k for k in S if k.startswith(("duckdb_", "parquet_")) and ("_t" in k[-5:] and "p1" not in k)],
    "ducksens": ["parquet_api_p1", "parquet_api_p1_nofallback", "duckdb_api_p1", "parquet_api_rg2000_t4",
                 "parquet_api_rgb128_t4", "parquet_api_tall_p1q"],
    "file": ["zstd3_long31_api", "zstd3_long31_norm"],
    "k1": ["k1_D"],
}
GROUPS["duck"] = [k for k in S if k.startswith(("duckdb_", "parquet_")) and k not in GROUPS["ducksens"]]
GROUPS["cold"] = [k for k in GROUPS["pg"]] + [k for k in GROUPS["ch"] if k.endswith("_lwd")] + \
    ["duckdb_api_t4", "duckdb_norm_t4", "parquet_api_t4", "parquet_norm_t4"]


def make(key):
    cls, kw, mode = S[key]
    kw = dict(kw)
    if cls == "K1":
        from .systems.k1proto import K1
        o = K1(**kw)
    else:
        from .systems import v2
        fb = kw.pop("fallback", False)
        o = getattr(v2, cls)(**kw)
        if fb:
            o._load = o._load_p1
    o.name = key
    return o, mode


def loadavg():
    return round(os.getloadavg()[0], 2)


def wait_load(log=None):
    waited = 0
    while loadavg() > LOAD_MAX:
        if log:
            log(f"    load {loadavg()} > {LOAD_MAX}; waiting 60 s")
        time.sleep(60)
        waited += 60
    return waited


# ----------------------------------------------------------------------------- oracle (6 users, Q3-role after erasure)
def oracle_v2(d, params, chunk=2000):
    p = os.path.join(d, "oracle_v2.json")
    if os.path.exists(p):
        return json.load(open(p))
    from k1.model import Oracle
    from .systems.base import DAY
    probes = {tuple(x) for x in params["q1_probes"]}
    users = params["q4_users"]
    exp = {"pre": {"q2_tool": [], "q2_sub": [], "q3_session": {}, "q3_day": {}, "q3_role": {}},
           "post": {"q2_tool": [], "q2_sub": [], "q3_session": {}, "q3_day": {}, "q3_role": {}},
           "q1_pre": {}, "q1_post": {}}

    def acc(dst, O):
        if params["q2_tool"] is not None:
            dst["q2_tool"] += sorted(O.q2_tool(params["q2_tool"]))
        dst["q2_sub"] += sorted(O.q2_substring(params["q2_pat"]))
        for k, v in O.q3(by="session").items():
            dst["q3_session"][str(k)] = dst["q3_session"].get(str(k), 0) + v
        for k, v in O.q3(by="time", width=DAY).items():
            dst["q3_day"][str(k)] = dst["q3_day"].get(str(k), 0) + v
        for k, v in O.q3(by="session", role=params["q3_role"]).items():
            dst["q3_role"][str(k)] = dst["q3_role"].get(str(k), 0) + v

    def flush(Ss):
        O = Oracle(Ss)
        acc(exp["pre"], O)
        for sid, t in probes:
            if sid in O.sessions:
                exp["q1_pre"][f"{sid}\t{t}"] = canonical_request_bytes(O.q1(sid, t)).decode("utf-8")
        E = O
        for u in users:
            E = E.erased(u)
        acc(exp["post"], E)
        for sid, t in probes:
            if sid in E.sessions:
                exp["q1_post"][f"{sid}\t{t}"] = canonical_request_bytes(E.q1(sid, t)).decode("utf-8")

    Ss = []
    for s in ST.iter_stage(d):
        Ss.append(s)
        if len(Ss) >= chunk:
            flush(Ss)
            Ss = []
    if Ss:
        flush(Ss)
    for part in (exp["pre"], exp["post"]):
        for k in ("q2_tool", "q2_sub"):
            part[k] = sorted(set(part[k]))
    json.dump(exp, open(p, "w"))
    return exp


# ----------------------------------------------------------------------------- marker scan
def needles_of(users):
    """per user index: full marker bytes and the 8-byte windows at offsets 0..7 (an LZ literal run split by
    pglz control bytes every 8 items still contains one of them), plus the FSST escape form (0xFF before
    every byte) of the first 8 bytes."""
    out = {}
    for i, u in enumerate(users):
        m = marker_of(u).encode("utf-8")
        pats = [m] + [m[k:k + 8] for k in range(8)] + [b"".join(b"\xff" + bytes([c]) for c in m[:8])]
        out[i] = (m, pats)
    return out


def raw_scan(files, nd):
    found = {i: False for i in nd}
    nbytes = 0
    for f in files:
        try:
            n = os.path.getsize(f)
            if n == 0:
                continue
            with open(f, "rb") as fh:
                mm = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
        except (OSError, ValueError):
            continue
        nbytes += n
        try:
            for i, (m, pats) in nd.items():
                if found[i]:
                    continue
                for p in pats:
                    if mm.find(p) >= 0:
                        found[i] = True
                        break
        finally:
            mm.close()
    return found, nbytes


def scan(sysobj, nd):
    t0 = time.perf_counter()
    out = {}
    if hasattr(sysobj, "decoded_blobs"):
        out["stream"] = {"raw": sysobj.raw_blobs({i: v[0] for i, v in nd.items()}),
                         "decoded": sysobj.decoded_blobs({i: v[0] for i, v in nd.items()})}
    else:
        for cls, files in sysobj.scan_files().items():
            r, nb = raw_scan(files, nd)
            dec = sysobj.decoded(files, {i: v[0] for i, v in nd.items()}) if hasattr(sysobj, "decoded") else None
            out[cls] = {"raw": r, "decoded": dec, "files": len(files), "bytes": nb}
    out["scan_s"] = round(time.perf_counter() - t0, 2)
    return out


def found_classes(sc, i):
    """file classes from which marker i is recoverable (raw bytes or decoded)"""
    out = []
    for k, v in sc.items():
        if isinstance(v, dict) and (v["raw"].get(i) or (v.get("decoded") or {}).get(i)):
            out.append(k)
    return out


def found_any(sc, i):
    return bool(found_classes(sc, i))


# ----------------------------------------------------------------------------- child
def _qargs(params):
    return {"q2_tool": (params["q2_tool"],), "q2_sub": (params["q2_pat"],), "q3_session": (), "q3_day": (),
            "q3_role": (params["q3_role"],), "q3_role_pre": (params["q3_role"],), "q3_role_mv": (params["q3_role"],)}


def _expkey(q):
    return "q3_role" if q.startswith("q3_role") else q


def child(wl, tag, key, reps, budget, q1n):
    d = os.path.join(PROCESSED, wl, tag)
    params = ST.load_params(d)
    exp = oracle_v2(d, params)
    sysobj, mode = make(key)
    users = params["q4_users"]
    nd = needles_of(users)
    out = {"workload": wl, "tag": tag, "system": key, "family": getattr(sysobj, "family", "?"),
           "layout": getattr(sysobj, "layout", "?"), "mode": mode, "queries": {}, "errors": [],
           "loadavg_start": loadavg(), "settings": getattr(sysobj, "settings_used", None),
           "e1_kind": getattr(sysobj, "e1_kind", None)}
    sub = json.load(open(os.path.join(d, "subset_stats.json")))
    sampler = Sampler(sysobj.server_pids)
    sampler.start()
    qa = _qargs(params)
    stage_ = "build"
    try:
        if hasattr(sysobj, "pre_cell"):
            fs = sysobj.pre_cell()
            out["stale_scan_before_build"] = {k: raw_scan(v, nd)[0] for k, v in fs.items()}
        b = sysobj.build(d)
        out["build"] = {k: (round(v, 3) if isinstance(v, float) else v) for k, v in b.items()}
        out["build"]["server_peak_rss"] = sampler.reset()
        nb = sysobj.nbytes()
        out["bytes"] = nb
        out["bytes_total"] = int(sum(v for v in nb.values() if v))
        api = sub["api_view_bytes"]
        out["build"]["logical_api_MBps"] = round(api / 1e6 / b["ingest_s"], 2) if b["ingest_s"] else None
        out["x_vs_api_view"] = round(api / max(out["bytes_total"], 1), 2)
        derived_ok = False
        if hasattr(sysobj, "derive"):
            stage_ = "derive"
            try:
                dv = sysobj.derive()
                out["derive"] = {k: round(v, 3) for k, v in dv.items()}
                out["derive"]["bytes"] = sysobj.derived_bytes()
                derived_ok = True
            except Exception as e:  # derived data is optional: record, keep measuring the base layout
                out["derive"] = {"error": f"{type(e).__name__}: {str(e)[:300]}"}
                out["errors"].append(f"derive: {type(e).__name__}")
        probes = [tuple(x) for x in params["q1_probes"]]
        if mode == "full":
            stage_ = "q1"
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
            for q, a in qa.items():
                if not hasattr(sysobj, q) or (q == "q2_tool" and a[0] is None):
                    continue
                if q == "q3_role_mv" and not getattr(sysobj, "use_mv", False):
                    continue
                if hasattr(sysobj, "supports") and not sysobj.supports(q.replace("_pre", "").replace("_mv", "")):
                    continue
                if q in ("q3_role_pre", "q3_role_mv") and hasattr(sysobj, "derive") and not derived_ok:
                    continue
                stage_ = q
                fn = getattr(sysobj, q)
                t0 = time.perf_counter()
                try:
                    got = fn(*a)
                except Exception as e:
                    out["queries"][q] = {"error": f"{type(e).__name__}: {str(e)[:300]}",
                                         "failed_after_ms": round((time.perf_counter() - t0) * 1000, 1)}
                    out["errors"].append(f"{q}: {type(e).__name__}")
                    continue
                first = time.perf_counter() - t0
                ok = _cmp(q, got, exp["pre"][_expkey(q)])
                ts = []
                if first <= budget:
                    for _ in range(reps):
                        t0 = time.perf_counter()
                        fn(*a)
                        ts.append(time.perf_counter() - t0)
                        if ts[-1] > budget:
                            break
                else:
                    ts = [first]
                out["queries"][q] = dict(_pct(ts), verified=ok, warmup_ms=round(first * 1000, 3), answer_size=len(got))
            out["build"]["server_peak_rss_queries"] = sampler.reset()
        # ---- Q4 with E1/E2 and the marker scan
        if users and (not hasattr(sysobj, "supports") or sysobj.supports("q4")):
            stage_ = "q4"
            q4 = {"e1_kind": getattr(sysobj, "e1_kind", None), "users": []}
            has_files = hasattr(sysobj, "scan_files")
            if has_files:
                q4["scan_pre"] = scan(sysobj, nd)
                q4["control_found"] = sum(found_any(q4["scan_pre"], i) for i in nd)
                q4["control_by_class"] = {k: sum(bool(v["raw"].get(i) or (v.get("decoded") or {}).get(i)) for i in nd)
                                          for k, v in q4["scan_pre"].items() if isinstance(v, dict)}
            for i, u in enumerate(users):
                rec = {"i": i}
                t0 = time.perf_counter()
                st = sysobj.erase_e1(u) if (hasattr(sysobj, "erase_e1") and (derived_ok or not hasattr(sysobj, "derive"))) \
                    else sysobj.erase(u)
                rec["e1_total_s"] = round(time.perf_counter() - t0, 4)
                rec["e1_s"] = round(st.pop("e1_s", rec["e1_total_s"]), 4)
                rec["derived_maint_s"] = round(st.pop("derived_maint_s", 0.0), 4)
                rec["stats"] = st
                if hasattr(sysobj, "visible"):
                    rec["visible_after_e1"] = sysobj.visible(u)
                rec["bytes_after_e1"] = int(sum(v for v in sysobj.nbytes().values() if v))
                sub = {j: nd[j] for j in (i, i + 1) if j in nd}  # this user's marker + next user's (control)
                if has_files:
                    sc = scan(sysobj, sub)
                    rec["found_after_e1"] = found_any(sc, i)
                    rec["found_classes_e1"] = found_classes(sc, i)
                    rec["control_next_found_e1"] = found_any(sc, i + 1) if i + 1 in nd else None
                    rec["scan_after_e1"] = sc
                rec["e2"] = []
                for name, fn in (sysobj.e2_steps() if hasattr(sysobj, "e2_steps") else []):
                    t0 = time.perf_counter()
                    err = None
                    try:
                        fn()
                    except Exception as e:
                        err = f"{type(e).__name__}: {str(e)[:200]}"
                    s2 = {"step": name, "s": round(time.perf_counter() - t0, 4), "error": err,
                          "bytes_after": int(sum(v for v in sysobj.nbytes().values() if v))}
                    sc = scan(sysobj, sub)
                    s2["found_after"] = found_any(sc, i)
                    s2["found_classes"] = found_classes(sc, i)
                    s2["control_next_found"] = found_any(sc, i + 1) if i + 1 in nd else None
                    s2["scan"] = sc
                    rec["e2"].append(s2)
                q4["users"].append(rec)
                print(f"      user {i}: e1={rec['e1_s']:.3f}s maint={rec['derived_maint_s']:.3f}s "
                      f"found_e1={rec.get('found_after_e1')} "
                      + " ".join(f"{x['step']}={x['s']:.2f}s/{'FOUND' if x['found_after'] else 'gone'}" for x in rec["e2"]),
                      flush=True)
            stage_ = "q4_verify"
            okq = {}
            for q in ("q2_tool", "q2_sub", "q3_session", "q3_day", "q3_role", "q3_role_pre", "q3_role_mv"):
                if not hasattr(sysobj, q) or (q == "q2_tool" and params["q2_tool"] is None):
                    continue
                if q == "q3_role_mv" and not getattr(sysobj, "use_mv", False):
                    continue
                if hasattr(sysobj, "supports") and not sysobj.supports(q.replace("_pre", "").replace("_mv", "")):
                    continue
                if q in ("q3_role_pre", "q3_role_mv") and hasattr(sysobj, "derive") and not derived_ok:
                    continue
                okq[q] = _cmp(q, getattr(sysobj, q)(*qa[q]), exp["post"][_expkey(q)])
            okp = all(sysobj.q1(sid, t).decode("utf-8") == exp["q1_post"][f"{sid}\t{t}"]
                      for sid, t in probes if f"{sid}\t{t}" in exp["q1_post"])
            e1 = [r["e1_s"] for r in q4["users"][1:]]
            q4.update(_pct(e1), verified=all(okq.values()) and okp, verify_detail=okq, q1_post_ok=okp,
                      bytes_after=int(sum(v for v in sysobj.nbytes().values() if v)), server_peak_rss=sampler.reset())
            for j, name in enumerate(x["step"] for x in (q4["users"][1]["e2"] if len(q4["users"]) > 1 else [])):
                q4[f"e2_{j}_{name}"] = _pct([r["e2"][j]["s"] for r in q4["users"][1:]])
            out["queries"]["q4"] = q4
    except Exception as e:
        out["errors"].append(f"{stage_}: {type(e).__name__}: {str(e)[:400]}")
        out["failed_stage"] = stage_
        out["traceback"] = traceback.format_exc()[-4000:]
    finally:
        try:
            sysobj.drop()
        except Exception as e:
            out["errors"].append(f"drop: {e}")
        sampler.stop_ev.set()
    out["client_peak_rss"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    out["loadavg_end"] = loadavg()
    os.makedirs(RAW2, exist_ok=True)
    with open(os.path.join(RAW2, f"{wl}__{tag}__{key}.json"), "w") as fh:
        json.dump(out, fh, indent=1)
    return out


# ----------------------------------------------------------------------------- cold child
def _cycle(sysobj):
    fam = sysobj.family
    rec = {}
    if fam == "postgresql":
        sysobj.conn.close()
        SV.pg_stop()
        files = SV._files_under(SV.PG_DATA) if hasattr(SV, "_files_under") else sysobj.cold_files()
    elif fam == "clickhouse":
        sysobj.c.close()
        SV.ch_stop()
        files = sysobj.cold_files()
    else:
        sysobj.cold_close()
        files = sysobj.cold_files()
    before = SV.invalidate(files, do=False)
    after = SV.invalidate(files, do=True)
    rec["resident_before"] = round(before[0] / max(before[1], 1), 4)
    rec["resident_after_invalidate"] = round(after[0] / max(after[1], 1), 4)
    rec["pages"] = after[1]
    if fam == "postgresql":
        SV.pg_start()
    elif fam == "clickhouse":
        SV.ch_start()
    sysobj.reconnect()
    return rec


def child_cold(wl, tag, key, reps=5, warm_reps=5):
    d = os.path.join(PROCESSED, wl, tag)
    params = ST.load_params(d)
    exp = oracle_v2(d, params)
    sysobj, _ = make(key)
    users = params["q4_users"]
    out = {"workload": wl, "tag": tag, "system": key, "family": sysobj.family, "layout": sysobj.layout,
           "mode": "cold", "errors": [], "loadavg_start": loadavg(), "settings": getattr(sysobj, "settings_used", None),
           "cache_method": "server stop + mmap/msync(MS_INVALIDATE) of every file of the data dir (purge needs sudo) + restart",
           "q": {}}
    stage_ = "build"
    try:
        out["build"] = {k: (round(v, 3) if isinstance(v, float) else v) for k, v in sysobj.build(d).items()}
        if hasattr(sysobj, "derive"):
            sysobj.derive()
        probes = [tuple(x) for x in params["q1_probes"]]
        for q in ("q1", "q3_session", "q4"):
            stage_ = q
            cold, warm, cyc, ok = [], [], [], True
            for r in range(reps):
                wait_load()
                cyc.append(_cycle(sysobj))
                if q == "q1":
                    sid, t = probes[5 + r]
                    t0 = time.perf_counter()
                    got = sysobj.q1(sid, t)
                    cold.append(time.perf_counter() - t0)
                    ok &= got.decode("utf-8") == exp["q1_pre"][f"{sid}\t{t}"]
                    for _ in range(warm_reps):
                        t0 = time.perf_counter()
                        sysobj.q1(sid, t)
                        warm.append(time.perf_counter() - t0)
                elif q == "q3_session":
                    t0 = time.perf_counter()
                    got = sysobj.q3_session()
                    cold.append(time.perf_counter() - t0)
                    ok &= _cmp(q, got, exp["pre"][q])
                    for _ in range(warm_reps):
                        t0 = time.perf_counter()
                        sysobj.q3_session()
                        warm.append(time.perf_counter() - t0)
                else:
                    u = users[1 + r]
                    st = sysobj.erase_e1(u)
                    cold.append(st["e1_s"])
                    ok &= sysobj.visible(u) == 0
            out["q"][q] = {"cold": _pct(cold), "warm": _pct(warm) if warm else None, "verified": bool(ok),
                           "cycles": cyc}
            print(f"    {q}: cold p50={out['q'][q]['cold']['p50_ms']} ms"
                  + (f" warm p50={out['q'][q]['warm']['p50_ms']} ms" if warm else "")
                  + f" resident_after={[c['resident_after_invalidate'] for c in cyc]}", flush=True)
    except Exception as e:
        out["errors"].append(f"{stage_}: {type(e).__name__}: {str(e)[:400]}")
        out["traceback"] = traceback.format_exc()[-4000:]
    finally:
        try:
            sysobj.drop()
        except Exception as e:
            out["errors"].append(f"drop: {e}")
    out["loadavg_end"] = loadavg()
    os.makedirs(RAW2, exist_ok=True)
    with open(os.path.join(RAW2, f"{wl}__{tag}__{key}__cold.json"), "w") as fh:
        json.dump(out, fh, indent=1)
    return out


# ----------------------------------------------------------------------------- collect
MCOLS = ["workload", "tag", "system", "family", "layout", "mode", "query", "n", "p50_ms", "p95_ms", "mean_ms",
         "verified", "bytes_total", "x_vs_api_view", "ingest_s", "derive_s", "bytes_derived", "logical_api_MBps",
         "client_peak_rss", "server_peak_rss_build", "server_peak_rss_queries", "threads", "pio", "row_group",
         "qstyle", "loadavg_start", "loadavg_end", "error"]
FULLQ = ["q1", "q2_tool", "q2_sub", "q3_session", "q3_day", "q3_role", "q3_role_pre", "q3_role_mv", "q4"]


def collect():
    rows, erows, crows = [], [], []
    for f in sorted(glob.glob(os.path.join(RAW2, "*.json"))):
        o = json.load(open(f))
        if f.endswith("__cold.json"):
            for q, r in o.get("q", {}).items():
                for kind in ("cold", "warm"):
                    if r.get(kind):
                        crows.append({"workload": o["workload"], "tag": o["tag"], "system": o["system"], "query": q,
                                      "cache": kind, **r[kind], "verified": r["verified"],
                                      "resident_after_invalidate_max": max(c["resident_after_invalidate"] for c in r["cycles"]),
                                      "error": "; ".join(o.get("errors", []))})
            if o.get("errors") and not o.get("q"):
                crows.append({"workload": o["workload"], "tag": o["tag"], "system": o["system"], "query": "build",
                              "error": "; ".join(o["errors"])})
            continue
        b = o.get("build", {})
        st = o.get("settings") or {}
        dv = o.get("derive", {})
        dbytes = dv.get("bytes")
        base = {"workload": o["workload"], "tag": o["tag"], "system": o["system"], "family": o.get("family"),
                "layout": o.get("layout"), "mode": o.get("mode"), "bytes_total": o.get("bytes_total"),
                "x_vs_api_view": o.get("x_vs_api_view"), "ingest_s": b.get("ingest_s"), "derive_s": dv.get("derive_s"),
                "bytes_derived": (sum(v for v in dbytes.values() if v) if dbytes else None),
                "logical_api_MBps": b.get("logical_api_MBps"), "client_peak_rss": o.get("client_peak_rss"),
                "server_peak_rss_build": b.get("server_peak_rss"), "server_peak_rss_queries": b.get("server_peak_rss_queries"),
                "threads": st.get("threads"), "pio": st.get("preserve_insertion_order"), "row_group": st.get("row_group"),
                "qstyle": st.get("qstyle"), "loadavg_start": o.get("loadavg_start"), "loadavg_end": o.get("loadavg_end")}
        qs = o.get("queries", {})
        cell_err = "; ".join(o.get("errors", []))[:400]
        for q, r in qs.items():
            rows.append(dict(base, query=q, n=r.get("n"), p50_ms=r.get("p50_ms"), p95_ms=r.get("p95_ms"),
                             mean_ms=r.get("mean_ms"), verified=r.get("verified"), error=r.get("error", "")))
        # keep failed / missing cells: every expected query that has no row gets one with the cell error
        expected = FULLQ if o.get("mode") == "full" else ["q4"]
        for q in expected:
            if q in qs:
                continue
            if q == "q3_role_mv" and not o["system"].startswith("ch_api"):
                continue
            if q == "q2_tool" and not cell_err:
                continue  # workload without a tool query
            if q in ("q3_role_pre", "q3_role_mv") and o["system"].startswith(("k1_", "zstd")):
                continue
            if cell_err:
                rows.append(dict(base, query=q, verified=None, error=f"not measured ({o.get('failed_stage', '?')} failed): " + cell_err))
        q4 = qs.get("q4")
        if q4 and "users" in q4:
            for u in q4["users"]:
                er = {"workload": o["workload"], "tag": o["tag"], "system": o["system"], "e1_kind": q4.get("e1_kind"),
                      "user_i": u["i"], "warmup": u["i"] == 0, "step": "E1", "s": u["e1_s"],
                      "derived_maint_s": u["derived_maint_s"], "bytes_after": u["bytes_after_e1"],
                      "visible_after": u.get("visible_after_e1"), "marker_found_after": u.get("found_after_e1"),
                      "found_in": "|".join(u.get("found_classes_e1") or []), "control_next_found": u.get("control_next_found_e1"),
                      "control_found_pre": q4.get("control_found"), "n_markers": 6, "error": ""}
                erows.append(er)
                for k, x in enumerate(u["e2"]):
                    erows.append(dict(er, step=f"E2.{k + 1} {x['step']}", s=x["s"], derived_maint_s=None,
                                      bytes_after=x["bytes_after"], visible_after=None,
                                      marker_found_after=x["found_after"], found_in="|".join(x.get("found_classes") or []),
                                      control_next_found=x.get("control_next_found"), error=x["error"] or ""))
    with open(os.path.join(RESULTS, "matrix_v2.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, MCOLS)
        w.writeheader()
        w.writerows(rows)
    ecols = ["workload", "tag", "system", "e1_kind", "user_i", "warmup", "step", "s", "derived_maint_s", "bytes_after",
             "visible_after", "marker_found_after", "found_in", "control_next_found", "control_found_pre", "n_markers", "error"]
    with open(os.path.join(RESULTS, "erasure_v2.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, ecols)
        w.writeheader()
        w.writerows(erows)
    ccols = ["workload", "tag", "system", "query", "cache", "n", "p50_ms", "p95_ms", "mean_ms", "verified",
             "resident_after_invalidate_max", "error"]
    with open(os.path.join(RESULTS, "cold_v2.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, ccols, extrasaction="ignore")
        w.writeheader()
        w.writerows(crows)
    return rows


def selection_stats():
    cols = ["workload", "tag", "population_sessions", "population_api_bytes", "cap_bytes", "max_frac",
            "selected_sessions", "selected_api_bytes", "skipped_over_max_frac", "skipped_api_bytes",
            "skipped_sessions_frac", "skipped_api_bytes_frac", "staged_sessions", "staged_requests", "staged_messages",
            "staged_api_view_bytes", "staged_message_view_bytes"]
    rows = []
    for f in sorted(glob.glob(os.path.join(PROCESSED, "*", "*", "selection.json"))):
        tag = os.path.basename(os.path.dirname(f))
        if tag.endswith(SUFFIX):
            continue
        s = json.load(open(f))
        st = s.get("staged", {})
        ps, pb = s.get("population_sessions"), s.get("population_api_bytes")
        rows.append({"workload": os.path.basename(os.path.dirname(os.path.dirname(f))), "tag": tag,
                     **{k: s.get(k) for k in cols[2:10]},
                     "skipped_sessions_frac": round(s["skipped_over_max_frac"] / ps, 4) if ps and "skipped_over_max_frac" in s else None,
                     "skipped_api_bytes_frac": round(s["skipped_api_bytes"] / pb, 4) if pb and "skipped_api_bytes" in s else None,
                     "staged_sessions": st.get("sessions"), "staged_requests": st.get("requests"),
                     "staged_messages": st.get("messages"), "staged_api_view_bytes": st.get("api_view_bytes"),
                     "staged_message_view_bytes": st.get("message_view_bytes")})
    with open(os.path.join(RESULTS, "selection_stats.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, cols)
        w.writeheader()
        w.writerows(rows)
    return rows


# ----------------------------------------------------------------------------- driver
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--configs", default="")
    ap.add_argument("--systems", default="pg,ch,duck,file,k1")
    ap.add_argument("--mode", default="full")
    ap.add_argument("--reps", type=int, default=10)
    ap.add_argument("--q1n", type=int, default=50)
    ap.add_argument("--budget-s", type=float, default=60)
    ap.add_argument("--timeout-s", type=float, default=4 * 3600)
    ap.add_argument("--min-free-gb", type=float, default=6)
    ap.add_argument("--skip-existing", action="store_true")
    ap.add_argument("--collect", action="store_true")
    ap.add_argument("--selection", action="store_true")
    ap.add_argument("--child", nargs=3)
    ap.add_argument("--child-cold", nargs=3)
    a = ap.parse_args()
    if a.collect:
        collect()
        return
    if a.selection:
        selection_stats()
        return
    if a.child:
        child(*a.child, a.reps, a.budget_s, a.q1n)
        return
    if a.child_cold:
        child_cold(*a.child_cold)
        return
    SV.pg_start()
    SV.ch_start()
    os.makedirs(RAW2, exist_ok=True)
    from .run import env as env1
    e = env1()
    e.pop("duckdb_settings", None)
    from .systems import v2 as V2
    e["phase2"] = {"postgresql_extra": "wal_recycle=off (ALTER SYSTEM; WAL scans see only this cell's records)",
                   "clickhouse_table_settings": V2.CH_TBL_SETTINGS,
                   "duckdb": "memory_limit=" + os.environ.get("EAB_DUCK_MEM", "8GB") + " for every DuckDB/Parquet cell; "
                             "threads/preserve_insertion_order/row groups per cell (raw JSON 'settings')",
                   "load_gate": f"1-min load average <= {LOAD_MAX} before each cell (polled every 60 s)",
                   "cold_cache": "server stop + msync(MS_INVALIDATE) on every data file + restart; purge needs sudo"}
    json.dump(e, open(os.path.join(RESULTS, "env_v2.json"), "w"), indent=1)
    systems = []
    for s in a.systems.split(","):
        systems += GROUPS.get(s, [s])
    for cfg in [c for c in a.configs.split(",") if c]:
        wl, tag0 = cfg.split("/")
        tag = tag0 + SUFFIX
        d = os.path.join(PROCESSED, wl, tag)
        params = ST.load_params(d)
        t0 = time.time()
        oracle_v2(d, params)
        print(f"[{wl}/{tag}] oracle {time.time() - t0:.1f}s", flush=True)
        for key in systems:
            suffix = "__cold" if a.mode == "cold" else ""
            rawf = os.path.join(RAW2, f"{wl}__{tag}__{key}{suffix}.json")
            if a.skip_existing and os.path.exists(rawf):
                continue
            free = shutil.disk_usage(PROCESSED).free / 1e9
            # peak extra disk of the cell (GB, measured on full3g): keep min_free after it
            need = (2.5 if key.startswith(("pg_api", "pg_norm")) else 0.8 if key.startswith("ch_") else 0.6) \
                if "full3g" in tag else 0.3
            t_w = time.time()
            while free < a.min_free_gb + need and time.time() - t_w < 7200:
                print(f"    free disk {free:.1f} GB < {a.min_free_gb} + {need}; waiting 60 s", flush=True)
                time.sleep(60)
                free = shutil.disk_usage(PROCESSED).free / 1e9
            if free < a.min_free_gb + need:
                print(f"  SKIP {key}: free disk {free:.1f} GB < {a.min_free_gb}", flush=True)
                continue
            w = wait_load(lambda m: print(m, flush=True))
            t0 = time.time()
            flag = "--child-cold" if a.mode == "cold" else "--child"
            cmd = [sys.executable, "-I", os.path.join(CODE, "eabcli.py"), "run2", flag, wl, tag, key,
                   "--reps", str(a.reps), "--budget-s", str(a.budget_s), "--q1n", str(a.q1n)]
            print(f"  {key:26s} start load={loadavg()} waited={w}s free={free:.1f}GB", flush=True)
            try:
                p = subprocess.run(cmd, cwd=CODE, timeout=a.timeout_s, stdout=None, stderr=subprocess.PIPE, text=True)
                rc, err = p.returncode, p.stderr[-1500:]
            except subprocess.TimeoutExpired:
                rc, err = "timeout", ""
                json.dump({"workload": wl, "tag": tag, "system": key, "mode": S[key][2], "errors": [f"timeout {a.timeout_s}s"]},
                          open(rawf, "w"))
            summ = ""
            if os.path.exists(rawf):
                o = json.load(open(rawf))
                if a.mode == "cold":
                    summ = " ".join(f"{q}: cold={v['cold']['p50_ms']}" for q, v in o.get("q", {}).items())
                else:
                    qs = o.get("queries", {})
                    summ = (f"bytes={o.get('bytes_total')} ingest={o.get('build', {}).get('ingest_s')}s "
                            + " ".join(f"{q}={v.get('p50_ms')}{'' if v.get('verified') else '!'}" for q, v in qs.items()))
                if o.get("errors"):
                    summ += f" ERR={[e[:120] for e in o['errors']]}"
            if rc != 0:
                summ += f" rc={rc} {err[-600:]}"
                if not os.path.exists(rawf):
                    json.dump({"workload": wl, "tag": tag, "system": key, "mode": S[key][2],
                               "errors": [f"child exit {rc}: {err[-300:]}"]}, open(rawf, "w"))
            print(f"  {key:26s} {time.time() - t0:7.1f}s {summ}", flush=True)
        collect()


if __name__ == "__main__":
    main()
