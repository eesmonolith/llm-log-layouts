"""Review-3 harness ((internal design note, not published) W6 b, d, e). Thin layer over run2.py (harness code unchanged):
  * raw outputs go to results/eab/rev3/raw/ (scale_v3 and raw_v2 are not touched);
  * every latency summary carries n, p50, p95, mean, std, a bootstrap 95% CI of the median (2,000 resamples) and
    the raw samples;
  * extra systems: zstd stream files on disk, single stream ("zdmono3_*") and seekable per-session frames
    ("zdseek3_*") (code/eab/systems/zdisk.py);
  * erasure on the planted copies <tag>_r3 (code/eab/plant_r3.py): 13 users = 1 warm-up + 12 timed;
  * cold runs for Q2-sub and Q3-role with the cold_v2 procedure (server stop + page-cache invalidation + restart before
    every timed query, 5 cold reps, 5 warm repeats after each).

usage:
  python -I code/eabcli.py rev3 run   --configs swe_rebench/full3g_r3,wildchat/full3g_r3 --systems a,b,c [--mode warm|cold]
  python -I code/eabcli.py rev3 child <wl> <tag> <system> --reps 12 [--budget-s 60 --q1n 50]
  python -I code/eabcli.py rev3 cchild <wl> <tag> <system>
  python -I code/eabcli.py rev3 collect
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
import os
import subprocess
import sys
import time
import traceback

import numpy as np

from .common import CODE, PROCESSED, RESULTS
from . import run2 as R2
from . import servers as SV
from . import stage as ST

OUT = os.path.join(RESULTS, "rev3")
RAW = os.path.join(OUT, "raw")


def pct_ci(xs, B=2000, seed=11):
    a = np.asarray(xs, dtype=np.float64) * 1000.0
    n = int(a.size)
    d = {"n": n, "p50_ms": round(float(np.percentile(a, 50)), 3), "p95_ms": round(float(np.percentile(a, 95)), 3),
         "mean_ms": round(float(a.mean()), 3), "std_ms": round(float(a.std(ddof=1)), 3) if n > 1 else 0.0}
    if n >= 2:
        rng = np.random.default_rng(seed)
        meds = np.median(a[rng.integers(0, n, (B, n))], axis=1)
        d["ci95_lo_ms"], d["ci95_hi_ms"] = (round(float(x), 3) for x in np.percentile(meds, [2.5, 97.5]))
    else:
        d["ci95_lo_ms"] = d["ci95_hi_ms"] = d["p50_ms"]
    d["raw_ms"] = [round(float(x), 3) for x in a]
    return d


ZKEYS = {
    "zdmono3_api": ("ZDApi", {"level": 3, "wlog": 31, "seek": False}),
    "zdmono3_norm": ("ZDNorm", {"level": 3, "wlog": 31, "seek": False}),
    "zdseek3_api": ("ZDApi", {"level": 3, "wlog": 31, "seek": True}),
    "zdseek3_norm": ("ZDNorm", {"level": 3, "wlog": 31, "seek": True}),
}


def patch():
    R2.RAW2 = RAW
    R2._pct = pct_ci
    from .systems import v2, zdisk
    v2.ZDApi, v2.ZDNorm = zdisk.ZDApi, zdisk.ZDNorm
    for k, (cls, kw) in ZKEYS.items():
        R2.S[k] = (cls, kw, "full")
    os.makedirs(RAW, exist_ok=True)


def child_cold(wl, tag, key, reps=5, warm_reps=5):
    d = os.path.join(PROCESSED, wl, tag)
    params = ST.load_params(d)
    exp = R2.oracle_v2(d, params)
    sysobj, _ = R2.make(key)
    out = {"workload": wl, "tag": tag, "system": key, "family": sysobj.family, "layout": sysobj.layout,
           "mode": "cold", "errors": [], "loadavg_start": R2.loadavg(),
           "cache_method": "server stop + mmap/msync(MS_INVALIDATE) of every file of the data dir + restart "
                           "(same as cold_v2.csv)", "q": {}}
    stage_ = "build"
    try:
        out["build"] = {k: (round(v, 3) if isinstance(v, float) else v) for k, v in sysobj.build(d).items()}
        qa = {"q2_sub": (params["q2_pat"],), "q3_role": (params["q3_role"],)}
        for q, a in qa.items():
            stage_ = q
            cold, warm, cyc, ok = [], [], [], True
            for r in range(reps):
                R2.wait_load()
                cyc.append(R2._cycle(sysobj))
                t0 = time.perf_counter()
                got = getattr(sysobj, q)(*a)
                cold.append(time.perf_counter() - t0)
                ok &= R2._cmp(q, got, exp["pre"][R2._expkey(q)])
                for _ in range(warm_reps):
                    t0 = time.perf_counter()
                    getattr(sysobj, q)(*a)
                    warm.append(time.perf_counter() - t0)
            out["q"][q] = {"cold": pct_ci(cold), "warm": pct_ci(warm), "verified": bool(ok), "cycles": cyc}
            print(f"    {q}: cold p50={out['q'][q]['cold']['p50_ms']} ms warm p50={out['q'][q]['warm']['p50_ms']} ms "
                  f"resident_after={[c['resident_after_invalidate'] for c in cyc]}", flush=True)
    except Exception as e:
        out["errors"].append(f"{stage_}: {type(e).__name__}: {str(e)[:400]}")
        out["traceback"] = traceback.format_exc()[-4000:]
    finally:
        try:
            sysobj.drop()
        except Exception as e:
            out["errors"].append(f"drop: {e}")
    out["loadavg_end"] = R2.loadavg()
    with open(os.path.join(RAW, f"{wl}__{tag}__{key}__cold.json"), "w") as fh:
        json.dump(out, fh, indent=1)
    return out


def run(a):
    SV.pg_start()
    SV.ch_start()
    systems = []
    for s in a.systems.split(","):
        systems += [s]
    for cfg in [c for c in a.configs.split(",") if c]:
        wl, tag = cfg.split("/")
        d = os.path.join(PROCESSED, wl, tag)
        t0 = time.time()
        R2.oracle_v2(d, ST.load_params(d))
        print(f"[{wl}/{tag}] oracle {time.time() - t0:.1f}s", flush=True)
        for key in systems:
            suffix = "__cold" if a.mode == "cold" else ""
            rawf = os.path.join(RAW, f"{wl}__{tag}__{key}{suffix}.json")
            if a.skip_existing and os.path.exists(rawf):
                continue
            w = R2.wait_load(lambda m: print(m, flush=True))
            t0 = time.time()
            cmd = [sys.executable, "-I", os.path.join(CODE, "eabcli.py"), "rev3",
                   "cchild" if a.mode == "cold" else "child", wl, tag, key, "--reps", str(a.reps),
                   "--budget-s", str(a.budget_s), "--q1n", str(a.q1n)]
            print(f"  {key:22s} start load={R2.loadavg()} waited={w}s", flush=True)
            try:
                p = subprocess.run(cmd, cwd=CODE, timeout=a.timeout_s, stderr=subprocess.PIPE, text=True)
                rc, err = p.returncode, p.stderr[-1500:]
            except subprocess.TimeoutExpired:
                rc, err = "timeout", ""
                json.dump({"workload": wl, "tag": tag, "system": key, "errors": [f"timeout {a.timeout_s}s"]},
                          open(rawf, "w"))
            ok = os.path.exists(rawf)
            print(f"    -> rc={rc} {time.time() - t0:.0f}s raw={'yes' if ok else 'NO'} {err[-300:] if rc else ''}",
                  flush=True)


def collect():
    rows, erows, crows = [], [], []
    for f in sorted(glob.glob(os.path.join(RAW, "*.json"))):
        o = json.load(open(f))
        if o.get("tag") == "smoke_v2":      # 2-rep correctness checks of the new stream systems, not results
            continue
        if f.endswith("__cold.json"):
            for q, r in o.get("q", {}).items():
                for kind in ("cold", "warm"):
                    x = r[kind]
                    crows.append({"workload": o["workload"], "tag": o["tag"], "system": o["system"], "query": q,
                                  "cache": kind, **{k: v for k, v in x.items() if k != "raw_ms"},
                                  "verified": r["verified"],
                                  "resident_after_invalidate_max": max(c["resident_after_invalidate"] for c in r["cycles"]),
                                  "error": "; ".join(o.get("errors", []))})
            if o.get("errors") and not o.get("q"):
                crows.append({"workload": o["workload"], "tag": o["tag"], "system": o["system"], "query": "build",
                              "error": "; ".join(o["errors"])})
            continue
        base = {"workload": o.get("workload"), "tag": o.get("tag"), "system": o.get("system"),
                "family": o.get("family"), "layout": o.get("layout"), "bytes_total": o.get("bytes_total"),
                "ingest_s": (o.get("build") or {}).get("ingest_s")}
        err = "; ".join(o.get("errors", []))[:300]
        for q, r in o.get("queries", {}).items():
            if q == "q4":
                continue
            rows.append(dict(base, query=q, **{k: r.get(k) for k in ("n", "p50_ms", "p95_ms", "mean_ms", "std_ms",
                                                                       "ci95_lo_ms", "ci95_hi_ms", "verified")},
                             error=r.get("error", "")))
        if not o.get("queries") or err:
            rows.append(dict(base, query="CELL", error=err or "no queries"))
        q4 = o.get("queries", {}).get("q4")
        if q4:
            rows.append(dict(base, query="q4_E1", **{k: q4.get(k) for k in ("n", "p50_ms", "p95_ms", "mean_ms", "std_ms",
                                                                          "ci95_lo_ms", "ci95_hi_ms", "verified")}))
            for k, v in q4.items():
                if k.startswith("e2_") and isinstance(v, dict):
                    rows.append(dict(base, query="q4_" + k, **{kk: v.get(kk) for kk in ("n", "p50_ms", "p95_ms", "mean_ms",
                                                                                      "std_ms", "ci95_lo_ms", "ci95_hi_ms")}))
            for u in q4.get("users", []):
                er = {"workload": o["workload"], "tag": o["tag"], "system": o["system"], "user_i": u["i"],
                      "warmup": u["i"] == 0, "step": "E1", "s": u["e1_s"], "derived_maint_s": u["derived_maint_s"],
                      "bytes_after": u["bytes_after_e1"], "visible_after": u.get("visible_after_e1"),
                      "marker_found_after": u.get("found_after_e1"), "found_in": "|".join(u.get("found_classes_e1") or []),
                      "control_next_found": u.get("control_next_found_e1"), "control_found_pre": q4.get("control_found")}
                erows.append(er)
                for k, x in enumerate(u["e2"]):
                    erows.append(dict(er, step=f"E2.{k + 1} {x['step']}", s=x["s"], derived_maint_s=None,
                                      bytes_after=x["bytes_after"], visible_after=None, marker_found_after=x["found_after"],
                                      found_in="|".join(x.get("found_classes") or []),
                                      control_next_found=x.get("control_next_found")))
    cols = ["workload", "tag", "system", "family", "layout", "bytes_total", "ingest_s", "query", "n", "p50_ms", "p95_ms",
            "mean_ms", "std_ms", "ci95_lo_ms", "ci95_hi_ms", "verified", "error"]
    for name, rr, cc in (("warm_rev3.csv", rows, cols),
                         ("erasure_rev3.csv", erows, ["workload", "tag", "system", "user_i", "warmup", "step", "s",
                                                      "derived_maint_s", "bytes_after", "visible_after",
                                                      "marker_found_after", "found_in", "control_next_found",
                                                      "control_found_pre"]),
                         ("cold_rev3.csv", crows, ["workload", "tag", "system", "query", "cache", "n", "p50_ms", "p95_ms",
                                                   "mean_ms", "std_ms", "ci95_lo_ms", "ci95_hi_ms", "verified",
                                                   "resident_after_invalidate_max", "error"])):
        with open(os.path.join(OUT, name), "w", newline="") as fh:
            w = csv.DictWriter(fh, cc, extrasaction="ignore")
            w.writeheader()
            w.writerows(rr)
    print("collected", len(rows), len(erows), len(crows))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd")
    ap.add_argument("args", nargs="*")
    ap.add_argument("--configs", default="")
    ap.add_argument("--systems", default="")
    ap.add_argument("--mode", default="warm")
    ap.add_argument("--reps", type=int, default=12)
    ap.add_argument("--q1n", type=int, default=50)
    ap.add_argument("--budget-s", type=float, default=60)
    ap.add_argument("--timeout-s", type=float, default=4 * 3600)
    ap.add_argument("--skip-existing", action="store_true")
    a = ap.parse_args()
    patch()
    if a.cmd == "child":
        R2.child(a.args[0], a.args[1], a.args[2], a.reps, a.budget_s, a.q1n)
    elif a.cmd == "cchild":
        child_cold(*a.args)
    elif a.cmd == "run":
        run(a)
    elif a.cmd == "collect":
        collect()


if __name__ == "__main__":
    main()
