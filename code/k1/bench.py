"""K1 kill-test benchmark on SYNTHETIC data (synth.py). Prints bytes, ingest time and
Q1/Q2/Q3 latency (p50/p95) for A, B, B+CDC, C, D-noCDC, D; sweeps one generator knob.

usage: python -m k1.bench --sessions 200 --turns 8 --sweep mutation_rate --values 0 .2 .4 .6 .8
Results: code/k1/bench_out/<tag>.json and .md
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import random
import time

import numpy as np

from .model import Oracle, canonical_request_bytes as cb, normalized_bytes, raw_jsonl_bytes
from .stores import StoreA, StoreB, StoreC, StoreD
from .synth import generate

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bench_out")


def pct(xs):
    a = np.array(xs) * 1000
    return round(float(np.percentile(a, 50)), 3), round(float(np.percentile(a, 95)), 3)


def timeit(fn, reps):
    ts = []
    for _ in range(reps):
        t0 = time.perf_counter()
        fn()
        ts.append(time.perf_counter() - t0)
    return ts


def methods(level, R):
    return [("A", StoreA, {"level": level}),
            ("B", StoreB, {"level": level}),
            ("B+CDC", StoreB, {"level": level, "cdc": True}),
            ("C", StoreC, {"level": level}),
            ("D-noCDC", StoreD, {"level": level, "cdc": False, "R": R}),
            ("D", StoreD, {"level": level, "R": R})]


def run_point(S, args, label):
    O = Oracle(S)
    rng = random.Random(args.seed)
    reqs = [(s["sid"], t) for s in S for t in range(len(s["requests"]))]
    q1s = [reqs[rng.randrange(len(reqs))] for _ in range(args.nq1)]
    raw = raw_jsonl_bytes(S)
    norm = normalized_bytes(S)
    sum_n = sum(len(r) for s in S for r in s["requests"])
    res = {"label": label, "sessions": len(S), "requests": len(reqs), "raw_fullhistory_jsonl": raw,
           "normalized_3nf_json": norm, "sum_context_len": sum_n, "methods": {}}
    pats = ["SECRET<", "def ", "[REDACTED]", "Summary of"]
    for name, cls, kw in methods(args.level, args.R):
        if args.methods and name not in args.methods:
            continue
        st = cls.build(S, **kw)
        r = {"bytes": st.total_bytes(), "components": st.nbytes(), "ingest_s": round(st.ingest_s, 3)}
        if hasattr(st, "cs"):
            r["unique_content_raw"] = st.cs.raw_bytes
            r["n_fragments"] = int(st.cs.loc_len.size)
            r["n_messages"] = st.mt.n
        # Q1 (cold: fresh cache per call)
        nq = args.nq1_c if name == "C" else args.nq1
        lat = []
        for sid, t in q1s[:nq]:
            t0 = time.perf_counter()
            out = st.q1(sid, t, {})
            lat.append(time.perf_counter() - t0)
            assert cb(out) == cb(O.q1(sid, t)), (name, sid, t)
        r["q1_ms"] = pct(lat)
        if name == "C":
            ts = timeit(st.full_scan, 2)
            r["q2_ms"] = r["q3_ms"] = pct(ts)
            r["note"] = "Q2/Q3 = full decompress+parse (no random access)"
        else:
            l2 = []
            for p in pats:
                l2 += timeit(lambda: st.q2_substring(p, "request"), args.reps)
            l2 += timeit(lambda: st.q2_tool("grep", "request"), args.reps)
            r["q2_ms"] = pct(l2)
            l3 = []
            l3 += timeit(lambda: st.q3(by="tenant"), args.reps)
            l3 += timeit(lambda: st.q3(by="time", width=3600.0), args.reps)
            l3 += timeit(lambda: st.q3(by="session", tool="read_file"), args.reps)
            r["q3_ms"] = pct(l3)
            # correctness spot-check
            assert st.q2_substring("SECRET<", "request") == O.q2_substring("SECRET<", "request")
            assert st.q3(by="time", width=3600.0) == O.q3(by="time", width=3600.0)
        res["methods"][name] = r
        print(f"  {name:8s} bytes={r['bytes']:>11,d} ingest={r['ingest_s']:7.2f}s "
              f"Q1={r['q1_ms']} Q2={r['q2_ms']} Q3={r['q3_ms']}", flush=True)
    b = res["methods"]["B"]["bytes"]
    best_abc = min(res["methods"][k]["bytes"] for k in ("A", "B", "C") if k in res["methods"])
    for k, r in res["methods"].items():
        r["x_raw"] = round(raw / r["bytes"], 2)
        r["x_vs_B"] = round(b / r["bytes"], 3)
        r["x_vs_bestABC"] = round(best_abc / r["bytes"], 3)
    return res


def to_md(all_res, args):
    lines = [f"# K1 synthetic benchmark ({args.tag})", "",
             "SYNTHETIC data from k1/synth.py. Not real logs.", "",
             f"args: {vars(args)}", f"machine: {platform.platform()} / {platform.processor()}", ""]
    for res in all_res:
        lines.append(f"## {res['label']}  (sessions={res['sessions']}, requests={res['requests']}, "
                     f"raw full-history JSONL={res['raw_fullhistory_jsonl']:,} B, "
                     f"normalized 3NF JSON={res['normalized_3nf_json']:,} B, "
                     f"sum context len={res['sum_context_len']:,})")
        lines.append("")
        lines.append("| method | bytes | x raw | B/x | bestABC/x | ingest s | Q1 p50/p95 ms | "
                     "Q2 p50/p95 ms | Q3 p50/p95 ms |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for k, r in res["methods"].items():
            lines.append(f"| {k} | {r['bytes']:,} | {r['x_raw']} | {r['x_vs_B']} | {r['x_vs_bestABC']} | "
                         f"{r['ingest_s']} | {r['q1_ms'][0]}/{r['q1_ms'][1]} | "
                         f"{r['q2_ms'][0]}/{r['q2_ms'][1]} | {r['q3_ms'][0]}/{r['q3_ms'][1]} |")
        lines.append("")
        for k in ("B", "B+CDC", "D-noCDC", "D"):
            if k not in res['methods']:
                continue
            m = res['methods'][k]
            lines.append(f"- {k}: unique content raw={m['unique_content_raw']:,} B, fragments={m['n_fragments']:,}, "
                         f"messages={m['n_messages']:,}; components {m['components']}")
        lines.append("")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sessions", type=int, default=200)
    ap.add_argument("--turns", type=int, default=8)
    ap.add_argument("--sweep", default="mutation_rate")
    ap.add_argument("--values", type=float, nargs="+", default=[0.0, 0.2, 0.4, 0.6, 0.8])
    ap.add_argument("--set", nargs="*", default=[], help="extra generator knobs k=v")
    ap.add_argument("--level", type=int, default=19)
    ap.add_argument("--R", type=int, default=20000)
    ap.add_argument("--nq1", type=int, default=200)
    ap.add_argument("--nq1-c", dest="nq1_c", type=int, default=5)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--tag", default=None)
    ap.add_argument("--methods", nargs="*", default=None)
    args = ap.parse_args()
    args.tag = args.tag or f"{args.sweep}_s{args.sessions}_t{args.turns}_L{args.level}"
    extra = {}
    for kv in args.set:
        k, v = kv.split("=")
        extra[k] = float(v) if "." in v else int(v)
    os.makedirs(OUT, exist_ok=True)
    all_res = []
    for v in args.values:
        knobs = dict(n_sessions=args.sessions, turns=args.turns, seed=args.seed, **extra)
        knobs[args.sweep] = v
        S = generate(**knobs)
        print(f"[{args.sweep}={v}] generator knobs={knobs}", flush=True)
        all_res.append(run_point(S, args, f"{args.sweep}={v}"))
        with open(os.path.join(OUT, args.tag + ".json"), "w") as f:
            json.dump({"args": vars(args), "results": all_res}, f, indent=1)
        with open(os.path.join(OUT, args.tag + ".md"), "w") as f:
            f.write(to_md(all_res, args))
    print(to_md(all_res, args))


if __name__ == "__main__":
    main()
