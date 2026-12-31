"""Q1 and Q2-sub latency on arrival-ordered layouts (rev5, W4). The staged tables of a workload are re-written in arrival order (bulk N=1
or the synthetic slot model N=1000, eab_arrival.core.arrival_order), every system loads them in that order, Q1 (5 warm-up + n probes)
and Q2-sub (1 warm-up + reps) are timed on warm caches, answers are verified against the order-independent oracle of the staged dir
(oracle_v2.json). Same system classes and protocol as eab/run2.py (child()).
usage: python -I code/eab_rev5/latency_arrival.py <workload> <tag> <N> <system,system,...> [--q1n 50] [--reps 10]
output: results/eab/rev5/latency/latency_arrival.csv (one row per system x query), raw JSON in results/eab/rev5/latency/raw/."""
import argparse, csv, json, os, shutil, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
import numpy as np
from eab_arrival import core as C, layouts as LY
from eab import stage as ST
from eab.run2 import make, oracle_v2, _qargs, _cmp, _expkey, _pct

ap = argparse.ArgumentParser()
ap.add_argument("workload"); ap.add_argument("tag"); ap.add_argument("N", type=int); ap.add_argument("systems")
ap.add_argument("--q1n", type=int, default=50); ap.add_argument("--reps", type=int, default=10); ap.add_argument("--budget", type=float, default=120.0)
a = ap.parse_args()
OUT = os.path.join(C.ROOT, "results", "eab", "rev5", "latency"); os.makedirs(os.path.join(OUT, "raw"), exist_ok=True)
d0 = os.path.join(C.PROCESSED, a.workload, a.tag)
params = ST.load_params(d0)
exp = oracle_v2(d0, params)
ws = C.WS(a.workload, a.tag)
perm = np.arange(ws.api.num_rows) if a.N == 1 else C.arrival_order(ws.n_req, a.N)[0]
msg_order, _ = ws.message_order(perm)
tagd = f"lat_{a.workload}_{a.tag}_N{a.N}"
d = LY.write_arrival_dir(ws, perm, msg_order, tagd)
for f in os.listdir(d0):                     # carry over metadata files other than the big tables
    if f.endswith(".json") and not os.path.exists(os.path.join(d, f)):
        shutil.copy(os.path.join(d0, f), d)
del ws
rows = []
for key in a.systems.split(","):
    sysobj, mode = make(key)
    rec = dict(workload=a.workload, tag=a.tag, N=a.N, system=key, loadavg=round(os.getloadavg()[0], 2))
    t0 = time.perf_counter()
    b = sysobj.build(d)
    rec["ingest_s"] = round(time.perf_counter() - t0, 2)
    nb = sysobj.nbytes(); rec["bytes_total"] = int(sum(v for v in nb.values() if v))
    probes = [tuple(x) for x in params["q1_probes"]]
    lat, ok = [], True
    for i, (sid, t) in enumerate(probes[:5 + a.q1n]):
        t1 = time.perf_counter(); r = sysobj.q1(sid, t); dt = time.perf_counter() - t1
        if r.decode("utf-8") != exp["q1_pre"][f"{sid}\t{t}"]: ok = False
        if i >= 5: lat.append(dt)
    p = _pct(lat)
    rows.append(dict(rec, query="q1", verified=ok, **p))
    qa = _qargs(params)
    for q in ("q2_sub",):
        fn = getattr(sysobj, q); t1 = time.perf_counter()
        got = fn(*qa[q]); first = time.perf_counter() - t1
        ok = _cmp(q, got, exp["pre"][_expkey(q)])
        ts = []
        if first <= a.budget:
            for _ in range(a.reps):
                t1 = time.perf_counter(); fn(*qa[q]); ts.append(time.perf_counter() - t1)
                if ts[-1] > a.budget: break
        else: ts = [first]
        rows.append(dict(rec, query=q, verified=ok, warmup_ms=round(first * 1000, 3), **_pct(ts)))
    print(time.strftime("%H:%M:%S"), key, "N", a.N, [(r["query"], r.get("p50_ms"), r.get("p95_ms"), r["verified"]) for r in rows if r["system"] == key], flush=True)
    try: sysobj.drop()
    except Exception as e: print("drop failed", e)
shutil.rmtree(d, ignore_errors=True)
p = os.path.join(OUT, "latency_arrival.csv")
new = not os.path.exists(p)
keys = list(rows[0].keys())
if not new: keys = next(csv.reader(open(p)))
with open(p, "a", newline="") as fh:
    w = csv.DictWriter(fh, keys, extrasaction="ignore")
    if new: w.writeheader()
    w.writerows(rows)
