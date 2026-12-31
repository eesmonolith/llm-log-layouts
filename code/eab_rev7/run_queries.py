"""rev7 item 1 (queries): Q1 (reconstruct the body of request (sid, turn): 50 probes of params.json) and Q2-sub (sessions with a message whose content contains the pattern of params.json, 'error' for Exgentic) on
ClickHouse (session key ORDER BY, OPTIMIZE FINAL) and PostgreSQL (pglz, primary keys), request view and message view, loaded in bulk (session-grouped) or real arrival order, through the rev3-rev5 System classes.
Not measured: ClickHouse time key (no System class). Every answer is verified against the staged data before timing (Q1: byte-identical body; Q2-sub: equal session set). 1 warm-up + REPS timed runs.
usage: python -I code/eab_rev7/run_queries.py <tag> [--workload exgentic] [--reps 3] [--systems ch,pg]"""
import argparse, csv, json, os, sys, time, shutil
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--workload", default="exgentic"); ap.add_argument("--reps", type=int, default=3); ap.add_argument("--systems", default="ch,pg"); a = ap.parse_args()
LY, _ = env7.patch()
import numpy as np, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO
from eab.systems import ch as CHS, pg as PGS
ws = C.WS(a.workload, a.tag)
ts = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
params = json.load(open(os.path.join(ws.d, "params.json"))); probes = [tuple(x) for x in params["q1_probes"][:50]]; pat = params["q2_pat"]
sids, turns, bodies = (ws.api.column(c).to_pylist() for c in ("sid", "turn", "body")); body_of = {(s, t): b for s, t, b in zip(sids, turns, bodies)}; del sids, turns, bodies
mt = pq.read_table(os.path.join(ws.d, "messages.parquet"), columns=["sid", "content"]); truth = set(pc.unique(pc.filter(mt["sid"], pc.match_substring(mt["content"], pat))).to_pylist()); del mt
OUT = os.path.join(env7.OUT, "queries"); os.makedirs(OUT, exist_ok=True); P = os.path.join(OUT, f"queries_{a.tag}.csv"); rows = []
def pct(x, q): return round(float(np.percentile(x, q)) * 1e3, 3)
for order in ("bulk", "real"):
    perm = RO.real_order(ws, ts)[0] if order == "real" else C.arrival_order(ws.n_req, 1)[0]
    mo, _ = ws.message_order(perm); d = LY.write_arrival_dir(ws, perm, mo, f"q_{a.tag}_{order}")
    for name, cls in (("clickhouse_api", CHS.CHApi), ("clickhouse_msg", CHS.CHNorm), ("postgresql_api", PGS.PGApi), ("postgresql_msg", PGS.PGNorm)):
        if not any(name.startswith({"ch": "clickhouse", "pg": "postgresql"}[x]) for x in a.systems.split(",")): continue
        sysm = cls(3) if name.startswith("clickhouse") else cls("pglz")
        t0 = time.time(); sysm.build(d); build_s = time.time() - t0; nb = int(sum(sysm.nbytes().values()))
        ok1 = all(sysm.q1(s, t) == body_of[(s, t)].encode("utf-8") for s, t in probes)
        got = sysm.q2_sub(pat); ok2 = set(got) == truth
        lat1 = []
        for s, t in probes:
            for _ in range(a.reps): t1 = time.perf_counter(); sysm.q1(s, t); lat1.append(time.perf_counter() - t1)
        lat2 = []
        for _ in range(a.reps): t1 = time.perf_counter(); sysm.q2_sub(pat); lat2.append(time.perf_counter() - t1)
        rows.append(dict(tag=a.tag, order=order, system=name, stored_bytes=nb, build_s=round(build_s, 1), q1_verified=ok1, q1_n=len(lat1), q1_ms_p50=pct(lat1, 50), q1_ms_p95=pct(lat1, 95),
                         q2sub_pattern=pat, q2sub_sessions=len(truth), q2sub_verified=ok2, q2sub_ms_p50=pct(lat2, 50), q2sub_ms_p95=pct(lat2, 95), q2sub_reps=len(lat2), loadavg=round(os.getloadavg()[0], 2)))
        print(rows[-1], flush=True); sysm.drop()
    shutil.rmtree(d, ignore_errors=True)
with open(P, "w", newline="") as fh:
    w = csv.DictWriter(fh, list(rows[0])); w.writeheader(); w.writerows(rows)
