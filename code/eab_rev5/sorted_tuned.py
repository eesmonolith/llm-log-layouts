"""Add-on F: session-key-sorted + tuned ClickHouse (confirming cell for the 'just sort and tune' competitor).
usage: python -I code/eab_rev5/sorted_tuned.py <api|msg> <N> <codec> <block_MiB> [--probes 50] [--reps 5]
api: table (sid, turn, tenant, ts, tokens, body) ORDER BY (sid, turn), as block_sweep.py (sidkey) ; msg: arr_msg ORDER BY (sid, ord) + arr_req ORDER BY (sid, turn)
(the message view of eab_arrival.layouts). Every column CODEC(<codec>), min=max_compress_block_size = block, inserts of <= 1000 requests / 4 MiB in arrival
order (N=1 bulk, N=1000 synthetic slot model), merges stopped, premerge bytes, OPTIMIZE FINAL. Q1 (5 warm-up + probes) and Q2-sub (1 warm-up + reps) are
verified against oracle_v2.json (all Q1 probes, Q2-sub session set) with the SQL of eab/systems/ch.py. use_uncompressed_cache = 0 for Q1.
Appends one row to results/eab/rev5/blocks/sorted_tuned.csv."""
import argparse, csv, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, pyarrow as pa
from eab_arrival import core as C, layouts as LY
from eab import stage as ST
from eab.run2 import oracle_v2, _pct, _qargs, _cmp, _expkey
from eab.systems.base import body_of

ap = argparse.ArgumentParser()
ap.add_argument("view"); ap.add_argument("N", type=int); ap.add_argument("codec"); ap.add_argument("block", type=float)
ap.add_argument("--probes", type=int, default=50); ap.add_argument("--reps", type=int, default=5)
a = ap.parse_args()
WL, TAG, DB = "swe_rebench", "full3g_v2", LY.DB
OUT = os.path.join(C.ROOT, "results", "eab", "rev5", "blocks", "sorted_tuned.csv")
d0 = os.path.join(C.PROCESSED, WL, TAG)
params = ST.load_params(d0); exp = oracle_v2(d0, params); ws = C.WS(WL, TAG)
perm = np.arange(ws.api.num_rows) if a.N == 1 else C.arrival_order(ws.n_req, a.N)[0]
batches = ws.batches(perm)
probes = [tuple(x) for x in params["q1_probes"]][:5 + a.probes]
c = LY.ch_client(); c.command(f"create database if not exists {DB}")
Bb = int(a.block * (1 << 20)); Z = f"CODEC({a.codec})"; S = f"{LY.CH_SET}, min_compress_block_size = {Bb}, max_compress_block_size = {Bb}"
row = dict(view=a.view, workload=WL, tag=TAG, N=a.N, key="sidkey", codec=a.codec, block_MiB=a.block, loadavg_start=round(os.getloadavg()[0], 2))
names = ["st_api"] if a.view == "api" else ["st_msg", "st_req"]
def q(sql, p=None): return c.query(sql, parameters=p, settings={"max_execution_time": 3600, "max_memory_usage": 14_000_000_000}).result_rows
try:
    for n in names: c.command(f"drop table if exists {DB}.{n} sync")
    if a.view == "api":
        c.command(f"create table {DB}.st_api (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, body String {Z}) engine = MergeTree order by (sid, turn) SETTINGS {S}")
    else:
        c.command(f"""create table {DB}.st_msg (sid String {Z}, ord Int32 {Z}, parent Int32 {Z}, role LowCardinality(String) {Z}, content Nullable(String) {Z}, tool_name Nullable(String) {Z},
                      tokens Int64 {Z}, ts Float64 {Z}, usr String {Z}, extra Nullable(String) {Z}) engine = MergeTree order by (sid, ord) SETTINGS {S}""")
        c.command(f"create table {DB}.st_req (sid String {Z}, turn Int32 {Z}, ts Float64 {Z}, tokens Int64 {Z}, ords Array(Int32) {Z}) engine = MergeTree order by (sid, turn) SETTINGS {S}")
        msg_order, newc = ws.message_order(perm); cnew = np.concatenate([[0], np.cumsum(newc)])
    for n in names: c.command(f"system stop merges {DB}.{n}")
    t0 = time.time()
    for x, y in batches:
        idx = pa.array(perm[x:y])
        if a.view == "api": c.insert_arrow(f"{DB}.st_api", ws.api.take(idx))
        else:
            m0, m1 = int(cnew[x]), int(cnew[y]); tm = ws.msg.take(pa.array(msg_order[m0:m1]))
            tm = tm.rename_columns(["usr" if k == "user" else k for k in tm.column_names])
            if tm.num_rows: c.insert_arrow(f"{DB}.st_msg", tm)
            c.insert_arrow(f"{DB}.st_req", ws.req.take(idx))
    row["ingest_s"] = round(time.time() - t0, 1)
    row["premerge_bytes"], row["premerge_parts"] = LY.ch_state(c, names)
    for n in names: c.command(f"system start merges {DB}.{n}")
    t1 = time.time()
    for n in names: c.command(f"optimize table {DB}.{n} final")
    row["optimize_s"] = round(time.time() - t1, 1)
    row["final_bytes"], row["final_parts"] = LY.ch_state(c, names)
    lat, ok = [], True
    for i, (s, tn) in enumerate(probes):
        t2 = time.perf_counter()
        if a.view == "api":
            r = q(f"select body from {DB}.st_api where sid = {{s:String}} and turn = {{t:Int32}} settings use_uncompressed_cache = 0", {"s": s, "t": tn})
            got = r[0][0] if isinstance(r[0][0], str) else r[0][0].decode("utf-8")
        else:
            r = q(f"select ords from {DB}.st_req where sid = {{s:String}} and turn = {{t:Int32}} settings use_uncompressed_cache = 0", {"s": s, "t": tn})
            ords = list(r[0][0])
            if not ords: got = "[]"
            else:
                rows = q(f"select ord, role, content, tool_name, tokens, ts, usr, extra from {DB}.st_msg where sid = {{s:String}} and ord in {{o:Array(Int32)}} settings use_uncompressed_cache = 0", {"s": s, "o": sorted(set(ords))})
                by = {x[0]: x[1:] for x in rows}; got = body_of(by[o] for o in ords).decode("utf-8")
        dt = time.perf_counter() - t2
        ok &= (got == exp["q1_pre"][f"{s}\t{tn}"])
        if i >= 5: lat.append(dt)
    p = _pct(lat); row.update(q1_n=p["n"], q1_p50_ms=p["p50_ms"], q1_p95_ms=p["p95_ms"], q1_verified=ok)
    pat = params["q2_pat"]
    if a.view == "api":
        sql = f"""select distinct sid from {DB}.st_api where position(body, {{p:String}}) > 0 and arrayExists(x -> position(JSONExtractString(x, 'content'), {{p:String}}) > 0, JSONExtractArrayRaw(body))"""
    else:
        sql = f"select distinct sid from {DB}.st_msg where position(content, {{p:String}}) > 0"
    t1 = time.perf_counter(); got = {r[0] for r in q(sql, {"p": pat})}; first = time.perf_counter() - t1
    row["q2_verified"] = bool(_cmp("q2_sub", got, exp["pre"][_expkey("q2_sub")]))
    ts = []
    for _ in range(a.reps):
        t1 = time.perf_counter(); q(sql, {"p": pat}); ts.append(time.perf_counter() - t1)
    p = _pct(ts); row.update(q2_n=p["n"], q2_p50_ms=p["p50_ms"], q2_p95_ms=p["p95_ms"], q2_warmup_ms=round(first * 1000, 1))
except Exception as e:
    row["error"] = f"{type(e).__name__}: {str(e)[:300]}"
row["loadavg_end"] = round(os.getloadavg()[0], 2); row["time"] = time.strftime("%H:%M:%S")
allrows = list(csv.DictReader(open(OUT))) if os.path.exists(OUT) else []
keys = list(allrows[0].keys()) if allrows else []
for k in row:
    if k not in keys: keys.append(k)
allrows.append(row)
with open(OUT, "w", newline="") as fh:
    w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(allrows)
print(time.strftime("%H:%M:%S"), row, flush=True)
for n in names:
    try: c.command(f"drop table if exists {DB}.st_api sync" if False else f"drop table if exists {DB}.{n} sync")
    except Exception: pass
