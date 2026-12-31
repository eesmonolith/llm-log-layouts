"""W7 second engine: DuckDB 1.4.5 (in-process) request vs message layouts on logs B (v2r0421) and A (ohs21).
Storage configs (session key = ORDER BY sid, turn / sid, ord, same logical tables as ClickHouse):
  pq_z1/pq_z3/pq_z19 : Parquet ZSTD level 1/3/19, ROW_GROUP_SIZE 122880 (as the earlier W5 storage probe)
  pq_z3_rg1k         : Parquet ZSTD level 3, ROW_GROUP_SIZE 1024 (finer pruning granularity)
  native             : DuckDB native table (default lightweight compression, fresh .duckdb file after CHECKPOINT)
Layouts: request = (sid, turn, tenant, ts, tokens, body); message = messages(sid, ord, parent, role, content, tool_name, tokens, ts, usr, extra) + request index (sid, turn, ts, tokens, ords).
Q1 (request): SELECT body WHERE sid, turn. Q1 (message): fetch ords, then message rows by (sid, ord IN ...), client reassembly with the canonical serializer (same as ClickHouse msg_py). Oracle: canonical bytes of source request.
Q2 request: contains(body, lit) prefilter + any message content contains lit (json_extract_string over the JSON array); Q2 message: contains(content, lit). Oracle: session set.
Protocol as ClickHouse W10: Q1 50 targets x (1 verify, 1 warm-up, 5 timed); Q2 lits x (1 verify/warm-up, 5 timed); 3 runs (fresh connection per run, OS page cache warm).
Usage: w7_duckdb.py TAG [--configs a,b] [--lits 3] [--runs 3] [--skip-build]"""
import sys, os, json, time, csv, random, shutil, argparse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import duckdb
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "code")); sys.path.insert(0, os.path.join(REPO, "code", "eab_rev10")); sys.path.insert(0, os.path.join(REPO, "code", "pvldb_tier2_query"))
from eab.systems.base import body_of
WORK = os.path.join(REPO, "processed", "pvldb_final_exp"); OUT = os.path.join(REPO, "results", "pvldb_final_exp"); RAW = os.path.join(OUT, "raw")
STAGE = {"v2r0421": "exgentic", "ohs21": "openhands", "v2r0412": "exgentic"}
LOG = {"v2r0421": "B", "ohs21": "A", "v2r0412": "Apr12"}
CONF = {"pq_z1": ("parquet", 1, 122880), "pq_z3": ("parquet", 3, 122880), "pq_z19": ("parquet", 19, 122880), "pq_z3_rg1k": ("parquet", 3, 1024), "native": ("native", 0, 0), "native_zstd": ("native", 1, 0)}
def append(name, row):
    p = os.path.join(RAW, name); new = not os.path.exists(p)
    with open(p, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row)); 
        if new: w.writeheader()
        w.writerow(row)
def free_gb(): st = os.statvfs(WORK); return st.f_bavail * st.f_frsize / 1e9
def pctl(xs, q):
    import math; s = sorted(xs); return s[max(0, math.ceil(q / 100 * len(s)) - 1)]
def build(con, tag, cfg, D):
    kind, lv, rg = CONF[cfg]; d = os.path.join(REPO, "processed", "eab", STAGE[tag], tag) + "/"
    qa = f"SELECT sid, turn, tenant, ts, tokens, body FROM read_parquet('{d}api.parquet') ORDER BY sid, turn"
    qm = f"SELECT sid, ord, parent, role, content, tool_name, tokens, ts, \"user\" AS usr, extra FROM read_parquet('{d}messages.parquet') ORDER BY sid, ord"
    qi = f"SELECT sid, turn, ts, tokens, ords FROM read_parquet('{d}requests.parquet') ORDER BY sid, turn"
    sizes = {}; t0 = time.time()
    if kind == "parquet":
        for n, q in (("req", qa), ("msg", qm), ("idx", qi)):
            p = f"{D}/{cfg}_{n}.parquet"; con.execute(f"COPY ({q}) TO '{p}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL {lv}, ROW_GROUP_SIZE {rg})"); sizes[n] = os.path.getsize(p)
        src = {n: f"read_parquet('{D}/{cfg}_{n}.parquet')" for n in ("req", "msg", "idx")}
    else:
        for n, q in (("req", qa), ("msg", qm), ("idx", qi)):
            pp = f"{D}/{cfg}_{n}.duckdb"
            if os.path.exists(pp): os.remove(pp)
            c3 = duckdb.connect(); c3.execute("set threads=2; set memory_limit='10GB'; set preserve_insertion_order=false")
            if lv == 1: c3.execute(f"ATTACH '{pp}' AS x (STORAGE_VERSION 'v1.4.0')"); c3.execute("USE x"); c3.execute("PRAGMA force_compression='zstd'")   # native ZSTD string compression
            else: c3.execute(f"ATTACH '{pp}' AS x"); c3.execute("USE x")
            c3.execute(f"CREATE TABLE {n}_t AS {q}"); c3.execute("CHECKPOINT"); c3.close(); sizes[n] = os.path.getsize(pp)
        src = None
    na = con.execute(f"select count(*) from read_parquet('{d}api.parquet')").fetchone()[0]; nm = con.execute(f"select count(*) from read_parquet('{d}messages.parquet')").fetchone()[0]
    append("w7_bytes.csv", dict(log=LOG[tag], config=cfg, kind=kind, level=lv, row_group=rg, request_B=sizes["req"], message_B=sizes["msg"], index_B=sizes["idx"], msg_view_B=sizes["msg"] + sizes["idx"],
                                 req_over_msg=round(sizes["req"] / (sizes["msg"] + sizes["idx"]), 3), request_rows=na, message_rows=nm, build_s=round(time.time() - t0, 1), duckdb=duckdb.__version__))
    return src
def open_cfg(tag, cfg, D):
    kind = CONF[cfg][0]
    if kind == "parquet":
        con = duckdb.connect(); src = {n: f"read_parquet('{D}/{cfg}_{n}.parquet')" for n in ("req", "msg", "idx")}
    else:
        con = duckdb.connect(); src = {}
        for n in ("req", "msg", "idx"): con.execute(f"ATTACH '{D}/{cfg}_{n}.duckdb' AS db_{n} (READ_ONLY)"); src[n] = f"db_{n}.{n}_t"
    con.execute("set threads=6; set memory_limit='8GB'; set temp_directory='%s/tmp_duck'" % WORK)
    return con, src
def main():
    ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--configs", default=",".join(CONF)); ap.add_argument("--lits", type=int, default=3); ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--skip-build", action="store_true"); ap.add_argument("--build-only", action="store_true"); ap.add_argument("--keep", action="store_true"); ap.add_argument("--reps", type=int, default=5); ap.add_argument("--only", default="q1,q2")
    a = ap.parse_args(); tag = a.tag; os.makedirs(RAW, exist_ok=True); D = os.path.join(WORK, "duck", tag); os.makedirs(D, exist_ok=True); os.makedirs(WORK + "/tmp_duck", exist_ok=True)
    cfgs = a.configs.split(",")
    con0 = duckdb.connect(); con0.execute("set threads=2; set memory_limit='10GB'; set preserve_insertion_order=false")
    if not a.skip_build:
        for cfg in cfgs:
            assert free_gb() > 6, "disk guard"
            build(con0, tag, cfg, D); print("built", cfg, "free GB", round(free_gb(), 1), flush=True)
    if a.build_only: return
    d = os.path.join(REPO, "processed", "eab", STAGE[tag], tag) + "/"
    params = json.load(open(d + "params.json")); probes = [tuple(x) for x in params["q1_probes"][:50]]
    import pyarrow.parquet as pq, pyarrow.compute as pc
    api = pq.read_table(d + "api.parquet", columns=["sid", "turn", "body"]); key = {(s, t): i for i, (s, t) in enumerate(zip(api.column("sid").to_pylist(), api.column("turn").to_pylist()))}
    truth = {p: api.column("body")[key[p]].as_py().encode("utf-8") for p in probes}; del api
    mt = pq.read_table(d + "messages.parquet", columns=["sid", "content"]); pats = json.load(open(os.path.join(WORK, f"patterns_{tag}.json"))); lits = []
    for klass in ("rare", "medium", "common"):
        for i, e in enumerate(pats[klass][:a.lits]):
            lits.append((klass, i, e["pattern"], set(pc.unique(pc.filter(mt.column("sid"), pc.match_substring(mt.column("content"), e["pattern"]))).to_pylist())))
    del mt
    for run in range(1, a.runs + 1):
        rnd = random.Random(2000 + run)
        for cfg in rnd.sample(cfgs, len(cfgs)):
            con, src = open_cfg(tag, cfg, D); cell = dict(run=run, log=LOG[tag], config=cfg)
            def q1_req(p): return con.execute(f"SELECT body FROM {src['req']} WHERE sid = ? AND turn = ?", [p[0], p[1]]).fetchall()[0][0].encode("utf-8")
            def q1_msg(p):
                o = con.execute(f"SELECT ords FROM {src['idx']} WHERE sid = ? AND turn = ?", [p[0], p[1]]).fetchall()[0][0]
                if not o: return b"[]"
                rows = con.execute(f"SELECT ord, role, content, tool_name, tokens, ts, usr, extra FROM {src['msg']} WHERE sid = ? AND list_contains(?, ord)", [p[0], sorted(set(o))]).fetchall()
                by = {r[0]: r[1:] for r in rows}; return body_of(by[x] for x in o)
            if "q1" in a.only:
                vs = [("req", q1_req), ("msg", q1_msg)]; rnd.shuffle(vs)
                for name, fn in vs:
                    try:
                        for p in probes:
                            assert fn(p) == truth[p], "Q1 oracle failed"; fn(p)
                        for i, p in enumerate(probes):
                            for rep in range(a.reps):
                                t0 = time.perf_counter(); got = fn(p); ms = (time.perf_counter() - t0) * 1000; assert got == truth[p]
                                append("w7_q1_obs.csv", dict(**cell, layout=name, probe=i, rep=rep, wall_ms=round(ms, 4)))
                    except Exception as e: append("w7_errors.csv", dict(**cell, what="q1_" + name, error=type(e).__name__ + ": " + str(e)[:200].replace("\n", " ")))
                    print(run, cfg, "Q1", name, flush=True)
            if "q2" in a.only:
                SQL = {"req": f"SELECT DISTINCT sid FROM {src['req']} WHERE contains(body, ?) AND len(list_filter(json_extract_string(body, '$[*].content'), x -> contains(x, ?))) > 0",
                       "msg": f"SELECT DISTINCT sid FROM {src['msg']} WHERE contains(content, ?)"}
                for lay in rnd.sample(["req", "msg"], 2):
                    for klass, i, pat, oracle in lits:
                        args = [pat, pat] if lay == "req" else [pat]
                        try:
                            got = {r[0] for r in con.execute(SQL[lay], args).fetchall()}; ok = int(got == oracle)
                            for rep in range(a.reps):
                                t0 = time.perf_counter(); got = {r[0] for r in con.execute(SQL[lay], args).fetchall()}; ms = (time.perf_counter() - t0) * 1000
                                append("w7_q2_obs.csv", dict(**cell, layout=lay, klass=klass, lit=i, rep=rep, wall_ms=round(ms, 4), result_sessions=len(got), oracle_sessions=len(oracle), equals_oracle=int(got == oracle), verify_equals_oracle=ok))
                        except Exception as e: append("w7_errors.csv", dict(**cell, what=f"q2_{lay}_{klass}{i}", error=type(e).__name__ + ": " + str(e)[:200].replace("\n", " ")))
                    print(run, cfg, "Q2", lay, flush=True)
            con.close()
    if not a.keep: shutil.rmtree(D, ignore_errors=True)
if __name__ == "__main__": main()
