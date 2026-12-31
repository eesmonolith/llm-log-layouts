"""W10 measurement: Q1 (exact request retrieval, canonical-byte oracle, 50 targets x 5 reps, warm) and Q2 (unindexed literal search, session-set oracle,
3 literals/class x 5 timed reps after a verifying warm-up call) on request / message / typed-request tables. Same query code as tier-2 measure.py for req and msg.
Each (log) run: fresh server process per setting. Raw rows -> results/pvldb_final_exp/raw/{q1_obs,q2_obs}.csv.
Usage: measure_fx.py --run R --tag v2r0421 --settings Default,B16,B128 [--layouts req,msg,typ]"""
import argparse, json, os, random, time, csv
import common_fx as F, typed  # noqa
import q1sql
import measure as M  # tier-2
H = F.H; F.robust_restart(M)
import pyarrow.compute as pc, pyarrow.parquet as pq
from eab.systems.base import body_of

def q1_typ_py(c, db, probe, lc):
    st = {"log_comment": lc, "use_query_condition_cache": 0, "max_execution_time": 300}
    r = c.query(f"select msgs from {db}.arr_typ where sid = {{s:String}} and turn = {{t:Int32}}", parameters={"s": probe[0], "t": probe[1]}, settings=st).result_rows
    assert len(r) == 1
    return body_of((m["role"], m["content"], m["tool_name"], m["tokens"], m["ts"], m["usr"], None) if isinstance(m, dict) else (m[0], m[1], m[2], m[3], m[4], m[5], None) for m in r[0][0])

def MSGX(m):  # canonical message JSON from a tuple element expression m (same escaping as q1sql.MSG)
    J = q1sql.J
    return (f"concat('{{\"role\":', {J(m + '.role')}, ',\"content\":', {J(m + '.content')}, "
            f"if(isNull({m}.tool_name), '', concat(',\"tool_name\":', {J(m + '.tool_name')})), "
            f"',\"tokens\":', toString({m}.tokens), ',\"ts\":', toString({m}.ts), ',\"user\":', {J(m + '.usr')}, '}}')")
def q1_typ_sql(c, db, probe, lc):
    st = dict(q1sql.JSETTINGS, log_comment=lc, use_query_condition_cache=0, max_execution_time=300)
    sql = f"select concat('[', arrayStringConcat(arrayMap(m -> {MSGX('m')}, msgs), ','), ']') from {db}.arr_typ where sid = {{s:String}} and turn = {{t:Int32}}"
    r = c.query(sql, parameters={"s": probe[0], "t": probe[1]}, settings=st).result_rows
    assert len(r) == 1
    return r[0][0].encode("utf-8")

def q2_sql(layout):
    if layout == "typ": return "select distinct sid from @DB@.arr_typ where arrayExists(m -> position(m.content, {p:String}) > 0, msgs)"
    return M.q2_sql("req" if layout == "req" else "msg", "position")

def append(name, row): M.append(name, row)

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--run", type=int, required=True); ap.add_argument("--tag", required=True)
    ap.add_argument("--settings", default="Default,B16,B128"); ap.add_argument("--layouts", default="req,msg,typ"); ap.add_argument("--reps", type=int, default=5); ap.add_argument("--probes", type=int, default=50)
    ap.add_argument("--part", default="q1,q2"); ap.add_argument("--threads", type=int, default=M.Q2_THREADS); ap.add_argument("--restart-per-layout", action="store_true"); ap.add_argument("--block-size", type=int, default=0); a = ap.parse_args(); run, tag = a.run, a.tag; layouts = a.layouts.split(",")
    rnd = random.Random(1000 + run); F.guard(); sfx = ("" if a.threads == M.Q2_THREADS else f"_t{a.threads}") + (f"_bs{a.block_size}" if a.block_size else "") + ("_rs" if a.restart_per_layout else "")
    W = H.Win(tag, orders=("real",)); ws = W.ws
    params = json.load(open(ws.d + "/params.json")); probes = [tuple(x) for x in params["q1_probes"][:a.probes]]
    index = {(s, t): i for i, (s, t) in enumerate(zip(ws.api.column("sid").to_pylist(), ws.req_turn.tolist()))}
    truth = {p: ws.api.column("body")[index[p]].as_py().encode("utf-8") for p in probes}
    mt = pq.read_table(os.path.join(ws.d, "messages.parquet"), columns=["sid", "content"])
    pats = json.load(open(os.path.join(F.WORK, f"patterns_{tag}.json"))); lits = []
    for klass in ("rare", "medium", "common"):
        for i, e in enumerate(pats[klass]):
            lits.append((klass, i, e["pattern"], set(pc.unique(pc.filter(mt.column("sid"), pc.match_substring(mt.column("content"), e["pattern"]))).to_pylist())))
    del mt
    first = True
    for setting in a.settings.split(","):
        secs, info = M.restart_server()
        append("runs.csv", dict(run=run, tag=tag, setting=setting, event="server_start", seconds=secs, loadavg1=round(os.getloadavg()[0], 2), time=time.strftime("%F %T"), version=info["version"], max_mem=info["max_server_memory_usage"]))
        c = H.chc(); cell = dict(run=run, tag=tag, setting=setting); dbs = {l: F.dbn(tag, setting, l) for l in layouts}
        have = {l for l in layouts if int(c.command(f"select count() from system.tables where database='{dbs[l]}'")) > 0}
        if "q1" in a.part:
            vs = []
            if "req" in have: vs.append(("req_py", lambda p, lc: M.q1_py(c, dbs["req"], "req", p, lc)))
            if "msg" in have: vs.append(("msg_py", lambda p, lc: M.q1_py(c, dbs["msg"], "msg", p, lc)))
            if "typ" in have: vs += [("typ_py", lambda p, lc: q1_typ_py(c, dbs["typ"], p, lc)), ("typ_sql", lambda p, lc: q1_typ_sql(c, dbs["typ"], p, lc))]
            rnd.shuffle(vs)
            for name, fn in vs:
                try:
                    for p in probes:
                        assert fn(p, f"fx_{run}_{name}_verify") == truth[p], "Q1 oracle failed"
                        fn(p, f"fx_{run}_{name}_warmup")
                    for i, p in enumerate(probes):
                        for rep in range(a.reps):
                            t0 = time.perf_counter(); got = fn(p, f"fx_{run}_{name}_timed"); ms = (time.perf_counter() - t0) * 1000
                            assert got == truth[p], "timed Q1 oracle failed"
                            append("q1_obs.csv", dict(**cell, variant=name, probe=i, rep=rep, wall_ms=round(ms, 4), verified=1, loadavg1=round(os.getloadavg()[0], 2)))
                    print(run, tag, setting, "Q1", name, flush=True)
                except Exception as e:
                    append("q1_errors.csv", dict(**cell, variant=name, error=type(e).__name__ + ": " + str(e)[:200].replace("\n", " "))); print("Q1 FAIL", name, str(e)[:100], flush=True)
                    if not H.ch_up(): M.restart_server(); c = H.chc()
        if "q2" in a.part:
            for lay in layouts:
                if lay not in have: continue
                if a.restart_per_layout: M.restart_server(); c = H.chc()   # fresh server process per layout: caps allocator memory retained by earlier scans
                sql = q2_sql(lay).replace("@DB@", dbs[lay])
                for klass, i, pat, oracle in lits:
                    base = {"use_query_condition_cache": 0, "max_execution_time": 300, "max_threads": a.threads, "use_skip_indexes": 0, **({"max_block_size": a.block_size} if a.block_size else {})}
                    lc = f"fx2_{run}_{tag}_{setting}_{lay}_{klass}{i}"
                    def go(sfx):
                        t0 = time.perf_counter(); r = c.query(sql, parameters={"p": pat}, settings={**base, "log_comment": lc + sfx}).result_rows
                        return {x[0] for x in r}, (time.perf_counter() - t0) * 1000
                    for attempt in (0, 1):
                        try:
                            got, _ = go("_verify"); ok = int(got == oracle)
                            for rep in range(a.reps):
                                got, ms = go("_timed")
                                append(f"q2_obs{sfx}.csv", dict(**cell, layout=lay, klass=klass, lit=i, rep=rep, wall_ms=round(ms, 4), result_sessions=len(got), oracle_sessions=len(oracle), equals_oracle=int(got == oracle), verify_equals_oracle=ok, retried=attempt, loadavg1=round(os.getloadavg()[0], 2)))
                            break
                        except Exception as e:
                            append(f"q2_errors{sfx}.csv", dict(**cell, layout=lay, klass=klass, lit=i, attempt=attempt, error=type(e).__name__ + ": " + str(e)[:200].replace("\n", " "))); print("Q2 FAIL", lay, klass, i, attempt, str(e)[:120], flush=True)
                            time.sleep(3)
                            if a.restart_per_layout and attempt == 0: M.restart_server(); c = H.chc()   # identical query is retried once on a fresh server process (rows with retried=1)
                            elif not H.ch_up(): M.restart_server(); c = H.chc()
                print(run, tag, setting, "Q2", lay, flush=True)
            c.command("system flush logs")
            for r in c.query(f"select log_comment, read_rows, read_bytes, query_duration_ms, memory_usage from system.query_log where type='QueryFinish' and startsWith(log_comment, 'fx2_{run}_{tag}_{setting}_') and endsWith(log_comment, '_timed')").result_rows:
                append(f"q2_querylog{sfx}.csv", dict(**cell, log_comment=r[0], read_rows=r[1], read_bytes=r[2], duration_ms=r[3], memory_usage=r[4]))
        c.close()
    c = H.chc()
    for r in c.query("select database, table, sum(bytes_on_disk), sum(data_compressed_bytes), sum(data_uncompressed_bytes), sum(rows), count() from system.parts where active and database like 'fx_%' group by database, table").result_rows:
        append("table_sizes.csv", dict(run=run, db=r[0], table=r[1], bytes_on_disk=r[2], compressed_B=r[3], uncompressed_B=r[4], rows=r[5], parts=r[6]))
    c.close()
if __name__ == "__main__": main()
