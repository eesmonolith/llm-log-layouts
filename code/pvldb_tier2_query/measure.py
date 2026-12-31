"""One independent run: fresh ClickHouse server process, then
  Q1: request table (paper), message table paper-style (2 round trips + Python reassembly), message table server-side (SQL map / SQL join)
  Q2: unindexed (paper query), unindexed LIKE form, tokenbf/ngrambf skip-index variants; >=3 literals per class.
Every timed call is checked against the source oracle (Q1: canonical bytes of the source request; Q2: oracle session set).
Raw rows -> results/pvldb_tier2_query/raw/<csv>; no literal or body content is written (only digests / counts).
Usage: python measure.py --run R [--tags ohs21,v2r0421] [--settings B16,B128] [--reps 5] [--probes 50]"""
import argparse, csv, json, os, random, subprocess, sys, time, statistics, re, hashlib, signal
import common as X, q1sql
H = X.H
import pyarrow.compute as pc, pyarrow.parquet as pq
from eab.systems.base import body_of

IDX_BY_SETTING = X.IDX_BY_SETTING
Q2_THREADS = 6  # 12 GiB server budget on a 24 GiB shared Mac: 12 threads x 512 MiB string chunks exceeded it; applied to ALL Q2 variants incl. baselines

def append(name, row):
    path = os.path.join(X.RAW, name); new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row.keys()))
        if new: w.writeheader()
        w.writerow(row)

def restart_server():
    H.stop()
    for _ in range(60):
        if not H.ch_up(): break
        time.sleep(0.5)
    t0 = time.time(); info = H.start(); return round(time.time() - t0, 2), info

def q1_py(c, db, view, probe, lc):
    st = {"log_comment": lc, "use_query_condition_cache": 0, "max_execution_time": 300}
    params = {"s": probe[0], "t": probe[1]}
    table, column = ("arr_api", "body") if view == "req" else ("arr_req", "ords")
    first = c.query(f"select {column} from {db}.{table} where sid = {{s:String}} and turn = {{t:Int32}}", parameters=params, settings=st).result_rows
    assert len(first) == 1
    if view == "req": return first[0][0].encode("utf-8")
    ords = list(first[0][0])
    if not ords: return b"[]"
    rows = c.query(f"select ord, role, content, tool_name, tokens, ts, usr, extra from {db}.arr_msg where sid = {{s:String}} and ord in {{o:Array(Int32)}}",
                   parameters={"s": probe[0], "o": sorted(set(ords))}, settings=st).result_rows
    by = {r[0]: r[1:] for r in rows}
    assert set(ords) <= set(by)
    return body_of(by[o] for o in ords)

def q1_sql(c, db, kind, probe, lc):
    st = dict(q1sql.JSETTINGS, log_comment=lc, use_query_condition_cache=0, max_execution_time=300)
    r = c.query(q1sql.Q1[kind](db), parameters={"s": probe[0], "t": probe[1]}, settings=st).result_rows
    assert len(r) == 1
    return r[0][0].encode("utf-8")

def q2_sql(view, form, col_expr="body"):
    pos = "{p:String}"
    if view == "req":
        c0 = {"position": f"position(body, {pos}) > 0", "like": f"body LIKE concat('%', {pos}, '%')", "hasToken": f"hasToken(body, {pos})"}[form]
        return f"select distinct sid from @DB@.arr_api where {c0} and arrayExists(x -> position(JSONExtractString(x,'content'), {pos}) > 0, JSONExtractArrayRaw(body))"
    c0 = {"position": f"position(content, {pos}) > 0", "like": f"ifNull(content, '') LIKE concat('%', {pos}, '%')", "hasToken": f"hasToken(ifNull(content, ''), {pos})"}[form]
    return f"select distinct sid from @DB@.arr_msg where {c0}"

def variants(setting, allix):
    v = [("base_position", "position", {"use_skip_indexes": 0}), ("base_like", "like", {"use_skip_indexes": 0}), ("base_position_t12", "position", {"use_skip_indexes": 0, "max_threads": 12})]  # t12 = server default threads (paper setting)
    for n in IDX_BY_SETTING[setting]:
        form = "hasToken" if n.startswith("tok") else "like"
        ign = ",".join("ix_" + m for m in allix if m != n)  # allix = indexes existing on this table
        v.append((n, form, {"ignore_data_skipping_indices": ign}))
    return v

def parse_explain(rows):
    lines = [r[0].strip() for r in rows]; out = {}; cur = None
    for l in lines:
        if l.startswith("Name:"): cur = l.split(":", 1)[1].strip()
        m = re.match(r"Granules: (\d+)/(\d+)", l)
        if m and cur: out[cur] = (int(m.group(1)), int(m.group(2)))
        m2 = re.match(r"Granules: (\d+)$", l)
    return out

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", type=int, required=True); ap.add_argument("--tags", default="ohs21,v2r0421"); ap.add_argument("--settings", default="B16,B128")
    ap.add_argument("--reps", type=int, default=5); ap.add_argument("--q2reps", type=int, default=3); ap.add_argument("--probes", type=int, default=50); ap.add_argument("--part", default="q1,q2")
    a = ap.parse_args(); run = a.run
    rnd = random.Random(1000 + run)
    X.assert_disk(3.0)
    secs, info = restart_server()
    append("runs.csv", dict(run=run, event="server_start", seconds=secs, loadavg1=round(os.getloadavg()[0], 2), time=time.strftime("%F %T"), version=info["version"], pid=H.server_pid()))
    first = [True]
    for tag in a.tags.split(","):
        W = H.Win(tag, orders=("real",)); ws = W.ws
        params = json.load(open(ws.d + "/params.json")); probes = [tuple(x) for x in params["q1_probes"][:a.probes]]
        index = {(s, t): i for i, (s, t) in enumerate(zip(ws.api.column("sid").to_pylist(), ws.req_turn.tolist()))}
        truth = {p: ws.api.column("body")[index[p]].as_py().encode("utf-8") for p in probes}
        mt = pq.read_table(os.path.join(ws.d, "messages.parquet"), columns=["sid", "content"])
        pats = json.load(open(os.path.join(X.WORK, f"patterns_{tag}.json")))
        lits = []  # (class, i, pattern, oracle set)
        for klass in ("rare", "medium", "common"):
            for i, e in enumerate(pats[klass]):
                s = set(pc.unique(pc.filter(mt.column("sid"), pc.match_substring(mt.column("content"), e["pattern"]))).to_pylist())
                lits.append((klass, i, e["pattern"], s))
        for setting in a.settings.split(","):
            dbr, dbm = X.dbname(tag, setting, "req"), X.dbname(tag, setting, "msg")
            if not first[0]: restart_server()  # fresh server process per (log, setting) group: caps retained allocator memory
            first[0] = False
            c = H.chc(); cell = dict(run=run, tag=tag, setting=setting)
            def load(): return round(os.getloadavg()[0], 2)
            if "q1" in a.part:
                vs = [("req_py", lambda p, lc: q1_py(c, dbr, "req", p, lc)), ("msg_py", lambda p, lc: q1_py(c, dbm, "msg", p, lc)),
                      ("msg_sql_map", lambda p, lc: q1_sql(c, dbm, "map", p, lc)), ("msg_sql_join", lambda p, lc: q1_sql(c, dbm, "join", p, lc))]
                rnd.shuffle(vs)
                for name, fn in vs:
                    for p in probes:
                        assert fn(p, f"t2_{run}_{name}_verify") == truth[p], "Q1 oracle failed"
                        fn(p, f"t2_{run}_{name}_warmup")
                    for i, p in enumerate(probes):
                        for rep in range(a.reps):
                            t0 = time.perf_counter(); got = fn(p, f"t2_{run}_{name}_timed_{setting}"); ms = (time.perf_counter() - t0) * 1000
                            assert got == truth[p], "timed Q1 oracle failed"
                            append("q1_obs.csv", dict(**cell, variant=name, probe=i, rep=rep, wall_ms=round(ms, 4), verified=1, loadavg1=load()))
                    print(run, tag, setting, "Q1", name, flush=True)
            if "q2" in a.part:
                for view, db in (("req", dbr), ("msg", dbm)):
                    existing = [r[0][3:] for r in c.query(f"select name from system.data_skipping_indices where database='{db}'").result_rows]
                    vl = variants(setting, existing); rnd.shuffle(vl)
                    for vname, form, vset in vl:
                        sql = q2_sql(view, form).replace("@DB@", db)
                        for klass, i, pat, oracle in lits:
                            lc = f"t2q2_{run}_{tag}_{setting}_{view}_{vname}_{klass}{i}"
                            base = {"use_query_condition_cache": 0, "max_execution_time": 300, "max_threads": Q2_THREADS, **vset}
                            def go(tag_):
                                t0 = time.perf_counter(); r = c.query(sql, parameters={"p": pat}, settings={**base, "log_comment": lc + tag_}).result_rows
                                return {x[0] for x in r}, (time.perf_counter() - t0) * 1000
                            try:
                                got, _ = go("_verify"); ok = int(got == oracle)  # the verifying call is also the warm-up call
                                ex = parse_explain(c.query("explain indexes=1 " + sql.replace("select distinct sid", "select sid", 1), parameters={"p": pat}, settings=base).result_rows)
                                for rep in range(a.q2reps):
                                    got, ms = go("_timed")
                                    append("q2_obs.csv", dict(**cell, view=view, variant=vname, form=form, klass=klass, lit=i, rep=rep, wall_ms=round(ms, 4), result_sessions=len(got), oracle_sessions=len(oracle),
                                                               equals_oracle=int(got == oracle), verify_equals_oracle=ok, loadavg1=load()))
                                append("q2_granules.csv", dict(**cell, view=view, variant=vname, form=form, klass=klass, lit=i, explain="|".join(f"{k}:{v[0]}/{v[1]}" for k, v in ex.items())))
                            except Exception as e:
                                append("q2_errors.csv", dict(**cell, view=view, variant=vname, klass=klass, lit=i, error=type(e).__name__ + ": " + str(e)[:150].replace("\n", " ")))
                                time.sleep(5)
                                if not H.ch_up(): restart_server(); c = H.chc()  # server died (OOM/limit): restart and continue
                        print(run, tag, setting, "Q2", view, vname, flush=True)
                c.command("system flush logs")
                rows = c.query("select log_comment, read_rows, read_bytes, ProfileEvents['SelectedMarks'], ProfileEvents['SelectedMarksTotal'], query_duration_ms, memory_usage from system.query_log "
                               f"where type='QueryFinish' and startsWith(log_comment, 't2q2_{run}_{tag}_{setting}_') and endsWith(log_comment, '_timed')").result_rows
                for r in rows: append("q2_querylog.csv", dict(**cell, log_comment=r[0], read_rows=r[1], read_bytes=r[2], selected_marks=r[3], selected_marks_total=r[4], duration_ms=r[5], memory_usage=r[6]))
            c.close()
    # static facts once per run
    c = H.chc()
    for r in c.query("select database, table, name, type_full, expr, data_compressed_bytes, data_uncompressed_bytes, marks_bytes from system.data_skipping_indices where database like 't2_%'").result_rows:
        append("index_sizes.csv", dict(run=run, db=r[0], table=r[1], index=r[2], type=r[3], expr=r[4], compressed_B=r[5], uncompressed_B=r[6], marks_B=r[7]))
    for r in c.query("select database, table, sum(bytes_on_disk), sum(data_compressed_bytes), sum(data_uncompressed_bytes), sum(rows), sum(marks), count() from system.parts where active and database like 't2_%' group by database, table").result_rows:
        append("table_sizes.csv", dict(run=run, db=r[0], table=r[1], bytes_on_disk=r[2], compressed_B=r[3], uncompressed_B=r[4], rows=r[5], marks=r[6], parts=r[7]))
    c.close()
    append("runs.csv", dict(run=run, event="done", seconds="", loadavg1=round(os.getloadavg()[0], 2), time=time.strftime("%F %T"), version="", pid=""))
if __name__ == "__main__":
    main()
