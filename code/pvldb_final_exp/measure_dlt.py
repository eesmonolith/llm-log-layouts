"""W8 prefix-delta measurement on ClickHouse. Layout arr_dlt(parent, suffix). Q1 reconstruction by walking parent pointers:
  dlt_iter  : one point lookup (sid, turn) per chain level (depth+1 round trips), client concatenates suffixes root-first.
  dlt_range : one query fetching (turn, parent, suffix) of the session rows with turn <= target, client walks the chain (1 round trip, reads the whole session prefix).
Oracle: canonical bytes of the source request (byte-identical). Q1 targets: the paper's 50 probes (5 reps) AND a depth-stratified set (up to 10 targets per depth bin, 5 reps);
req_py / msg_py are re-measured in the same run on the same targets. Q2: same 9 literals as W10, unindexed, session-set oracle.
Usage: measure_dlt.py --run R --tag TAG --settings Default,B16[,B128]"""
import argparse, json, os, random, time
import pyarrow.parquet as pq, pyarrow.compute as pc
import common_fx as F, typed  # noqa
import measure as M
from eab.systems.base import body_of
H = F.H; F.robust_restart(M)
BINS = {"v2r0421": [0, 1, 2, 4, 8, 12, 16, 20], "ohs21": [0, 1, 5, 10, 25, 50, 75, 99]}
def fetch_dlt(c, db, s, t, lc):
    r = c.query(f"select parent, suffix from {db}.arr_dlt where sid = {{s:String}} and turn = {{t:Int32}}", parameters={"s": s, "t": t}, settings={"log_comment": lc, "use_query_condition_cache": 0}).result_rows
    assert len(r) == 1; return r[0]
def rows_of(suffix): return [(m["role"], m["content"], m["tool_name"], m["tokens"], m["ts"], m["usr"], None) for m in suffix]
def q1_iter(c, db, probe, lc):
    s, t = probe; chain = []
    while t >= 0:
        par, suf = fetch_dlt(c, db, s, t, lc); chain.append(suf); t = par
    return body_of(r for suf in reversed(chain) for r in rows_of(suf))
def q1_range(c, db, probe, lc):
    s, t = probe
    rs = c.query(f"select turn, parent, suffix from {db}.arr_dlt where sid = {{s:String}} and turn <= {{t:Int32}}", parameters={"s": s, "t": t}, settings={"log_comment": lc, "use_query_condition_cache": 0}).result_rows
    by = {r[0]: r for r in rs}; chain = []; cur = t
    while cur >= 0: _, par, suf = by[cur]; chain.append(suf); cur = par
    return body_of(r for suf in reversed(chain) for r in rows_of(suf))
def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--run", type=int, required=True); ap.add_argument("--tag", required=True); ap.add_argument("--settings", default="Default,B16,B128"); ap.add_argument("--reps", type=int, default=5)
    a = ap.parse_args(); run, tag = a.run, a.tag; rnd = random.Random(3000 + run)
    W = H.Win(tag, orders=("real",)); ws = W.ws
    params = json.load(open(ws.d + "/params.json")); probes = [tuple(x) for x in params["q1_probes"][:50]]
    dl = pq.read_table(os.path.join(F.WORK, f"delta_{tag}.parquet")).to_pydict(); depth = {(s, t): d for s, t, d in zip(dl["sid"], dl["turn"], dl["depth"])}
    srng = random.Random(11); strat = []
    for b in BINS[tag]:
        pool = sorted(k for k, d in depth.items() if d == b)
        strat += srng.sample(pool, min(10, len(pool)))
    index = {(s, t): i for i, (s, t) in enumerate(zip(ws.api.column("sid").to_pylist(), ws.req_turn.tolist()))}
    allt = list(dict.fromkeys(probes + strat)); truth = {p: ws.api.column("body")[index[p]].as_py().encode("utf-8") for p in allt}
    mt = pq.read_table(os.path.join(ws.d, "messages.parquet"), columns=["sid", "content"]); pats = json.load(open(os.path.join(F.WORK, f"patterns_{tag}.json"))); lits = []
    for klass in ("rare", "medium", "common"):
        for i, e in enumerate(pats[klass]): lits.append((klass, i, e["pattern"], set(pc.unique(pc.filter(mt.column("sid"), pc.match_substring(mt.column("content"), e["pattern"]))).to_pylist())))
    del mt
    for setting in a.settings.split(","):
        M.restart_server(); c = H.chc(); cell = dict(run=run, tag=tag, setting=setting)
        dd = F.dbn(tag, setting, "dlt"); dr = F.dbn(tag, setting, "req"); dm = F.dbn(tag, setting, "msg")
        if int(c.command(f"select count() from system.tables where database='{dd}'")) == 0: print("no dlt table", dd); continue
        vs = [("dlt_iter", lambda p, lc: q1_iter(c, dd, p, lc)), ("dlt_range", lambda p, lc: q1_range(c, dd, p, lc))]
        if int(c.command(f"select count() from system.tables where database='{dr}'")): vs.append(("req_py", lambda p, lc: M.q1_py(c, dr, "req", p, lc)))
        if int(c.command(f"select count() from system.tables where database='{dm}'")): vs.append(("msg_py", lambda p, lc: M.q1_py(c, dm, "msg", p, lc)))
        rnd.shuffle(vs)
        for name, fn in vs:
            try:
                for p in allt: assert fn(p, "w8v") == truth[p], "Q1 oracle failed"; fn(p, "w8w")
                for i, p in enumerate(allt):
                    for rep in range(a.reps):
                        t0 = time.perf_counter(); got = fn(p, "w8t"); ms = (time.perf_counter() - t0) * 1000; assert got == truth[p]
                        M.append("w8_q1_obs.csv", dict(**cell, variant=name, target_set=("paper50" if p in probes else "") + ("+strat" if p in strat else ""), depth=depth[p], probe=i, rep=rep, wall_ms=round(ms, 4)))
                print(run, tag, setting, "Q1", name, flush=True)
            except Exception as e:
                M.append("w8_errors.csv", dict(**cell, what="q1_" + name, error=type(e).__name__ + ": " + str(e)[:200].replace("\n", " "))); print("FAIL", name, str(e)[:100], flush=True)
                if not H.ch_up(): M.restart_server(); c = H.chc()
        sql = "select distinct sid from @DB@.arr_dlt where arrayExists(m -> position(m.content, {p:String}) > 0, suffix)".replace("@DB@", dd)
        for klass, i, pat, oracle in lits:
            base = {"use_query_condition_cache": 0, "max_execution_time": 300, "max_threads": M.Q2_THREADS, "use_skip_indexes": 0}
            try:
                got = {r[0] for r in c.query(sql, parameters={"p": pat}, settings=base).result_rows}; ok = int(got == oracle)
                for rep in range(a.reps):
                    t0 = time.perf_counter(); got = {r[0] for r in c.query(sql, parameters={"p": pat}, settings=base).result_rows}; ms = (time.perf_counter() - t0) * 1000
                    M.append("w8_q2_obs.csv", dict(**cell, layout="dlt", klass=klass, lit=i, rep=rep, wall_ms=round(ms, 4), result_sessions=len(got), oracle_sessions=len(oracle), equals_oracle=int(got == oracle), verify_equals_oracle=ok))
            except Exception as e: M.append("w8_errors.csv", dict(**cell, what=f"q2_{klass}{i}", error=type(e).__name__ + ": " + str(e)[:200].replace("\n", " ")))
        print(run, tag, setting, "Q2 dlt", flush=True); c.close()
if __name__ == "__main__": main()
