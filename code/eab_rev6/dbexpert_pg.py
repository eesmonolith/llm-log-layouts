"""rev6 Task B(1): PostgreSQL 16 TOAST codec (pglz vs lz4) and pg_trgm GIN for Q2-sub on SWE-rebench full3g_v2 (3 GB request view vs message view).
usage: python -I code/eab_rev6/dbexpert_pg.py <api|msg> <pglz|lz4> <none|trgm> [--reps 10] [--keep] [--timeout 3000]
Tables/loader = eab.systems.pg (PGApi: api(sid, turn, tenant, ts, tokens, body) PK (sid, turn); PGNorm: messages/requests/sessions, PK + btree(tool_name) + btree(usr)).
Bytes: table_bytes = pg_table_size (heap + TOAST + fsm, no indexes); pk/aux index bytes separately; trgm GIN bytes = pg_relation_size(index).
Queries (oracle-verified before timing; patterns are plain ASCII without % _ \\, inlined as literals so that the planner sees a constant):
  strpos : rev5 SQL (api: strpos(body,p)>0 AND EXISTS(json element content contains p); msg: strpos(content,p)>0)
  like   : same with body/content LIKE '%p%' (usable by the GIN trgm index), planner's choice of plan
  like_forced : like with enable_seqscan = off (only when an index exists)
1 warm-up + reps timed runs. Output: results/eab/rev6/dbexpert/pg_q2sub.csv, raw/pg_<view>_<codec>_<index>.json"""
import argparse, json, os, sys, time, re
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import dbexpert_common as K
import psycopg
from eab.systems import pg as PG

ap = argparse.ArgumentParser(); ap.add_argument("view"); ap.add_argument("codec"); ap.add_argument("index"); ap.add_argument("--reps", type=int, default=10)
ap.add_argument("--keep", action="store_true"); ap.add_argument("--timeout", type=int, default=3000)
a = ap.parse_args()
TR = K.truth()
for p in K.PATS.values(): assert re.fullmatch(r"[A-Za-z ()]+", p)
row0 = dict(view=a.view, system="postgresql", codec=a.codec, index=a.index, loadavg_start=round(os.getloadavg()[0], 2), version=PG.version().split(",")[0])
obj = PG.PGApi(a.codec) if a.view == "api" else PG.PGNorm(a.codec)
x = obj.x
x("set maintenance_work_mem = '4GB'")
b = obj.build(K.D)
tab = obj.t if a.view == "api" else obj.m; col = "body" if a.view == "api" else "content"
row0.update(build_s=round(b["ingest_s"], 1), rows=b["rows"])
sz = lambda sql: int(x(sql)[0][0])
row0["main_table_bytes"] = sz(f"select pg_table_size('{tab}')")
row0["main_table_heap_bytes"] = sz(f"select pg_relation_size('{tab}')")
row0["main_table_toast_bytes"] = row0["main_table_bytes"] - row0["main_table_heap_bytes"]
row0["main_table_indexes_bytes"] = sz(f"select pg_indexes_size('{tab}')")
row0["view_table_bytes"] = sum(sz(f"select pg_table_size('{t}')") for t in obj.tables)        # all tables of the view, no indexes
row0["view_total_bytes_before_trgm"] = sum(sz(f"select pg_total_relation_size('{t}')") for t in obj.tables)
print(row0, flush=True)
rows = []
try:
    if a.index == "trgm":
        x(f"set statement_timeout = {a.timeout * 1000}")
        t0 = time.time()
        x(f"create index dbx_trgm on {tab} using gin ({col} gin_trgm_ops)")
        row0["index_build_s"] = round(time.time() - t0, 1)
        x("set statement_timeout = 0")
        row0["index_bytes"] = sz("select pg_relation_size('dbx_trgm')")
        x(f"analyze {tab}")
    else:
        row0["index_build_s"] = 0; row0["index_bytes"] = 0
    row0["view_total_bytes"] = row0["view_total_bytes_before_trgm"] + row0["index_bytes"]
    def sql_of(pat, kind):
        if a.view == "api":
            cond = f"strpos(body, '{pat}') > 0" if kind == "strpos" else f"body like '%{pat}%'"
            return f"""select distinct sid from {tab} where {cond} and exists
                (select 1 from json_array_elements(replace(body, '\\u0000', '\\ufffd')::json) e where strpos(e->>'content', '{pat}') > 0)"""
        cond = f"strpos(content, '{pat}') > 0" if kind == "strpos" else f"content like '%{pat}%'"
        return f"select distinct sid from {tab} where {cond}"
    kinds = ["strpos", "like"] + (["like_forced"] if a.index == "trgm" else [])
    raw = {}
    for pk_, pat in K.PATS.items():
        for kind in kinds:
            sql = sql_of(pat, kind)
            x("set enable_seqscan = " + ("off" if kind == "like_forced" else "on"))
            plan = "; ".join(r[0].strip() for r in x("explain " + sql) if any(k in r[0] for k in ("Scan", "Gather")))[:200]
            t3 = time.perf_counter(); got = {r[0] for r in x(sql)}; warm = time.perf_counter() - t3
            ok = got == TR[pk_]; ts = []
            for _ in range(a.reps):
                t3 = time.perf_counter(); x(sql); ts.append(time.perf_counter() - t3)
            p = K.pct(ts)
            res = dict(row0, pattern=pk_, pattern_sessions=len(TR[pk_]), sql_kind=kind, verified=ok, warmup_ms=round(warm * 1000, 1), n=p["n"], p50_ms=p["p50_ms"], p95_ms=p["p95_ms"], plan=plan, loadavg_end=round(os.getloadavg()[0], 2))
            rows.append(res); raw[f"{pk_}_{kind}"] = dict(ts=ts, verified=ok, plan=plan)
            print(a.view, a.codec, a.index, pk_, kind, "ok" if ok else "MISMATCH", p["p50_ms"], p["p95_ms"], plan[:90], flush=True)
            K.append_rows(os.path.join(K.OUT, "pg_q2sub.csv"), [res])
    x("set enable_seqscan = on")
    os.makedirs(K.RAW, exist_ok=True); json.dump(raw, open(os.path.join(K.RAW, f"pg_{a.view}_{a.codec}_{a.index}.json"), "w"))
except Exception as e:
    print("ERROR", repr(e)[:500], flush=True)
    K.append_rows(os.path.join(K.OUT, "pg_q2sub.csv"), [dict(row0, error=repr(e)[:500])])
finally:
    if not a.keep:
        try:
            for t in obj.tables: x(f"drop table if exists {t}")
        except Exception as e: print("cleanup failed", e)
