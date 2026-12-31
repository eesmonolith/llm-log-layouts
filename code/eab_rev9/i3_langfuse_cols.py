"""rev9 item 3 (W10, derived from code/eab_rev8/i6_langfuse.py): per-column bytes (system.parts_columns) at premerge/merged/final of the Langfuse tables. rev8 item 6 (W8): the public Langfuse ClickHouse schemas loaded with the agent request view, stored bytes in session (bulk) and real arrival order.
DDL source (not written by us): https://github.com/langfuse/langfuse, commit 7b6e8936cfcb07c2855a075eb2ba673782121c38 (main on 2026-11-02),
packages/shared/clickhouse/migrations/canonical/ (copies under results/eab/rev8/i6_pg_lz4_langfuse/langfuse_ddl/). Two schemas:
  lf_obs    legacy `observations` table = migrations 0002 (CREATE) + 0004 + 0008 + 0025 + 0031 + 0033 + 0037 (the ALTER statements that touch observations): ReplacingMergeTree(event_ts, is_deleted),
            PARTITION BY toYYYYMM(start_time), ORDER BY (project_id, type, toDate(start_time), id); input/output Nullable(String) CODEC(ZSTD(3)).
  lf_events current `events_full` table = migrations 0039 + 0042 (events_full part): ORDER BY (project_id, toStartOfMinute(start_time), xxHash32(trace_id), span_id, start_time), input/output String CODEC(ZSTD(3)),
            text(tokenizer = splitByNonAlpha) skip indexes on lower(input), lower(output), metadata; index_granularity_bytes 64Mi.
  lf_obs_trace  ABLATION, not a Langfuse DDL: lf_obs with ORDER BY (project_id, type, toDate(start_time), trace_id, start_time, id).
Mapping of one logged LLM request to one row (our choice, documented): project_id = tenant, trace_id = sid, id / span_id = blake2b-128 hex of "sid|turn" (random-looking like a UUID), type = 'GENERATION', name = 'llm',
start_time = request time (calls.parquet ts), input = request body (the JSON message list that the request view stores, the model output is its last element), output = '' / NULL, event_ts = start_time, is_deleted = 0; every other column keeps its DDL default.
Server timezone UTC (ch_config8.xml). Loading and states as eab_arrival.layouts.ch_run: batches <= 1000 requests / 4 MiB, merges stopped during the load, then bytes_on_disk of active parts premerge / merged (merges started, settled) / OPTIMIZE FINAL.
Row counts after OPTIMIZE FINAL must equal the number of requests (no ReplacingMergeTree dedup loss). usage: python -I code/eab_rev8/i6_langfuse.py <tag> [--orders bulk,real] [--schemas lf_obs,lf_events,lf_obs_trace]"""
from __future__ import annotations
import argparse, os, sys, re, time, json, hashlib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "eab_rev8"))
from common9 import *
import env9
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--orders", default="bulk,real"); ap.add_argument("--schemas", default="lf_obs,lf_events,lf_obs_trace"); a = ap.parse_args()
LY = env9.patch(); DB = os.environ.get("EAB9_DB", "eab9L"); LY.DB = DB; RES8 = os.path.join(os.path.dirname(RES), "rev8")
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO
DDL = os.path.join(RES8, "i6_pg_lz4_langfuse", "langfuse_ddl", "all")
def clean(sql):
    sql = re.sub(r"\{CLICKHOUSE_CLUSTER_CLAUSE\}|\{CLICKHOUSE_REPLICATION_PREFIX\}|\{CLICKHOUSE_CLUSTERED_ONLY:[^}]*\}|\{CLICKHOUSE_HISTORICAL_FINAL_NEWLINES:\d+\}", "", sql)
    return "\n".join(l for l in sql.split("\n") if not l.strip().startswith("--"))
def stmts(fn, table):
    out = []
    for s in clean(open(os.path.join(DDL, fn)).read()).split(";"):
        s = s.strip()
        if not s: continue
        if re.search(rf"\b(TABLE|TABLE IF NOT EXISTS)\s+{table}\b", s, re.I) and not re.search(r"\b(traces|scores|dataset_run_items\w*|observations_batch_staging|events_core\w*)\b", s.split("\n")[0], re.I): out.append(s)
    return out
def ddl(schema):
    if schema in ("lf_obs", "lf_obs_trace"):
        out = []
        for fn in ["0002_observations", "0004_drop_observations_index", "0008_add_environments_column", "0025_add_observations_metadata_indexes", "0031_add_usage_pricing_tier_columns", "0033_add_tool_call_columns", "0037_add_created_at_indexes"]:
            out += stmts(fn + ".up.sql", "observations")
        if schema == "lf_obs_trace":
            o = out[0]; assert "toDate(start_time),\n    id\n)" in o; out[0] = o.replace("toDate(start_time),\n    id\n)", "toDate(start_time),\n    trace_id,\n    start_time,\n    id\n)")
        return out, "observations"
    out = stmts("0039_create_events_full.up.sql", "events_full") + stmts("0042_add_events_ingestion_attribution_columns.up.sql", "events_full"); return out, "events_full"
def run_schema(schema, order, ws, perm, batches):
    key = (a.tag, schema, order)
    if tuple(map(str, key)) in done_keys(CSV, ["tag", "schema", "order"]): return
    c = LY.ch_client(); c.command(f"create database if not exists {DB}"); stm, tname = ddl(schema)
    c.command(f"drop table if exists {DB}.{tname} sync")
    for s in stm:
        s2 = re.sub(rf"\b(CREATE TABLE(?: IF NOT EXISTS)?|ALTER TABLE)\s+{tname}\b", lambda m: f"{m.group(1)} {DB}.{tname}", s, flags=re.I)
        c.command(s2, settings={"enable_full_text_index": 1} if schema == "lf_events" else None)
    c.command(f"system stop merges {DB}.{tname}")
    sids = ws.api.column("sid"); tenants = ws.api.column("tenant").to_pylist(); n = 0
    t0 = time.perf_counter()
    for x, y in batches:
        rows = perm[x:y]; idx = pa.array(rows); t = ws.api.take(idx); sid = t.column("sid").to_pylist(); turn = t.column("turn").to_pylist()
        hid = [hashlib.blake2b(f"{s}|{u}".encode(), digest_size=16).hexdigest() for s, u in zip(sid, turn)]
        tsms = (TS[rows] * 1000).astype(np.int64); tsus = (TS[rows] * 1e6).astype(np.int64); body = t.column("body")
        if tname == "observations":
            tb = pa.table({"id": pa.array(hid), "trace_id": pa.array(sid), "project_id": pa.array([tenants[r] or "p" for r in rows]), "type": pa.array(["GENERATION"] * len(rows)),
                           "start_time": pa.array(tsms, pa.timestamp("ms", tz="UTC")), "name": pa.array(["llm"] * len(rows)), "input": body, "event_ts": pa.array(tsms, pa.timestamp("ms", tz="UTC")),
                           "is_deleted": pa.array(np.zeros(len(rows), dtype=np.uint8))})
        else:
            tb = pa.table({"project_id": pa.array([tenants[r] or "p" for r in rows]), "trace_id": pa.array(sid), "span_id": pa.array(hid), "start_time": pa.array(tsus, pa.timestamp("us", tz="UTC")),
                           "name": pa.array(["llm"] * len(rows)), "type": pa.array(["GENERATION"] * len(rows)), "session_id": pa.array(sid), "input": body,
                           "event_ts": pa.array(tsus, pa.timestamp("us", tz="UTC")), "is_deleted": pa.array(np.zeros(len(rows), dtype=np.uint8))})
        c.insert_arrow(f"{DB}.{tname}", tb); n += len(rows)
    ing = time.perf_counter() - t0
    def st():
        r = c.query(f"select sum(bytes_on_disk), count(), sum(rows) from system.parts where active and database='{DB}' and table='{tname}'").result_rows[0]; return int(r[0] or 0), int(r[1] or 0), int(r[2] or 0)
    def idxb():
        r = c.query(f"select name, data_compressed_bytes from system.data_skipping_indices where database='{DB}' and table='{tname}'").result_rows; return {x[0]: int(x[1]) for x in r}
    def cols(state):
        codec = {x[0]: x[1] for x in c.query(f"select name, compression_codec from system.columns where database='{DB}' and table='{tname}'").result_rows}
        for r in c.query(f"select column, sum(column_data_compressed_bytes), sum(column_data_uncompressed_bytes), sum(column_bytes_on_disk), any(type), '' from system.parts_columns where active and database='{DB}' and table='{tname}' group by column order by sum(column_bytes_on_disk) desc").result_rows:
            append_csv(COLS, dict(tag=a.tag, schema=schema, order=order, state=state, column=r[0], compressed_B=int(r[1]), uncompressed_B=int(r[2]), bytes_on_disk_B=int(r[3]), type=r[4], codec=codec.get(r[0], '')))
        pr = c.query(f"select sum(bytes_on_disk), sum(data_compressed_bytes), sum(data_uncompressed_bytes), sum(primary_key_bytes_in_memory), sum(marks_bytes), sum(secondary_indices_compressed_bytes), sum(secondary_indices_uncompressed_bytes), sum(rows) from system.parts where active and database='{DB}' and table='{tname}'").result_rows[0]
        append_csv(os.path.join(OUT, "langfuse_parts_totals.csv"), dict(tag=a.tag, schema=schema, order=order, state=state, bytes_on_disk=int(pr[0]), data_compressed=int(pr[1]), data_uncompressed=int(pr[2]), primary_key_mem=int(pr[3]), marks_bytes=int(pr[4]), skipidx_compressed=int(pr[5]), skipidx_uncompressed=int(pr[6]), rows=int(pr[7])))
    res = {"premerge": st()}; cols("premerge"); c.command(f"system start merges {DB}.{tname}"); LY.ch_settle(c, [tname]); res["merged"] = st(); cols("merged"); c.command(f"optimize table {DB}.{tname} final"); res["final"] = st(); cols("final")
    ib = idxb(); sec = sum(ib.values())
    for state, (b, p, rws) in res.items():
        append_csv(CSV, dict(tag=a.tag, schema=schema, order=order, state=state, bytes=b, parts=p, rows_in_parts=rws, rows_inserted=n, skip_index_bytes_final=sec if state == "final" else "", skip_indexes=json.dumps(ib) if state == "final" else "",
                             ingest_s=round(ing, 1), loadavg=round(os.getloadavg()[0], 2), server_tz=c.query("select timezone()").result_rows[0][0]))
    print(a.tag, schema, order, {k: v for k, v in res.items()}, "idx", sec, flush=True)
    c.command(f"drop table if exists {DB}.{tname} sync"); c.close()
OUT = os.path.join(RES, "i3_langfuse"); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, "langfuse_bytes.csv"); COLS = os.path.join(OUT, "langfuse_columns.csv")
ws = C.WS(WINDOWS[a.tag], a.tag)
TS = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
for order in a.orders.split(","):
    perm = RO.real_order(ws, TS)[0] if order == "real" else C.arrival_order(ws.n_req, 1)[0]; batches = ws.batches(perm)
    for schema in a.schemas.split(","): run_schema(schema, order, ws, perm, batches)
print("DONE", a.tag, flush=True)
