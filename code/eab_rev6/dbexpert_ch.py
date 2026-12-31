"""rev6 Task B(2): ClickHouse skip indexes (ngrambf_v1, tokenbf_v1) for Q2-sub on the SWE-rebench 3 GB data, request view vs message view.
usage: python -I code/eab_rev6/dbexpert_ch.py <api|msg> [--reps 10] [--cfgs none,ng4_64K,...]
Tables (message view: content is String, NULL stored as '', because ngram/token bloom indexes reject Nullable; a non-empty pattern cannot match ''): dbx_api (sid, turn, tenant, ts, tokens, body) ORDER BY (sid, turn); dbx_msg (as arr_msg, rev5) ORDER BY (sid, ord); every column CODEC(ZSTD(3)), default
compress block sizes, default index_granularity (8192 rows / 10 MB adaptive); loaded in staged (session-grouped) order, OPTIMIZE FINAL. Indexes are added one at a time
(ADD INDEX ... GRANULARITY 1 + MATERIALIZE INDEX, dropped before the next). Query SQL = rev5 sorted_tuned.py SQL, with position(x, p) > 0 ('pos') or x LIKE '%p%' ('like');
the patterns contain no %, _ or \\ so both mean the same. 1 warm-up + reps timed runs; every result is compared with the oracle before timing.
--qcc 1 enables ClickHouse's query condition cache (default ON in this server version, OFF in the primary runs, see README); --gran N sets index_granularity=N rows (adaptive granularity off).
Output: results/eab/rev6/dbexpert/ch_q2sub.csv (aggregate; qcc=0, default granularity; other variants in ch_q2sub_qcc<q>_g<N>.csv), raw/ch_<view>_<cfg>.json (per-rep latencies)."""
import argparse, json, os, sys, time, re
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
import dbexpert_common as K
import pyarrow.parquet as pq, pyarrow.compute as pc
from eab_arrival import layouts as LY

ap = argparse.ArgumentParser(); ap.add_argument("view"); ap.add_argument("--reps", type=int, default=10); ap.add_argument("--cfgs", default="none,ng3_1M,ng4_64K,ng4_1M,tok_64K,tok_1M")
ap.add_argument("--keep", action="store_true"); ap.add_argument("--qcc", type=int, default=0); ap.add_argument("--gran", type=int, default=0)
a = ap.parse_args()
CFG = {"none": None, "ng3_1M": "ngrambf_v1(3, 1048576, 3, 0)", "ng4_64K": "ngrambf_v1(4, 65536, 3, 0)", "ng4_1M": "ngrambf_v1(4, 1048576, 3, 0)",
       "tok_64K": "tokenbf_v1(65536, 3, 0)", "tok_1M": "tokenbf_v1(1048576, 3, 0)"}
OUTCSV = os.path.join(K.OUT, "ch_q2sub.csv" if (a.qcc == 0 and a.gran == 0) else f"ch_q2sub_qcc{a.qcc}_g{a.gran}.csv")
DB = LY.DB; T = "dbx_api" if a.view == "api" else "dbx_msg"; COL = "body" if a.view == "api" else "content"
c = LY.ch_client(); c.command(f"create database if not exists {DB}")
def q(sql, p=None): return c.query(sql, parameters=p, settings={"max_execution_time": 3600, "max_memory_usage": 14_000_000_000, "use_query_condition_cache": a.qcc}).result_rows
TR = K.truth(); row0 = dict(view=a.view, system="clickhouse", version=q("select version()")[0][0], loadavg_start=round(os.getloadavg()[0], 2), query_condition_cache=a.qcc, index_granularity=a.gran or "default")
Z = "CODEC(ZSTD(3))"; GR = f", index_granularity = {a.gran}, index_granularity_bytes = 0" if a.gran else ""
if a.view == "api":
    c.command(f"drop table if exists {DB}.{T} sync")
    c.command(f"create table {DB}.{T} (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, body String {Z}) engine = MergeTree order by (sid, turn) SETTINGS {LY.CH_SET}{GR}")
    src, bs = "api.parquet", 200
else:
    c.command(f"drop table if exists {DB}.{T} sync")
    c.command(f"""create table {DB}.{T} (sid String {Z}, ord Int32 {Z}, parent Int32 {Z}, role LowCardinality(String) {Z}, content String {Z}, tool_name Nullable(String) {Z},
                  tokens Int64 {Z}, ts Float64 {Z}, usr String {Z}, extra Nullable(String) {Z}) engine = MergeTree order by (sid, ord) SETTINGS {LY.CH_SET}{GR}""")
    src, bs = "messages.parquet", 5000
import pyarrow as pa
t0 = time.time()
for b in pq.ParquetFile(os.path.join(K.D, src)).iter_batches(batch_size=bs):
    tb = pa.Table.from_batches([b])
    if a.view == "msg":
        tb = tb.rename_columns(["usr" if k == "user" else k for k in tb.column_names])
        i = tb.column_names.index("content"); tb = tb.set_column(i, "content", pc.fill_null(tb["content"], ""))   # skip indexes need non-Nullable String; NULL never matches a non-empty pattern
    c.insert_arrow(f"{DB}.{T}", tb)
load_s = time.time() - t0
t1 = time.time(); c.command(f"optimize table {DB}.{T} final"); opt_s = time.time() - t1
def tbytes():
    r = q(f"select sum(data_compressed_bytes), sum(data_uncompressed_bytes), sum(rows), count() from system.parts where active and database='{DB}' and table='{T}'")[0]
    return int(r[0]), int(r[1]), int(r[2]), int(r[3])
cb, ub, nrows, nparts = tbytes()
print(a.view, "loaded", nrows, "rows", cb, "bytes", round(load_s), "s; optimize", round(opt_s), "s", flush=True)

def sql_of(pat, kind):
    if a.view == "api":
        cond = f"position(body, '{pat}') > 0" if kind == "pos" else f"body LIKE '%{pat}%'"
        return f"select distinct sid from {DB}.{T} where {cond} and arrayExists(x -> position(JSONExtractString(x, 'content'), '{pat}') > 0, JSONExtractArrayRaw(body))"
    cond = f"position(content, '{pat}') > 0" if kind == "pos" else f"content LIKE '%{pat}%'"
    return f"select distinct sid from {DB}.{T} where {cond}"

def gran(sql):
    out = [r[0] for r in q("explain indexes = 1 " + sql)]
    txt = "\n".join(out); skip = []
    for m in re.finditer(r"Skip\s+Name: (\S+)(?:.*?)Granules: (\d+)/(\d+)", txt, re.S):
        skip.append((m.group(1), int(m.group(2)), int(m.group(3))))
    pk = re.search(r"PrimaryKey.*?Granules: (\d+)/(\d+)", txt, re.S)
    return skip[-1] if skip else None, (int(pk.group(1)), int(pk.group(2))) if pk else None

rows = []
for cfg in a.cfgs.split(","):
    row = dict(row0, cfg=cfg, index=CFG[cfg] or "", table_compressed_bytes=cb, table_uncompressed_bytes=ub, rows=nrows, load_s=round(load_s, 1), optimize_s=round(opt_s, 1))
    try:
        if CFG[cfg]:
            t2 = time.time()
            c.command(f"alter table {DB}.{T} add index ix {COL} type {CFG[cfg]} granularity 1")
            c.command(f"alter table {DB}.{T} materialize index ix settings mutations_sync = 2")
            row["index_build_s"] = round(time.time() - t2, 1)
            r = q(f"select data_compressed_bytes, data_uncompressed_bytes, marks_bytes from system.data_skipping_indices where database='{DB}' and table='{T}' and name='ix'")[0]
            row.update(index_compressed_bytes=int(r[0]), index_uncompressed_bytes=int(r[1]), index_marks_bytes=int(r[2]))
            row["table_plus_index_bytes"] = tbytes()[0]
        else:
            row["index_build_s"] = 0; row["index_compressed_bytes"] = 0; row["table_plus_index_bytes"] = cb
        raw = {}
        for pk_, pat in K.PATS.items():
            for kind in ("pos", "like"):
                sql = sql_of(pat, kind)
                t3 = time.perf_counter(); got = {r[0] for r in q(sql)}; warm = time.perf_counter() - t3
                ok = (got == TR[pk_]); ts = []
                for _ in range(a.reps):
                    t3 = time.perf_counter(); q(sql); ts.append(time.perf_counter() - t3)
                sk, pkg = gran(sql)
                p = K.pct(ts)
                res = dict(row, pattern=pk_, pattern_sessions=len(TR[pk_]), sql_kind=kind, verified=ok, warmup_ms=round(warm * 1000, 1), n=p["n"], p50_ms=p["p50_ms"], p95_ms=p["p95_ms"],
                           skip_granules_read=sk[1] if sk else "", skip_granules_total=sk[2] if sk else "", loadavg_end=round(os.getloadavg()[0], 2))
                rows.append(res); raw[f"{pk_}_{kind}"] = dict(ts=ts, verified=ok)
                print(a.view, cfg, pk_, kind, "ok" if ok else "MISMATCH", p["p50_ms"], p["p95_ms"], "granules", sk, flush=True)
                K.append_rows(OUTCSV, [res])
        os.makedirs(K.RAW, exist_ok=True); json.dump(raw, open(os.path.join(K.RAW, f"ch_{a.view}_{cfg}_qcc{a.qcc}_g{a.gran}.json"), "w"))
    except Exception as e:
        print("ERROR", cfg, repr(e)[:400], flush=True)
        K.append_rows(OUTCSV, [dict(row, error=repr(e)[:400])])
    finally:
        if CFG[cfg]:
            try: c.command(f"alter table {DB}.{T} drop index ix settings mutations_sync = 2")
            except Exception: pass
if not a.keep: c.command(f"drop table if exists {DB}.{T} sync")
