"""Add-on A: compression unit (ClickHouse min=max_compress_block_size, Parquet data page size) vs stored bytes and Q1 point-lookup latency,
SWE-rebench 3 GB request view, bulk (N=1) and slot-model N=1000 order.
usage: python -I code/eab_rev5/block_sweep.py ch <order N> <key timekey|sidkey> <codec ZSTD(3)|ZSTD(19)|...> <block_MiB,...> [--probes 100]
       python -I code/eab_rev5/block_sweep.py parquet <order N> <page_MiB,...> [--probes 30]
ClickHouse: table (sid, turn, tenant, ts, tokens, body[, seq]) all columns with the codec, MergeTree ORDER BY seq (timekey = arrival order) or (sid, turn)
(sidkey), SETTINGS min_compress_block_size = max_compress_block_size = B; inserts of <= 1000 requests / 4 MiB in arrival order, merges stopped, then
OPTIMIZE FINAL (one part). Bytes = sum(bytes_on_disk) before and after, body column compressed/uncompressed. Q1 = fetch one request body: WHERE seq = x
(timekey, the request id of an arrival-ordered log) or WHERE sid = .. AND turn = .. (sidkey), 5 warm-up + n probes of the oracle probe list, answers
verified against oracle_v2.json (first 30 probes), warm OS cache, use_uncompressed_cache = 0 (every lookup decompresses its unit).
Parquet: time-partition files of 16 MiB of bodies written with pyarrow (zstd level 3, no dictionary, data_page_size = P, row group = file); Q1 via DuckDB over
all files (row-group min/max pruning on sid, turn). Output CSV under results/eab/rev5/blocks/."""
import argparse, csv, json, os, shutil, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
from eab_arrival import core as C, layouts as LY
from eab import stage as ST
from eab.run2 import oracle_v2, _pct

ap = argparse.ArgumentParser()
ap.add_argument("kind"); ap.add_argument("N", type=int)
ap.add_argument("a3"); ap.add_argument("a4", nargs="?"); ap.add_argument("a5", nargs="?")
ap.add_argument("--probes", type=int, default=100); ap.add_argument("--workload", default="swe_rebench"); ap.add_argument("--tag", default="full3g_v2")
ap.add_argument("--out", default="block_sweep.csv")
a = ap.parse_args()
OUT = os.path.join(C.ROOT, "results", "eab", "rev5", "blocks"); os.makedirs(OUT, exist_ok=True)
d0 = os.path.join(C.PROCESSED, a.workload, a.tag)
params = ST.load_params(d0); exp = oracle_v2(d0, params)
ws = C.WS(a.workload, a.tag)
perm = np.arange(ws.api.num_rows) if a.N == 1 else C.arrival_order(ws.n_req, a.N)[0]
batches = ws.batches(perm)
sid_l = ws.api.column("sid").to_pylist(); turn_l = ws.req_turn
pos = {}
for i, r in enumerate(perm.tolist()): pos[(sid_l[r], int(turn_l[r]))] = i
probes = [tuple(x) for x in params["q1_probes"]][:5 + a.probes]
def write_row(row):
    row['loadavg_end'] = round(os.getloadavg()[0], 2); row['time'] = time.strftime('%H:%M:%S')
    p = os.path.join(OUT, a.out)
    allrows = list(csv.DictReader(open(p))) if os.path.exists(p) else []
    keys = list(allrows[0].keys()) if allrows else []
    for k in row:
        if k not in keys: keys.append(k)
    allrows.append(row)
    with open(p, "w", newline="") as fh:
        w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(allrows)
    print(time.strftime("%H:%M:%S"), {k: (round(v, 3) if isinstance(v, float) else v) for k, v in row.items() if k in ("kind", "key", "codec", "block_MiB", "final_bytes", "premerge_bytes", "q1_p50_ms", "q1_p95_ms", "page_MiB", "bytes", "error")}, flush=True)

if a.kind == "ch":
    key, codec, blocks = a.a3, a.a4, [float(x) for x in a.a5.split(",")]
    c = LY.ch_client(); c.command(f"create database if not exists {LY.DB}")
    for B in blocks:
        Bb = int(B * (1 << 20)); row = dict(kind="ch", workload=a.workload, tag=a.tag, N=a.N, key=key, codec=codec, block_MiB=B)
        t0 = time.time()
        try:
            c.command(f"drop table if exists {LY.DB}.bs_api sync")
            Z = f"CODEC({codec})"
            seq = f", seq UInt64 {Z}" if key == "timekey" else ""
            order = "(seq)" if key == "timekey" else "(sid, turn)"
            c.command(f"""create table {LY.DB}.bs_api (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, body String {Z}{seq})
                          engine = MergeTree order by {order} SETTINGS {LY.CH_SET}, min_compress_block_size = {Bb}, max_compress_block_size = {Bb}""")
            c.command(f"system stop merges {LY.DB}.bs_api")
            for x, y in batches:
                t = ws.api.take(pa.array(perm[x:y]))
                if key == "timekey": t = t.append_column("seq", pa.array(np.arange(x, y, dtype=np.uint64)))
                c.insert_arrow(f"{LY.DB}.bs_api", t)
            row["ingest_s"] = round(time.time() - t0, 1)
            pre = LY.ch_state(c, ["bs_api"]); row["premerge_bytes"], row["premerge_parts"] = pre
            c.command(f"system start merges {LY.DB}.bs_api")
            t1 = time.time(); c.command(f"optimize table {LY.DB}.bs_api final"); row["optimize_s"] = round(time.time() - t1, 1)
            fin = LY.ch_state(c, ["bs_api"]); row["final_bytes"], row["final_parts"] = fin
            col = c.query(f"select sum(data_compressed_bytes), sum(data_uncompressed_bytes) from system.columns where database='{LY.DB}' and table='bs_api' and name='body'").result_rows[0]
            row["body_col_compressed"], row["body_col_uncompressed"] = int(col[0]), int(col[1])
            lat, ok, nver = [], True, 0
            for i, (s, tn) in enumerate(probes):
                q = (f"select body from {LY.DB}.bs_api where seq = {pos[(s, tn)]} settings use_uncompressed_cache = 0" if key == "timekey" else
                     f"select body from {LY.DB}.bs_api where sid = %(s)s and turn = %(t)s settings use_uncompressed_cache = 0")
                t2 = time.perf_counter()
                r = c.query(q, parameters={"s": s, "t": tn}) if key != "timekey" else c.query(q)
                dt = time.perf_counter() - t2
                if i < 30:
                    nver += 1
                    ok &= (r.result_rows[0][0] == exp["q1_pre"][f"{s}\t{tn}"] if isinstance(r.result_rows[0][0], str) else r.result_rows[0][0].decode("utf-8") == exp["q1_pre"][f"{s}\t{tn}"])
                if i >= 5: lat.append(dt)
            p = _pct(lat); row.update(q1_n=p["n"], q1_p50_ms=p["p50_ms"], q1_p95_ms=p["p95_ms"], q1_mean_ms=p["mean_ms"], q1_verified=ok, q1_verified_n=nver)
        except Exception as e:
            row["error"] = f"{type(e).__name__}: {str(e)[:200]}"
        write_row(row)
        try: c.command(f"drop table if exists {LY.DB}.bs_api sync")
        except Exception: pass
else:
    import duckdb
    pages = [float(x) for x in a.a3.split(",")]
    parts = ws.partitions(perm, 16 << 20)
    for P in pages:
        Pb = int(P * (1 << 20)); d = os.path.join(LY.SCRATCH, f"bs_pq_{a.N}_{P}"); shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
        row = dict(kind="parquet", workload=a.workload, tag=a.tag, N=a.N, page_MiB=P, files=len(parts)); t0 = time.time(); tot = 0
        try:
            for i, (x, y) in enumerate(parts):
                t = ws.api.take(pa.array(perm[x:y]))
                fn = os.path.join(d, f"api_{i}.parquet")
                pq.write_table(t, fn, compression="zstd", compression_level=3, use_dictionary=False, data_page_size=Pb, write_batch_size=1, row_group_size=len(t), write_page_index=True)
                tot += os.path.getsize(fn)
            row["bytes"] = tot; row["write_s"] = round(time.time() - t0, 1)
            con = duckdb.connect(); con.execute("SET threads=4")
            lat, ok = [], True
            for i, (s, tn) in enumerate(probes[:5 + a.probes]):
                t2 = time.perf_counter()
                r = con.execute(f"select body from read_parquet('{d}/api_*.parquet') where sid = ? and turn = ?", [s, tn]).fetchall()
                dt = time.perf_counter() - t2
                if i < 10: ok &= (len(r) == 1 and r[0][0] == exp["q1_pre"][f"{s}\t{tn}"])
                if i >= 5: lat.append(dt)
            p = _pct(lat); row.update(q1_n=p["n"], q1_p50_ms=p["p50_ms"], q1_p95_ms=p["p95_ms"], q1_verified=ok)
        except Exception as e:
            row["error"] = f"{type(e).__name__}: {str(e)[:200]}"
        write_row(row); shutil.rmtree(d, ignore_errors=True)
