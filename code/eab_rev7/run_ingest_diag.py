"""rev7 item 8 (W4): (A) why the Parquet request-view ack median in results/eab/rev5/ingest/ is ~0.0 ms; (B) is ClickHouse 175 req/s (message view) / 384 req/s (request view) a harness limit?
(A) experiments on a staged window (request view, real order): clock resolution; the rev5 Service+ParquetW as is (part_bytes 16 MiB: end_batch writes a file only when 16 MiB of bodies are buffered);
    the same with part_bytes=1 (a durable file per batch); and the ack to durability (time from handling a request to the end of the COPY that wrote the file containing it).
(B) ClickHouse request-view ingest of the first LIMIT requests: harness path (clickhouse_connect HTTP insert_arrow per batch of <=1000 rows/4 MiB, merges stopped as in rev5), the same with merges running,
    clickhouse-client native TCP (`INSERT INTO t FORMAT Parquet`, one process per batch; and one process for the whole stream), and async_insert=1 (wait_for_async_insert=1) with small inserts.
usage: python -I code/eab_rev7/run_ingest_diag.py <tag> [--limit 3000] [--reps 3] [--parts A,B]"""
import argparse, csv, io, json, os, subprocess, sys, time, shutil
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--workload", default="exgentic"); ap.add_argument("--limit", type=int, default=3000); ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--parts", default="A,B"); a = ap.parse_args()
LY, _ = env7.patch()
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
from eab_arrival import core as C
from eab_rev4 import realorder as RO
from eab_rev5 import ingest as IG
IG.SCRATCH = env7.TMP
ws = C.WS(a.workload, a.tag)
ts = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64); perm = RO.real_order(ws, ts)[0][:a.limit]
OUT = os.path.join(env7.OUT, "ingest_diag"); os.makedirs(OUT, exist_ok=True)
rows = []
def emit(**r):
    r.update(tag=a.tag, requests=len(perm), body_MB=round(float(ws.body_len[perm].sum()) / 1e6, 1), loadavg=round(os.getloadavg()[0], 2)); rows.append(r); print(r, flush=True)
def pc(x, q): return round(float(np.percentile(x, q)), 4) if len(x) else None
def chunks(size=2000):
    for i in range(0, len(perm), size):
        t = ws.api.take(pa.array(perm[i:i + size])).to_pydict(); yield list(zip(t["sid"], t["turn"], t["tenant"], t["ts"], t["tokens"], t["body"]))
if "A" in a.parts:
    # clock
    d = [];  t = time.perf_counter()
    for _ in range(200000):
        u = time.perf_counter()
        if u != t: d.append(u - t)
        t = u
    emit(part="A", exp="clock", perf_counter_info=str(time.get_clock_info("perf_counter")), min_nonzero_delta_ns=round(min(d) * 1e9, 1), median_delta_ns=round(float(np.median(d)) * 1e9, 1))
    for rep in range(a.reps):
        for pb, name in ((16 * IG.MIB, "as_is_16MiB_files"), (1, "file_per_batch")):
            w = IG.ParquetW(IG.VIEW_TABLES["req"], pb, f"diag{rep}"); n_files_at = []; ends = []
            orig = w._flush
            def fl(orig=orig, w=w): orig(); ends.append(time.perf_counter())
            w._flush = fl
            svc = IG.Service("req", w, 1000, 4 * IG.MIB); starts = []; first_flush_idx = []
            t0 = time.perf_counter(); n = 0
            for ch in chunks():
                for it in ch:
                    starts.append(time.perf_counter()); svc.handle(*it); n += 1
            svc.flush(); cl = w.close(); wall = time.perf_counter() - t0
            # durable ack: request i is durable at the end of the first _flush call that happened after it was handled
            ends_sorted = np.array(sorted(ends)); st = np.array(starts); idx = np.searchsorted(ends_sorted, st, side="left"); ok = idx < len(ends_sorted)
            dur = (ends_sorted[np.minimum(idx, len(ends_sorted) - 1)] - st)[ok] * 1e3
            emit(part="A", exp="parquet_req_ack", variant=name, rep=rep, n_batches=len(svc.flush_ms), n_file_writes=len(ends), frac_batches_with_write=round(len(ends) / max(1, len(svc.flush_ms)), 3),
                 ack_ms_p50=pc(svc.ack_ms, 50), ack_ms_p95=pc(svc.ack_ms, 95), flush_ms_p50=pc(svc.flush_ms, 50), flush_ms_p95=pc(svc.flush_ms, 95), frac_ack_below_0p1ms=round(float(np.mean(np.array(svc.ack_ms) < 0.1)), 3),
                 durable_ack_ms_p50=pc(dur, 50), durable_ack_ms_p95=pc(dur, 95), handle_us_p50=pc(svc.handle_us, 50), req_per_s=round(n / wall, 1), bytes=cl.get("bytes"))
if "B" in a.parts:
    import clickhouse_connect
    CH_TCP = env7.CH_TCP; DB = "eabdiag"; CHB = ["clickhouse", "client", "--port", str(CH_TCP), "--host", "127.0.0.1"]
    c = clickhouse_connect.get_client(host="127.0.0.1", port=env7.CH_HTTP, username="default", send_receive_timeout=7200, compress=False); c.command(f"create database if not exists {DB}")
    Z = "CODEC(ZSTD(3))"
    def mk(merges_off):
        c.command(f"drop table if exists {DB}.t sync")
        c.command(f"create table {DB}.t (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, tokens Int64 {Z}, body String {Z}) engine = MergeTree order by (sid, turn)")
        if merges_off: c.command(f"system stop merges {DB}.t")
    def nrows(): return int(c.query(f"select count() from {DB}.t").result_rows[0][0])
    def batches(): return ws.batches(perm)       # <=1000 requests / 4 MiB, same as the harness
    for rep in range(a.reps):
        for variant in ("http_arrow_merges_off", "http_arrow_merges_on", "native_parquet_per_batch", "native_parquet_single_stream", "async_insert_http_100rows", "async_insert_http_1000rows"):
            mk(variant == "http_arrow_merges_off")
            lat, enc, t0 = [], 0.0, time.perf_counter()
            if variant.startswith("http_arrow"):
                for (i, j) in batches():
                    tb = ws.api.take(pa.array(perm[i:j])); t1 = time.perf_counter(); c.insert_arrow(f"{DB}.t", tb); lat.append((time.perf_counter() - t1) * 1e3)
            elif variant == "native_parquet_per_batch":
                for (i, j) in batches():
                    te = time.perf_counter(); sink = io.BytesIO(); pq.write_table(ws.api.take(pa.array(perm[i:j])), sink, compression="none"); enc += time.perf_counter() - te
                    t1 = time.perf_counter(); r = subprocess.run(CHB + ["-q", f"INSERT INTO {DB}.t FORMAT Parquet"], input=sink.getvalue(), capture_output=True)
                    assert r.returncode == 0, r.stderr[:300]; lat.append((time.perf_counter() - t1) * 1e3)
            elif variant == "native_parquet_single_stream":
                p = os.path.join(env7.TMP, "diag_all.parquet"); te = time.perf_counter(); pq.write_table(ws.api.take(pa.array(perm)), p, compression="none"); enc += time.perf_counter() - te
                t1 = time.perf_counter(); r = subprocess.run(CHB + ["-q", f"INSERT INTO {DB}.t FORMAT Parquet"], stdin=open(p, "rb"), capture_output=True); assert r.returncode == 0, r.stderr[:300]
                lat.append((time.perf_counter() - t1) * 1e3); os.remove(p)
            else:
                n_per = 100 if variant.endswith("100rows") else 1000
                for i in range(0, len(perm), n_per):
                    tb = ws.api.take(pa.array(perm[i:i + n_per])); t1 = time.perf_counter()
                    c.insert_arrow(f"{DB}.t", tb, settings={"async_insert": 1, "wait_for_async_insert": 1}); lat.append((time.perf_counter() - t1) * 1e3)
            wall = time.perf_counter() - t0
            assert nrows() == len(perm), (variant, nrows(), len(perm))
            emit(part="B", exp="ch_ingest", variant=variant, rep=rep, wall_s=round(wall, 2), client_encode_s=round(enc, 2), req_per_s=round(len(perm) / wall, 1), MB_per_s=round(float(ws.body_len[perm].sum()) / 1e6 / wall, 1),
                 n_inserts=len(lat), insert_ms_p50=pc(lat, 50), insert_ms_p95=pc(lat, 95))
    c.command(f"drop database if exists {DB} sync")
keys = []
for r in rows:
    for k in r:
        if k not in keys: keys.append(k)
with open(os.path.join(OUT, f"ingest_diag_{a.tag}.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(rows)
