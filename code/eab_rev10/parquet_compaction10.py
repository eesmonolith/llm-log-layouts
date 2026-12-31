"""rev10 copy of eab_rev6/parquet_compaction.py with (1) DuckDB memory limit from env DUCK_MEM (default 24GB; rev6 used 4GB and died with an out-of-memory error at 3 GB logical), (2) the sampler thread is a daemon and is stopped in a finally block (the rev6 job stayed alive in futex wait after the exception and blocked the queue for 22 h), (3) an exception ends the interval with an error row instead of the process. Original docstring follows.
W4(d): Parquet files written in arrival order + PERIODIC SORTED COMPACTION with DuckDB (COPY (... ORDER BY sid, turn) TO ... zstd); transient bytes vs compaction interval.
usage: python -I code/eab_rev6/parquet_compaction.py <workload> <tag> <N> <interval_MiB,...> [--file-mib 16] [--out DIR]
  N as in ch_merge_trace.py (slot N, or 0 = real order). Stream = request bodies (api view) in arrival order, cut into files of file-mib MiB of bodies (as the 'Parquet 16 MiB' layout).
  interval_MiB = compaction trigger in MiB of bodies ARRIVED since the previous compaction (stream position, not wall clock; 0 = never compact = the 16 MiB layout).
  A compaction rewrites ALL live files (previous sorted output + newer arrival files) into ONE file sorted by (sid, turn) (full re-sort policy, write amplification reported);
  old files are removed only after the new file is complete, so the transient peak = live + new file + DuckDB spill. A sampler thread measures du of the live dir, the output dir and the DuckDB temp dir every 0.1 s during compaction.
Output: <out>/parquet_compaction.csv one row per interval: files, compactions, bytes at the end of the stream, peak total bytes (live + transient), mean bytes just before a compaction, final bytes after one last compaction,
bytes rewritten, compaction seconds. DuckDB: threads 2, memory_limit 4GB (as eab_arrival.layouts._duck)."""
import argparse, csv, os, shutil, sys, threading, time
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
import numpy as np, pyarrow as pa, duckdb
ap = argparse.ArgumentParser()
ap.add_argument("workload"); ap.add_argument("tag"); ap.add_argument("N", type=int); ap.add_argument("intervals")
ap.add_argument("--file-mib", type=float, default=16.0); ap.add_argument("--out", default=None); ap.add_argument("--limit-requests", type=int, default=0)
a = ap.parse_args()
from eab_arrival import core as C, layouts as LY  # noqa: E402
from eab_rev4 import realorder as RO  # noqa: E402
OUT = a.out or os.path.join(C.ROOT, "results", "eab", "rev6", "parquet_compaction"); os.makedirs(OUT, exist_ok=True)
ws = C.WS(a.workload, a.tag)
perm = RO.real_order(ws)[0] if a.N == 0 else C.arrival_order(ws.n_req, a.N)[0]
if a.limit_requests: perm = perm[:a.limit_requests]
MiB = 1 << 20; bl = ws.body_len[perm]
cuts, s0, acc = [], 0, 0
for i, x in enumerate(bl.tolist()):
    acc += x
    if acc >= a.file_mib * MiB: cuts.append((s0, i + 1)); s0, acc = i + 1, 0
if s0 < len(bl): cuts.append((s0, len(bl)))
def du(p):
    n = 0
    for r, _, fs in os.walk(p):
        for f in fs:
            try: n += os.path.getsize(os.path.join(r, f))
            except OSError: pass
    return n
rows = []
for iv in [float(x) for x in a.intervals.split(",")]:
    base = os.path.join(LY.SCRATCH, f"pqc_{a.workload}_{a.tag}_{a.N}_{int(iv)}"); shutil.rmtree(base, ignore_errors=True)
    live, outd, tmpd = (os.path.join(base, x) for x in ("live", "out", "duck_tmp"))
    for d in (live, outd, tmpd): os.makedirs(d)
    con = duckdb.connect(); con.execute("SET threads=2"); con.execute(f"SET memory_limit='{os.environ.get('DUCK_MEM', '24GB')}'"); con.execute(f"SET temp_directory='{tmpd}'")
    files, since, peak, before, ncomp, rewritten, comp_s, k = [], 0, 0, [], 0, 0, 0.0, 0
    def total(): return du(live) + du(outd) + du(tmpd)
    def compact():
        global ncomp, rewritten, comp_s, k, files, peak
        if len(files) <= 1: return
        k += 1; dst = os.path.join(outd, f"sorted_{k}.parquet"); src = ", ".join(f"'{f}'" for f in files)
        stop = threading.Event(); pk = [0]
        def smp():
            while not stop.is_set(): pk[0] = max(pk[0], total()); time.sleep(0.1)
        th = threading.Thread(target=smp, daemon=True); th.start(); t = time.time()
        before.append(sum(os.path.getsize(f) for f in files))
        try: con.execute(f"COPY (SELECT * FROM read_parquet([{src}]) ORDER BY sid, turn) TO '{dst}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)")
        finally: stop.set(); th.join(timeout=5)
        comp_s += time.time() - t; peak = max(peak, pk[0], total())
        rewritten += os.path.getsize(dst)
        for f in files: os.remove(f)
        nf = os.path.join(live, os.path.basename(dst)); shutil.move(dst, nf); files = [nf]; ncomp += 1
    err = ""
    for n, (i, j) in enumerate(cuts):
        if err: break
        t = ws.api.take(pa.array(perm[i:j])); p = os.path.join(live, f"arr_{n}.parquet")
        con.register("t", t); con.execute(f"COPY t TO '{p}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '64MB')"); con.unregister("t")
        files.append(p); since += int(bl[i:j].sum()); peak = max(peak, total())
        if iv > 0 and since >= iv * MiB:
            try: compact(); since = 0
            except Exception as e: err = repr(e)[:300]; print("COMPACTION FAILED", iv, err, flush=True)
    at_end = du(live); peak = max(peak, total())
    if not err:
        try: compact()
        except Exception as e: err = repr(e)[:300]; print("FINAL COMPACTION FAILED", iv, err, flush=True)
    final = du(live)
    rows.append(dict(workload=a.workload, tag=a.tag, N=a.N, interval_MiB=iv, file_MiB=a.file_mib, requests=len(perm), logical_bytes=int(bl.sum()), n_arrival_files=len(cuts),
                     compactions=ncomp, bytes_end_of_stream=at_end, peak_total_bytes=peak, mean_bytes_before_compaction=int(np.mean(before)) if before else "",
                     bytes_after_last_compaction=final, bytes_rewritten=rewritten, compaction_s=round(comp_s, 1), duckdb_memory_limit=os.environ.get('DUCK_MEM', '24GB'), duckdb_threads=2, error=err, loadavg=round(os.getloadavg()[0], 2)))
    print(rows[-1], flush=True); con.close(); shutil.rmtree(base, ignore_errors=True)
    if err: pass
p = os.path.join(OUT, "parquet_compaction.csv"); new = not os.path.exists(p)
with open(p, "a", newline="") as fh:
    w = csv.DictWriter(fh, list(rows[0]))
    if new: w.writeheader()
    w.writerows(rows)
