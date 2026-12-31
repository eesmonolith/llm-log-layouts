"""rev7 item 5: Parquet files written in arrival order (a file per FILE_MIB of request bodies, 'Parquet 16 MiB') plus periodic SORTED COMPACTION by DuckDB `COPY (SELECT * ... ORDER BY sid, turn) TO ... (zstd)`
every T minutes of ARRIVAL TIME (real span times of the window, calls.parquet). policy full: every compaction rewrites all live files into one sorted file; incremental: only the arrival files written since the last
compaction are merged into one sorted run (older runs untouched). Old files are deleted after the new one is complete (transient = live + new file + DuckDB spill, sampled every 0.1 s by du).
Reports per (T, policy): stored bytes over time (series.csv: one row per file write / compaction end), peak total bytes, bytes at end of stream, final bytes after one last compaction, bytes rewritten, compaction seconds.
References: arrival files never compacted (T=0), bulk (session-grouped) 16 MiB files, one fully sorted file.
usage: python -I code/eab_rev7/run_compaction.py <tag> [--workload exgentic] [--T 10,30,120] [--policies full,incremental] [--file-mib 16]"""
import argparse, csv, os, shutil, sys, threading, time
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
ap = argparse.ArgumentParser(); ap.add_argument("tag"); ap.add_argument("--workload", default="exgentic"); ap.add_argument("--T", default="10,30,120"); ap.add_argument("--policies", default="full,incremental")
ap.add_argument("--file-mib", type=float, default=16.0); ap.add_argument("--order", default="real"); a = ap.parse_args()
LYm, _ = env7.patch()
import numpy as np, pyarrow as pa, pyarrow.parquet as pq, duckdb
from eab_arrival import core as C
from eab_rev4 import realorder as RO
ws = C.WS(a.workload, a.tag)
ts = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64)
perm, tt, act = RO.real_order(ws, ts); bl = ws.body_len[perm]; MiB = 1 << 20; t0s = float(tt[0])
cuts, s0, acc = [], 0, 0
for i, x in enumerate(bl.tolist()):
    acc += x
    if acc >= a.file_mib * MiB: cuts.append((s0, i + 1)); s0, acc = i + 1, 0
if s0 < len(bl): cuts.append((s0, len(bl)))
OUT = os.path.join(env7.OUT, "compaction", f"{a.workload}_{a.tag}"); os.makedirs(OUT, exist_ok=True)
def du(p):
    n = 0
    for r, _, fs in os.walk(p):
        for f in fs:
            try: n += os.path.getsize(os.path.join(r, f))
            except OSError: pass
    return n
def mkcon(tmpd):
    con = duckdb.connect(); con.execute("SET threads=2"); con.execute("SET memory_limit='10GB'"); con.execute(f"SET temp_directory='{tmpd}'"); return con
series, summ = [], []
span_min = (tt[-1] - tt[0]) / 60
print(a.tag, "requests", len(perm), "span min", round(span_min, 1), "arrival files", len(cuts), flush=True)
def run(Tmin, pol):
    base = os.path.join(env7.TMP, f"cmp_{a.tag}_{Tmin}_{pol}"); shutil.rmtree(base, ignore_errors=True)
    live, outd, tmpd = (os.path.join(base, x) for x in ("live", "out", "tmp"))
    for d in (live, outd, tmpd): os.makedirs(d)
    con = mkcon(tmpd); st = dict(files=[], new=[], peak=0, ncomp=0, rew=0, comp_s=0.0, k=0)   # files = all live; new = arrival files since last compaction
    def total(): return du(live) + du(outd) + du(tmpd)
    def rec(ev, tm): series.append(dict(tag=a.tag, T_min=Tmin, policy=pol, event=ev, t_min=round((tm - t0s) / 60, 2), live_bytes=du(live), n_files=len(st["files"]), peak_so_far=st["peak"]))
    def compact(tm):
        src_files = st["files"] if pol == "full" else st["new"]
        if len(src_files) <= 1 and pol == "incremental": st["new"] = []; return
        if len(src_files) <= 1: return
        st["k"] += 1; dst = os.path.join(outd, f"s{st['k']}.parquet"); src = ", ".join(f"'{f}'" for f in src_files)
        stop = threading.Event(); pk = [0]
        def smp():
            while not stop.is_set(): pk[0] = max(pk[0], total()); time.sleep(0.1)
        th = threading.Thread(target=smp, daemon=True); th.start(); t = time.time()
        con.execute(f"COPY (SELECT * FROM read_parquet([{src}]) ORDER BY sid, turn) TO '{dst}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)")
        st["comp_s"] += time.time() - t; stop.set(); th.join(); st["peak"] = max(st["peak"], pk[0], total())
        st["rew"] += os.path.getsize(dst)
        for f in src_files: os.remove(f)
        nf = os.path.join(live, os.path.basename(dst)); shutil.move(dst, nf)
        st["files"] = [f for f in st["files"] if f not in src_files] + [nf]; st["new"] = []; st["ncomp"] += 1; rec("compaction", tm)
    nxt = Tmin * 60.0 if Tmin > 0 else float("inf")
    for n, (i, j) in enumerate(cuts):
        while tt[j - 1] - t0s >= nxt:        # the file n would contain a request after the next trigger: trigger fires at the trigger instant (state = files written before it)
            compact(t0s + nxt); nxt += Tmin * 60.0
        p = os.path.join(live, f"a{n}.parquet"); con.register("x", ws.api.take(pa.array(perm[i:j])))
        con.execute(f"COPY x TO '{p}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '64MB')"); con.unregister("x")
        st["files"].append(p); st["new"].append(p); st["peak"] = max(st["peak"], total()); rec("write", tt[j - 1])
    at_end = du(live); st["peak"] = max(st["peak"], total()); nfiles_end = len(st["files"])
    if pol == "full": compact(tt[-1])
    else:
        # final: one more incremental compaction of the tail, then report; also the cost of a full merge of all runs for reference
        compact(tt[-1])
    final = du(live)
    summ.append(dict(tag=a.tag, T_min=Tmin, policy=pol if Tmin > 0 else "none", span_min=round(span_min, 1), requests=len(perm), logical_bytes=int(bl.sum()), n_arrival_files=len(cuts), compactions=st["ncomp"],
                     files_end_of_stream=nfiles_end, bytes_end_of_stream=at_end, peak_total_bytes=st["peak"], bytes_after_last_compaction=final, bytes_rewritten=st["rew"], compaction_s=round(st["comp_s"], 1),
                     loadavg=round(os.getloadavg()[0], 2)))
    print(summ[-1], flush=True); con.close(); shutil.rmtree(base, ignore_errors=True)
run(0, "full")
for Tm in [int(x) for x in a.T.split(",")]:
    for pol in a.policies.split(","): run(Tm, pol)
# references: bulk 16 MiB files, one fully sorted file
bulk = C.arrival_order(ws.n_req, 1)[0]; base = os.path.join(env7.TMP, f"cmpref_{a.tag}"); shutil.rmtree(base, ignore_errors=True); os.makedirs(base); con = mkcon(base)
bb = ws.body_len[bulk]; tot = 0; s0 = acc = 0
for i, x in enumerate(bb.tolist()):
    acc += x
    if acc >= a.file_mib * MiB or i == len(bb) - 1:
        p = os.path.join(base, "b.parquet"); con.register("x", ws.api.take(pa.array(bulk[s0:i + 1]))); con.execute(f"COPY x TO '{p}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '64MB')"); con.unregister("x"); tot += os.path.getsize(p); s0, acc = i + 1, 0
p = os.path.join(base, "sorted.parquet"); con.register("y", ws.api.take(pa.array(perm))); con.execute(f"COPY (SELECT * FROM y ORDER BY sid, turn) TO '{p}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)"); sorted_b = os.path.getsize(p)
summ.append(dict(tag=a.tag, T_min=-1, policy="ref_bulk_16MiB_files", bytes_after_last_compaction=tot)); summ.append(dict(tag=a.tag, T_min=-1, policy="ref_one_sorted_file", bytes_after_last_compaction=sorted_b))
shutil.rmtree(base, ignore_errors=True)
for name, rows in (("summary.csv", summ), ("series.csv", series)):
    keys = []
    for r in rows:
        for k in r:
            if k not in keys: keys.append(k)
    with open(os.path.join(OUT, name), "w", newline="") as fh:
        w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(rows)
print("DONE")
