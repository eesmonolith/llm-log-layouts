"""rev7 item 6: LogLite-B (PVLDB 18(11) 2025, github.com/benzhaotang/LogLite @68f851ef, byte-stream variant "LogLite-B", the output is also compressed with zstd-3 = "BZ") on the request view
of a staged window, bulk (session-grouped) vs arrival order. Input = the same JSONL request lines as the zstd stream layout (eab_arrival.layouts.zstd_api), cut into chunks of CHUNK_MIB (the tool reads a whole file).
Build: see code/eab_rev7/loglite/BUILD.md (simde instead of AVX intrinsics on arm64; large-line constants HEAD_BIT_LEN 16, ORIGINAL_LENGTH_COUNT 23, MAX_LEN 8e6).
usage: python -I code/eab_rev7/run_loglite.py <workload> <tag> <order: bulk|real|slot<N>> [--view req|msg] [--chunk-mib 256] [--limit-mib 0] [--verify 1]"""
import argparse, csv, os, subprocess, sys, time, shutil
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE); sys.path.insert(0, HERE)
import env7
ap = argparse.ArgumentParser(); ap.add_argument("workload"); ap.add_argument("tag"); ap.add_argument("order"); ap.add_argument("--chunk-mib", type=int, default=256)
ap.add_argument("--view", default="req"); ap.add_argument("--limit-mib", type=int, default=0); ap.add_argument("--verify", type=int, default=1); a = ap.parse_args()
env7.patch()
import numpy as np, pyarrow.parquet as pq, zstandard as zstd
from eab_arrival import core as C
from eab_rev4 import realorder as RO
import partbuf as PB
BIN = os.path.join(env7.R7, "loglite", "Bcap_p", "xorc-cli")
ws = C.WS(a.workload, a.tag)
if a.order == "real":
    ts = np.asarray(pq.read_table(os.path.join(ws.d, "calls.parquet"), columns=["ts"]).column("ts").to_numpy(), dtype=np.float64); perm = RO.real_order(ws, ts)[0]
elif a.order == "bulk": perm = C.arrival_order(ws.n_req, 1)[0]
else: perm = C.arrival_order(ws.n_req, int(a.order[4:]))[0]
D = os.path.join(env7.TMP, f"ll_{a.tag}_{a.order}"); shutil.rmtree(D, ignore_errors=True); os.makedirs(D)
OUT = os.path.join(env7.OUT, "loglite"); os.makedirs(OUT, exist_ok=True); P = os.path.join(OUT, "loglite.csv")
CH = a.chunk_mib << 20; lim = a.limit_mib << 20
zs_def = zstd.ZstdCompressor(compression_params=zstd.ZstdCompressionParameters.from_level(3)).compressobj(); zdef = 0
tot_raw = tot_ll = tot_llz = 0; t_ll = 0.0; n_chunks = 0; ok = None; la0 = os.getloadavg()[0]
cur, cur_n, rows_done = [], 0, 0
def run_chunk(buf, k):
    global tot_ll, tot_llz, t_ll, ok
    fi, fo = os.path.join(D, f"c{k}.txt"), os.path.join(D, f"c{k}.ll"); open(fi, "wb").write(buf)
    t0 = time.time(); r = subprocess.run([BIN, "--compress", "--file-path", fi, "--com-output-path", fo], capture_output=True, text=True); t_ll += time.time() - t0
    if r.returncode != 0 or not os.path.exists(fo): print("LogLite FAILED", r.returncode, r.stderr[:300], r.stdout[-300:]); sys.exit(2)
    n = os.path.getsize(fo); tot_ll += n; tot_llz += len(zstd.ZstdCompressor(level=3).compress(open(fo, "rb").read()))
    if a.verify and k == 0:
        fd = os.path.join(D, "c0.dec"); r2 = subprocess.run([BIN, "--decompress", "--file-path", fo, "--decom-output-path", fd], capture_output=True, text=True)
        ok = os.path.exists(fd) and open(fd, "rb").read() == buf; os.remove(fd) if os.path.exists(fd) else None
    os.remove(fi); os.remove(fo)
def line_blocks():
    if a.view == "req":
        for i in range(0, len(perm), 500): yield "req", PB.lines_of(ws, perm[i:i + 500])
    else:
        import json, alt_views as AV
        for t in AV.build_sess(ws, perm):
            names = t.tbl.column_names; d = t.tbl.to_pydict()
            for i in range(0, t.tbl.num_rows, 2000):
                yield t.name, "".join(json.dumps(dict(zip(names, [d[n][j] for n in names])), ensure_ascii=False, separators=(",", ":")) + "\n" for j in range(i, min(i + 2000, t.tbl.num_rows))).encode("utf-8", "surrogatepass")
cur_name = None
for name, buf in line_blocks():
    if cur_name is not None and name != cur_name and cur:
        run_chunk(b"".join(cur), n_chunks); n_chunks += 1; cur, cur_n = [], 0; zdef += len(zs_def.flush()); zs_def = zstd.ZstdCompressor(compression_params=zstd.ZstdCompressionParameters.from_level(3)).compressobj()
    cur_name = name
    zdef += len(zs_def.compress(buf)); tot_raw += len(buf); cur.append(buf); cur_n += len(buf)
    if cur_n >= CH: run_chunk(b"".join(cur), n_chunks); n_chunks += 1; cur, cur_n = [], 0
    if lim and tot_raw >= lim: break
if cur: run_chunk(b"".join(cur), n_chunks); n_chunks += 1
zdef += len(zs_def.flush())
row = dict(workload=a.workload, tag=a.tag, view=a.view, order=a.order, raw_bytes=tot_raw, chunks=n_chunks, chunk_MiB=a.chunk_mib, loglite_B_bytes=tot_ll, loglite_BZ_bytes=tot_llz, zstd3_default_stream_bytes=zdef,
           loglite_s=round(t_ll, 1), roundtrip_chunk0_ok=ok, limit_MiB=a.limit_mib, loadavg_start=round(la0, 2), loadavg_end=round(os.getloadavg()[0], 2))
new = not os.path.exists(P)
with open(P, "a", newline="") as fh:
    w = csv.DictWriter(fh, list(row))
    if new: w.writeheader()
    w.writerow(row)
print(row)
shutil.rmtree(D, ignore_errors=True)
