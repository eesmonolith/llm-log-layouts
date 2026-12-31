"""Diagnosis of the zstd --long=27 anomaly (design_draft3 'unverified anomaly'): SWE-rebench 3 GB at N=100 stores 23.76 MB with --long=27
(window 128 MiB) although every copy lies inside 128 MiB (scope_direct inscope_z128M = 1.0), against 13.1 MB with --long=31 and 12.0 MB at N=1.
Rebuilds the exact appended API stream of run_arrival (same perm, same JSONL lines) once into a scratch file and compresses it with level 3,
window_log 27 and different long-distance-matching parameters (python-zstandard = libzstd 1.5.7).
usage: ldm_diag.py <workload> <tag> <N> [variant,...]    -> results/eab/rev4/ldm_diag.csv"""
import csv, json, os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, pyarrow as pa, zstandard as zstd
from eab_arrival import core as C
from eab.common import ROOT
w, tag, N = sys.argv[1], sys.argv[2], int(sys.argv[3])
ws = C.WS(w, tag)
perm, _, active = C.arrival_order(ws.n_req, N)
scratch = os.path.join(C.PROCESSED, "arrival_tmp", f"ldm_{w}_{tag}_{N}.jsonl"); os.makedirs(os.path.dirname(scratch), exist_ok=True)
sid, body = ws.api.column("sid"), ws.api.column("body")
parts = ws.partitions(perm, 16 << 20)
with open(scratch, "wb") as fh:
    for a, b in parts:
        idx = pa.array(perm[a:b]); sids = sid.take(idx).to_pylist(); turns = ws.req_turn[perm[a:b]].tolist(); bodies = body.take(idx).to_pylist()
        fh.write("".join('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(s, ensure_ascii=False), t, x) for s, t, x in zip(sids, turns, bodies)).encode("utf-8"))
raw = os.path.getsize(scratch)
print("stream", raw, "bytes, parts", len(parts), flush=True)
V = {**{f"lvl{l}_w{w_}": dict(level=l, window_log=w_, enable_ldm=True) for l in (1, 6, 9) for w_ in (27, 31)},
     "default28": dict(window_log=28, enable_ldm=True), "default29": dict(window_log=29, enable_ldm=True), "default30": dict(window_log=30, enable_ldm=True),
     "hash27_w27_rate4": dict(window_log=27, enable_ldm=True, ldm_hash_log=27, ldm_hash_rate_log=4),
     "hash25_w31": dict(window_log=31, enable_ldm=True, ldm_hash_log=25),
     "hash20_w31": dict(window_log=31, enable_ldm=True, ldm_hash_log=20),
     "default27": dict(window_log=27, enable_ldm=True),
     "noldm27": dict(window_log=27, enable_ldm=False),
     "default31": dict(window_log=31, enable_ldm=True),
     "hash22": dict(window_log=27, enable_ldm=True, ldm_hash_log=22),
     "hash24": dict(window_log=27, enable_ldm=True, ldm_hash_log=24),
     "hash26": dict(window_log=27, enable_ldm=True, ldm_hash_log=26),
     "hash24_min32": dict(window_log=27, enable_ldm=True, ldm_hash_log=24, ldm_min_match=32),
     "hash24_bucket6": dict(window_log=27, enable_ldm=True, ldm_hash_log=24, ldm_bucket_size_log=6),
     "hash24_rate0": dict(window_log=27, enable_ldm=True, ldm_hash_log=24, ldm_hash_rate_log=0),
     "hash26_rate0_bucket6": dict(window_log=27, enable_ldm=True, ldm_hash_log=26, ldm_hash_rate_log=0, ldm_bucket_size_log=6),
     "min16_hash24": dict(window_log=27, enable_ldm=True, ldm_hash_log=24, ldm_min_match=16)}
names = sys.argv[4].split(",") if len(sys.argv) > 4 else list(V)
out = os.path.join(ROOT, "results", "eab", "rev4", "ldm_diag.csv")
FR = {"frame_oneshot27": ("oneshot", 0), "frame_chunk16M_noflush27": ("stream", 16 << 20), "frame_chunk1M_noflush27": ("stream", 1 << 20), "frame_chunk16M_flush27": ("streamflush", 16 << 20)}
for n in names:
    t0 = time.time()
    if n in FR:
        V[n] = dict(window_log=27, enable_ldm=True)
    kw = dict(V[n]); lv = kw.pop("level", 3)
    p = zstd.ZstdCompressionParameters.from_level(lv, **kw)
    if n in FR:
        mode, ch = FR[n]
        if mode == "oneshot":
            tot = len(zstd.ZstdCompressor(compression_params=p).compress(open(scratch, "rb").read()))
        else:
            c = zstd.ZstdCompressor(compression_params=p).compressobj(); tot = 0
            with open(scratch, "rb") as fh:
                while True:
                    b = fh.read(ch)
                    if not b: break
                    tot += len(c.compress(b))
                    if mode == "streamflush": tot += len(c.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK))
            tot += len(c.flush())
        row = dict(workload=w, tag=tag, N=N, variant=n, params=json.dumps(V[n]), raw_bytes=raw, stored_bytes=tot, seconds=round(time.time() - t0, 1), ldm_hash_log_effective="", ldm_min_match_eff="", ldm_bucket_size_log_eff="", ldm_hash_rate_log_eff="")
        new = not os.path.exists(out)
        with open(out, "a", newline="") as fh:
            wr = csv.DictWriter(fh, list(row.keys()))
            if new: wr.writeheader()
            wr.writerow(row)
        print(n, tot, row["seconds"], "s", flush=True)
        continue
    c = zstd.ZstdCompressor(compression_params=p).compressobj(); tot = 0
    with open(scratch, "rb") as fh:
        while True:
            b = fh.read(16 << 20)
            if not b: break
            tot += len(c.compress(b)); tot += len(c.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK))
    tot += len(c.flush())
    row = dict(workload=w, tag=tag, N=N, variant=n, params=json.dumps(V[n]), raw_bytes=raw, stored_bytes=tot, seconds=round(time.time() - t0, 1),
               ldm_hash_log_effective=p.ldm_hash_log, ldm_min_match_eff=p.ldm_min_match, ldm_bucket_size_log_eff=p.ldm_bucket_size_log, ldm_hash_rate_log_eff=p.ldm_hash_rate_log)
    new = not os.path.exists(out)
    with open(out, "a", newline="") as fh:
        wr = csv.DictWriter(fh, list(row.keys()))
        if new: wr.writeheader()
        wr.writerow(row)
    print(n, tot, row["seconds"], "s", {k: v for k, v in row.items() if "eff" in k}, flush=True)
os.remove(scratch)
