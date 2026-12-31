"""W7 baselines on the request view (rev5): content-defined-chunking dedup (restic/borg style) and zstd --patch-from per-session prefix delta.
usage: python -I code/eab_rev5/baselines_cdc.py <workload> <tag> <order> <cdc|patch> [avg_kib,...] [--limit N]
order: N1 (bulk, sessions contiguous) | N1000 (core.arrival_order, synthetic slot model) | real (requests.parquet ts) .
Stream = the same JSON lines as the zstd stream layout: {"sid":..,"t":..,"messages":<body>}\\n in arrival order (layouts.zstd_api).
CDC: gear-hash chunker of code/k1/cdc.py (min = avg/4, max = 4 avg), identical chunks stored once (blake2b-128 index), every unique chunk
compressed on its own with zstd level 3 (borg/restic compress per chunk); recipe = 16 B digest per chunk occurrence, zstd-3 compressed.
Reported bytes: unique chunks (compressed) + recipe; also the index-free number. Ingest time is the single-process Python time (hash +
chunk + compress), not a tuned implementation.
patch: every request is compressed with the previous request of the same session as a raw-content dictionary (zstd --patch-from semantics,
level 3, window_log 31, LDM off); first request of a session compressed alone. Bytes = sum of outputs (+ 4 B length per frame not counted).
"""
import argparse, csv, json, os, sys, time
from hashlib import blake2b
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
import numpy as np, pyarrow as pa, zstandard as zstd
from eab_arrival import core as C
from k1.cdc import Chunker

ap = argparse.ArgumentParser()
ap.add_argument("workload"); ap.add_argument("tag"); ap.add_argument("order"); ap.add_argument("mode")
ap.add_argument("avgs", nargs="?", default="8,16,64"); ap.add_argument("--limit", type=int, default=None)
ap.add_argument("--out", default=None)
a = ap.parse_args()
ws = C.WS(a.workload, a.tag)
if a.order == "N1": perm = np.arange(ws.api.num_rows)
elif a.order == "N1000": perm = C.arrival_order(ws.n_req, 1000)[0]
else: raise SystemExit("order")
if a.limit: perm = perm[:a.limit]
sid = ws.api.column("sid"); body = ws.api.column("body")
raw_total = int(ws.body_len[perm].sum())

def lines(chunk=2000):
    for i in range(0, len(perm), chunk):
        idx = pa.array(perm[i:i + chunk])
        sids = sid.take(idx).to_pylist(); bodies = body.take(idx).to_pylist()
        turns = ws.req_turn[perm[i:i + chunk]].tolist()
        yield sids, turns, bodies

rows = []
OUT = a.out or os.path.join(C.ROOT, "results", "eab", "rev5", "baselines", "cdc_patch.csv")
os.makedirs(os.path.dirname(OUT), exist_ok=True)

if a.mode == "cdc":
    for avg in [int(x) for x in a.avgs.split(",")]:
        ch = Chunker(min_size=avg * 256, avg_size=avg * 1024, max_size=avg * 4096, window=48)
        cz = zstd.ZstdCompressor(level=3)
        seen = set(); uniq_raw = uniq_c = 0; nocc = 0; recipe = bytearray(); tail = b""
        t0 = time.perf_counter(); n_unique = 0
        def emit(b):
            global uniq_raw, uniq_c, nocc, n_unique
            h = blake2b(b, digest_size=16).digest(); recipe.extend(h); nocc += 1
            if h not in seen:
                seen.add(h); n_unique += 1; uniq_raw += len(b); uniq_c += len(cz.compress(b))
        buf = bytearray()
        PIECE = 64 << 20
        def drain(final):
            global buf
            b = bytes(buf)
            cs = ch.cuts(b)
            prev = 0
            for p in cs: emit(b[prev:p]); prev = p
            if final:
                if prev < len(b): emit(b[prev:])
                buf = bytearray()
            else:
                buf = bytearray(b[prev:])
        for sids, turns, bodies in lines():
            buf.extend("".join('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(s, ensure_ascii=False), t, x) for s, t, x in zip(sids, turns, bodies)).encode("utf-8"))
            if len(buf) >= PIECE + (avg << 12) * 2: drain(False)
        drain(True)
        dt = time.perf_counter() - t0
        rc = len(cz.compress(bytes(recipe)))
        rows.append(dict(workload=a.workload, tag=a.tag, order=a.order, method=f"cdc_avg{avg}KiB_zstd3", raw_bytes=raw_total, chunks=nocc, unique_chunks=n_unique,
                         unique_raw=uniq_raw, unique_compressed=uniq_c, recipe_compressed=rc, bytes_total=uniq_c + rc, ingest_s=dt))
        print(rows[-1], flush=True)
else:
    t0 = time.perf_counter(); prev = {}; tot = 0; n = 0
    for sids, turns, bodies in lines():
        for s, t, x in zip(sids, turns, bodies):
            raw = ('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(s, ensure_ascii=False), t, x)).encode("utf-8")
            p = prev.get(s)
            if p is None:
                tot += len(zstd.ZstdCompressor(level=3).compress(raw))
            else:
                d = zstd.ZstdCompressionDict(p, dict_type=zstd.DICT_TYPE_RAWCONTENT)
                params = zstd.ZstdCompressionParameters.from_level(3, window_log=31, enable_ldm=False)
                tot += len(zstd.ZstdCompressor(compression_params=params, dict_data=d).compress(raw))
            prev[s] = raw; n += 1
    rows.append(dict(workload=a.workload, tag=a.tag, order=a.order, method="zstd3_patchfrom_prev_request", raw_bytes=raw_total, bytes_total=tot, ingest_s=time.perf_counter() - t0,
                     state_peak_note="previous request per session retained (all sessions)"))
    print(rows[-1], flush=True)
new = not os.path.exists(OUT)
keys = list(rows[0].keys())
if not new: keys = next(csv.reader(open(OUT)))
with open(OUT, "a", newline="") as fh:
    w = csv.DictWriter(fh, keys, extrasaction="ignore")
    if new: w.writeheader()
    w.writerows(rows)
