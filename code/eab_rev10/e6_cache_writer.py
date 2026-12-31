"""E6(a): retained-content writer class test. One pass over the request view in REAL arrival order; every request body is compressed as an independent zstd frame (level 3, window 2^27) whose dictionary is the body of the
SAME session's previous request if that body is still in an LRU cache of capacity M bytes (raw-content dictionary, functionally refPrefix), otherwise the frame has no dictionary. The cache holds at most M bytes of request bodies
(plus Python object overhead; the state is measured as the peak of the sum of cached body lengths, not process RSS). Output = sum of frame sizes. M in {2, 8, 32, 128, 512} MiB, plus 'unbounded' (every session's last request kept).
This is the class R(M) of (internal design note, not published) (no read-back, no rewrite). Frames are NOT queryable by themselves (no key, no index): the byte count is a lower-effort archive, not a store.
Verification: the first 300 frames of every cell (and every 500th) are decompressed with the same dictionary and compared with the original body.
Output: <RES>/e6/e6_cache_writer.csv (tag, M_MiB, bytes, cached_peak_B, hits, misses, verified, seconds). Bytes only; seconds informational.
usage: python -I e6_cache_writer.py <tag>[,..] [--Ms 2,8,32,128,512,0]"""
import os, sys, argparse, collections, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common10 import *
ap = argparse.ArgumentParser(); ap.add_argument("tags"); ap.add_argument("--Ms", default="2,8,32,128,512,0"); ap.add_argument("--out", default="e6"); a = ap.parse_args()
import numpy as np, zstandard as zstd
OUT = os.path.join(RES, a.out); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, "e6_cache_writer.csv")
P = zstd.ZstdCompressionParameters.from_level(3, window_log=27, enable_ldm=0)
for tag in a.tags.split(","):
    W = Win(tag, orders=("real",)); ws = W.ws; perm = W.orders["real"][0]; body = ws.api.column("body"); sess = ws.req_sess
    for M in [float(x) for x in a.Ms.split(",")]:
        if (tag, str(int(M)) if M == int(M) else str(M)) in done_keys(CSV, ["tag", "M_MiB"]): continue
        cap = int(M * MIB) if M > 0 else 1 << 62
        cache = collections.OrderedDict(); used = 0; peak = 0; tot = 0; hits = misses = 0; ok = True; t0 = time.time()
        cp_plain = zstd.ZstdCompressor(compression_params=P); n = 0
        for r in perm.tolist():
            b = body[r].as_py().encode("utf-8"); s_ = int(sess[r]); prev = cache.pop(s_, None)
            if prev is not None:
                used -= len(prev); frame = zstd.ZstdCompressor(compression_params=P, dict_data=zstd.ZstdCompressionDict(prev, dict_type=zstd.DICT_TYPE_RAWCONTENT)).compress(b); hits += 1
            else: frame = cp_plain.compress(b); misses += 1
            tot += len(frame)
            if n < 300 or n % 500 == 0:
                d = zstd.ZstdDecompressor(dict_data=zstd.ZstdCompressionDict(prev, dict_type=zstd.DICT_TYPE_RAWCONTENT)) if prev is not None else zstd.ZstdDecompressor()
                ok &= d.decompress(frame, max_output_size=len(b) + 1) == b
            n += 1
            cache[s_] = b; used += len(b)
            while used > cap and cache: _, ev = cache.popitem(last=False); used -= len(ev)
            peak = max(peak, used)
        append_csv(CSV, dict(tag=tag, M_MiB=int(M) if M == int(M) else M, bytes=tot, cached_peak_B=peak, hits=hits, misses=misses, requests=len(perm), uncompressed_B=int(ws.body_len.sum()), verified=int(ok), seconds=round(time.time() - t0, 1), loadavg=round(loadavg()[0], 2)))
        log(tag, M, tot, peak, hits, misses, int(ok))
print("DONE", a.tags, flush=True)
