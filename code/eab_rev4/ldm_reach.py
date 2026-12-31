"""Controlled test of the reach of zstd level 3 with LDM: a random 1 MiB block B, F bytes of random filler, then B again. If the second copy is found the
stored size is ~ |B| + F, else |B| + F + |B|. Window_log 27 / 28 / 31, appended-stream framing identical to the pipeline (16 MiB writes + block flush).
Output results/eab/rev4/ldm_reach.csv (reach = largest F whose copy is found)."""
import csv, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, zstandard as zstd
from eab.common import ROOT
rng = np.random.default_rng(5)
MIB = 1 << 20
rows = []
for wl, extra in ((27, {}), (28, {}), (31, {}), (27, {"ldm_hash_log": 24}), (27, {"ldm_min_match": 32})):
    for F in (8, 16, 32, 48, 56, 60, 64, 72, 80, 96, 112, 120, 124, 128, 136):
        B = rng.bytes(MIB); fill = rng.bytes(F * MIB)
        p = zstd.ZstdCompressionParameters.from_level(3, window_log=wl, enable_ldm=True, **extra)
        c = zstd.ZstdCompressor(compression_params=p).compressobj(); tot = 0
        data = B + fill + B
        for i in range(0, len(data), 16 * MIB):
            tot += len(c.compress(data[i:i + 16 * MIB])); tot += len(c.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK))
        tot += len(c.flush())
        missed = tot - (MIB + F * MIB)
        rows.append(dict(window_log=wl, params=str(extra), filler_MiB=F, copy_distance_MiB=F + 1, stored=tot, extra_over_ideal_bytes=missed, copy_found=bool(missed < MIB // 4)))
        print(rows[-1], flush=True)
with open(os.path.join(ROOT, "results", "eab", "rev4", "ldm_reach.csv"), "w", newline="") as fh:
    wr = csv.DictWriter(fh, list(rows[0].keys())); wr.writeheader(); wr.writerows(rows)
