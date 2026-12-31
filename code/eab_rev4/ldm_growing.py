"""Second controlled test (ldm_reach.py tested one isolated copy): a growing request R_t = R_{t-1} + 64 KiB new random bytes is re-sent T=20 times, with F MiB of
random filler (other sessions) between consecutive sends, so that the copy distance is ~ |R_{t-1}| + F and each message has many older copies.
Ideal stored size = 64 KiB * T + F * T (+ first). Reports the bytes lost (stored - ideal) for window_log 27/28/31 at level 3 with LDM.
Output results/eab/rev4/ldm_growing.csv"""
import csv, os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
import numpy as np, zstandard as zstd
from eab.common import ROOT
rng = np.random.default_rng(11); MIB = 1 << 20; NEW = 64 << 10; T = 20
rows = []
for F in (4, 10, 20, 30, 40, 50, 60):
    parts = []; R = b""
    for t in range(T):
        R = R + rng.bytes(NEW); parts += [R, rng.bytes(F * MIB)]
    data = b"".join(parts)
    ideal = T * NEW + T * F * MIB
    for wl in (27, 28, 29, 31):
        p = zstd.ZstdCompressionParameters.from_level(3, window_log=wl, enable_ldm=True)
        c = zstd.ZstdCompressor(compression_params=p).compressobj(); tot = 0
        for i in range(0, len(data), 16 * MIB):
            tot += len(c.compress(data[i:i + 16 * MIB])); tot += len(c.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK))
        tot += len(c.flush())
        rows.append(dict(filler_MiB=F, max_copy_distance_MiB=round(F + T * NEW / MIB, 1), window_log=wl, stored=tot, ideal=ideal, lost_MiB=round((tot - ideal) / MIB, 2),
                         lost_over_resent=round((tot - ideal) / (sum(len(x) for x in parts[::2]) - NEW * T), 4)))
        print(rows[-1], flush=True)
with open(os.path.join(ROOT, "results", "eab", "rev4", "ldm_growing.csv"), "w", newline="") as fh:
    wr = csv.DictWriter(fh, list(rows[0].keys())); wr.writeheader(); wr.writerows(rows)
