"""Residual near-duplicate mass across compression blocks (kill rule K-CDC in (internal design note, not published)).

On a staged subset: distinct message contents in staging order (exact duplicates removed, as store B does)
are packed into B-style content blocks of 256 KiB raw (ingest-order placement). Each content is split by
FastCDC (min/avg/max = 256/1024/8192). A content is a *cross-block near-duplicate* if >= 50% of its bytes lie
in chunks that already occurred in an earlier content placed in a different block.
Reported per workload/tag:
  nd_content_frac  bytes of cross-block near-duplicate contents / B unique content bytes
  xblock_chunk_frac bytes of chunks first seen in a different block / B unique content bytes
  inblock_chunk_frac bytes of chunks already seen in the same block (zstd sees these anyway)
usage: python -I code/eabcli.py neardup <workload> <tag> [...]  -> results/eab/neardup.csv (appends/updates)
"""
import csv
import hashlib
import os
import sys
import time

import pyarrow.parquet as pq
from fastcdc import fastcdc

from .common import PROCESSED, RESULTS

BLOCK = 256 << 10


def chunks(b):
    if len(b) <= 512:
        return [b]
    return [b[c.offset:c.offset + c.length] for c in fastcdc(b, min_size=256, avg_size=1024, max_size=8192, fat=False)]


def run(wl, tag):
    d = os.path.join(PROCESSED, wl, tag)
    seen_c, first_blk = set(), {}
    blk, fill = 0, 0
    U = nd = xb = ib = 0
    t0 = time.time()
    pf = pq.ParquetFile(os.path.join(d, "messages.parquet"))
    for b in pf.iter_batches(batch_size=20000, columns=["content"]):
        for c in b.column(0).to_pylist():
            if not c:
                continue
            raw = c.encode("utf-8")
            h = hashlib.blake2b(raw, digest_size=16).digest()
            if h in seen_c:
                continue
            seen_c.add(h)
            if fill + len(raw) > BLOCK and fill > 0:
                blk += 1
                fill = 0
            fill += len(raw)
            U += len(raw)
            x_here = 0
            for ch in chunks(raw):
                k = hashlib.blake2b(ch, digest_size=12).digest()
                fb = first_blk.get(k)
                if fb is None:
                    first_blk[k] = blk
                elif fb != blk:
                    x_here += len(ch)
                else:
                    ib += len(ch)
            xb += x_here
            if x_here >= 0.5 * len(raw):
                nd += len(raw)
    return {"workload": wl, "tag": tag, "unique_content_bytes": U, "blocks": blk + 1,
            "nd_content_frac": round(nd / U, 4) if U else None, "xblock_chunk_frac": round(xb / U, 4) if U else None,
            "inblock_chunk_frac": round(ib / U, 4) if U else None, "seconds": round(time.time() - t0, 1)}


def main():
    args = sys.argv[1:]
    tag = args[-1]
    out = os.path.join(RESULTS, "neardup.csv")
    rows = []
    if os.path.exists(out):
        rows = [r for r in csv.DictReader(open(out))]
    for wl in args[:-1]:
        r = run(wl, tag)
        print(r, flush=True)
        rows = [x for x in rows if not (x["workload"] == wl and x["tag"] == tag)] + [r]
        with open(out, "w", newline="") as fh:
            w = csv.DictWriter(fh, list(r.keys()))
            w.writeheader()
            w.writerows(rows)


if __name__ == "__main__":
    main()
