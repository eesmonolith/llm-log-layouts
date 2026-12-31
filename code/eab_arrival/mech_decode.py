"""Why disk vs in-memory streams made no difference: time of the pure zstd decode of a replica of the mono API stream
(level 3, window_log 31 + LDM, lines '{"sid","t","messages"}', session order) next to the file read time, versus the Q2-sub / Q3-role
latencies of rev3/warm_rev3.csv. usage: python -I code/eab_arrival/mech_decode.py swe_rebench full3g_r3 -> mechanism/decode_vs_query.csv"""
import csv
import json
import os
import sys
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival.core import RES, PROCESSED  # noqa: E402


def main():
    w, tag = sys.argv[1], sys.argv[2]
    d = os.path.join(PROCESSED, w, tag)
    api = pq.read_table(os.path.join(d, "api.parquet"), columns=["sid", "turn", "body"])
    sids, turns, bodies = api.column("sid").to_pylist(), api.column("turn").to_pylist(), api.column("body").to_pylist()
    prm = zstd.ZstdCompressionParameters.from_level(3, window_log=31, enable_ldm=True)
    c = zstd.ZstdCompressor(compression_params=prm).compressobj()
    out = []
    raw = 0
    for i in range(0, len(sids), 2000):
        buf = "".join('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(s), t, x) for s, t, x in
                      zip(sids[i:i + 2000], turns[i:i + 2000], bodies[i:i + 2000])).encode("utf-8")
        raw += len(buf)
        out.append(c.compress(buf))
    out.append(c.flush())
    blob = b"".join(out)
    p = os.path.join(PROCESSED, "tmp", f"decode_{w}.zst")
    os.makedirs(os.path.dirname(p), exist_ok=True)
    open(p, "wb").write(blob)
    res = []
    for rep in range(5):
        t0 = time.perf_counter()
        n = 0
        with open(p, "rb") as fh:
            r = zstd.ZstdDecompressor(max_window_size=1 << 31).stream_reader(fh, read_size=1 << 22)
            while True:
                ch = r.read(1 << 22)
                if not ch:
                    break
                n += len(ch)
        res.append(time.perf_counter() - t0)
    t0 = time.perf_counter()
    open(p, "rb").read()
    rd = time.perf_counter() - t0
    os.remove(p)
    row = dict(workload=w, tag=tag, compressed_bytes=len(blob), raw_bytes=raw, decode_only_s_median=float(np.median(res)),
               decode_only_s_all=";".join(f"{x:.3f}" for x in res), file_read_s_warm=rd, decode_MBps=raw / np.median(res) / 1e6)
    pw = os.path.join(RES, "mechanism", "decode_vs_query.csv")
    new = not os.path.exists(pw)
    with open(pw, "a", newline="") as fh:
        wr = csv.DictWriter(fh, list(row.keys()))
        if new:
            wr.writeheader()
        wr.writerow(row)
    print(row)


main()
