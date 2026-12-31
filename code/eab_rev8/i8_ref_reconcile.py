"""rev8 item 8: (a) pre-merge real over merged-FINAL real for ClickHouse session key (both views, all windows; from rev7 matrix_all.csv);
(b) reconcile the zstd default session-order reference of partbuf (13.0 MB on v2d0224) with matrix bulk (14.68 MB): same input bytes, different framing?
Variants all compress the identical JSONL byte stream of the bulk (N=1, session-grouped) order with zstd level 3, default window:
  A matrix  = eab_arrival.layouts.zstd_api (one compress() per 16 MiB time partition + FLUSH_BLOCK at every partition end)
  B partbuf = eab_rev7/partbuf.zstd_partitioned K=1 (compress() per 200-request chunk, one FLUSH_BLOCK at the end)
  C one stream, one compress() per 16 MiB partition, no mid-stream flush
  D chunks of 200 requests + FLUSH_BLOCK at every 16 MiB partition end
  E chunks of 200 requests, no flush (=B), and md5 of the byte stream to prove equal input.
usage: python -I code/eab_rev8/i8_ref_reconcile.py <tag> [...]"""
import os, sys, json, hashlib, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common8 import *
sys.path.insert(0, os.path.join(CODE, "eab_rev7"))
import env8; LY, PG = env8.patch()
import numpy as np, zstandard as zstd, pyarrow as pa
from eab_arrival import core as C
import partbuf as PB
for tag in sys.argv[1:]:
    ws = C.WS(WINDOWS[tag], tag); perm = C.arrival_order(ws.n_req, 1)[0]; parts = ws.partitions(perm, 16 << 20)
    out = {}
    za, raw = LY.zstd_api(ws, perm, parts, ["z3_default"]); out["A_matrix_zstd_api"] = za["z3_default"]
    ll = PB.line_len(ws); fl, _ = PB.write_order(ws, perm, 1, 1 << 62, 0, ll); out["B_partbuf_K1"] = PB.zstd_partitioned(ws, fl, 1, None)
    # byte-stream identity: md5 of the matrix-style stream vs the partbuf-style stream
    h1 = hashlib.md5(); h2 = hashlib.md5(); n1 = n2 = 0
    for a, b in parts:
        buf = PB.lines_of(ws, perm[a:b]); h1.update(buf); n1 += len(buf)
    for p, rows in fl:
        for i in range(0, len(rows), 200):
            buf = PB.lines_of(ws, rows[i:i + 200]); h2.update(buf); n2 += len(buf)
    out["raw_bytes_matrix_style"] = n1; out["raw_bytes_partbuf_style"] = n2; out["same_stream_md5"] = int(h1.hexdigest() == h2.hexdigest()); out["rawbytes_zstd_api"] = raw
    def comp(chunker, flush_at_parts):
        c = zstd.ZstdCompressor(compression_params=zstd.ZstdCompressionParameters.from_level(3)).compressobj(); n = 0
        for a, b in parts:
            rows = perm[a:b]
            for ch in chunker(rows): n += len(c.compress(PB.lines_of(ws, ch)))
            if flush_at_parts: n += len(c.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK))
        return n + len(c.flush())
    out["C_part_chunks_noflush"] = comp(lambda r: [r], False)
    out["D_200req_chunks_flush_each_part"] = comp(lambda r: [r[i:i + 200] for i in range(0, len(r), 200)], True)
    out["E_200req_chunks_noflush"] = comp(lambda r: [r[i:i + 200] for i in range(0, len(r), 200)], False)
    out["F_1req_chunks_noflush"] = comp(lambda r: [r[i:i + 1] for i in range(len(r))], False)
    out["tag"] = tag; out["n_partitions"] = len(parts); out["loadavg"] = round(os.getloadavg()[0], 2); print(json.dumps(out), flush=True)
    append_csv(os.path.join(RES, "i8_spotcheck", "partbuf_ref_reconcile.csv"), out); del ws
