"""rev7 item 3: session-partitioned ingest buffer. Sessions are hashed into K partitions (crc32(sid) mod K). Every partition has a flush buffer of F_b bytes of request lines
(a request is appended to its partition buffer; when the buffer reaches F_b it is flushed) and is compressed separately: one zstd stream per partition (FLUSH_BLOCK at every flush, the window persists)
or one Parquet file per flush (DuckDB COPY, zstd). sort=1 sorts the rows of a flush by (sid, turn) before writing. Request view only (api lines as in eab_arrival.layouts.zstd_api).
write_order() is the single source of truth: stored bytes are measured on exactly this order and the one-pass model computes copy distance within each partition on it."""
from __future__ import annotations
import json, os, shutil, zlib
import numpy as np, pyarrow as pa
import zstandard as zstd
from eab_arrival import layouts as LY

def line_len(ws):
    hs = [len(json.dumps(s, ensure_ascii=False).encode("utf-8")) for s in ws.sids]
    hdr = np.array([len('{"sid":,"t":,"messages":') + hs[s] + len(str(t)) for s, t in zip(ws.req_sess.tolist(), ws.req_turn.tolist())], dtype=np.int64)
    return hdr + ws.body_len + 2        # + '}\n'  (header formula checked against the real line in check_lines)

def part_of(ws, K):
    return np.array([zlib.crc32(s.encode("utf-8")) % K for s in ws.sids], dtype=np.int64)[ws.req_sess]

def write_order(ws, perm, K, Fb, sort, ll, rk=None):
    """-> flushes: list of (partition, np.array of request rows in written order); peak_buffered (max bytes held in all buffers at once)"""
    P = part_of(ws, K)
    buf = [[] for _ in range(K)]; sz = np.zeros(K, dtype=np.int64); flushes = []; peak = 0; cur = 0
    for r in perm.tolist():
        p = int(P[r]); buf[p].append(r); sz[p] += ll[r]; cur += ll[r]
        if cur > peak: peak = cur
        if sz[p] >= Fb:
            flushes.append((p, np.array(buf[p]) if not sort else _sorted(ws, buf[p]))); cur -= sz[p]; buf[p] = []; sz[p] = 0
    for p in range(K):
        if buf[p]: flushes.append((p, np.array(buf[p]) if not sort else _sorted(ws, buf[p])))
    return flushes, peak

def _sorted(ws, rows):
    rows = np.array(rows); return rows[np.lexsort((ws.req_turn[rows], ws.req_sess[rows]))]

def lines_of(ws, rows):
    idx = pa.array(rows)
    sids = ws.api.column("sid").take(idx).to_pylist(); bodies = ws.api.column("body").take(idx).to_pylist(); turns = ws.req_turn[rows].tolist()
    return "".join('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(s, ensure_ascii=False), t, x) for s, t, x in zip(sids, turns, bodies)).encode("utf-8")

def zstd_params(wlog):
    return zstd.ZstdCompressionParameters.from_level(3) if wlog is None else zstd.ZstdCompressionParameters.from_level(3, window_log=wlog)

def zstd_partitioned(ws, flushes, K, wlog):
    """sum over partitions of one zstd stream per partition. -> bytes"""
    by = [[] for _ in range(K)]
    for p, rows in flushes: by[p].append(rows)
    tot = 0
    for p in range(K):
        if not by[p]: continue
        c = zstd.ZstdCompressor(compression_params=zstd_params(wlog)).compressobj(); n = 0
        for rows in by[p]:
            for i in range(0, len(rows), 200): n += len(c.compress(lines_of(ws, rows[i:i + 200])))    # sub-chunks bound memory; same byte stream
            n += len(c.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK))
        n += len(c.flush()); tot += n
    return tot

def parquet_partitioned(ws, flushes, tag):
    d = os.path.join(LY.SCRATCH, tag); shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    con = LY._duck(); tot = 0; p0 = os.path.join(d, "f.parquet")
    for p, rows in flushes:
        con.register("x", ws.api.take(pa.array(rows)))
        con.execute(f"COPY x TO '{p0}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '64MB')")
        con.unregister("x"); tot += os.path.getsize(p0)
    con.close(); shutil.rmtree(d, ignore_errors=True)
    return tot, len(flushes)

def distances(ws, flushes, ll, K):
    """copy distance of request r > 0 (previous request r-1 of the same session): start-to-start offset inside the partition stream (bytes of the lines written to that partition between the start of r-1 and the start of r, plus line r-1)."""
    R = len(ws.ords); pos = np.zeros(R, dtype=np.int64); cum = np.zeros(K, dtype=np.int64)
    for p, rows in flushes:
        for r in rows.tolist(): pos[r] = cum[p]; cum[p] += ll[r]
    r = np.nonzero(ws.req_turn > 0)[0]
    d = pos[r] - pos[r - 1]
    return r, d

def model_ratio(ws, flushes, ll, K, W=2 << 20):
    """one-pass prediction of the stored-byte ratio of this partitioning against the same quantity in bulk (K=1 session-grouped): (U + miss_K R)/(U + miss_1 R), R = bytes of previous request body (capped by current body), U = rest."""
    r, d = distances(ws, flushes, ll, K)
    Rb = np.minimum(ws.body_len[r - 1], ws.body_len[r]).astype(float)
    U = float(ws.body_len.sum()) - Rb.sum()
    # bulk reference: session-grouped lines -> distance = line length of r-1
    d1 = ll[r - 1]
    miss_K = float(Rb[d > W].sum() / Rb.sum()); miss_1 = float(Rb[d1 > W].sum() / Rb.sum())
    return (U + miss_K * Rb.sum()) / (U + miss_1 * Rb.sum()), 1 - miss_K, 1 - miss_1
