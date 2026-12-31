"""Codec-scope sweeps other than ClickHouse (bytes only).

  stream   zstd stream files as in code/eab/systems/zfile.py: level {3,19} x window_log {17..31}, LDM on
           (plus LDM off at level 3 for window_log {21,27,31}); views api (api_jsonl) and norm (norm_jsonl
           messages stream + requests stream).
  zblock   the api_col / norm_col byte streams (PLAIN-like: 4-byte length + value) cut into independent fixed
           blocks of B bytes, each compressed with ZstdCompressor(level).compress (ideal block scope).
  value    one value = one compression unit (PostgreSQL-TOAST-like): every API body / message content compressed
           on its own with lz4 (PG lz4 = LZ4_compress_default) and zstd-3; values <= 2032 B stay raw (TOAST
           threshold), a compressed value is kept only if smaller. Heap/TOAST-chunk overhead is NOT included.
           pglz is not reimplemented (PG lz4 vs pglz differ by < 12% on the main configuration).
  parquet  pyarrow writer, API table / normalized tables with the DuckDB column sets, sorted like DuckDB:
           data_page_size sweep (row group = whole file) and row-group-bytes sweep (page = whole column chunk),
           zstd level {3,19}; body/content without dictionary; plus the DuckDB writer with the matrix settings.
Run: python -m eab_model.sweep_misc <kind> [--workloads ..] [--tag smoke] [--jobs N]
"""
from __future__ import annotations

import argparse
import csv
import os
import struct
import sys
import time
from multiprocessing import Pool

import lz4.block
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from eab_model.features import WORKLOADS  # noqa: E402
from eab_model.streams import OUT_PROC, api_jsonl_bytes, load, norm_jsonl_bytes, stage_dir  # noqa: E402

K, M = 1 << 10, 1 << 20


def zlong(buf, level, wlog, ldm=True):
    p = zstd.ZstdCompressionParameters.from_level(level, window_log=wlog, enable_ldm=ldm)
    return len(zstd.ZstdCompressor(compression_params=p).compress(buf))


def do_stream(w, tag, levels=(3, 19)):
    ses = load(stage_dir(w, tag))
    api = api_jsonl_bytes(ses)
    mm, rr = norm_jsonl_bytes(ses)
    del ses
    rows = []
    for lv in levels:
        for wl in (17, 19, 21, 23, 25, 27, 29, 31):
            for view, bufs in (("api", [api]), ("norm", [mm, rr])):
                t0 = time.time()
                b = sum(zlong(x, lv, wl) for x in bufs)
                rows.append(dict(workload=w, tag=tag, family="zstd_stream", view=view, level=lv, ldm=1,
                                 scope_kind="window", scope_bytes=1 << wl, param=f"wlog={wl}", bytes_total=b,
                                 raw_bytes=sum(len(x) for x in bufs), secs=round(time.time() - t0, 1)))
                print(rows[-1], flush=True)
    if 3 in levels:
        for wl in (21, 27, 31):
            for view, bufs in (("api", [api]), ("norm", [mm, rr])):
                b = sum(zlong(x, 3, wl, ldm=False) for x in bufs)
                rows.append(dict(workload=w, tag=tag, family="zstd_stream", view=view, level=3, ldm=0,
                                 scope_kind="window", scope_bytes=1 << wl, param=f"wlog={wl};noldm",
                                 bytes_total=b, raw_bytes=sum(len(x) for x in bufs)))
    return rows


def col_streams(ses):
    """api_col and norm_col PLAIN-like byte streams (sorted as the engines sort)."""
    a, n, x, o = [], [], [], []
    for sid, ms, cs, rq, ex in sorted(ses, key=lambda s: s[0]):
        for r in rq:
            b = ("[" + ",".join(ms[i] for i in r) + "]").encode("utf-8")
            a.append(struct.pack("<I", len(b)) + b)
        for c in cs:
            if c is not None:
                b = c.encode("utf-8")
                n.append(struct.pack("<I", len(b)) + b)
        for c in ex:
            if c is not None:
                b = c.encode("utf-8")
                x.append(struct.pack("<I", len(b)) + b)
        for r in rq:
            o.append(struct.pack("<%di" % len(r), *r))
    return b"".join(a), b"".join(n) + b"".join(x) + b"".join(o)


def zblocks(buf, level, B):
    c = zstd.ZstdCompressor(level=level)
    mv = memoryview(buf)
    return sum(len(c.compress(mv[i:i + B])) for i in range(0, len(buf), B))


def do_zblock(w, tag, levels=(3, 19)):
    ses = load(stage_dir(w, tag), with_extra=True)
    api, norm = col_streams(ses)
    del ses
    rows = []
    for lv in levels:
        for B in (16 * K, 64 * K, 256 * K, 1 * M, 4 * M, 16 * M, 64 * M):
            for view, buf in (("api", api), ("norm", norm)):
                t0 = time.time()
                rows.append(dict(workload=w, tag=tag, family="zstd_block", view=view, level=lv, scope_kind="block",
                                 scope_bytes=B, param=f"B={B}", bytes_total=zblocks(buf, lv, B), raw_bytes=len(buf),
                                 secs=round(time.time() - t0, 1)))
                print(rows[-1], flush=True)
    return rows


TOAST_MIN = 2032


def vcomp(vals, codec):
    tot = 0
    c3 = zstd.ZstdCompressor(level=3)
    for b in vals:
        if len(b) <= TOAST_MIN:
            tot += len(b)
            continue
        x = len(lz4.block.compress(b, store_size=False)) if codec == "lz4" else len(c3.compress(b))
        tot += min(x, len(b))
    return tot


def do_value(w, tag):
    ses = load(stage_dir(w, tag))
    api, cont = [], []
    for sid, ms, cs, rq in ses:
        for r in rq:
            api.append(("[" + ",".join(ms[i] for i in r) + "]").encode("utf-8"))
        cont += [c.encode("utf-8") for c in cs if c is not None]
    rows = []
    for codec in ("lz4", "zstd3"):
        for view, vals in (("api", api), ("norm", cont)):
            rows.append(dict(workload=w, tag=tag, family="value", view=view, level=3 if codec == "zstd3" else 0,
                             scope_kind="value", scope_bytes=float(np.mean([len(v) for v in vals])), param=codec,
                             bytes_total=vcomp(vals, codec), raw_bytes=sum(len(v) for v in vals)))
            print(rows[-1], flush=True)
    return rows


def _tables(d):
    api = pq.read_table(os.path.join(d, "api.parquet")).sort_by([("sid", "ascending"), ("turn", "ascending")])
    msg = pq.read_table(os.path.join(d, "messages.parquet")).sort_by([("sid", "ascending"), ("ord", "ascending")])
    req = pq.read_table(os.path.join(d, "requests.parquet")).sort_by([("sid", "ascending"), ("turn", "ascending")])
    ses = pq.read_table(os.path.join(d, "sessions.parquet"), columns=["sid", "tenant"]).sort_by("sid")
    return api, {"messages": msg, "requests": req, "sessions": ses}


def _write(t, f, level, rg_bytes, page, big_col):
    nb = max(t.nbytes, 1)
    rg_rows = max(1, int(t.num_rows * min(1.0, rg_bytes / nb))) if rg_bytes else t.num_rows
    mean = nb / max(t.num_rows, 1)
    wbs = max(1, min(1024, int(page / mean) // 4)) if page else 1024
    dict_cols = [c for c in t.column_names if c != big_col and pa.types.is_string(t.schema.field(c).type)]
    pq.write_table(t, f, compression="zstd", compression_level=level, row_group_size=rg_rows,
                   data_page_size=page or (1 << 30), write_batch_size=wbs, use_dictionary=dict_cols or False)
    s = os.path.getsize(f)
    os.remove(f)
    return s


def do_parquet(w, tag, levels=(3, 19)):
    d = stage_dir(w, tag)
    api, norm = _tables(d)
    tmp = os.path.join(OUT_PROC, "pq_tmp", f"{w}__{tag}")
    os.makedirs(tmp, exist_ok=True)
    rows = []
    cells = [("page", None, p) for p in (64 * K, 256 * K, 1 * M, 4 * M, 16 * M, 128 * M)]
    cells += [("rowgroup", g, None) for g in (1 * M, 4 * M, 16 * M, 64 * M, 256 * M)]
    for lv in levels:
        for kind, rg, page in cells:
            t0 = time.time()
            ba = _write(api, os.path.join(tmp, "a.parquet"), lv, rg, page, "body")
            bn = sum(_write(t, os.path.join(tmp, f"{k}.parquet"), lv, rg, page, "content")
                     for k, t in norm.items())
            sb = page if kind == "page" else rg
            for view, b in (("api", ba), ("norm", bn)):
                rows.append(dict(workload=w, tag=tag, family="parquet_arrow", view=view, level=lv, scope_kind=kind,
                                 scope_bytes=sb, param=f"{kind}={sb}", bytes_total=b, secs=round(time.time() - t0, 1)))
            print(rows[-2], rows[-1]["bytes_total"], flush=True)
    import duckdb
    con = duckdb.connect()
    con.execute("SET threads=2")
    con.execute("SET memory_limit='4GB'")
    for lv in levels:
        f = os.path.join(tmp, "d.parquet")
        q = lambda sel, rg: con.execute(  # noqa: E731
            f"COPY ({sel}) TO '{f}' (FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL {lv}, ROW_GROUP_SIZE {rg})")
        q(f"SELECT * FROM read_parquet('{os.path.join(d, 'api.parquet')}') ORDER BY sid, turn", 2000)
        ba = os.path.getsize(f)
        bn = 0
        for k, o, rg in (("messages", "sid, ord", 20000), ("requests", "sid, turn", 50000), ("sessions", "sid", 100000)):
            q(f"SELECT * FROM read_parquet('{os.path.join(d, k + '.parquet')}') ORDER BY {o}", rg)
            bn += os.path.getsize(f)
        os.remove(f)
        for view, b in (("api", ba), ("norm", bn)):
            rows.append(dict(workload=w, tag=tag, family="parquet_duckdb", view=view, level=lv, scope_kind="rowgroup_rows",
                             scope_bytes=-1, param="duckdb rg=2000|20000", bytes_total=b))
    os.rmdir(tmp)
    return rows


KINDS = {"stream": do_stream, "zblock": do_zblock, "value": do_value, "parquet": do_parquet}


def _job(a):
    kind, w, tag, levels = a
    try:
        f = KINDS[kind]
        return f(w, tag) if kind == "value" else f(w, tag, levels)
    except Exception as e:  # recorded, never silently dropped
        return [dict(workload=w, tag=tag, family=kind, bytes_total=-1, error=repr(e)[:300])]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("kind", choices=list(KINDS))
    ap.add_argument("--workloads", default=",".join(WORKLOADS))
    ap.add_argument("--tag", default="smoke")
    ap.add_argument("--levels", default="3,19")
    ap.add_argument("--jobs", type=int, default=4)
    a = ap.parse_args()
    levels = tuple(int(x) for x in a.levels.split(","))
    out = os.path.join(OUT_PROC, f"sweep_{a.kind}_{a.tag}_L{'-'.join(map(str, levels))}{os.environ.get('EAB_MODEL_SUFFIX', '')}.csv")
    allrows = []
    with Pool(a.jobs) as p:
        for rows in p.imap_unordered(_job, [(a.kind, w, a.tag, levels) for w in a.workloads.split(",")]):
            allrows += rows
            keys = sorted({k for r in allrows for k in r})
            with open(out, "w", newline="") as fh:
                wr = csv.DictWriter(fh, fieldnames=keys)
                wr.writeheader()
                wr.writerows(allrows)


if __name__ == "__main__":
    main()
