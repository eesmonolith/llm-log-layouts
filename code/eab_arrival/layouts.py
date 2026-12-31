"""Physical layouts under arrival-order ingest (stored bytes only).

zstd stream   one appended stream per file (API: 1 stream; message view: messages stream + requests stream),
              zstd level 3, FLUSH_BLOCK at every partition end (a periodic flush keeps the window), same line formats
              as eab/systems/zfile.py. Windows: default (wlog from level 3, no LDM), long27 and long31 with LDM.
Parquet       time partitions of F bytes of API bodies (hourly files at a fixed rate); every partition is one
              DuckDB COPY (zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES 64MB, preserve_insertion_order=true) per
              table, rows in arrival order.
ClickHouse    the matrix schemas (ZSTD(3) on every column), inserted in small batches (<= 1000 requests and
              <= 4 MiB of API bodies) in arrival order, merges stopped during the load; bytes = sum(bytes_on_disk) of
              active parts before merges, after background merges settled, and after OPTIMIZE FINAL.
              ORDER BY (sid, turn) / (sid, ord) as in the matrix ("sidkey") or by arrival rank ("timekey").
PostgreSQL    the matrix schemas through eab.systems.pg (COPY in arrival order), pg_total_relation_size.
"""
from __future__ import annotations

import json
import math
import os
import shutil
import time

import duckdb
import numpy as np
import pyarrow as pa
import zstandard as zstd

from .core import PROCESSED

SCRATCH = os.path.join(PROCESSED, "arrival_tmp")

ZCFG = {"z3_default": dict(level=3, wlog=None), "z3_long27": dict(level=3, wlog=27), "z3_long31": dict(level=3, wlog=31)}


def _zparams(cfg):
    c = ZCFG[cfg]
    if c["wlog"] is None:
        return zstd.ZstdCompressionParameters.from_level(c["level"])
    return zstd.ZstdCompressionParameters.from_level(c["level"], window_log=c["wlog"], enable_ldm=True)


class _ZS:
    def __init__(self, cfg):
        self.c = zstd.ZstdCompressor(compression_params=_zparams(cfg)).compressobj()
        self.n = 0
        self.raw = 0

    def add(self, b):
        self.raw += len(b)
        self.n += len(self.c.compress(b))

    def flush_block(self):
        self.n += len(self.c.flush(zstd.COMPRESSOBJ_FLUSH_BLOCK))

    def close(self):
        self.n += len(self.c.flush())
        return self.n


def zstd_api(ws, perm, parts, cfgs):
    """-> {cfg: bytes}"""
    zs = {c: _ZS(c) for c in cfgs}
    sid = ws.api.column("sid")
    body = ws.api.column("body")
    for a, b in parts:
        idx = pa.array(perm[a:b])
        sids = sid.take(idx).to_pylist()
        turns = ws.req_turn[perm[a:b]].tolist()
        bodies = body.take(idx).to_pylist()
        buf = "".join('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(s, ensure_ascii=False), t, x)
                      for s, t, x in zip(sids, turns, bodies)).encode("utf-8")
        for z in zs.values():
            z.add(buf)
            z.flush_block()
    return {c: z.close() for c, z in zs.items()}, next(iter(zs.values())).raw


def zstd_norm(ws, perm, parts, msg_order, newc, cfgs):
    """-> ({cfg: (messages_bytes, requests_bytes)}, raw)"""
    mj, _, _ = ws.mj()
    msid = ws.msg.column("sid").to_pylist()
    zm = {c: _ZS(c) for c in cfgs}
    zr = {c: _ZS(c) for c in cfgs}
    rsid = ws.req.column("sid").to_pylist()
    rts = ws.req.column("ts").to_pylist()
    rtok = ws.req.column("tokens").to_pylist()
    cnew = np.concatenate([[0], np.cumsum(newc)])
    for a, b in parts:
        m0, m1 = int(cnew[a]), int(cnew[b])
        lines = []
        for m in msg_order[m0:m1].tolist():
            lines.append('{"sid":%s,"ord":%d,"m":%s}\n' % (json.dumps(msid[m], ensure_ascii=False),
                                                           int(ws.msg_ord[m]), mj[m]))
        bm = "".join(lines).encode("utf-8")
        rl = []
        for r in perm[a:b].tolist():
            rl.append(json.dumps({"sid": rsid[r], "t": int(ws.req_turn[r]), "ts": rts[r], "tok": rtok[r],
                                  "ords": ws.ords[r]}, ensure_ascii=False, separators=(",", ":")) + "\n")
        br = "".join(rl).encode("utf-8")
        for c in cfgs:
            zm[c].add(bm)
            zm[c].flush_block()
            zr[c].add(br)
            zr[c].flush_block()
    return {c: (zm[c].close(), zr[c].close()) for c in cfgs}, next(iter(zm.values())).raw + next(iter(zr.values())).raw


# ---------------------------------------------------------------- Parquet via DuckDB
def _duck():
    con = duckdb.connect()
    con.execute("SET threads=2")
    con.execute("SET memory_limit='4GB'")
    con.execute("SET preserve_insertion_order=true")
    return con


def parquet_sizes(ws, perm, parts, msg_order, newc, tag):
    """-> dict view -> (bytes, n_files)"""
    d = os.path.join(SCRATCH, tag)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    con = _duck()
    cnew = np.concatenate([[0], np.cumsum(newc)])
    sz = {"api": 0, "msg": 0, "req": 0}
    nf = 0
    for i, (a, b) in enumerate(parts):
        m0, m1 = int(cnew[a]), int(cnew[b])
        for name, tbl in (("api", ws.api.take(pa.array(perm[a:b]))), ("msg", ws.msg.take(pa.array(msg_order[m0:m1]))),
                          ("req", ws.req.take(pa.array(perm[a:b])))):
            if tbl.num_rows == 0:
                continue
            p = os.path.join(d, f"{name}_{i}.parquet")
            con.register("t", tbl)
            con.execute(f"COPY t TO '{p}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, "
                        f"ROW_GROUP_SIZE_BYTES '64MB')")
            con.unregister("t")
            sz[name] += os.path.getsize(p)
            os.remove(p)
        nf += 1
    con.close()
    shutil.rmtree(d, ignore_errors=True)
    return {"api": (sz["api"], nf), "norm": (sz["msg"] + sz["req"], nf)}


# ---------------------------------------------------------------- ClickHouse
def ch_client():
    import clickhouse_connect
    return clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default",
                                         send_receive_timeout=7200, compress=False,
                                         settings={"max_memory_usage": 6_000_000_000})


CH_SET = ("old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, "
          "max_cleanup_delay_period = 1")
if os.environ.get("EAB_CH_PARTS_LIMIT"):   # Linux rerun, 30 GB all-days log: the harness stops merges during ingest, ~7,500 inserts exceed the default throw limit of 3000 active parts; raising it changes admission only, not bytes
    CH_SET += f", parts_to_delay_insert = {int(os.environ['EAB_CH_PARTS_LIMIT'])}, parts_to_throw_insert = {int(os.environ['EAB_CH_PARTS_LIMIT'])}"
DB = "eab"


def ch_tables(c, key, view):
    Z = "CODEC(ZSTD(3))"
    if view == "api":
        names = ["arr_api"]
        order = "(sid, turn)" if key == "sidkey" else "(seq)"
        seq = f", seq UInt64 {Z}" if key == "timekey" else ""
        c.command(f"drop table if exists {DB}.arr_api sync")
        c.command(f"""create table {DB}.arr_api (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z},
                      ts Float64 {Z}, tokens Int64 {Z}, body String {Z}{seq}) engine = MergeTree order by {order}
                      SETTINGS {CH_SET}""")
    else:
        names = ["arr_msg", "arr_req"]
        om, orr = ("(sid, ord)", "(sid, turn)") if key == "sidkey" else ("(seq)", "(seq)")
        seq = f", seq UInt64 {Z}" if key == "timekey" else ""
        for t in names:
            c.command(f"drop table if exists {DB}.{t} sync")
        c.command(f"""create table {DB}.arr_msg (sid String {Z}, ord Int32 {Z}, parent Int32 {Z},
                      role LowCardinality(String) {Z}, content Nullable(String) {Z}, tool_name Nullable(String) {Z},
                      tokens Int64 {Z}, ts Float64 {Z}, usr String {Z}, extra Nullable(String) {Z}{seq})
                      engine = MergeTree order by {om} SETTINGS {CH_SET}""")
        c.command(f"""create table {DB}.arr_req (sid String {Z}, turn Int32 {Z}, ts Float64 {Z}, tokens Int64 {Z},
                      ords Array(Int32) {Z}{seq}) engine = MergeTree order by {orr} SETTINGS {CH_SET}""")
    return names


def ch_state(c, names):
    q = ",".join(f"'{n}'" for n in names)
    r = c.query(f"""select sum(bytes_on_disk), count() from system.parts where active and database = '{DB}'
                    and table in ({q})""").result_rows[0]
    return int(r[0] or 0), int(r[1] or 0)


def ch_settle(c, names, timeout=1500):
    t0 = time.time()
    last, stable = None, 0
    while time.time() - t0 < timeout:
        time.sleep(4)
        nm = c.query(f"select count() from system.merges where database = '{DB}'").result_rows[0][0]
        b, p = ch_state(c, names)
        if nm == 0 and (b, p) == last:
            stable += 1
        else:
            stable = 0
        last = (b, p)
        if stable >= 3:
            break
    return time.time() - t0


def ch_run(ws, perm, batches, msg_order, newc, key, view):
    """-> dict(state -> (bytes, parts)), timings"""
    c = ch_client()
    c.command(f"create database if not exists {DB}")
    names = ch_tables(c, key, view)
    for n in names:
        c.command(f"system stop merges {DB}.{n}")
    cnew = np.concatenate([[0], np.cumsum(newc)])
    mseq = np.repeat(np.arange(len(perm), dtype=np.uint64), newc)
    t0 = time.perf_counter()
    for a, b in batches:
        idx = pa.array(perm[a:b])
        if view == "api":
            t = ws.api.take(idx)
            if key == "timekey":
                t = t.append_column("seq", pa.array(np.arange(a, b, dtype=np.uint64)))
            c.insert_arrow(f"{DB}.arr_api", t)
        else:
            m0, m1 = int(cnew[a]), int(cnew[b])
            tm = ws.msg.take(pa.array(msg_order[m0:m1]))
            tm = tm.rename_columns(["usr" if x == "user" else x for x in tm.column_names])
            tr = ws.req.take(idx)
            if key == "timekey":
                tm = tm.append_column("seq", pa.array(mseq[m0:m1]))
                tr = tr.append_column("seq", pa.array(np.arange(a, b, dtype=np.uint64)))
            if tm.num_rows:
                c.insert_arrow(f"{DB}.arr_msg", tm)
            c.insert_arrow(f"{DB}.arr_req", tr)
    ingest = time.perf_counter() - t0
    out = {"premerge": ch_state(c, names)}
    for n in names:
        c.command(f"system start merges {DB}.{n}")
    wait = ch_settle(c, names)
    out["merged"] = ch_state(c, names)
    t1 = time.perf_counter()
    for n in names:
        c.command(f"optimize table {DB}.{n} final")
    opt = time.perf_counter() - t1
    out["final"] = ch_state(c, names)
    for n in names:
        c.command(f"drop table if exists {DB}.{n} sync")
    c.close()
    return out, {"ingest_s": round(ingest, 2), "merge_wait_s": round(wait, 1), "optimize_s": round(opt, 2),
                 "n_inserts": len(batches)}


# ---------------------------------------------------------------- PostgreSQL (matrix classes on a re-ordered staged dir)
def write_arrival_dir(ws, perm, msg_order, tag):
    d = os.path.join(SCRATCH, tag)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    import pyarrow.parquet as pq
    pq.write_table(ws.api.take(pa.array(perm)), os.path.join(d, "api.parquet"), compression="zstd")
    pq.write_table(ws.msg.take(pa.array(msg_order)), os.path.join(d, "messages.parquet"), compression="zstd")
    pq.write_table(ws.req.take(pa.array(perm)), os.path.join(d, "requests.parquet"), compression="zstd")
    pq.write_table(ws.ses, os.path.join(d, "sessions.parquet"), compression="zstd")
    return d


def pg_run(d, codec="pglz"):
    from eab.systems import pg as PG
    out = {}
    a = PG.PGApi(codec)
    a.build(d)
    out["api"] = int(sum(a.nbytes().values()))
    a.drop()
    n = PG.PGNorm(codec)
    n.build(d)
    out["norm"] = int(sum(n.nbytes().values()))
    n.drop()
    return out
