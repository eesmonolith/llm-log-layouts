"""Minimal ingest service (rev5, review W4). A single-process Python service that receives requests (sid, turn, tenant, ts, tokens,
body = JSON array of messages) in arrival order and writes one layout. It is a measurement harness, not a production gateway.
LIMITS (state in the paper): single thread (GIL), clients are replayed in-process (no network, no concurrency between clients),
JSON parsing and hashing in CPython (blake2b-128), batches are flushed synchronously (the next request is not read while a flush runs,
so flush time shows up as request latency of the batch), PostgreSQL / ClickHouse are local single-node servers on the same laptop.

views
  req      request view: the body is stored as received (one row per request).
  msg      message view, per-session dedup. State per session: dict message-hash -> ord (session message table index) and the previous
           request's hash list / ords list. New messages = hashes not in the session dict; fast path when the new hash list extends the
           previous one. Writes new messages (sid, ord, parent, role, content, tool_name, tokens, ts, usr, extra) + the request index
           (sid, turn, ts, tokens, ords[]).
  msgglob  message view with a cross-session content hash table: content (role, tool_name, content, extra, tokens) is stored once
           globally (content table), the per-session instance row (sid, ord, parent, mid, ts, usr) and the request index stay small.
           Lossless: ts and user are kept per instance.
backends  zstd (stream, level 3, FLUSH_BLOCK per batch), parquet (DuckDB COPY, zstd, one file per 16 MiB of received request bytes),
          ch (ClickHouse MergeTree ZSTD(3), insert per batch; merges stopped during ingest to read premerge bytes, then started; key
          sidkey or timekey), pg (COPY per batch, one transaction per batch, synchronous_commit=off).
latency (all per request, perf_counter, closed loop at maximum rate): handle_us = parse+hash+diff+buffer time; ack_ms = time from the
start of handling until the end of the flush of its batch (includes waiting for the batch to fill at saturation, so it is an upper bound
of the latency a request sees when the arrival rate is below the service rate); flush_ms = per batch flush time.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import time

import numpy as np
import pyarrow as pa

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(HERE)
sys.path.insert(0, CODE)
from eab.common import PROCESSED  # noqa: E402
from k1.model import mjson  # noqa: E402
from hashlib import blake2b  # noqa: E402

MIB = 1 << 20
SCRATCH = os.path.join(PROCESSED, "ingest_tmp")
DB = "eab"

# table schemas: name -> (columns [(name, pa type, clickhouse type, pg type)], sidkey order, pg primary key)
S, I32, I64, F64, LI = pa.string(), pa.int32(), pa.int64(), pa.float64(), pa.list_(pa.int32())
TABLES = {
    "api": ([("sid", S, "String", "text"), ("turn", I32, "Int32", "int"), ("tenant", S, "Nullable(String)", "text"), ("ts", F64, "Float64", "float8"),
             ("tokens", I64, "Int64", "int8"), ("body", S, "String", "text")], "(sid, turn)", "(sid, turn)"),
    "messages": ([("sid", S, "String", "text"), ("ord", I32, "Int32", "int"), ("parent", I32, "Int32", "int"), ("role", S, "LowCardinality(String)", "text"),
                  ("content", S, "Nullable(String)", "text"), ("tool_name", S, "Nullable(String)", "text"), ("tokens", I64, "Int64", "int8"),
                  ("ts", F64, "Float64", "float8"), ("usr", S, "String", "text"), ("extra", S, "Nullable(String)", "text")], "(sid, ord)", "(sid, ord)"),
    "requests": ([("sid", S, "String", "text"), ("turn", I32, "Int32", "int"), ("ts", F64, "Float64", "float8"), ("tokens", I64, "Int64", "int8"),
                  ("ords", LI, "Array(Int32)", "int[]")], "(sid, turn)", "(sid, turn)"),
    "content": ([("mid", I64, "Int64", "int8"), ("role", S, "LowCardinality(String)", "text"), ("content", S, "Nullable(String)", "text"),
                 ("tool_name", S, "Nullable(String)", "text"), ("tokens", I64, "Int64", "int8"), ("extra", S, "Nullable(String)", "text")], "(mid)", "(mid)"),
    "instances": ([("sid", S, "String", "text"), ("ord", I32, "Int32", "int"), ("parent", I32, "Int32", "int"), ("mid", I64, "Int64", "int8"),
                   ("ts", F64, "Float64", "float8"), ("usr", S, "String", "text")], "(sid, ord)", "(sid, ord)"),
}
VIEW_TABLES = {"req": ["api"], "msg": ["messages", "requests"], "msgglob": ["content", "instances", "requests"]}


def to_arrow(tname, rows):
    cols = TABLES[tname][0]
    return pa.table({c[0]: pa.array([r[i] for r in rows], type=c[1]) for i, c in enumerate(cols)})


# ------------------------------------------------------------------ writers
class ZstdW:
    def __init__(self, tables, cfg="z3_default"):
        from eab_arrival import layouts as LY
        self.z = {t: LY._ZS(cfg) for t in tables}

    def write(self, t, rows):
        if t == "api":
            buf = "".join('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(r[0], ensure_ascii=False), r[1], r[5]) for r in rows)
        elif t == "messages":
            buf = "".join('{"sid":%s,"ord":%d,"m":%s}\n' % (json.dumps(r[0], ensure_ascii=False), r[1], r[10]) for r in rows)
        elif t == "requests":
            buf = "".join(json.dumps({"sid": r[0], "t": r[1], "ts": r[2], "tok": r[3], "ords": r[4]}, ensure_ascii=False, separators=(",", ":")) + "\n" for r in rows)
        else:
            buf = "".join(json.dumps(list(r[:len(TABLES[t][0])]), ensure_ascii=False, separators=(",", ":")) + "\n" for r in rows)
        z = self.z[t]
        z.add(buf.encode("utf-8"))
        z.flush_block()

    def end_batch(self):
        pass

    def close(self):
        return {"bytes": sum(z.close() for z in self.z.values()), "raw": sum(z.raw for z in self.z.values())}


class ParquetW:
    def __init__(self, tables, part_bytes=16 * MIB, tag="x"):
        import duckdb
        self.tables, self.part = tables, part_bytes
        self.d = os.path.join(SCRATCH, "pq_" + tag)
        shutil.rmtree(self.d, ignore_errors=True)
        os.makedirs(self.d)
        self.con = duckdb.connect()
        self.con.execute("SET threads=2")
        self.con.execute("SET memory_limit='4GB'")
        self.con.execute("SET preserve_insertion_order=true")
        self.buf = {t: [] for t in tables}
        self.acc = 0
        self.n = 0
        self.size = 0
        self.nf = 0

    def write(self, t, rows):
        self.buf[t].extend(rows)

    def note_bytes(self, nb):
        self.acc += nb

    def end_batch(self):
        if self.acc >= self.part:
            self._flush()

    def _flush(self):
        for t in self.tables:
            if not self.buf[t]:
                continue
            tbl = to_arrow(t, self.buf[t])
            p = os.path.join(self.d, f"{t}_{self.nf}.parquet")
            self.con.register("tt", tbl)
            self.con.execute(f"COPY tt TO '{p}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '64MB')")
            self.con.unregister("tt")
            self.size += os.path.getsize(p)
            os.remove(p)
            self.buf[t] = []
        self.nf += 1
        self.acc = 0

    def close(self):
        self._flush()
        shutil.rmtree(self.d, ignore_errors=True)
        return {"bytes": self.size, "files": self.nf}


class CHW:
    def __init__(self, tables, key="sidkey", merges_off=True):
        import clickhouse_connect
        self.c = clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default", send_receive_timeout=7200, compress=False,
                                               settings={"max_memory_usage": 6_000_000_000})
        self.c.command(f"create database if not exists {DB}")
        self.tables, self.key, self.seq = tables, key, 0
        Z = "CODEC(ZSTD(3))"
        st = ("old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, max_cleanup_delay_period = 1")
        self.names = []
        for t in tables:
            cols = ", ".join(f"{n} {ct} {Z}" for n, _, ct, _ in TABLES[t][0])
            if key == "timekey":
                cols += f", seq UInt64 {Z}"
            order = TABLES[t][1] if key == "sidkey" else "(seq)"
            self.c.command(f"drop table if exists {DB}.ing_{t} sync")
            self.c.command(f"create table {DB}.ing_{t} ({cols}) engine = MergeTree order by {order} SETTINGS {st}")
            if merges_off:
                self.c.command(f"system stop merges {DB}.ing_{t}")
            self.names.append("ing_" + t)

    def write(self, t, rows):
        tbl = to_arrow(t, rows)
        if self.key == "timekey":
            tbl = tbl.append_column("seq", pa.array(np.arange(self.seq, self.seq + len(rows), dtype=np.uint64)))
            self.seq += len(rows)
        self.c.insert_arrow(f"{DB}.ing_{t}", tbl)

    def end_batch(self):
        pass

    def state(self):
        q = ",".join(f"'{n}'" for n in self.names)
        r = self.c.query(f"select sum(bytes_on_disk), count() from system.parts where active and database='{DB}' and table in ({q})").result_rows[0]
        return int(r[0] or 0), int(r[1] or 0)

    def close(self):
        from eab_arrival import layouts as LY
        out = {"premerge_bytes": self.state()[0], "parts_premerge": self.state()[1]}
        t0 = time.perf_counter()
        for n in self.names:
            self.c.command(f"system start merges {DB}.{n}")
        out["merge_wait_s"] = LY.ch_settle(self.c, self.names)
        out["merged_bytes"], out["parts_merged"] = self.state()
        for n in self.names:
            self.c.command(f"optimize table {DB}.{n} final")
        out["bytes"] = self.state()[0]
        out["merge_total_s"] = time.perf_counter() - t0
        for n in self.names:
            self.c.command(f"drop table if exists {DB}.{n} sync")
        return out


class PGW:
    def __init__(self, tables, tag="ing"):
        import psycopg
        self.conn = psycopg.connect("host=127.0.0.1 port=%s user=eab dbname=eab" % __import__("os").environ.get("EAB_PG_PORT", "55432"), autocommit=True)
        self.tables = tables
        self.tn = {t: f"{tag}_{t}" for t in tables}
        for t in tables:
            self.conn.execute(f"drop table if exists {self.tn[t]}")
            cols = ", ".join(f"{n} {pt}" for n, _, _, pt in TABLES[t][0])
            self.conn.execute(f"create table {self.tn[t]} ({cols}, primary key {TABLES[t][2]})")
        if "messages" in tables:
            self.conn.execute(f"create index on {self.tn['messages']} (tool_name)")
            self.conn.execute(f"create index on {self.tn['messages']} (usr)")

    def write(self, t, rows):
        n = len(TABLES[t][0])
        cols = ",".join(c[0] for c in TABLES[t][0])
        with self.conn.cursor() as c:
            with c.copy(f"copy {self.tn[t]} ({cols}) from stdin") as cp:
                for r in rows:
                    rr = tuple(x.replace("\x00", "\\u0000") if isinstance(x, str) else x for x in r[:n])
                    cp.write_row(rr)

    def end_batch(self):
        pass

    def close(self):
        t0 = time.perf_counter()
        for t in self.tables:
            self.conn.execute(f"vacuum analyze {self.tn[t]}")
        out = {"vacuum_s": time.perf_counter() - t0}
        tot = 0
        for t in self.tables:
            tot += int(self.conn.execute("select pg_total_relation_size(%s)", (self.tn[t],)).fetchone()[0])
            self.conn.execute(f"drop table if exists {self.tn[t]}")
        out["bytes"] = tot
        self.conn.close()
        return out


# ------------------------------------------------------------------ service
def h128(s):
    return blake2b(s.encode("utf-8"), digest_size=16).digest()


class Service:
    def __init__(self, view, writer, batch_rows=1000, batch_bytes=4 * MIB):
        self.view, self.w = view, writer
        self.tables = VIEW_TABLES[view]
        self.br, self.bb = batch_rows, batch_bytes
        self.buf = {t: [] for t in self.tables}
        self.nreq_b = 0
        self.bytes_b = 0
        self.sess = {}       # per-session state: [seen dict hash->ord, prev hashes list, prev ords list]
        self.glob = {}       # content hash -> mid
        self.t_start = []    # handling start time per request in the open batch
        self.handle_us, self.ack_ms, self.flush_ms, self.flush_n = [], [], [], []
        self.n_new_msgs = self.n_msgs = 0
        self.fast = self.slow = 0
        self.n_content = 0

    # ---------------------------------------------------------------- request path
    def handle(self, sid, turn, tenant, ts, tokens, body):
        t0 = time.perf_counter()
        self.t_start.append(t0)
        if self.view == "req":
            self.buf["api"].append((sid, turn, tenant, ts, tokens, body))
        else:
            msgs = json.loads(body)
            ms = [mjson(m) for m in msgs]
            hs = [h128(s) for s in ms]
            st = self.sess.get(sid)
            if st is None:
                st = self.sess[sid] = [{}, [], []]
            seen, prev_h, prev_o = st
            n_prev = len(prev_h)
            if n_prev and hs[:n_prev] == prev_h:
                self.fast += 1
                ords = list(prev_o)
                rng = range(n_prev, len(hs))
            else:
                self.slow += 1
                ords = []
                rng = range(len(hs))
            for i in rng:
                h = hs[i]
                o = seen.get(h)
                if o is None:
                    o = len(seen)
                    seen[h] = o
                    self._emit(sid, o, msgs[i], ms[i], ts)
                ords.append(o)
            self.n_msgs += len(hs)
            st[1], st[2] = hs, ords
            self.buf["requests"].append((sid, turn, ts, tokens, ords))
        self.nreq_b += 1
        self.bytes_b += len(body)
        if hasattr(self.w, "note_bytes"):
            self.w.note_bytes(len(body))
        self.handle_us.append((time.perf_counter() - t0) * 1e6)
        if self.nreq_b >= self.br or self.bytes_b >= self.bb:
            self.flush()

    def _emit(self, sid, o, m, mstr, ts):
        self.n_new_msgs += 1
        role, content, tool = m.get("role"), m.get("content"), m.get("tool_name")
        extra = {k: v for k, v in m.items() if k not in ("role", "content", "tool_name", "tokens", "ts", "user")}
        extra = json.dumps(extra, ensure_ascii=False) if extra else None
        usr = m.get("user")
        if self.view == "msg":
            self.buf["messages"].append((sid, o, o - 1, role, content, tool, int(m.get("tokens", 0)), float(m.get("ts", 0.0)), usr, extra, mstr))
        else:
            ck = h128("%s\x00%s\x00%s\x00%s" % (role, tool, content, extra))
            mid = self.glob.get(ck)
            if mid is None:
                mid = len(self.glob)
                self.glob[ck] = mid
                self.n_content += 1
                self.buf["content"].append((mid, role, content, tool, int(m.get("tokens", 0)), extra))
            self.buf["instances"].append((sid, o, o - 1, mid, float(m.get("ts", 0.0)), usr))

    def flush(self):
        if self.nreq_b == 0:
            return
        t0 = time.perf_counter()
        for t in self.tables:
            if self.buf[t]:
                self.w.write(t, self.buf[t])
                self.buf[t] = []
        self.w.end_batch()
        t1 = time.perf_counter()
        self.flush_ms.append((t1 - t0) * 1e3)
        self.flush_n.append(self.nreq_b)
        self.ack_ms.extend((t1 - x) * 1e3 for x in self.t_start)
        self.t_start = []
        self.nreq_b = 0
        self.bytes_b = 0

    def state_stats(self):
        import sys as _s
        n_seen = sum(len(v[0]) for v in self.sess.values())
        n_prev = sum(len(v[1]) for v in self.sess.values())
        return {"sessions_state": len(self.sess), "seen_entries": n_seen, "prev_hash_entries": n_prev, "global_entries": len(self.glob)}


def pct(x, q):
    return float(np.percentile(x, q)) if len(x) else float("nan")


def run_cell(items_iter, n_total, body_bytes_total, view, backend, tag, key="sidkey", batch_rows=1000, batch_bytes=4 * MIB, part_bytes=16 * MIB,
             merges_off=True, state_track=None):
    """items_iter yields lists (chunks) of (sid, turn, tenant, ts, tokens, body); chunk fetching is outside the timed handler."""
    os.makedirs(SCRATCH, exist_ok=True)
    tables = VIEW_TABLES[view]
    if backend == "zstd":
        w = ZstdW(tables)
    elif backend == "parquet":
        w = ParquetW(tables, part_bytes, tag)
    elif backend == "ch":
        w = CHW(tables, key, merges_off)
    elif backend == "pg":
        w = PGW(tables, "ing")
    else:
        raise ValueError(backend)
    svc = Service(view, w, batch_rows, batch_bytes)
    import resource
    rss0 = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    wall = 0.0
    for chunk in items_iter:
        t0 = time.perf_counter()
        for it in chunk:
            svc.handle(*it)
        wall += time.perf_counter() - t0
    t0 = time.perf_counter()
    svc.flush()
    wall += time.perf_counter() - t0
    t1 = time.perf_counter()
    cl = w.close()
    close_s = time.perf_counter() - t1
    rss1 = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    row = dict(tag=tag, view=view, backend=backend, key=key if backend == "ch" else "", batch_rows=batch_rows, batch_bytes=batch_bytes,
               requests=n_total, request_MB=body_bytes_total / 1e6, ingest_s=wall, close_s=close_s, e2e_s=wall + close_s,
               req_per_s=n_total / wall, MB_per_s=body_bytes_total / 1e6 / wall,
               handle_us_p50=pct(svc.handle_us, 50), handle_us_p95=pct(svc.handle_us, 95), handle_us_p99=pct(svc.handle_us, 99),
               ack_ms_p50=pct(svc.ack_ms, 50), ack_ms_p95=pct(svc.ack_ms, 95), flush_ms_p50=pct(svc.flush_ms, 50), flush_ms_p95=pct(svc.flush_ms, 95),
               n_batches=len(svc.flush_ms), new_msgs=svc.n_new_msgs, total_msgs=svc.n_msgs, fast_path=svc.fast, slow_path=svc.slow,
               content_rows=svc.n_content, maxrss_MB_delta=(rss1 - rss0) / 1e6 / (1 if sys.platform == "darwin" else 1e3))
    row.update(svc.state_stats())
    row.update({k: v for k, v in cl.items()})
    return row
