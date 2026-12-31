"""PostgreSQL 16 (local cluster, processed/eab/pg_data, port 55432).

Codecs: TOAST with pglz (default) or lz4 (column COMPRESSION). Large text values are compressed and moved
out of line by TOAST; there is no cross-row compression.
API layout: api(sid, turn, tenant, ts, tokens, body text) PK (sid, turn).
Norm layout: messages PK (sid, ord) + btree(tool_name) + btree(usr); requests PK (sid, turn) with ords int[];
sessions PK sid. Bytes = pg_total_relation_size (heap + TOAST + indexes) after VACUUM ANALYZE.
PostgreSQL json cannot de-escape \\u0000, so JSON-path queries on the API body replace that escape by \\ufffd
first (cannot create or remove matches of the ASCII patterns used; answers are oracle-verified).
Ingest = COPY FROM STDIN (psycopg3, text format) fed from the staged Arrow batches.
"""
from __future__ import annotations

import json
import math
import os
import time

import psutil
import psycopg

from .base import (DAY, System, arrow_batches, body_of, erase_api_rows, marker, recompute_requests,
                   tool_marker)

DSN = "host=127.0.0.1 port=%s user=eab dbname=eab" % __import__("os").environ.get("EAB_PG_PORT", "55432")


def _pg_pids():
    out = []
    for p in psutil.process_iter(["name", "cmdline"]):
        try:
            if p.info["name"] and p.info["name"].startswith("postgres"):
                out.append(p.pid)
        except Exception:
            pass
    return out


class _PG(System):
    family = "postgresql"

    def __init__(self, codec="pglz", tag="t"):
        self.codec = codec
        self.p = f"{tag}_{codec}"
        self.conn = psycopg.connect(DSN, autocommit=True)

    def server_pids(self):
        return _pg_pids()

    def x(self, sql, args=None):
        with self.conn.cursor() as c:
            c.execute(sql, args)
            return c.fetchall() if c.description else None

    def _size(self, tables):
        out = {}
        for t in tables:
            out[t] = int(self.x("select pg_total_relation_size(%s)", (t,))[0][0])
        return out

    def drop(self):
        for t in self.tables:
            self.x(f"drop table if exists {t}")
        self.conn.close()


class PGApi(_PG):
    layout = "api"

    def __init__(self, codec="pglz"):
        super().__init__(codec, "api")
        self.name = f"pg_api_{codec}"
        self.t = f"{self.p}"
        self.tables = [self.t]

    def build(self, d):
        self.x(f"drop table if exists {self.t}")
        self.x(f"""create table {self.t} (sid text not null, turn int not null, tenant text, ts float8,
                   tokens int8, body text compression {self.codec}, primary key (sid, turn))""")
        t0 = time.perf_counter()
        n = 0
        with self.conn.cursor() as c:
            with c.copy(f"copy {self.t} (sid, turn, tenant, ts, tokens, body) from stdin") as cp:
                for b in arrow_batches(os.path.join(d, "api.parquet"), rows=2000):
                    cols = [b.column(i).to_pylist() for i in range(6)]
                    for row in zip(*cols):
                        cp.write_row(row)
                        n += 1
        t_load = time.perf_counter() - t0
        self.x(f"vacuum analyze {self.t}")
        return {"ingest_s": time.perf_counter() - t0, "load_s": t_load, "rows": n}

    def nbytes(self):
        return self._size(self.tables)

    def q1(self, sid, t):
        return self.x(f"select body from {self.t} where sid=%s and turn=%s", (sid, t))[0][0].encode("utf-8")

    def q2_tool(self, tool):
        return {r[0] for r in self.x(f"select distinct sid from {self.t} where strpos(body, %s) > 0",
                                     (tool_marker(tool),))}

    def q2_sub(self, pat):
        return {r[0] for r in self.x(
            f"""select distinct sid from {self.t} where strpos(body, %s) > 0 and exists
                (select 1 from json_array_elements(replace(body, '\\u0000', '\\ufffd')::json) e where strpos(e->>'content', %s) > 0)""",
            (pat, pat))}

    def q3_session(self):
        return {r[0]: int(r[1]) for r in self.x(
            f"select sid, sum(tokens) s from {self.t} group by sid having sum(tokens) > 0")}

    def q3_day(self):
        return {int(r[0]): int(r[1]) for r in self.x(
            f"select floor(ts/{DAY})::int8 d, sum(tokens) from {self.t} where tokens > 0 group by 1")}

    def q3_role(self, role):
        return {r[0]: int(r[1]) for r in self.x(
            f"""select sid, sum((e->>'tokens')::int8) s from {self.t}, json_array_elements(replace(body, '\\u0000', '\\ufffd')::json) e
                where e->>'role' = %s group by sid having sum((e->>'tokens')::int8) > 0""", (role,))}

    def erase(self, user):
        rows = self.x(f"select sid, turn, body from {self.t} where strpos(body, %s) > 0", (marker(user),))
        upd = erase_api_rows(rows, user)
        with self.conn.transaction():
            self.x("create temp table upd (sid text, turn int, ts float8, tokens int8, body text) on commit drop")
            with self.conn.cursor() as c:
                with c.copy("copy upd from stdin") as cp:
                    for r in upd:
                        cp.write_row(r)
            self.x(f"""update {self.t} a set ts = u.ts, tokens = u.tokens, body = u.body from upd u
                       where a.sid = u.sid and a.turn = u.turn""")
            sids = sorted({r[0] for r in upd})
            gone = self.x(f"""select sid from {self.t} where sid = any(%s) group by sid
                              having bool_and(body = '[]')""", (sids,))
            gone = [g[0] for g in gone]
            if gone:
                self.x(f"delete from {self.t} where sid = any(%s)", (gone,))
        return {"rows_read": len(rows), "rows_rewritten": len(upd), "sessions_affected": len(sids),
                "sessions_removed": len(gone)}


class PGNorm(_PG):
    layout = "norm"

    def __init__(self, codec="pglz"):
        super().__init__(codec, "n")
        self.name = f"pg_norm_{codec}"
        self.m, self.r, self.s = f"{self.p}_messages", f"{self.p}_requests", f"{self.p}_sessions"
        self.tables = [self.m, self.r, self.s]
        self.n_esc = 0

    def build(self, d):
        for t in self.tables:
            self.x(f"drop table if exists {t}")
        c_ = self.codec
        self.x(f"""create table {self.m} (sid text not null, ord int not null, parent int, role text,
                   content text compression {c_}, tool_name text, tokens int8, ts float8, usr text,
                   extra text compression {c_}, content_esc boolean, primary key (sid, ord))""")
        self.x(f"""create table {self.r} (sid text not null, turn int not null, ts float8, tokens int8,
                   ords int[], primary key (sid, turn))""")
        self.x(f"create table {self.s} (sid text primary key, tenant text)")
        t0 = time.perf_counter()
        n = 0
        with self.conn.cursor() as c:
            for tbl, f, cols in ((self.m, "messages.parquet",
                                  "sid, ord, parent, role, content, tool_name, tokens, ts, usr, extra"),
                                 (self.r, "requests.parquet", "sid, turn, ts, tokens, ords"),
                                 (self.s, "sessions.parquet", "sid, tenant")):
                ncol = len(cols.split(","))
                is_m = tbl == self.m
                with c.copy(f"copy {tbl} ({cols}{', content_esc' if is_m else ''}) from stdin") as cp:
                    for b in arrow_batches(os.path.join(d, f), rows=5000):
                        cl = [b.column(i).to_pylist() for i in range(ncol)]
                        for row in zip(*cl):
                            if is_m:
                                # PostgreSQL text cannot store NUL: such contents are stored JSON-escaped
                                esc = isinstance(row[4], str) and "\x00" in row[4]
                                row = row[:4] + ((json.dumps(row[4], ensure_ascii=False) if esc else row[4]),) + row[5:] + (esc,)
                                self.n_esc += esc
                            cp.write_row(row)
                            n += 1
        t_load = time.perf_counter() - t0
        self.x(f"create index on {self.m} (tool_name)")
        self.x(f"create index on {self.m} (usr)")
        for t in self.tables:
            self.x(f"vacuum analyze {t}")
        return {"ingest_s": time.perf_counter() - t0, "load_s": t_load, "rows": n, "nul_escaped_contents": self.n_esc}

    def nbytes(self):
        return self._size(self.tables)

    def q1(self, sid, t):
        rows = self.x(f"""select m.role, m.content, m.tool_name, m.tokens, m.ts, m.usr, m.extra, m.content_esc
            from {self.r} r cross join lateral unnest(r.ords) with ordinality u(o, i)
            join {self.m} m on m.sid = r.sid and m.ord = u.o
            where r.sid = %s and r.turn = %s order by u.i""", (sid, t))
        rows = [(r[0], json.loads(r[1]) if r[7] else r[1]) + tuple(r[2:7]) for r in rows]
        return body_of(rows)

    def q2_tool(self, tool):
        return {r[0] for r in self.x(f"select distinct sid from {self.m} where tool_name = %s", (tool,))}

    def q2_sub(self, pat):
        return {r[0] for r in self.x(f"select distinct sid from {self.m} where strpos(content, %s) > 0", (pat,))}

    def q3_session(self):
        return {r[0]: int(r[1]) for r in self.x(
            f"select sid, sum(tokens) from {self.r} group by sid having sum(tokens) > 0")}

    def q3_day(self):
        return {int(r[0]): int(r[1]) for r in self.x(
            f"select floor(ts/{DAY})::int8, sum(tokens) from {self.r} where tokens > 0 group by 1")}

    def q3_role(self, role):
        return {r[0]: int(r[1]) for r in self.x(
            f"""select r.sid, sum(m.tokens) from {self.r} r cross join lateral unnest(r.ords) o
                join {self.m} m on m.sid = r.sid and m.ord = o where m.role = %s
                group by r.sid having sum(m.tokens) > 0""", (role,))}

    def erase(self, user):
        with self.conn.transaction():
            dl = self.x(f"delete from {self.m} where usr = %s returning sid, ord, tokens", (user,))
            deleted = {}
            for sid, o, tok in dl:
                deleted.setdefault(sid, {})[o] = int(tok)
            sids = sorted(deleted)
            reqs = self.x(f"select sid, turn, ords, tokens from {self.r} where sid = any(%s)", (sids,))
            ts_of = {(s, o): ts for s, o, ts in
                     self.x(f"select sid, ord, ts from {self.m} where sid = any(%s)", (sids,))}
            upd = recompute_requests(reqs, deleted, ts_of)
            self.x("create temp table upd (sid text, turn int, ts float8, tokens int8, ords int[]) on commit drop")
            with self.conn.cursor() as c:
                with c.copy("copy upd from stdin") as cp:
                    for r in upd:
                        cp.write_row(r)
            self.x(f"""update {self.r} a set ts = u.ts, tokens = u.tokens, ords = u.ords from upd u
                       where a.sid = u.sid and a.turn = u.turn""")
            gone = [g[0] for g in self.x(f"""select sid from {self.r} where sid = any(%s) group by sid
                                            having max(cardinality(ords)) = 0""", (sids,))]
            if gone:
                self.x(f"delete from {self.r} where sid = any(%s)", (gone,))
                self.x(f"delete from {self.s} where sid = any(%s)", (gone,))
        return {"messages_deleted": len(dl), "requests_rewritten": len(upd), "sessions_affected": len(sids),
                "sessions_removed": len(gone)}


def version():
    with psycopg.connect(DSN) as c:
        return c.execute("select version()").fetchone()[0]


def settings():
    with psycopg.connect(DSN) as c:
        return {k: c.execute(f"show {k}").fetchone()[0] for k in
                ("shared_buffers", "work_mem", "maintenance_work_mem", "max_parallel_workers_per_gather",
                 "synchronous_commit", "jit", "default_toast_compression")}
