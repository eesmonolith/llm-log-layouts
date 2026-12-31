"""ClickHouse server 26.10 (local, processed/eab/ch_data, HTTP 58123), MergeTree tables, every column with
CODEC(ZSTD(level)) (level 3 = the Langfuse/ClickHouse-cloud style default, 19 = maximum practical).
API layout ORDER BY (sid, turn); norm: messages ORDER BY (sid, ord), requests ORDER BY (sid, turn) with
ords Array(Int32), sessions ORDER BY sid. Bytes = sum(bytes_on_disk) of active parts after OPTIMIZE FINAL
(primary index, marks and checksums included). Ingest = clickhouse-connect insert of Arrow batches.
Q4 uses ALTER TABLE ... DELETE with mutations_sync = 2 (parts are rewritten, so deleted rows are physically
gone) followed by re-insertion of rewritten request rows.
"""
from __future__ import annotations

import os
import time

import clickhouse_connect
import psutil
import pyarrow as pa

from .base import (DAY, System, arrow_batches, body_of, erase_api_rows, marker, recompute_requests,
                   tool_marker)

DB = "eab"


def client():
    return clickhouse_connect.get_client(host="127.0.0.1", port=int(__import__("os").environ.get("EAB_CH_PORT", "58123")), username="default",
                                         send_receive_timeout=3600, compress=False)


def _ch_pids():
    out = []
    for p in psutil.process_iter(["name"]):
        try:
            if p.info["name"] and p.info["name"].startswith("clickhouse"):
                out.append(p.pid)
        except Exception:
            pass
    return out


def _lit(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _arr(xs):
    return "[" + ",".join(_lit(x) for x in xs) + "]"


class _CH(System):
    family = "clickhouse"

    def __init__(self, level=3):
        self.level = level
        self.c = client()
        self.c.command(f"create database if not exists {DB}")
        self.Z = f"CODEC(ZSTD({level}))"

    def server_pids(self):
        return _ch_pids()

    def q(self, sql, params=None):
        return self.c.query(sql, parameters=params, settings={"max_execution_time": 3600}).result_rows

    def cmd(self, sql, settings=None):
        return self.c.command(sql, settings=settings)

    def _insert_parquet(self, table, path, cols, rows=2000, rename=None):
        n = 0
        for b in arrow_batches(path, cols, rows=rows):
            t = pa.Table.from_batches([b])
            if rename:
                t = t.rename_columns([rename.get(x, x) for x in t.column_names])
            self.c.insert_arrow(f"{DB}.{table}", t)
            n += t.num_rows
        return n

    def _optimize(self):
        t0 = time.perf_counter()
        for t in self.tables:
            self.cmd(f"optimize table {DB}.{t} final")
        return time.perf_counter() - t0

    def nbytes(self):
        out = {}
        for t in self.tables:
            r = self.q(f"""select sum(bytes_on_disk) from system.parts where active and database = '{DB}'
                           and table = '{t}'""")
            out[t] = int(r[0][0] or 0)
        return out

    def drop(self):
        for t in self.tables:
            self.cmd(f"drop table if exists {DB}.{t} sync")
        self.c.close()


class CHApi(_CH):
    layout = "api"

    def __init__(self, level=3):
        super().__init__(level)
        self.name = f"ch_api_zstd{level}"
        self.t = f"api_z{level}"
        self.tables = [self.t]

    def build(self, d):
        Z = self.Z
        self.cmd(f"drop table if exists {DB}.{self.t} sync")
        self.cmd(f"""create table {DB}.{self.t} (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z},
                     ts Float64 {Z}, tokens Int64 {Z}, body String {Z}) engine = MergeTree order by (sid, turn)""")
        t0 = time.perf_counter()
        n = self._insert_parquet(self.t, os.path.join(d, "api.parquet"), None, rows=500)
        t_load = time.perf_counter() - t0
        t_opt = self._optimize()
        return {"ingest_s": time.perf_counter() - t0, "load_s": t_load, "optimize_s": t_opt, "rows": n}

    def q1(self, sid, t):
        r = self.q(f"select body from {DB}.{self.t} where sid = {{s:String}} and turn = {{t:Int32}}",
                   {"s": sid, "t": t})
        return r[0][0].encode("utf-8") if isinstance(r[0][0], str) else r[0][0]

    def q2_tool(self, tool):
        return {r[0] for r in self.q(f"select distinct sid from {DB}.{self.t} where position(body, {{m:String}}) > 0",
                                     {"m": tool_marker(tool)})}

    def q2_sub(self, pat):
        return {r[0] for r in self.q(
            f"""select distinct sid from {DB}.{self.t} where position(body, {{p:String}}) > 0 and
                arrayExists(x -> position(JSONExtractString(x, 'content'), {{p:String}}) > 0,
                            JSONExtractArrayRaw(body))""", {"p": pat})}

    def q3_session(self):
        return {r[0]: int(r[1]) for r in self.q(
            f"select sid, sum(tokens) s from {DB}.{self.t} group by sid having s > 0")}

    def q3_day(self):
        return {int(r[0]): int(r[1]) for r in self.q(
            f"select toInt64(floor(ts/{DAY})) d, sum(tokens) from {DB}.{self.t} where tokens > 0 group by d")}

    def q3_role(self, role):
        return {r[0]: int(r[1]) for r in self.q(
            f"""select sid, sum(arraySum(x -> if(JSONExtractString(x, 'role') = {{r:String}},
                    JSONExtractInt(x, 'tokens'), 0), JSONExtractArrayRaw(body))) s
                from {DB}.{self.t} group by sid having s > 0""", {"r": role})}

    def erase(self, user):
        rows = self.q(f"select sid, turn, body from {DB}.{self.t} where position(body, {{m:String}}) > 0",
                      {"m": marker(user)})
        upd = erase_api_rows(rows, user)
        sids = sorted({r[0] for r in upd})
        st = {"rows_read": len(rows), "rows_rewritten": len(upd), "sessions_affected": len(sids)}
        if not upd:
            st["sessions_removed"] = 0
            return st
        keys = ",".join(f"({_lit(s)},{t})" for s, t, *_ in upd)
        self.cmd(f"alter table {DB}.{self.t} delete where (sid, turn) in ({keys})",
                 settings={"mutations_sync": 2})
        ten = {s: tn for s, tn in self.q(f"select sid, any(tenant) from {DB}.{self.t} where sid in {_arr(sids)} group by sid")}
        keep = [r for r in upd]
        # sessions whose every request is now empty disappear
        ne = {s: n for s, n in self.q(f"select sid, countIf(body != '[]') from {DB}.{self.t} where sid in {_arr(sids)} group by sid")}
        for s, t, ts, tok, body in upd:
            if body != "[]":
                ne[s] = ne.get(s, 0) + 1
        gone = [s for s in sids if ne.get(s, 0) == 0]
        gs = set(gone)
        keep = [r for r in upd if r[0] not in gs]
        if gone:
            self.cmd(f"alter table {DB}.{self.t} delete where sid in {_arr(gone)}", settings={"mutations_sync": 2})
        if keep:
            self.c.insert(f"{DB}.{self.t}", [[s, t, ten.get(s), ts, tok, b] for s, t, ts, tok, b in keep],
                          column_names=["sid", "turn", "tenant", "ts", "tokens", "body"])
        st["sessions_removed"] = len(gone)
        return st


class CHNorm(_CH):
    layout = "norm"

    def __init__(self, level=3):
        super().__init__(level)
        self.name = f"ch_norm_zstd{level}"
        self.m, self.r, self.s = f"msg_z{level}", f"req_z{level}", f"ses_z{level}"
        self.tables = [self.m, self.r, self.s]

    def build(self, d):
        Z = self.Z
        for t in self.tables:
            self.cmd(f"drop table if exists {DB}.{t} sync")
        self.cmd(f"""create table {DB}.{self.m} (sid String {Z}, ord Int32 {Z}, parent Int32 {Z},
                     role LowCardinality(String) {Z}, content Nullable(String) {Z}, tool_name Nullable(String) {Z},
                     tokens Int64 {Z}, ts Float64 {Z}, usr String {Z}, extra Nullable(String) {Z})
                     engine = MergeTree order by (sid, ord)""")
        self.cmd(f"""create table {DB}.{self.r} (sid String {Z}, turn Int32 {Z}, ts Float64 {Z}, tokens Int64 {Z},
                     ords Array(Int32) {Z}) engine = MergeTree order by (sid, turn)""")
        self.cmd(f"""create table {DB}.{self.s} (sid String {Z}, tenant Nullable(String) {Z})
                     engine = MergeTree order by sid""")
        t0 = time.perf_counter()
        n = self._insert_parquet(self.m, os.path.join(d, "messages.parquet"), None, rows=20000,
                                 rename={"user": "usr"})
        n += self._insert_parquet(self.r, os.path.join(d, "requests.parquet"), None, rows=20000)
        n += self._insert_parquet(self.s, os.path.join(d, "sessions.parquet"), ["sid", "tenant"], rows=50000)
        t_load = time.perf_counter() - t0
        t_opt = self._optimize()
        return {"ingest_s": time.perf_counter() - t0, "load_s": t_load, "optimize_s": t_opt, "rows": n}

    def q1(self, sid, t):
        r = self.q(f"select ords from {DB}.{self.r} where sid = {{s:String}} and turn = {{t:Int32}}",
                   {"s": sid, "t": t})
        ords = list(r[0][0])
        if not ords:
            return b"[]"
        rows = self.q(f"""select ord, role, content, tool_name, tokens, ts, usr, extra from {DB}.{self.m}
                          where sid = {{s:String}} and ord in {{o:Array(Int32)}}""", {"s": sid, "o": sorted(set(ords))})
        by = {x[0]: x[1:] for x in rows}
        return body_of(by[o] for o in ords)

    def q2_tool(self, tool):
        return {r[0] for r in self.q(f"select distinct sid from {DB}.{self.m} where tool_name = {{t:String}}",
                                     {"t": tool})}

    def q2_sub(self, pat):
        return {r[0] for r in self.q(f"select distinct sid from {DB}.{self.m} where position(content, {{p:String}}) > 0",
                                     {"p": pat})}

    def q3_session(self):
        return {r[0]: int(r[1]) for r in self.q(
            f"select sid, sum(tokens) s from {DB}.{self.r} group by sid having s > 0")}

    def q3_day(self):
        return {int(r[0]): int(r[1]) for r in self.q(
            f"select toInt64(floor(ts/{DAY})) d, sum(tokens) from {DB}.{self.r} where tokens > 0 group by d")}

    def q3_role(self, role):
        return {r[0]: int(r[1]) for r in self.q(
            f"""select r.sid, sum(m.tokens) s from (select sid, arrayJoin(ords) as o from {DB}.{self.r}) r
                inner join (select sid, ord, tokens from {DB}.{self.m} where role = {{r:String}}) m
                on r.sid = m.sid and r.o = m.ord group by r.sid having s > 0""", {"r": role})}

    def erase(self, user):
        dl = self.q(f"select sid, ord, tokens from {DB}.{self.m} where usr = {{u:String}}", {"u": user})
        deleted = {}
        for sid, o, tok in dl:
            deleted.setdefault(sid, {})[o] = int(tok)
        sids = sorted(deleted)
        st = {"messages_deleted": len(dl), "sessions_affected": len(sids)}
        if not dl:
            st.update(requests_rewritten=0, sessions_removed=0)
            return st
        self.cmd(f"alter table {DB}.{self.m} delete where usr = {_lit(user)}", settings={"mutations_sync": 2})
        reqs = self.q(f"select sid, turn, ords, tokens from {DB}.{self.r} where sid in {_arr(sids)}")
        ts_of = {(s, o): ts for s, o, ts in self.q(f"select sid, ord, ts from {DB}.{self.m} where sid in {_arr(sids)}")}
        upd = recompute_requests(reqs, deleted, ts_of)
        nonempty = {}
        upd_k = {(s, t) for s, t, *_ in upd}
        for s, t, ords, _ in reqs:
            if (s, t) not in upd_k and len(ords):
                nonempty[s] = nonempty.get(s, 0) + 1
        for s, t, ts, tok, new in upd:
            if new:
                nonempty[s] = nonempty.get(s, 0) + 1
        gone = [s for s in sids if nonempty.get(s, 0) == 0]
        gs = set(gone)
        if upd:
            keys = ",".join(f"({_lit(s)},{t})" for s, t, *_ in upd)
            self.cmd(f"alter table {DB}.{self.r} delete where (sid, turn) in ({keys})", settings={"mutations_sync": 2})
        if gone:
            self.cmd(f"alter table {DB}.{self.r} delete where sid in {_arr(gone)}", settings={"mutations_sync": 2})
            self.cmd(f"alter table {DB}.{self.s} delete where sid in {_arr(gone)}", settings={"mutations_sync": 2})
        keep = [[s, t, ts, tok, new] for s, t, ts, tok, new in upd if s not in gs]
        if keep:
            self.c.insert(f"{DB}.{self.r}", keep, column_names=["sid", "turn", "ts", "tokens", "ords"])
        st.update(requests_rewritten=len(upd), sessions_removed=len(gone))
        return st


def version():
    return client().command("select version()")
