"""DuckDB (embedded, native file with its default lightweight compression) and Parquet+zstd files queried
by DuckDB. Both are loaded with CREATE TABLE AS / COPY ... ORDER BY (sid, turn|ord) so zone maps / row-group
statistics give point lookups (no ART index: the DuckDB-native layout for append-mostly logs).
Bytes: DuckDB = database file after CHECKPOINT; Parquet = sum of file sizes.
Parquet Q4 rewrites every file that holds affected rows (here: the whole table file), as a lakehouse
copy-on-write table would.
"""
from __future__ import annotations

import os
import shutil
import time

import duckdb
import psutil

from ..common import PROCESSED
from .base import DAY, System, body_of, dir_bytes, erase_api_rows, marker, recompute_requests, tool_marker

TMP = os.path.join(PROCESSED, "tmp")


def _q(s):
    return "'" + s.replace("'", "''") + "'"


class _Duck(System):
    family = "duckdb"

    def __init__(self, kind="duckdb", threads=None, rg_rows=None):
        os.makedirs(TMP, exist_ok=True)
        self.kind = kind
        self.dir = os.path.join(TMP, f"{kind}_{self.layout}")
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        self.db = os.path.join(self.dir, "db.duckdb") if kind == "duckdb" else ":memory:"
        self.con = duckdb.connect(self.db)
        self.con.execute(f"SET temp_directory={_q(os.path.join(self.dir, 'spill'))}")
        self.con.execute("SET preserve_insertion_order=true")
        # memory cap so that a query that does not fit fails (reported) instead of driving the host into swap
        self.con.execute(f"SET memory_limit='{os.environ.get('EAB_DUCK_MEM', '8GB')}'")
        if threads:
            self.con.execute(f"SET threads={threads}")
        self.rg_rows = rg_rows
        self.notes = []

    def server_pids(self):
        return []  # embedded: memory is in the client process

    def x(self, sql, args=None):
        return self.con.execute(sql, args).fetchall()

    def T(self, t):
        """table reference: native table or parquet file"""
        return t if self.kind == "duckdb" else f"read_parquet({_q(self.f(t))})"

    def f(self, t):
        return os.path.join(self.dir, f"{t}.parquet")

    def _load(self, t, src, order):
        try:
            self._load1(t, src, order)
        except duckdb.OutOfMemoryException:
            # fallback, recorded in build stats: fewer threads -> smaller sort/working set
            self.notes.append(f"ingest {t}: OOM at default threads under memory_limit; retried with threads=2")
            if self.kind == "duckdb":
                self.con.execute(f"DROP TABLE IF EXISTS {t}")
            self.con.execute("SET threads=2")
            self._load1(t, src, order)
            self.con.execute("RESET threads")

    def _load1(self, t, src, order):
        if self.kind == "duckdb":
            self.con.execute(f"CREATE TABLE {t} AS SELECT * FROM read_parquet({_q(src)}) ORDER BY {order}")
        else:
            self._write_parquet(f"SELECT * FROM read_parquet({_q(src)}) ORDER BY {order}", t)

    def _write_parquet(self, select_sql, t):
        rg = self.rg_rows.get(t, 100000) if self.rg_rows else 100000
        tmp = self.f(t) + ".tmp"
        self.con.execute(f"COPY ({select_sql}) TO {_q(tmp)} (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {rg})")
        os.replace(tmp, self.f(t))

    def _finish(self):
        if self.kind == "duckdb":
            self.con.execute("CHECKPOINT")

    def nbytes(self):
        if self.kind == "duckdb":
            self.con.execute("CHECKPOINT")
            return {"db_file": os.path.getsize(self.db) + (os.path.getsize(self.db + ".wal")
                                                          if os.path.exists(self.db + ".wal") else 0)}
        return {t: os.path.getsize(self.f(t)) for t in self.tables}

    def drop(self):
        self.con.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    # rewrite helper for Q4: replace rows keyed by key cols with new rows (and drop sids in `gone`)
    def _apply(self, t, keycols, upd_rows, upd_cols, gone):
        self.con.execute(f"CREATE OR REPLACE TEMP TABLE upd ({', '.join(upd_cols)})")
        if upd_rows:
            self.con.executemany(f"INSERT INTO upd VALUES ({', '.join('?' for _ in upd_cols)})", upd_rows)
        self.con.execute("CREATE OR REPLACE TEMP TABLE gone (sid VARCHAR)")
        if gone:
            self.con.executemany("INSERT INTO gone VALUES (?)", [(g,) for g in gone])
        setc = [c.split()[0] for c in upd_cols if c.split()[0] not in keycols]
        on = " AND ".join(f"a.{k} = upd.{k}" for k in keycols)
        if self.kind == "duckdb":
            if upd_rows:
                self.con.execute(f"UPDATE {t} AS a SET {', '.join(f'{c} = upd.{c}' for c in setc)} FROM upd WHERE {on}")
            if gone:
                self.con.execute(f"DELETE FROM {t} WHERE sid IN (SELECT sid FROM gone)")
        else:
            cols = [r[0] for r in self.x(f"DESCRIBE SELECT * FROM {self.T(t)}")]
            sel = ", ".join(f"coalesce(upd.{c}, a.{c}) AS {c}" if c in setc else f"a.{c}" for c in cols)
            order = ", ".join(keycols)
            self._write_parquet(f"""SELECT {sel} FROM {self.T(t)} a LEFT JOIN upd ON {on}
                                    WHERE a.sid NOT IN (SELECT sid FROM gone) ORDER BY {order}""", t)


class DuckApi(_Duck):
    layout = "api"

    def __init__(self, kind="duckdb", **kw):
        super().__init__(kind, rg_rows={"api": 2000}, **kw)
        self.name = f"{kind}_api" if kind == "duckdb" else "parquet_api_zstd"
        self.family = "duckdb" if kind == "duckdb" else "parquet"
        self.tables = ["api"]

    def build(self, d):
        t0 = time.perf_counter()
        self._load("api", os.path.join(d, "api.parquet"), "sid, turn")
        self._finish()
        n = self.x(f"SELECT count(*) FROM {self.T('api')}")[0][0]
        return {"ingest_s": time.perf_counter() - t0, "rows": n, "notes": self.notes}

    def q1(self, sid, t):
        return self.x(f"SELECT body FROM {self.T('api')} WHERE sid = ? AND turn = ?", [sid, t])[0][0].encode("utf-8")

    def q2_tool(self, tool):
        return {r[0] for r in self.x(f"SELECT DISTINCT sid FROM {self.T('api')} WHERE contains(body, ?)",
                                     [tool_marker(tool)])}

    def q2_sub(self, pat):
        return {r[0] for r in self.x(
            f"""SELECT DISTINCT sid FROM {self.T('api')} WHERE contains(body, $p) AND
                len(list_filter(json_extract_string(body, '$[*].content'), lambda x: contains(x, $p))) > 0""",
            {"p": pat})}

    def q3_session(self):
        return {r[0]: int(r[1]) for r in self.x(
            f"SELECT sid, sum(tokens) s FROM {self.T('api')} GROUP BY sid HAVING sum(tokens) > 0")}

    def q3_day(self):
        return {int(r[0]): int(r[1]) for r in self.x(
            f"SELECT CAST(floor(ts/{DAY}) AS BIGINT) d, sum(tokens) FROM {self.T('api')} WHERE tokens > 0 GROUP BY 1")}

    def q3_role(self, role):
        return {r[0]: int(r[1]) for r in self.x(
            f"""SELECT sid, sum(s) t FROM (SELECT sid, list_sum(list_transform(
                    list_zip(json_extract_string(body, '$[*].role'), CAST(json_extract(body, '$[*].tokens') AS BIGINT[])),
                    lambda x: CASE WHEN x[1] = $r THEN x[2] ELSE 0 END)) s FROM {self.T('api')})
                GROUP BY sid HAVING sum(s) > 0""", {"r": role})}

    def erase(self, user):
        rows = self.x(f"SELECT sid, turn, body FROM {self.T('api')} WHERE contains(body, ?)", [marker(user)])
        upd = erase_api_rows(rows, user)
        sids = sorted({r[0] for r in upd})
        gone = []
        if sids:
            ne = {s: n for s, n in self.x(
                f"SELECT sid, count(*) FILTER (WHERE body != '[]') FROM {self.T('api')} WHERE sid IN (SELECT unnest(?)) GROUP BY sid",
                [sids])}
            cnt = dict(ne)  # non-empty requests before the rewrite; every rewritten row was non-empty
            for s, t, ts, tok, body in upd:
                if body == "[]":
                    cnt[s] -= 1
            gone = [s for s in sids if cnt.get(s, 0) == 0]
        self._apply("api", ["sid", "turn"], upd, ["sid VARCHAR", "turn INTEGER", "ts DOUBLE", "tokens BIGINT",
                                                  "body VARCHAR"], gone)
        return {"rows_read": len(rows), "rows_rewritten": len(upd), "sessions_affected": len(sids),
                "sessions_removed": len(gone)}


class DuckNorm(_Duck):
    layout = "norm"

    def __init__(self, kind="duckdb", **kw):
        super().__init__(kind, rg_rows={"messages": 20000, "requests": 50000, "sessions": 100000}, **kw)
        self.name = f"{kind}_norm" if kind == "duckdb" else "parquet_norm_zstd"
        self.family = "duckdb" if kind == "duckdb" else "parquet"
        self.tables = ["messages", "requests", "sessions"]

    def build(self, d):
        t0 = time.perf_counter()
        self._load("messages", os.path.join(d, "messages.parquet"), "sid, ord")
        self._load("requests", os.path.join(d, "requests.parquet"), "sid, turn")
        self._load("sessions", os.path.join(d, "sessions.parquet"), "sid")
        self._finish()
        n = sum(self.x(f"SELECT count(*) FROM {self.T(t)}")[0][0] for t in self.tables)
        return {"ingest_s": time.perf_counter() - t0, "rows": n}

    def q1(self, sid, t):
        rows = self.x(f"""SELECT m.role, m.content, m.tool_name, m.tokens, m.ts, m."user", m.extra
            FROM (SELECT sid, unnest(ords) o, generate_subscripts(ords, 1) i FROM {self.T('requests')}
                  WHERE sid = $s AND turn = $t) r
            JOIN (SELECT * FROM {self.T('messages')} WHERE sid = $s) m ON m.ord = r.o ORDER BY r.i""",
                      {"s": sid, "t": t})
        return body_of(rows)

    def q2_tool(self, tool):
        return {r[0] for r in self.x(f"SELECT DISTINCT sid FROM {self.T('messages')} WHERE tool_name = ?", [tool])}

    def q2_sub(self, pat):
        return {r[0] for r in self.x(f"SELECT DISTINCT sid FROM {self.T('messages')} WHERE contains(content, ?)", [pat])}

    def q3_session(self):
        return {r[0]: int(r[1]) for r in self.x(
            f"SELECT sid, sum(tokens) FROM {self.T('requests')} GROUP BY sid HAVING sum(tokens) > 0")}

    def q3_day(self):
        return {int(r[0]): int(r[1]) for r in self.x(
            f"SELECT CAST(floor(ts/{DAY}) AS BIGINT), sum(tokens) FROM {self.T('requests')} WHERE tokens > 0 GROUP BY 1")}

    def q3_role(self, role):
        return {r[0]: int(r[1]) for r in self.x(
            f"""SELECT r.sid, sum(m.tokens) FROM (SELECT sid, unnest(ords) o FROM {self.T('requests')}) r
                JOIN (SELECT sid, ord, tokens FROM {self.T('messages')} WHERE role = ?) m
                ON m.sid = r.sid AND m.ord = r.o GROUP BY r.sid HAVING sum(m.tokens) > 0""", [role])}

    def erase(self, user):
        dl = self.x(f"SELECT sid, ord, tokens FROM {self.T('messages')} WHERE \"user\" = ?", [user])
        deleted = {}
        for sid, o, tok in dl:
            deleted.setdefault(sid, {})[o] = int(tok)
        sids = sorted(deleted)
        if self.kind == "duckdb":
            self.con.execute("DELETE FROM messages WHERE \"user\" = ?", [user])
        else:
            self._write_parquet(f"SELECT * FROM {self.T('messages')} WHERE \"user\" IS DISTINCT FROM {_q(user)} ORDER BY sid, ord",
                                "messages")
        reqs, ts_of = [], {}
        if sids:
            reqs = self.x(f"SELECT sid, turn, ords, tokens FROM {self.T('requests')} WHERE sid IN (SELECT unnest(?))", [sids])
            ts_of = {(s, o): ts for s, o, ts in
                     self.x(f"SELECT sid, ord, ts FROM {self.T('messages')} WHERE sid IN (SELECT unnest(?))", [sids])}
        upd = recompute_requests(reqs, deleted, ts_of)
        cnt = {}
        upd_m = {(s, t): new for s, t, _, _, new in upd}
        for s, t, ords, _ in reqs:
            n = upd_m.get((s, t), ords)
            if len(n):
                cnt[s] = cnt.get(s, 0) + 1
        gone = [s for s in sids if cnt.get(s, 0) == 0]
        self._apply("requests", ["sid", "turn"], upd, ["sid VARCHAR", "turn INTEGER", "ts DOUBLE", "tokens BIGINT",
                                                       "ords INTEGER[]"], gone)
        if gone:
            if self.kind == "duckdb":
                self.con.execute("DELETE FROM sessions WHERE sid IN (SELECT sid FROM gone)")
            else:
                self._write_parquet(f"SELECT * FROM {self.T('sessions')} WHERE sid NOT IN (SELECT sid FROM gone) ORDER BY sid",
                                    "sessions")
        return {"messages_deleted": len(dl), "requests_rewritten": len(upd), "sessions_affected": len(sids),
                "sessions_removed": len(gone)}


def version():
    return duckdb.__version__
