"""Phase-2 system variants with matched query semantics.

Adds to the phase-1 systems, without changing their storage layout or query semantics:
  * derived (precomputed) data for Q3-role, built at ingest by SQL inside each engine and maintained under
    erasure:  api layouts  -> rrole(sid, turn, role, tokens)  (per-request role-token rows);
              norm layouts -> live(sid, ord, role, tokens, nreq) (per-message tokens and the number of requests
                              that contain the message, i.e. the information of prototype D's liveness table);
              ClickHouse api additionally a MATERIALIZED VIEW into a SummingMergeTree agg(sid, role, tokens),
              created before ingest (so ingest pays for it), maintained under erasure by negative rows.
    q3_role_pre / q3_role_mv answer Q3-role from that data.
  * erasure split into E1 (logical: erased rows invisible to every query) and E2 (physical: no erased byte
    recoverable from the files of the database), with the engine-specific steps between them (e2_steps()).
  * scan_files(): files that hold the system's data, grouped by class, for the planted-marker scan; decoded()
    for codecs whose output hides literals (ClickHouse .bin, Parquet pages, zstd streams).
  * cold-cache hooks (cold_files, cold_close, cold_open).
  * DuckDB/Parquet tuning knobs: threads, preserve_insertion_order, byte-bounded Parquet row groups, query style.
"""
from __future__ import annotations

import glob
import json
import os
import shutil
import subprocess
import time

from . import ch as CH
from . import duck as DU
from . import pg as PG
from . import zfile as ZF
from .base import erase_api_rows, marker
from ..common import PROCESSED


def _files_under(p):
    out = []
    for root, _, fs in os.walk(p):
        for f in fs:
            out.append(os.path.join(root, f))
    return out


def _role_sums(body_str):
    acc = {}
    for m in json.loads(body_str):
        acc[m["role"]] = acc.get(m["role"], 0) + int(m.get("tokens") or 0)
    return acc


# ============================================================================ PostgreSQL
PG_DATA = os.path.join(PROCESSED, "pg_data")


class _PG2:
    e1_kind = "DELETE/UPDATE in one transaction (no VACUUM)"

    def reconnect(self):
        try:
            self.conn.close()
        except Exception:
            pass
        import psycopg
        self.conn = psycopg.connect(PG.DSN, autocommit=True)

    def _relfiles(self):
        """data files (all forks/segments) of the system's tables, their TOAST tables and all indexes"""
        rels = self.x("""select c.oid from pg_class c where c.relname = any(%s)
                         union select c.reltoastrelid from pg_class c where c.relname = any(%s) and c.reltoastrelid <> 0
                         union select i.indexrelid from pg_index i join pg_class c on c.oid = i.indrelid where c.relname = any(%s)
                         union select i.indexrelid from pg_index i join pg_class c on c.oid = i.indrelid
                               join pg_class b on b.reltoastrelid = c.oid where b.relname = any(%s)""",
                      (self.all_tables,) * 4)
        out = []
        for (oid,) in rels:
            p = self.x("select pg_relation_filepath(%s)", (oid,))[0][0]
            if not p:
                continue
            base = os.path.join(PG_DATA, p)
            for f in [base] + glob.glob(base + ".[0-9]*") + [base + s for s in ("_fsm", "_vm", "_init")]:
                if os.path.exists(f):
                    out.append(f)
        return out

    def scan_files(self):
        self.x("checkpoint")
        return {"table": self._relfiles(), "wal": sorted(glob.glob(os.path.join(PG_DATA, "pg_wal", "0*")))}

    def cold_files(self):
        return _files_under(PG_DATA)

    def pre_cell(self):
        """rotate WAL so that segments written by earlier cells are removed (wal_recycle=off) -> WAL scans
        of this cell only see this cell's records; returns the WAL files to check for stale markers"""
        for _ in range(2):
            self.x("select pg_switch_wal()")
            self.x("checkpoint")
        return {"wal": sorted(glob.glob(os.path.join(PG_DATA, "pg_wal", "0*")))}

    def e2_steps(self):
        base = self.content_tables

        def vac():
            for t in base:
                self.x(f"vacuum {t}")
            self.x("checkpoint")

        def vacfull():
            for t in base:
                self.x(f"vacuum full {t}")
            self.x("checkpoint")

        def walrot():
            self.x("select pg_switch_wal()")
            self.x("checkpoint")
            self.x("select pg_switch_wal()")
            self.x("checkpoint")
        return [("vacuum+checkpoint", vac), ("vacuum_full+checkpoint", vacfull), ("wal_switch+checkpoint x2", walrot)]

    def derived_bytes(self):
        return {t: int(self.x("select pg_total_relation_size(%s)", (t,))[0][0]) for t in self.derived_tables}

    def drop(self):
        for t in self.derived_tables:
            self.x(f"drop table if exists {t}")
        super().drop()


class PG2Api(_PG2, PG.PGApi):
    def __init__(self, codec="pglz"):
        super().__init__(codec)
        self.rr = f"{self.t}_rrole"
        self.derived_tables = [self.rr]
        self.content_tables = [self.t]
        self.all_tables = self.tables + self.derived_tables

    def _rrole_sql(self, where=""):
        return f"""insert into {self.rr} select sid, turn, e->>'role', sum((e->>'tokens')::int8)
                   from {self.t}, json_array_elements(replace(body, '\\u0000', '\\ufffd')::json) e {where}
                   group by 1, 2, 3"""

    def derive(self):
        self.x(f"drop table if exists {self.rr}")
        t0 = time.perf_counter()
        self.x(f"create table {self.rr} (sid text, turn int, role text, tokens int8)")
        self.x(self._rrole_sql())
        self.x(f"vacuum analyze {self.rr}")
        return {"derive_s": time.perf_counter() - t0}

    def q3_role_pre(self, role):
        return {r[0]: int(r[1]) for r in self.x(
            f"select sid, sum(tokens) from {self.rr} where role = %s group by sid having sum(tokens) > 0", (role,))}

    def erase_e1(self, user):
        tp = time.perf_counter()
        aff = sorted({r[0] for r in self.x(f"select sid from {self.t} where strpos(body, %s) > 0", (marker(user),))})
        t1 = time.perf_counter()
        st = self.erase(user)
        t0 = time.perf_counter()
        st["e1_s"] = t0 - t1
        with self.conn.transaction():
            self.x(f"delete from {self.rr} where sid = any(%s)", (aff,))
            self.x(self._rrole_sql("where sid = any(%s)"), (aff,))
        st["derived_maint_s"] = (t1 - tp) + (time.perf_counter() - t0)
        return st

    def visible(self, user):
        return int(self.x(f"select count(*) from {self.t} where strpos(body, %s) > 0", (marker(user),))[0][0])


class PG2Norm(_PG2, PG.PGNorm):
    def __init__(self, codec="pglz"):
        super().__init__(codec)
        self.lv = f"{self.p}_live"
        self.derived_tables = [self.lv]
        self.content_tables = [self.m]
        self.all_tables = self.tables + self.derived_tables

    def derive(self):
        self.x(f"drop table if exists {self.lv}")
        t0 = time.perf_counter()
        self.x(f"create table {self.lv} (sid text, ord int, role text, tokens int8, nreq int8)")
        self.x(f"""insert into {self.lv} select m.sid, m.ord, m.role, m.tokens, count(*)
                   from {self.r} r cross join lateral unnest(r.ords) o join {self.m} m on m.sid = r.sid and m.ord = o
                   group by m.sid, m.ord, m.role, m.tokens""")
        self.x(f"vacuum analyze {self.lv}")
        return {"derive_s": time.perf_counter() - t0}

    def q3_role_pre(self, role):
        return {r[0]: int(r[1]) for r in self.x(
            f"select sid, sum(tokens * nreq) from {self.lv} where role = %s group by sid having sum(tokens * nreq) > 0",
            (role,))}

    def erase_e1(self, user):
        tp = time.perf_counter()
        dl = self.x(f"select sid, ord from {self.m} where usr = %s", (user,))
        t1 = time.perf_counter()
        st = self.erase(user)
        t0 = time.perf_counter()
        st["e1_s"] = t0 - t1
        self.x(f"""delete from {self.lv} l using (select unnest(%s::text[]) sid, unnest(%s::int[]) ord) d
                   where l.sid = d.sid and l.ord = d.ord""", ([r[0] for r in dl], [r[1] for r in dl]))
        st["derived_maint_s"] = (t1 - tp) + (time.perf_counter() - t0)
        return st

    def visible(self, user):
        return int(self.x(f"select count(*) from {self.m} where usr = %s", (user,))[0][0])


# ============================================================================ ClickHouse
CH_DATA = os.path.join(PROCESSED, "ch_data")
CH_TBL_SETTINGS = "SETTINGS old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, max_cleanup_delay_period = 1"


class _CH2:
    """variant 'lwd': E1 = lightweight DELETE FROM (row mask) + re-insert; E2 = ALTER TABLE .. APPLY DELETED MASK
    (mutations_sync=2) then removal of outdated parts.  variant 'mut': E1 = ALTER TABLE .. DELETE with
    mutations_sync=2 (phase-1 semantics); E2 = removal of outdated parts."""

    def _setup2(self, variant):
        self.variant = variant
        self.name = self.name + "_" + variant
        self.e1_kind = ("lightweight DELETE FROM + re-insert" if variant == "lwd"
                        else "ALTER TABLE DELETE, mutations_sync=2 + re-insert")

    def _delete(self, table, where):
        if self.variant == "lwd":
            self.cmd(f"delete from {CH.DB}.{table} where {where}", settings={"lightweight_deletes_sync": 2})
        else:
            self.cmd(f"alter table {CH.DB}.{table} delete where {where}", settings={"mutations_sync": 2})

    def cmd(self, sql, settings=None):
        # phase-1 code issues ALTER ... DELETE through cmd(); route it through the variant
        s = sql.strip()
        if s.lower().startswith("alter table") and " delete where " in s.lower() and getattr(self, "variant", "mut") == "lwd":
            tbl = s.split()[2].split(".")[-1]
            where = s[s.lower().index(" delete where ") + len(" delete where "):]
            return self.c.command(f"delete from {CH.DB}.{tbl} where {where}", settings={"lightweight_deletes_sync": 2})
        return self.c.command(sql, settings=settings)

    def reconnect(self):
        try:
            self.c.close()
        except Exception:
            pass
        self.c = CH.client()

    def _paths(self, t):
        r = self.q(f"select data_paths from system.tables where database = '{CH.DB}' and name = '{t}'")
        return list(r[0][0]) if r else []

    def scan_files(self):
        out = []
        for t in self.content_tables:
            for p in self._paths(t):
                out += _files_under(p)
        return {"parts": out}

    def decoded(self, files, needles):
        """decompress every .bin with `clickhouse compressor -d` and search the plain bytes"""
        found = {k: False for k in needles}
        for f in files:
            if not f.endswith(".bin"):
                continue
            try:
                with open(f, "rb") as fh:
                    p = subprocess.run(["clickhouse", "compressor", "-d"], stdin=fh, capture_output=True)
            except FileNotFoundError:
                continue  # outdated part removed while scanning: its bytes are gone
            data = p.stdout
            for k, n in needles.items():
                if not found[k] and n in data:
                    found[k] = True
        return found

    def cold_files(self):
        return _files_under(CH_DATA)

    def _outdated(self):
        tl = ",".join(f"'{t}'" for t in self.tables + self.derived_tables)
        return int(self.q(f"select count() from system.parts where database = '{CH.DB}' and table in ({tl}) and not active")[0][0])

    def e2_steps(self):
        def apply_mask():
            for t in self.content_tables:
                self.c.command(f"alter table {CH.DB}.{t} apply deleted mask", settings={"mutations_sync": 2})

        def cleanup():
            t0 = time.perf_counter()
            while self._outdated() > 0 and time.perf_counter() - t0 < 900:
                time.sleep(0.2)
            if self._outdated() > 0:
                raise RuntimeError("outdated parts still present after 900 s")
        steps = [("apply_deleted_mask", apply_mask)] if self.variant == "lwd" else []
        return steps + [("outdated_parts_removed", cleanup)]

    def derived_bytes(self):
        out = {}
        for t in self.derived_tables:
            r = self.q(f"select sum(bytes_on_disk) from system.parts where active and database = '{CH.DB}' and table = '{t}'")
            out[t] = int(r[0][0] or 0)
        return out

    def drop(self):
        for t in getattr(self, "views", []):
            self.c.command(f"drop view if exists {CH.DB}.{t} sync")
        for t in self.derived_tables:
            self.c.command(f"drop table if exists {CH.DB}.{t} sync")
        super().drop()


class CH2Api(_CH2, CH.CHApi):
    def __init__(self, level=3, variant="lwd", mv=True):
        super().__init__(level)
        self._setup2(variant)
        self.rr, self.agg, self.mv = f"{self.t}_rrole", f"{self.t}_agg", f"{self.t}_mv"
        self.use_mv = mv
        self.derived_tables = [self.rr] + ([self.agg] if mv else [])
        self.views = [self.mv] if mv else []
        self.content_tables = [self.t]

    def build(self, d):
        Z = self.Z
        for v in self.views:
            self.c.command(f"drop view if exists {CH.DB}.{v} sync")
        self.cmd(f"drop table if exists {CH.DB}.{self.t} sync")
        self.cmd(f"""create table {CH.DB}.{self.t} (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z},
                     ts Float64 {Z}, tokens Int64 {Z}, body String {Z}) engine = MergeTree order by (sid, turn)
                     {CH_TBL_SETTINGS}""")
        if self.use_mv:
            self.cmd(f"drop table if exists {CH.DB}.{self.agg} sync")
            self.cmd(f"""create table {CH.DB}.{self.agg} (sid String {Z}, role LowCardinality(String) {Z}, tokens Int64 {Z})
                         engine = SummingMergeTree order by (role, sid) {CH_TBL_SETTINGS}""")
            self.cmd(f"""create materialized view {CH.DB}.{self.mv} to {CH.DB}.{self.agg} as
                         select sid, JSONExtractString(x, 'role') as role, sum(JSONExtractInt(x, 'tokens')) as tokens
                         from {CH.DB}.{self.t} array join JSONExtractArrayRaw(body) as x group by sid, role""")
        t0 = time.perf_counter()
        n = self._insert_parquet(self.t, os.path.join(d, "api.parquet"), None, rows=500)
        t_load = time.perf_counter() - t0
        t_opt = self._optimize()
        if self.use_mv:
            self.cmd(f"optimize table {CH.DB}.{self.agg} final")
        return {"ingest_s": time.perf_counter() - t0, "load_s": t_load, "optimize_s": t_opt, "rows": n,
                "mv_at_ingest": self.use_mv}

    def _rrole_sql(self, where=""):
        return f"""insert into {CH.DB}.{self.rr} select sid, turn, JSONExtractString(x, 'role') as role,
                   sum(JSONExtractInt(x, 'tokens')) from {CH.DB}.{self.t} array join JSONExtractArrayRaw(body) as x
                   {where} group by sid, turn, role"""

    def derive(self):
        Z = self.Z
        self.cmd(f"drop table if exists {CH.DB}.{self.rr} sync")
        t0 = time.perf_counter()
        self.cmd(f"""create table {CH.DB}.{self.rr} (sid String {Z}, turn Int32 {Z}, role LowCardinality(String) {Z},
                     tokens Int64 {Z}) engine = MergeTree order by (role, sid, turn) {CH_TBL_SETTINGS}""")
        self.cmd(self._rrole_sql())
        self.cmd(f"optimize table {CH.DB}.{self.rr} final")
        return {"derive_s": time.perf_counter() - t0}

    def q3_role_pre(self, role):
        return {r[0]: int(r[1]) for r in self.q(
            f"select sid, sum(tokens) s from {CH.DB}.{self.rr} where role = {{r:String}} group by sid having s > 0",
            {"r": role})}

    def q3_role_mv(self, role):
        return {r[0]: int(r[1]) for r in self.q(
            f"select sid, sum(tokens) s from {CH.DB}.{self.agg} where role = {{r:String}} group by sid having s > 0",
            {"r": role})}

    def erase_e1(self, user):
        tp = time.perf_counter()
        rows = self.q(f"select sid, turn, body from {CH.DB}.{self.t} where position(body, {{m:String}}) > 0",
                      {"m": marker(user)})
        neg = {}
        if self.use_mv:
            for sid, turn, body in rows:
                if f'"user":{json.dumps(user, ensure_ascii=False)}' in body:
                    for r, v in _role_sums(body).items():
                        neg[(sid, r)] = neg.get((sid, r), 0) + v
        t1 = time.perf_counter()
        st = self.erase(user)
        t0 = time.perf_counter()
        st["e1_s"] = t0 - t1
        sids = sorted({r[0] for r in rows})
        if sids:
            self._delete(self.rr, f"sid in {CH._arr(sids)}")
            self.cmd(self._rrole_sql(f"where sid in {CH._arr(sids)}"))
            if neg:
                self.c.insert(f"{CH.DB}.{self.agg}", [[s, r, -v] for (s, r), v in neg.items()],
                              column_names=["sid", "role", "tokens"])
        st["derived_maint_s"] = (t1 - tp) + (time.perf_counter() - t0)
        return st

    def visible(self, user):
        return int(self.q(f"select count() from {CH.DB}.{self.t} where position(body, {{m:String}}) > 0",
                          {"m": marker(user)})[0][0])


class CH2Norm(_CH2, CH.CHNorm):
    def __init__(self, level=3, variant="lwd"):
        super().__init__(level)
        self._setup2(variant)
        self.lv = f"live_z{level}"
        self.derived_tables = [self.lv]
        self.views = []
        self.content_tables = [self.m]

    def build(self, d):
        # same tables as phase 1 plus the cleanup settings
        Z = self.Z
        for t in self.tables:
            self.cmd(f"drop table if exists {CH.DB}.{t} sync")
        self.cmd(f"""create table {CH.DB}.{self.m} (sid String {Z}, ord Int32 {Z}, parent Int32 {Z},
                     role LowCardinality(String) {Z}, content Nullable(String) {Z}, tool_name Nullable(String) {Z},
                     tokens Int64 {Z}, ts Float64 {Z}, usr String {Z}, extra Nullable(String) {Z})
                     engine = MergeTree order by (sid, ord) {CH_TBL_SETTINGS}""")
        self.cmd(f"""create table {CH.DB}.{self.r} (sid String {Z}, turn Int32 {Z}, ts Float64 {Z}, tokens Int64 {Z},
                     ords Array(Int32) {Z}) engine = MergeTree order by (sid, turn) {CH_TBL_SETTINGS}""")
        self.cmd(f"""create table {CH.DB}.{self.s} (sid String {Z}, tenant Nullable(String) {Z})
                     engine = MergeTree order by sid {CH_TBL_SETTINGS}""")
        t0 = time.perf_counter()
        n = self._insert_parquet(self.m, os.path.join(d, "messages.parquet"), None, rows=20000, rename={"user": "usr"})
        n += self._insert_parquet(self.r, os.path.join(d, "requests.parquet"), None, rows=20000)
        n += self._insert_parquet(self.s, os.path.join(d, "sessions.parquet"), ["sid", "tenant"], rows=50000)
        t_load = time.perf_counter() - t0
        t_opt = self._optimize()
        return {"ingest_s": time.perf_counter() - t0, "load_s": t_load, "optimize_s": t_opt, "rows": n}

    def derive(self):
        Z = self.Z
        self.cmd(f"drop table if exists {CH.DB}.{self.lv} sync")
        t0 = time.perf_counter()
        self.cmd(f"""create table {CH.DB}.{self.lv} (sid String {Z}, ord Int32 {Z}, role LowCardinality(String) {Z},
                     tokens Int64 {Z}, nreq Int64 {Z}) engine = MergeTree order by (role, sid, ord) {CH_TBL_SETTINGS}""")
        self.cmd(f"""insert into {CH.DB}.{self.lv} select m.sid, m.ord, m.role, m.tokens, count()
                     from (select sid, arrayJoin(ords) as o from {CH.DB}.{self.r}) r
                     inner join (select sid, ord, role, tokens from {CH.DB}.{self.m}) m on r.sid = m.sid and r.o = m.ord
                     group by m.sid, m.ord, m.role, m.tokens""")
        self.cmd(f"optimize table {CH.DB}.{self.lv} final")
        return {"derive_s": time.perf_counter() - t0}

    def q3_role_pre(self, role):
        return {r[0]: int(r[1]) for r in self.q(
            f"select sid, sum(tokens * nreq) s from {CH.DB}.{self.lv} where role = {{r:String}} group by sid having s > 0",
            {"r": role})}

    def erase_e1(self, user):
        tp = time.perf_counter()
        dl = self.q(f"select sid, ord from {CH.DB}.{self.m} where usr = {{u:String}}", {"u": user})
        t1 = time.perf_counter()
        st = self.erase(user)
        t0 = time.perf_counter()
        st["e1_s"] = t0 - t1
        if dl:
            keys = ",".join(f"({CH._lit(s)},{o})" for s, o in dl)
            self._delete(self.lv, f"(sid, ord) in ({keys})")
        st["derived_maint_s"] = (t1 - tp) + (time.perf_counter() - t0)
        return st

    def visible(self, user):
        return int(self.q(f"select count() from {CH.DB}.{self.m} where usr = {{u:String}}", {"u": user})[0][0])


# ============================================================================ DuckDB / Parquet
class _Duck2:
    """tuning knobs: threads (None = DuckDB default = all cores), pio (preserve_insertion_order),
    rg_bytes (Parquet ROW_GROUP_SIZE_BYTES; None = phase-1 row-count row groups), qstyle ('p1' | 'tuned')."""

    def _setup2(self, threads, pio, rg_bytes, qstyle, rg_rows_p1):
        self.threads, self.pio, self.rg_bytes, self.qstyle = threads, pio, rg_bytes, qstyle
        self.con.execute(f"SET preserve_insertion_order={'true' if pio else 'false'}")
        if threads:
            self.con.execute(f"SET threads={threads}")
        self.rg_rows = rg_rows_p1 if rg_bytes is None else None
        self.settings_used = {"threads": threads or os.cpu_count(), "preserve_insertion_order": pio,
                              "row_group": (f"{rg_bytes} bytes (ROW_GROUP_SIZE 122880 cap)" if rg_bytes
                                            else f"rows {rg_rows_p1}"),
                              "memory_limit": os.environ.get("EAB_DUCK_MEM", "8GB"), "qstyle": qstyle}
        self.e1_kind = ("DELETE/UPDATE (logical until CHECKPOINT)" if self.kind == "duckdb"
                        else "copy-on-write rewrite of the affected Parquet files (E1 = E2)")

    def _load_p1(self, t, src, order):
        return DU._Duck._load(self, t, src, order)

    def _load(self, t, src, order):
        # no OOM fallback in phase 2: a failure under the fixed knobs is the result
        self._load1(t, src, order)

    def _write_parquet(self, select_sql, t):
        if self.rg_bytes is None:
            return super()._write_parquet(select_sql, t)
        tmp = self.f(t) + ".tmp"
        self.con.execute(f"""COPY ({select_sql}) TO {DU._q(tmp)} (FORMAT parquet, COMPRESSION zstd,
                             ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '{self.rg_bytes}')""")
        os.replace(tmp, self.f(t))

    def _settings_sql(self):
        s = [f"SET temp_directory={DU._q(os.path.join(self.dir, 'spill'))}",
             f"SET preserve_insertion_order={'true' if self.pio else 'false'}",
             f"SET memory_limit='{os.environ.get('EAB_DUCK_MEM', '8GB')}'"]
        if self.threads:
            s.append(f"SET threads={self.threads}")
        return s

    def reconnect(self):
        import duckdb
        try:
            self.con.close()
        except Exception:
            pass
        self.con = duckdb.connect(self.db)
        for s in self._settings_sql():
            self.con.execute(s)
        self._post_reconnect()

    def _post_reconnect(self):
        pass

    def cold_close(self):
        self.con.close()

    def cold_files(self):
        return _files_under(self.dir)

    def scan_files(self):
        if self.kind == "duckdb":
            fs = [self.db] + ([self.db + ".wal"] if os.path.exists(self.db + ".wal") else [])
            return {"db": fs}
        return {"files": sorted(glob.glob(os.path.join(self.dir, "*.parquet")))}

    def decoded(self, files, needles):
        if self.kind == "duckdb":
            return None
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
        found = {k: False for k in needles}
        for f in files:
            t = pq.read_table(f)
            for name in t.column_names:
                col = t.column(name)
                if str(col.type) not in ("string", "large_string"):
                    continue
                for k, n in needles.items():
                    if not found[k] and pc.any(pc.match_substring(col, n.decode("utf-8"))).as_py():
                        found[k] = True
        return found

    def e2_steps(self):
        if self.kind != "duckdb":
            return []

        def ckpt():
            self.con.execute("CHECKPOINT")

        def compact():
            new = self.db + ".compact"
            if os.path.exists(new):
                os.remove(new)
            self.con.execute("CHECKPOINT")
            dbname = self.con.execute("select current_database()").fetchone()[0]
            self.con.execute(f"ATTACH {DU._q(new)} AS cmp")
            self.con.execute(f"COPY FROM DATABASE {dbname} TO cmp")
            self.con.execute("DETACH cmp")
            self.con.close()
            os.replace(new, self.db)
            if os.path.exists(self.db + ".wal"):
                os.remove(self.db + ".wal")
            self.reconnect()
        return [("checkpoint", ckpt), ("copy_from_database_compaction", compact)]

    def derived_bytes(self):
        if self.kind == "duckdb":
            return {"in_db_file": None}
        return {t: os.path.getsize(self.f(t)) for t in self.derived_tables}


class Duck2Api(_Duck2, DU.DuckApi):
    def __init__(self, kind="duckdb", threads=None, pio=False, rg_bytes="64MB", qstyle="tuned"):
        DU.DuckApi.__init__(self, kind)
        self._setup2(threads, pio, rg_bytes, qstyle, {"api": 2000, "rrole": 100000})
        self.derived_tables = ["rrole"]

    def nbytes(self):
        nb = super().nbytes()
        if self.kind != "duckdb":
            nb = {k: v for k, v in nb.items() if k in self.tables}
        return nb

    def _rrole_select(self, where=""):
        return f"""SELECT sid, turn, role, sum(tok) AS tokens FROM (
                     SELECT sid, turn, unnest(json_extract_string(body, '$[*].role')) AS role,
                            unnest(CAST(json_extract(body, '$[*].tokens') AS BIGINT[])) AS tok
                     FROM {self.T('api')} {where}) GROUP BY sid, turn, role"""

    def derive(self):
        t0 = time.perf_counter()
        if self.kind == "duckdb":
            b0 = os.path.getsize(self.db)
            self.con.execute(f"CREATE TABLE rrole AS {self._rrole_select()} ORDER BY sid, turn")
            self.con.execute("CHECKPOINT")
            dt = time.perf_counter() - t0
            self._derived_db_bytes = os.path.getsize(self.db) - b0
        else:
            self._write_parquet(f"{self._rrole_select()} ORDER BY sid, turn", "rrole")
            dt = time.perf_counter() - t0
        return {"derive_s": dt}

    def derived_bytes(self):
        if self.kind == "duckdb":
            return {"db_file_growth": int(getattr(self, "_derived_db_bytes", 0))}
        return super().derived_bytes()

    def q3_role_pre(self, role):
        return {r[0]: int(r[1]) for r in self.x(
            f"SELECT sid, sum(tokens) FROM {self.T('rrole')} WHERE role = ? GROUP BY sid HAVING sum(tokens) > 0", [role])}

    def q2_sub(self, pat):
        if self.qstyle == "p1":
            return super().q2_sub(pat)
        return {r[0] for r in self.x(
            f"""WITH c AS MATERIALIZED (SELECT sid, body FROM {self.T('api')} WHERE contains(body, $p))
                SELECT DISTINCT sid FROM c WHERE
                len(list_filter(json_extract_string(body, '$[*].content'), lambda x: contains(x, $p))) > 0""",
            {"p": pat})}

    def q3_role(self, role):
        if self.qstyle == "p1":
            return super().q3_role(role)
        # prefilter on the raw body is exact: a message with this role contains the substring '"role":<role>'
        return {r[0]: int(r[1]) for r in self.x(
            f"""WITH c AS MATERIALIZED (SELECT sid, body FROM {self.T('api')} WHERE contains(body, $m))
                SELECT sid, sum(s) t FROM (SELECT sid, list_sum(list_transform(
                    list_zip(json_extract_string(body, '$[*].role'), CAST(json_extract(body, '$[*].tokens') AS BIGINT[])),
                    lambda x: CASE WHEN x[1] = $r THEN x[2] ELSE 0 END)) s FROM c)
                GROUP BY sid HAVING sum(s) > 0""", {"r": role, "m": '"role":' + json.dumps(role, ensure_ascii=False)})}

    def erase_e1(self, user):
        tp = time.perf_counter()
        rows = self.x(f"SELECT DISTINCT sid FROM {self.T('api')} WHERE contains(body, ?)", [marker(user)])
        t1 = time.perf_counter()
        st = self.erase(user)
        t0 = time.perf_counter()
        st["e1_s"] = t0 - t1
        sids = [r[0] for r in rows]
        if sids:
            if self.kind == "duckdb":
                self.con.execute("DELETE FROM rrole WHERE sid IN (SELECT unnest(?))", [sids])
                self.con.execute(f"INSERT INTO rrole {self._rrole_select('WHERE sid IN (SELECT unnest($s))')}", {"s": sids})
            else:
                self.con.execute("CREATE OR REPLACE TEMP TABLE aff AS SELECT unnest(?) AS sid", [sids])
                self._write_parquet(f"""SELECT * FROM (SELECT * FROM {self.T('rrole')} WHERE sid NOT IN (SELECT sid FROM aff)
                                        UNION ALL {self._rrole_select('WHERE sid IN (SELECT sid FROM aff)')})
                                        ORDER BY sid, turn""", "rrole")
        st["derived_maint_s"] = (t1 - tp) + (time.perf_counter() - t0)
        return st

    def visible(self, user):
        return int(self.x(f"SELECT count(*) FROM {self.T('api')} WHERE contains(body, ?)", [marker(user)])[0][0])


class Duck2Norm(_Duck2, DU.DuckNorm):
    def __init__(self, kind="duckdb", threads=None, pio=False, rg_bytes="64MB", qstyle="tuned"):
        DU.DuckNorm.__init__(self, kind)
        self._setup2(threads, pio, rg_bytes, qstyle,
                     {"messages": 20000, "requests": 50000, "sessions": 100000, "live": 100000})
        self.derived_tables = ["live"]

    def nbytes(self):
        nb = super().nbytes()
        if self.kind != "duckdb":
            nb = {k: v for k, v in nb.items() if k in self.tables}
        return nb

    def _live_select(self):
        return f"""SELECT m.sid, m.ord, m.role, m.tokens, count(*) AS nreq
                   FROM (SELECT sid, unnest(ords) AS o FROM {self.T('requests')}) r
                   JOIN (SELECT sid, ord, role, tokens FROM {self.T('messages')}) m ON m.sid = r.sid AND m.ord = r.o
                   GROUP BY m.sid, m.ord, m.role, m.tokens"""

    def derive(self):
        t0 = time.perf_counter()
        if self.kind == "duckdb":
            b0 = os.path.getsize(self.db)
            self.con.execute(f"CREATE TABLE live AS {self._live_select()} ORDER BY sid, ord")
            self.con.execute("CHECKPOINT")
            dt = time.perf_counter() - t0
            self._derived_db_bytes = os.path.getsize(self.db) - b0
        else:
            self._write_parquet(f"{self._live_select()} ORDER BY sid, ord", "live")
            dt = time.perf_counter() - t0
        return {"derive_s": dt}

    def derived_bytes(self):
        if self.kind == "duckdb":
            return {"db_file_growth": int(getattr(self, "_derived_db_bytes", 0))}
        return super().derived_bytes()

    def q3_role_pre(self, role):
        return {r[0]: int(r[1]) for r in self.x(
            f"SELECT sid, sum(tokens * nreq) FROM {self.T('live')} WHERE role = ? GROUP BY sid HAVING sum(tokens * nreq) > 0",
            [role])}

    def erase_e1(self, user):
        tp = time.perf_counter()
        dl = self.x(f"SELECT sid, ord FROM {self.T('messages')} WHERE \"user\" = ?", [user])
        t1 = time.perf_counter()
        st = self.erase(user)
        t0 = time.perf_counter()
        st["e1_s"] = t0 - t1
        if dl:
            self.con.execute("CREATE OR REPLACE TEMP TABLE dl (sid VARCHAR, ord INTEGER)")
            self.con.executemany("INSERT INTO dl VALUES (?, ?)", [tuple(r) for r in dl])
            if self.kind == "duckdb":
                self.con.execute("DELETE FROM live USING dl WHERE live.sid = dl.sid AND live.ord = dl.ord")
            else:
                self._write_parquet(f"""SELECT l.* FROM {self.T('live')} l ANTI JOIN dl ON l.sid = dl.sid AND l.ord = dl.ord
                                        ORDER BY sid, ord""", "live")
        st["derived_maint_s"] = (t1 - tp) + (time.perf_counter() - t0)
        return st

    def visible(self, user):
        return int(self.x(f"SELECT count(*) FROM {self.T('messages')} WHERE \"user\" = ?", [user])[0][0])


# ============================================================================ zstd stream files
class _Z2:
    e1_kind = "decompress, filter, recompress the whole stream (E1 = E2)"

    def scan_files(self):
        return {}  # in-memory blobs; checked by decoded_blobs()

    def decoded_blobs(self, needles):
        found = {k: False for k in needles}
        blobs = [self.blob] if hasattr(self, "blob") else [self.mblob, self.rblob]
        for b in blobs:
            data = b"\n".join(self._lines(b))
            for k, n in needles.items():
                if not found[k] and n in data:
                    found[k] = True
        return found

    def raw_blobs(self, needles):
        blobs = [self.blob] if hasattr(self, "blob") else [self.mblob, self.rblob]
        return {k: any(n in b for b in blobs) for k, n in needles.items()}

    def e2_steps(self):
        return []

    def erase_e1(self, user):
        tp = time.perf_counter()
        tp = time.perf_counter()
        t1 = time.perf_counter()
        st = self.erase(user)
        t0 = time.perf_counter()
        st["e1_s"] = t0 - t1
        st["derived_maint_s"] = (t1 - tp) + (time.perf_counter() - t0)
        return st

    def visible(self, user):
        mk = marker(user).encode("utf-8")
        blobs = [self.blob] if hasattr(self, "blob") else [self.mblob]
        return sum(1 for b in blobs for ln in self._lines(b) if mk in ln)


class Z2Api(_Z2, ZF.ZApi):
    pass


class Z2Norm(_Z2, ZF.ZNorm):
    pass
