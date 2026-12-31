"""File-based layouts measured in the mutation study. Every layout is built from what a gateway receives:
API layouts and CAS from the request bodies, normalized layouts from the body-only normalizer's output, k1
prototypes from the parsed requests. Bytes are exact persisted bytes; latencies are PROVISIONAL (the host runs
other workloads concurrently).

Each builder returns an object with .nbytes() -> dict, .ingest_s, .q1(sid, t) -> bytes, .q3_role(role) -> dict.
"""
from __future__ import annotations

import json
import math
import os
import shutil
import time
from collections import defaultdict

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq  # noqa: F401
import zstandard as zstd

from eab.common import CORE_KEYS, join_msg, mjson, split_msg
from k1.model import canonical_request_bytes
from k1.stores import StoreA, StoreB, StoreD

from .cas import CAS
from .normalizer import SENT_J

READ = 1 << 22


def zparams(level=19, wlog=27):
    return zstd.ZstdCompressionParameters.from_level(level, window_log=wlog, enable_ldm=True)


def _comp(gen, level=19, wlog=27):
    c = zstd.ZstdCompressor(compression_params=zparams(level, wlog)).compressobj()
    out, raw = [], 0
    for b in gen:
        raw += len(b)
        out.append(c.compress(b))
    out.append(c.flush())
    return b"".join(out), raw


def _lines(blob, wlog=27):
    r = zstd.ZstdDecompressor(max_window_size=1 << max(wlog, 27)).stream_reader(blob, read_size=READ)
    rest = b""
    while True:
        ch = r.read(READ)
        if not ch:
            break
        parts = (rest + ch).split(b"\n")
        rest = parts.pop()
        yield from parts
    if rest:
        yield rest


# --------------------------------------------------------------------------------------------- zstd API
class ZApi:
    name = "zstd19_long27_api"

    def __init__(self, rows):
        """rows: list of (sid, turn, tenant, ts, tokens, body bytes)"""
        t0 = time.perf_counter()
        self.first = {}

        def gen():
            for i, (sid, t, _, _, _, body) in enumerate(rows):
                self.first.setdefault(sid, i)
                yield b'{"sid":' + json.dumps(sid, ensure_ascii=False).encode() + b',"t":%d,"messages":' % t + body + b"}\n"
        self.blob, self.raw = _comp(gen())
        self.ingest_s = time.perf_counter() - t0

    def nbytes(self):
        return {"stream": len(self.blob),
                "index": len(zstd.ZstdCompressor(level=3).compress(json.dumps(self.first).encode()))}

    @staticmethod
    def _parse(ln):
        j = ln.index(b',"messages":')
        head = json.loads(ln[:j] + b"}")
        return head["sid"], head["t"], ln[j + 12:-1]

    def q1(self, sid, t):
        target = self.first[sid] + t
        for i, ln in enumerate(_lines(self.blob)):
            if i == target:
                return self._parse(ln)[2]
        raise KeyError((sid, t))

    def q3_role(self, role):
        acc = defaultdict(int)
        for ln in _lines(self.blob):
            s, t, body = self._parse(ln)
            v = sum(int(m["tokens"]) for m in json.loads(body) if m["role"] == role)
            if v:
                acc[s] += v
        return dict(acc)


# --------------------------------------------------------------------------------------------- zstd normalized
class ZNorm:
    """two zstd-19 --long=27 streams: message rows and request rows (from a Normalizer)"""

    def __init__(self, norm, name):
        self.name = name
        t0 = time.perf_counter()

        def gm():
            for S in norm.sessions:
                js = json.dumps(S["sid"], ensure_ascii=False)
                for o, x in enumerate(S["rows"]):
                    if x.kind == "full":
                        yield ('{"sid":%s,"o":%d,"m":%s}\n' % (js, o, x.mj)).encode("utf-8")
                    elif x.kind == "meta":
                        yield ('{"sid":%s,"o":%d,"b":%d,"tpl":%s}\n' % (js, o, x.base, json.dumps(x.tpl, ensure_ascii=False))).encode("utf-8")
                    else:
                        yield ('{"sid":%s,"o":%d,"b":%d,"l":%d,"s":%s,"tpl":%s}\n' % (
                            js, o, x.base, x.lcp, json.dumps(x.suffix.decode("utf-8"), ensure_ascii=False),
                            json.dumps(x.tpl, ensure_ascii=False))).encode("utf-8")
        self.mblob, rm = _comp(gm())

        def gr():
            for S in norm.sessions:
                for t, (ts, tok, ords) in enumerate(S["reqs"]):
                    yield (json.dumps({"sid": S["sid"], "t": t, "ts": None if math.isnan(ts) else ts, "tok": tok,
                                       "ords": ords}, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        self.rblob, rr = _comp(gr())
        self.raw = rm + rr
        self.sids = [S["sid"] for S in norm.sessions]
        self.ingest_s = time.perf_counter() - t0

    def nbytes(self):
        return {"messages": len(self.mblob), "requests": len(self.rblob),
                "index": len(zstd.ZstdCompressor(level=3).compress(json.dumps(self.sids).encode()))}

    def _session_rows(self, sid):
        rows, seen = {}, False
        for ln in _lines(self.mblob):
            j = ln.index(b',"o":')
            s = json.loads(ln[7:j])
            if s == sid:
                seen = True
                d = json.loads(ln)
                rows[d["o"]] = d
            elif seen:
                break
        return rows

    @staticmethod
    def _resolve(rows, o, memo):
        """-> (message json str, content bytes)"""
        r = memo.get(o)
        if r is not None:
            return r
        d = rows[o]
        if "m" in d:
            mj = mjson(d["m"])
            c = d["m"].get("content")
            r = (mj, c.encode("utf-8") if isinstance(c, str) else None)
        else:
            bmj, bc = ZNorm._resolve(rows, d["b"], memo)
            c = bc if "l" not in d else bc[:d["l"]] + d["s"].encode("utf-8")
            r = (d["tpl"].replace(SENT_J, json.dumps(c.decode("utf-8"), ensure_ascii=False), 1), c)
        memo[o] = r
        return r

    def q1(self, sid, t):
        ords = None
        for ln in _lines(self.rblob):
            r = json.loads(ln)
            if r["sid"] == sid and r["t"] == t:
                ords = r["ords"]
                break
        rows = self._session_rows(sid)
        memo = {}
        return ("[" + ",".join(self._resolve(rows, o, memo)[0] for o in ords) + "]").encode("utf-8")

    def q3_role(self, role):
        tok = {}
        for ln in _lines(self.mblob):
            d = json.loads(ln)
            m = d["m"] if "m" in d else json.loads(d["tpl"])
            if m["role"] == role:
                tok[(d["sid"], d["o"])] = int(m["tokens"])
        acc = defaultdict(int)
        for ln in _lines(self.rblob):
            r = json.loads(ln)
            v = sum(tok.get((r["sid"], o), 0) for o in r["ords"])
            if v:
                acc[r["sid"]] += v
        return dict(acc)


# --------------------------------------------------------------------------------------------- Parquet via DuckDB
def _duck(tmp):
    con = duckdb.connect()
    con.execute("SET memory_limit='6GB'; SET threads=2; SET preserve_insertion_order=true")
    con.execute(f"SET temp_directory='{os.path.join(tmp, 'spill')}'")
    return con


class ParquetApi:
    name = "parquet_api_zstd"

    def __init__(self, rows, tmp):
        self.dir = os.path.join(tmp, "papi")
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        t0 = time.perf_counter()
        tab = pa.table({"sid": [r[0] for r in rows], "turn": pa.array([r[1] for r in rows], pa.int32()),
                        "tenant": [r[2] for r in rows], "ts": pa.array([r[3] for r in rows], pa.float64()),
                        "tokens": pa.array([r[4] for r in rows], pa.int64()),
                        "body": pa.array([r[5].decode("utf-8") for r in rows], pa.large_string())})
        self.con = _duck(self.dir)
        self.con.register("t_api", tab)
        self.f = os.path.join(self.dir, "api.parquet")
        self.con.execute(f"COPY (SELECT * FROM t_api ORDER BY sid, turn) TO '{self.f}' "
                         f"(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 2000)")
        self.con.unregister("t_api")
        del tab
        self.ingest_s = time.perf_counter() - t0

    def nbytes(self):
        return {"api": os.path.getsize(self.f)}

    def q1(self, sid, t):
        return self.con.execute(f"SELECT body FROM read_parquet('{self.f}') WHERE sid = ? AND turn = ?",
                                [sid, t]).fetchall()[0][0].encode("utf-8")

    def q3_role(self, role):
        return {r[0]: int(r[1]) for r in self.con.execute(
            f"""SELECT sid, sum(s) t FROM (SELECT sid, list_sum(list_transform(
                    list_zip(json_extract_string(body, '$[*].role'), CAST(json_extract(body, '$[*].tokens') AS BIGINT[])),
                    lambda x: CASE WHEN x[1] = $r THEN x[2] ELSE 0 END)) s FROM read_parquet('{self.f}'))
                GROUP BY sid HAVING sum(s) > 0""", {"r": role}).fetchall()}

    def drop(self):
        self.con.close()
        shutil.rmtree(self.dir, ignore_errors=True)


class ParquetNorm:
    """messages(sid, ord, role, content, tool_name, tokens, ts, user, extra, korder) + requests(sid, turn, ts,
    tokens, ords) from the EXACT normalizer. korder = JSON key list when the message's key order differs from
    the make_msg order (needed for byte-exactness under re-serialisation noise)."""
    name = "parquet_norm_zstd"

    def __init__(self, norm, tmp):
        self.dir = os.path.join(tmp, "pnorm")
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        t0 = time.perf_counter()
        cols = defaultdict(list)
        rq = defaultdict(list)
        self.n_korder = 0
        for S in norm.sessions:
            for o, x in enumerate(S["rows"]):
                assert x.kind == "full"
                m = json.loads(x.mj)
                role, content, tool, tok, ts, user, extra = split_msg(_core_defaults(m))
                d = join_msg(role, content, tool, tok, ts, user, extra)
                ko = None
                if mjson(d) != x.mj:
                    ko = json.dumps(list(m.keys()), ensure_ascii=False)
                    self.n_korder += 1
                    assert mjson({k: d[k] for k in m}) == x.mj
                for k, v in (("sid", S["sid"]), ("ord", o), ("role", role), ("content", content), ("tool_name", tool),
                             ("tokens", tok), ("ts", ts), ("user", user), ("extra", extra), ("korder", ko)):
                    cols[k].append(v)
            for t, (ts, tok, ords) in enumerate(S["reqs"]):
                rq["sid"].append(S["sid"]); rq["turn"].append(t); rq["ts"].append(ts); rq["tokens"].append(tok)
                rq["ords"].append(ords)
        mt = pa.table({"sid": cols["sid"], "ord": pa.array(cols["ord"], pa.int32()), "role": cols["role"],
                       "content": pa.array(cols["content"], pa.large_string()), "tool_name": cols["tool_name"],
                       "tokens": pa.array(cols["tokens"], pa.int64()), "ts": pa.array(cols["ts"], pa.float64()),
                       "user": cols["user"], "extra": pa.array(cols["extra"], pa.string()),
                       "korder": pa.array(cols["korder"], pa.string())})
        rt = pa.table({"sid": rq["sid"], "turn": pa.array(rq["turn"], pa.int32()), "ts": pa.array(rq["ts"], pa.float64()),
                       "tokens": pa.array(rq["tokens"], pa.int64()), "ords": pa.array(rq["ords"], pa.list_(pa.int32()))})
        del cols, rq
        self.con = _duck(self.dir)
        self.fm = os.path.join(self.dir, "messages.parquet")
        self.fr = os.path.join(self.dir, "requests.parquet")
        self.con.register("t_m", mt)
        self.con.register("t_r", rt)
        self.con.execute(f"COPY (SELECT * FROM t_m ORDER BY sid, ord) TO '{self.fm}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 20000)")
        self.con.execute(f"COPY (SELECT * FROM t_r ORDER BY sid, turn) TO '{self.fr}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 50000)")
        self.con.unregister("t_m"); self.con.unregister("t_r")
        del mt, rt
        self.ingest_s = time.perf_counter() - t0

    def nbytes(self):
        return {"messages": os.path.getsize(self.fm), "requests": os.path.getsize(self.fr)}

    def q1(self, sid, t):
        rows = self.con.execute(f"""SELECT m.role, m.content, m.tool_name, m.tokens, m.ts, m."user", m.extra, m.korder
            FROM (SELECT unnest(ords) o, generate_subscripts(ords, 1) i FROM read_parquet('{self.fr}')
                  WHERE sid = $s AND turn = $t) r
            JOIN (SELECT * FROM read_parquet('{self.fm}') WHERE sid = $s) m ON m.ord = r.o ORDER BY r.i""",
                                {"s": sid, "t": t}).fetchall()
        out = []
        for r in rows:
            d = join_msg(*r[:7])
            if r[7]:
                d = {k: d[k] for k in json.loads(r[7])}
            out.append(mjson(d))
        return ("[" + ",".join(out) + "]").encode("utf-8")

    def q3_role(self, role):
        return {r[0]: int(r[1]) for r in self.con.execute(
            f"""SELECT r.sid, sum(m.tokens) FROM (SELECT sid, unnest(ords) o FROM read_parquet('{self.fr}')) r
                JOIN (SELECT sid, ord, tokens FROM read_parquet('{self.fm}') WHERE role = ?) m
                ON m.sid = r.sid AND m.ord = r.o GROUP BY r.sid HAVING sum(m.tokens) > 0""", [role]).fetchall()}

    def drop(self):
        self.con.close()
        shutil.rmtree(self.dir, ignore_errors=True)


def _core_defaults(m):
    """messages from bodies always carry role/content/tokens/ts/user (contract); keep as is"""
    for k in ("role", "tokens", "ts", "user"):
        assert k in m, k
    return m


# --------------------------------------------------------------------------------------------- k1 prototypes
class K1:
    def __init__(self, kind, sessions):
        cls, kw = {"k1_A": (StoreA, {}), "k1_B": (StoreB, {}), "k1_D": (StoreD, {})}[kind]
        self.name = kind
        t0 = time.perf_counter()
        self.st = cls.build(sessions, level=19, **kw)
        self.ingest_s = time.perf_counter() - t0

    def nbytes(self):
        nb = self.st.nbytes()
        return {k: int(v) for k, v in nb.items()} if isinstance(nb, dict) else {"total": int(self.st.total_bytes())}

    def q1(self, sid, t):
        return canonical_request_bytes(self.st.q1(sid, t, {}))

    def q3_role(self, role):
        return self.st.q3(by="session", role=role)


# --------------------------------------------------------------------------------------------- CAS
class CasLayout:
    def __init__(self, rows, avg):
        self.name = f"cas_fastcdc{avg // 1024}k"
        self.c = CAS(avg=avg)
        for sid, t, _, _, _, body in rows:
            self.c.add(sid, body)
        self.c.finalize()
        self.ingest_s = self.c.ingest_s

    def nbytes(self):
        return self.c.nbytes()

    def q1(self, sid, t):
        return self.c.q1(sid, t)

    def q3_role(self, role):
        acc = defaultdict(int)
        for sid, t, body in self.c.scan():
            v = sum(int(m["tokens"]) for m in json.loads(body) if m["role"] == role)
            if v:
                acc[sid] += v
        return dict(acc)
