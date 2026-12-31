"""Plain zstd stream files (no engine): `zstd -<level> --long=<wlog>` equivalents via python-zstandard
(ZstdCompressionParameters.from_level(level, window_log=wlog, enable_ldm=True)), single-threaded.

zapi   one stream of API JSONL lines {"sid":..,"t":..,"messages":<canonical request JSON>}
       + sid -> first line index (zstd-3 JSON, counted).
znorm  two streams: messages JSONL {"sid":..,"ord":..,"m":<canonical message JSON>} and requests JSONL
       {"sid":..,"t":..,"ts":..,"tok":..,"ords":[..]} (the request->message index; counted), + sid index.
Queries decompress and scan (no random access): Q1 streams to the target line(s); Q2/Q3 parse the needed
stream(s) fully; Q4 decompresses, filters and recompresses everything (copy-on-write).
"""
from __future__ import annotations

import json
import math
import os
import time
from collections import defaultdict

import zstandard as zstd

from ..common import canonical_request_bytes, mjson
from ..stage import api_batches, iter_stage
from .base import DAY, System, arrow_batches, dir_bytes

READ = 1 << 22


class _Z(System):
    family = "zstd-file"

    def __init__(self, level=3, wlog=31):
        self.level, self.wlog = level, wlog
        self.params = zstd.ZstdCompressionParameters.from_level(level, window_log=wlog, enable_ldm=True)

    def _comp(self, gen):
        c = zstd.ZstdCompressor(compression_params=self.params).compressobj()
        out = []
        raw = 0
        for b in gen:
            raw += len(b)
            out.append(c.compress(b))
        out.append(c.flush())
        return b"".join(out), raw

    def _lines(self, blob):
        d = zstd.ZstdDecompressor(max_window_size=1 << max(self.wlog, 27))
        r = d.stream_reader(blob, read_size=READ)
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

    def server_pids(self):
        return []


class ZApi(_Z):
    layout = "api"

    def __init__(self, level=3, wlog=31):
        super().__init__(level, wlog)
        self.name = f"zstd{level}_long{wlog}_api"

    def _gen_lines(self, rows):
        for sid, t, body in rows:
            yield ('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(sid, ensure_ascii=False), t, body)).encode("utf-8")

    def _rows_from_stage(self, d):
        for b in arrow_batches(os.path.join(d, "api.parquet"), ["sid", "turn", "body"], rows=500):
            yield from zip(b.column(0).to_pylist(), b.column(1).to_pylist(), b.column(2).to_pylist())

    def _index(self, rows_sid):
        self.first = {}
        for i, sid in enumerate(rows_sid):
            self.first.setdefault(sid, i)

    def build(self, d):
        t0 = time.perf_counter()
        sids = []

        def rows():
            for r in self._rows_from_stage(d):
                sids.append(r[0])
                yield r
        self.blob, self.raw = self._comp(self._gen_lines(rows()))
        self._index(sids)
        return {"ingest_s": time.perf_counter() - t0, "rows": len(sids), "raw_bytes": self.raw}

    def nbytes(self):
        idx = zstd.ZstdCompressor(level=3).compress(json.dumps(self.first).encode())
        return {"stream": len(self.blob), "index": len(idx)}

    def _parse(self, ln):
        j = ln.index(b',"messages":')
        head = json.loads(ln[:j] + b"}")
        return head["sid"], head["t"], ln[j + 12:-1]

    def q1(self, sid, t):
        target = self.first[sid] + t
        for i, ln in enumerate(self._lines(self.blob)):
            if i == target:
                s, tt, body = self._parse(ln)
                assert s == sid and tt == t
                return body
        raise KeyError((sid, t))

    def _scan(self):
        for ln in self._lines(self.blob):
            s, t, body = self._parse(ln)
            yield s, t, body

    def q2_tool(self, tool):
        out = set()
        for s, t, body in self._scan():
            if s not in out and any(m.get("tool_name") == tool for m in json.loads(body)):
                out.add(s)
        return out

    def q2_sub(self, pat):
        out = set()
        pb = pat.encode("utf-8")
        for s, t, body in self._scan():
            if s not in out and pb in body and any(isinstance(m.get("content"), str) and pat in m["content"]
                                                   for m in json.loads(body)):
                out.add(s)
        return out

    def _q3(self, key, role=None):
        acc = defaultdict(int)
        for s, t, body in self._scan():
            msgs = json.loads(body)
            tot = sum(int(m["tokens"]) for m in msgs if role is None or m["role"] == role)
            if tot:
                k = key(s, msgs)
                if k is not None:
                    acc[k] += tot
        return dict(acc)

    def q3_session(self):
        return self._q3(lambda s, m: s)

    def q3_day(self):
        return self._q3(lambda s, m: int(math.floor(float(m[-1]["ts"]) / DAY)) if m else None)

    def q3_role(self, role):
        return self._q3(lambda s, m: s, role)

    def erase(self, user):
        rows, sess_ne, n_rw = [], defaultdict(int), 0
        for s, t, body in self._scan():
            msgs = json.loads(body)
            keep = [m for m in msgs if m.get("user") != user]
            if len(keep) != len(msgs):
                n_rw += 1
                body = canonical_request_bytes(keep)
            rows.append((s, t, body))
            if keep:
                sess_ne[s] += 1
        rows = [(s, t, b.decode("utf-8")) for s, t, b in rows if sess_ne[s] > 0]
        self.blob, self.raw = self._comp(self._gen_lines(rows))
        self._index([r[0] for r in rows])
        return {"rows_rewritten": n_rw, "full_rewrite_bytes": self.raw}


class ZNorm(_Z):
    layout = "norm"

    def __init__(self, level=3, wlog=31):
        super().__init__(level, wlog)
        self.name = f"zstd{level}_long{wlog}_norm"

    def _write(self, sessions):
        msgs_l, reqs_l, first = [], [], {}

        def gm():
            for s in sessions:
                sid = s["sid"]
                js = json.dumps(sid, ensure_ascii=False)
                for o, m in enumerate(s["_msgs"]):
                    yield ('{"sid":%s,"ord":%d,"m":%s}\n' % (js, o, mjson(m))).encode("utf-8")
                reqs_l.append((sid, s["_reqs"]))
        self.mblob, rawm = self._comp(gm())

        def gr():
            for sid, reqs in reqs_l:
                first.setdefault(sid, None)
                for t, (ts, tok, ords) in enumerate(reqs):
                    yield (json.dumps({"sid": sid, "t": t, "ts": ts, "tok": tok, "ords": ords},
                                      ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        self.rblob, rawr = self._comp(gr())
        self.sids = list(first)
        self.raw = rawm + rawr

    def _sessions_from_stage(self, d):
        from ..stage import assign
        for s in iter_stage(d):
            msgs, mj, blen, parent, req_ords, _ = assign(s)
            reqs = []
            for r in req_ords:
                reqs.append((msgs[r[-1]]["ts"] if r else math.nan, sum(msgs[o]["tokens"] for o in r), r))
            yield {"sid": s["sid"], "_msgs": msgs, "_reqs": reqs}

    def build(self, d):
        t0 = time.perf_counter()
        self._write(self._sessions_from_stage(d))
        return {"ingest_s": time.perf_counter() - t0, "rows": len(self.sids), "raw_bytes": self.raw}

    def nbytes(self):
        idx = zstd.ZstdCompressor(level=3).compress(json.dumps(self.sids).encode())
        return {"messages": len(self.mblob), "requests": len(self.rblob), "index": len(idx)}

    def _reqs(self):
        for ln in self._lines(self.rblob):
            yield json.loads(ln)

    def _msgs(self):
        for ln in self._lines(self.mblob):
            j = ln.index(b',"m":')
            head = json.loads(ln[:j] + b"}")
            yield head["sid"], head["ord"], ln[j + 5:-1]

    def q1(self, sid, t):
        ords = None
        for r in self._reqs():
            if r["sid"] == sid and r["t"] == t:
                ords = r["ords"]
                break
        need, got, seen = set(ords), {}, False
        for s, o, m in self._msgs():
            if s == sid:
                seen = True
                if o in need:
                    got[o] = m
                    if len(got) == len(need):
                        break
            elif seen:
                break
        return b"[" + b",".join(got[o] for o in ords) + b"]"

    def q2_tool(self, tool):
        out = set()
        for s, o, m in self._msgs():
            if s not in out and json.loads(m).get("tool_name") == tool:
                out.add(s)
        return out

    def q2_sub(self, pat):
        out = set()
        pb = pat.encode("utf-8")
        for s, o, m in self._msgs():
            if s not in out and pb in m:
                c = json.loads(m).get("content")
                if isinstance(c, str) and pat in c:
                    out.add(s)
        return out

    def q3_session(self):
        acc = defaultdict(int)
        for r in self._reqs():
            if r["tok"]:
                acc[r["sid"]] += r["tok"]
        return dict(acc)

    def q3_day(self):
        acc = defaultdict(int)
        for r in self._reqs():
            if r["tok"]:
                acc[int(math.floor(r["ts"] / DAY))] += r["tok"]
        return dict(acc)

    def q3_role(self, role):
        tok = {}
        for s, o, m in self._msgs():
            mm = json.loads(m)
            if mm["role"] == role:
                tok[(s, o)] = int(mm["tokens"])
        acc = defaultdict(int)
        for r in self._reqs():
            v = sum(tok.get((r["sid"], o), 0) for o in r["ords"])
            if v:
                acc[r["sid"]] += v
        return dict(acc)

    def erase(self, user):
        # decompress both streams, filter, recompress (ords keep their values; Q1 resolves by ord)
        sess = {}
        order = []
        dead = defaultdict(dict)
        for s, o, m in self._msgs():
            mm = json.loads(m)
            if s not in sess:
                sess[s] = {"sid": s, "_m": {}, "_reqs": []}
                order.append(s)
            if mm.get("user") == user:
                dead[s][o] = int(mm["tokens"])
            else:
                sess[s]["_m"][o] = mm
        for r in self._reqs():
            ords = r["ords"]
            if dead.get(r["sid"]):
                ords = [o for o in ords if o not in dead[r["sid"]]]
                ts = sess[r["sid"]]["_m"][ords[-1]]["ts"] if ords else math.nan
                tok = sum(sess[r["sid"]]["_m"][o]["tokens"] for o in ords)
            else:
                ts, tok = r["ts"], r["tok"]
            sess[r["sid"]]["_reqs"].append((ts, tok, ords))

        def gen():
            for s in order:
                x = sess[s]
                if not any(r[2] for r in x["_reqs"]):
                    continue
                yield x
        # write with original ords preserved
        msgs_l, reqs_l = [], []

        def gm():
            for x in gen():
                js = json.dumps(x["sid"], ensure_ascii=False)
                for o in sorted(x["_m"]):
                    yield ('{"sid":%s,"ord":%d,"m":%s}\n' % (js, o, mjson(x["_m"][o]))).encode("utf-8")
                reqs_l.append((x["sid"], x["_reqs"]))
        self.mblob, rawm = self._comp(gm())

        def gr():
            for sid, reqs in reqs_l:
                for t, (ts, tok, ords) in enumerate(reqs):
                    yield (json.dumps({"sid": sid, "t": t, "ts": ts, "tok": tok, "ords": ords},
                                      ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        self.rblob, rawr = self._comp(gr())
        self.sids = [s for s, _ in reqs_l]
        self.raw = rawm + rawr
        return {"messages_deleted": sum(len(v) for v in dead.values()), "sessions_affected": len(dead),
                "full_rewrite_bytes": self.raw}
