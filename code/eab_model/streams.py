"""Serialized streams of the two views, exactly as the EAB systems lay them out, plus the repetition
segments of each stream (the input of the scope model).

A *segment* is a run of bytes in a serialized stream that is either novel (first occurrence, dist = -1) or an
exact copy of an earlier run at byte distance `dist` (distance between the starts of the two copies).
Identity is decided at two levels (message-level hashing with byte offsets):
  1. whole canonical message JSON (mjson), global across sessions  -> the full occurrence is a copy;
  2. otherwise the JSON-escaped `content` value, global              -> the content run is a copy, the
     envelope (role, ts, user, ...) is novel.
Separators, line headers and anything else are novel segments. Near-duplicates (edited copies) are NOT
detected; they stay inside the novel bytes and are handled by the local compressibility rho.

Streams (names used everywhere in eab_model):
  api_jsonl   zfile.ZApi lines {"sid":..,"t":..,"messages":<body>}\n in staging order (zstd stream files)
  api_col     body column of the API table sorted by (sid, turn), bodies back to back (CH / Parquet / PG)
  norm_jsonl  zfile.ZNorm message lines {"sid":..,"ord":..,"m":<mjson>}\n (staging order) followed by the
              request lines {"sid":..,"t":..,"ts":..,"tok":..,"ords":[..]}\n
  norm_col    content column, then the extra column, of the message table sorted by (sid, ord), then the flat int32 ords column of
              the request table sorted by (sid, turn) (CH Array / Parquet list data)
For api_col, `vo` = offset of the segment inside its value (request body) -> value-scope (TOAST) model.
"""
from __future__ import annotations

import json
import os
import struct
import sys

import numpy as np
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
CODE = os.path.dirname(HERE)
if CODE not in sys.path:
    sys.path.insert(0, CODE)

from eab.common import PROCESSED, join_msg, mjson  # noqa: E402

ROOT = os.environ.get("EAB_ROOT") or os.path.dirname(CODE)
OUT_PROC = os.path.join(ROOT, "processed", "eab_model")
OUT_RES = os.path.join(ROOT, "results", "eab_model")


def stage_dir(w, tag):
    return os.path.join(PROCESSED, w, tag)


def load(d, with_extra=False):
    """-> list of sessions in staging order: (sid, msgs[list of mjson str], contents[list of str|None],
    reqs[list of ords])"""
    ses = pq.read_table(os.path.join(d, "sessions.parquet"), columns=["sid"]).column(0).to_pylist()
    mt = pq.read_table(os.path.join(d, "messages.parquet"))
    rt = pq.read_table(os.path.join(d, "requests.parquet"), columns=["sid", "turn", "ords"])
    cols = {c: mt.column(c).to_pylist() for c in
            ("sid", "role", "content", "tool_name", "tokens", "ts", "user", "extra")}
    by = {}
    for i, sid in enumerate(cols["sid"]):
        m = join_msg(cols["role"][i], cols["content"][i], cols["tool_name"][i], cols["tokens"][i],
                     cols["ts"][i], cols["user"][i], cols["extra"][i])
        e = by.setdefault(sid, ([], [], [], []))
        e[0].append(mjson(m))
        e[1].append(cols["content"][i])
        e[3].append(cols["extra"][i])
    rs, rt_, ro = rt.column(0).to_pylist(), rt.column(1).to_pylist(), rt.column(2).to_pylist()
    for sid, t, o in zip(rs, rt_, ro):
        by[sid][2].append((t, o))
    out = []
    for sid in ses:
        ms, cs, rq, ex = by[sid]
        rq.sort()
        out.append((sid, ms, cs, [o for _, o in rq], ex) if with_extra else (sid, ms, cs, [o for _, o in rq]))
    return out


class SegWriter:
    """collects segments of one stream; optionally keeps the novel bytes (for rho)."""

    def __init__(self, keep_novel=True):
        self.L, self.D, self.V = [], [], []
        self.P, self.K, self.K2, self.CO = [], [], [], []   # position, key, content key, content offset
        self.pos = 0
        self.novel = [] if keep_novel else None
        self.last_m, self.last_c = {}, {}
        self.vstart = 0
        self._k, self._k2, self._co = 0, 0, -1   # key annotation of the next segment (0 = none)

    def raw(self, b: bytes):
        """novel bytes (separators, headers, index ints)"""
        if not b:
            return
        self.L.append(len(b)); self.D.append(-1); self.V.append(self.pos - self.vstart)
        self.P.append(self.pos); self.K.append(self._k); self.K2.append(self._k2); self.CO.append(self._co)
        self._k, self._k2, self._co = 0, 0, -1
        if self.novel is not None:
            self.novel.append(b)
        self.pos += len(b)

    def copy(self, n, dist, payload: bytes | None = None):
        """n bytes known to equal the run `dist` bytes earlier"""
        if n <= 0:
            return
        self.L.append(n); self.D.append(dist); self.V.append(self.pos - self.vstart)
        self.P.append(self.pos); self.K.append(self._k); self.K2.append(self._k2); self.CO.append(self._co)
        self._k, self._k2, self._co = 0, 0, -1
        self.pos += n

    def message(self, mj: str, content):
        """one message occurrence (canonical JSON), with two-level identity"""
        b = mj.encode("utf-8")
        km = hash(mj)
        p = self.pos
        prev = self.last_m.get(km)
        self.last_m[km] = p
        kc, i, cj = 0, -1, b""
        if isinstance(content, str) and len(content) >= 32:
            cj = json.dumps(content, ensure_ascii=False).encode("utf-8")
            i = b.find(cj)
            if i >= 0:
                kc = hash(content)
        if prev is not None:
            self._k, self._k2, self._co = km, kc, i
            self.copy(len(b), p - prev)
            if i >= 0:
                self.last_c[kc] = p + i
            return
        if i >= 0:
            cp = p + i
            prevc = self.last_c.get(kc)
            self.last_c[kc] = cp
            if prevc is not None:
                self.raw(b[:i])
                self._k = kc
                self.copy(len(cj), cp - prevc)
                self.raw(b[i + len(cj):])
                return
        self._k, self._k2, self._co = km, kc, i
        self.raw(b)

    def content_value(self, content):
        """content column value (raw string bytes, no JSON escaping)"""
        if content is None:
            return
        b = content.encode("utf-8")
        kc = hash(content)
        p = self.pos
        prevc = self.last_c.get(kc)
        self.last_c[kc] = p
        self._k = kc
        if prevc is not None and len(b) >= 32:
            self.copy(len(b), p - prevc)
        else:
            self.raw(b)

    def arrays(self):
        return (np.asarray(self.L, dtype=np.int64), np.asarray(self.D, dtype=np.int64),
                np.asarray(self.V, dtype=np.int64))

    def key_arrays(self):
        return (np.asarray(self.P, dtype=np.int64), np.asarray(self.K, dtype=np.int64),
                np.asarray(self.K2, dtype=np.int64), np.asarray(self.CO, dtype=np.int64))

    def novel_bytes(self):
        return b"".join(self.novel) if self.novel is not None else b""


def _ords_text(o):
    return ",".join(map(str, o))


def build_streams(sessions, which=("api_jsonl", "api_col", "norm_jsonl", "norm_col"), keep_novel=True):
    out = {}
    if "api_jsonl" in which:
        w = SegWriter(keep_novel)
        for sid, ms, cs, rq, *_ in sessions:
            js = json.dumps(sid, ensure_ascii=False)
            for t, o in enumerate(rq):
                w.raw(('{"sid":%s,"t":%d,"messages":[' % (js, t)).encode("utf-8"))
                for k, i in enumerate(o):
                    if k:
                        w.raw(b",")
                    w.message(ms[i], cs[i])
                w.raw(b"]}\n")
        out["api_jsonl"] = w
    if "api_col" in which:
        w = SegWriter(keep_novel)
        for sid, ms, cs, rq, *_ in sorted(sessions, key=lambda s: s[0]):
            for t, o in enumerate(rq):
                w.vstart = w.pos
                w.raw(b"[")
                for k, i in enumerate(o):
                    if k:
                        w.raw(b",")
                    w.message(ms[i], cs[i])
                w.raw(b"]")
        out["api_col"] = w
    if "norm_jsonl" in which:
        w = SegWriter(keep_novel)
        for sid, ms, cs, rq, *_ in sessions:
            js = json.dumps(sid, ensure_ascii=False)
            for o, mj in enumerate(ms):
                w.raw(('{"sid":%s,"ord":%d,"m":' % (js, o)).encode("utf-8"))
                w.message(mj, cs[o])
                w.raw(b"}\n")
        # request lines: the ords list of request t usually extends that of t-1 -> copy at line distance
        for sid, ms, cs, rq, *_ in sessions:
            prev, prev_len = None, 0
            for t, o in enumerate(rq):
                head = ('{"sid":%s,"t":%d,"ts":0.0,"tok":0,"ords":[' % (json.dumps(sid), t)).encode()
                start = w.pos
                w.raw(head)
                if prev is not None and len(prev) and o[:len(prev)] == prev:
                    rep = _ords_text(prev).encode()
                    w.copy(len(rep), prev_len)
                    rest = o[len(prev):]
                    w.raw(((("," if rest else "") + _ords_text(rest)) + "]}\n").encode())
                else:
                    w.raw((_ords_text(o) + "]}\n").encode())
                prev, prev_len = o, w.pos - start
        out["norm_jsonl"] = w
    if "norm_col" in which:
        w = SegWriter(keep_novel)
        ss = sorted(sessions, key=lambda s: s[0])
        for se in ss:
            for c in se[2]:
                w.content_value(c)
        for se in ss:
            if len(se) > 4:
                for x in se[4]:
                    w.content_value(x)
        for se in ss:
            rq = se[3]
            prev = None
            for o in rq:
                if prev is not None and len(prev) and o[:len(prev)] == prev:
                    w.copy(4 * len(prev), 4 * len(prev))
                    rest = o[len(prev):]
                else:
                    rest = o
                w.raw(struct.pack("<%di" % len(rest), *rest))
                prev = o
        out["norm_col"] = w
    return out


def api_jsonl_bytes(sessions):
    """exact zfile.ZApi stream input (for the zstd sweep)"""
    parts = []
    for sid, ms, cs, rq in sessions:
        js = json.dumps(sid, ensure_ascii=False)
        for t, o in enumerate(rq):
            parts.append(('{"sid":%s,"t":%d,"messages":[%s]}\n' % (js, t, ",".join(ms[i] for i in o)))
                         .encode("utf-8"))
    return b"".join(parts)


def norm_jsonl_bytes(sessions):
    """zfile.ZNorm messages stream + requests stream (ts/tok replaced by 0: they are a few bytes per line)"""
    m, r = [], []
    for sid, ms, cs, rq in sessions:
        js = json.dumps(sid, ensure_ascii=False)
        for o, mj in enumerate(ms):
            m.append(('{"sid":%s,"ord":%d,"m":%s}\n' % (js, o, mj)).encode("utf-8"))
    for sid, ms, cs, rq in sessions:
        for t, o in enumerate(rq):
            r.append(('{"sid":%s,"t":%d,"ts":0.0,"tok":0,"ords":[%s]}\n' % (json.dumps(sid), t, _ords_text(o)))
                     .encode())
    return b"".join(m), b"".join(r)
