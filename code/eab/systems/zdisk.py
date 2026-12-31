"""zstd stream files on disk (review W6b): same line formats, queries and E1 semantics as zfile.py / scale_sys.py, but

  * the streams are files in processed/eab/zdisk/<name>/ (written with fsync, atomically replaced by erasure), queries
    read them from disk through the page cache (warm) or after cache invalidation (cold), and E2 inspects the files;
  * mode "mono"  : one zstd stream per file (level 3, window_log 31, LDM), scanned from the start (as zfile.py);
  * mode "seek"  : one zstd frame per session (level 3, window_log 27, LDM inside the frame), frames concatenated in a
                   file, plus an index sid -> (offset, frame length) kept in a zstd-3 JSON file that is counted in the
                   bytes. Q1 reads one frame (API) or two frames (norm: request frame + message frame); Q2/Q3 scan the
                   frames sequentially; erasure copies untouched frames byte for byte and recompresses only the frames
                   of affected sessions.
API view: api.zst (+ api.idx.zst). Message view: msgs.zst + reqs.zst (+ idx).
"""
from __future__ import annotations

import json
import math
import os
import shutil
import time
from collections import defaultdict

import zstandard as zstd

from ..common import PROCESSED, canonical_request_bytes, mjson
from ..stage import iter_stage
from . import zfile as ZF
from .base import marker

READ = 1 << 22
ROOT_DIR = os.path.join(PROCESSED, "zdisk")


def _fsync_write(path, chunks):
    tmp = path + ".tmp"
    n = 0
    with open(tmp, "wb") as fh:
        for b in chunks:
            if b:
                fh.write(b)
                n += len(b)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    return n


def _params(level, wlog):
    return zstd.ZstdCompressionParameters.from_level(level, window_log=wlog, enable_ldm=True)


class _ZD:
    family = "zstd-file"
    e1_kind = "streaming rewrite into a new file, atomic rename (E1 = E2 at file level)"

    def _init(self, level, wlog, seek, name):
        self.level, self.wlog, self.seek = level, wlog, seek
        self.fwlog = 27 if seek else wlog
        self.params = _params(level, self.fwlog)
        self.name = name
        self.dir = os.path.join(ROOT_DIR, f"{name}_{os.getpid()}")
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        self.settings_used = {"mode": "seekable per-session frames" if seek else "single stream",
                              "level": level, "window_log": self.fwlog, "ldm": True, "storage": "disk files",
                              "fsync": True}

    # ---- low-level file helpers
    def p(self, n):
        return os.path.join(self.dir, n)

    def _stream_lines(self, path):
        d = zstd.ZstdDecompressor(max_window_size=1 << max(self.fwlog, 27))
        with open(path, "rb") as fh:
            r = d.stream_reader(fh, read_size=READ)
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

    def _write_stream(self, path, gen):
        c = zstd.ZstdCompressor(compression_params=self.params).compressobj()
        raw = [0]

        def chunks():
            for b in gen:
                raw[0] += len(b)
                yield c.compress(b)
            yield c.flush()
        n = _fsync_write(path, chunks())
        return n, raw[0]

    def _frame(self, data):
        return zstd.ZstdCompressor(compression_params=self.params).compress(data)

    def _write_frames(self, path, items):
        """items: iterable of (key, bytes) -> index {key: [offset, length]}"""
        idx, off = {}, [0]

        def chunks():
            for k, data in items:
                fr = data if isinstance(data, tuple) else self._frame(data)
                fr = fr[0] if isinstance(fr, tuple) else fr
                idx[k] = [off[0], len(fr)]
                off[0] += len(fr)
                yield fr
        _fsync_write(path, chunks())
        return idx

    def _write_idx(self, path, obj):
        data = zstd.ZstdCompressor(level=3).compress(json.dumps(obj, separators=(",", ":")).encode())
        _fsync_write(path, [data])

    def _read_idx(self, path):
        return json.loads(zstd.ZstdDecompressor().decompress(open(path, "rb").read()))

    def _frame_bytes(self, fd, off, ln):
        return zstd.ZstdDecompressor(max_window_size=1 << 27).decompress(os.pread(fd, ln, off))

    def _iter_frames(self, path, idx):
        """sequential scan: (key, decompressed bytes) in file order"""
        d = zstd.ZstdDecompressor(max_window_size=1 << 27)
        fd = os.open(path, os.O_RDONLY)
        try:
            for k, (off, ln) in idx.items():
                yield k, d.decompress(os.pread(fd, ln, off))
        finally:
            os.close(fd)

    # ---- E2 / cold hooks
    def server_pids(self):
        return []

    def data_files(self):
        return sorted(os.path.join(self.dir, f) for f in os.listdir(self.dir) if f.endswith(".zst") and ".idx" not in f)

    def all_files(self):
        return sorted(os.path.join(self.dir, f) for f in os.listdir(self.dir))

    def scan_files(self):
        return {"stream": self.data_files(), "index": [f for f in self.all_files() if ".idx" in f]}

    def decoded(self, files, needles):
        found = {k: False for k in needles}
        mx = max(len(n) for n in needles.values()) - 1
        for f in files:
            if ".idx" in f:
                continue
            d = zstd.ZstdDecompressor(max_window_size=1 << 31)
            with open(f, "rb") as fh:
                r = d.stream_reader(fh, read_size=READ, read_across_frames=True)
                tail = b""
                while True:
                    ch = r.read(READ)
                    if not ch:
                        break
                    buf = tail + ch
                    for k, n in needles.items():
                        if not found[k] and n in buf:
                            found[k] = True
                    tail = buf[-mx:] if mx > 0 else b""
        return found

    def e2_steps(self):
        return []

    def cold_close(self):
        pass

    def reconnect(self):
        pass

    def cold_files(self):
        return self.all_files()

    def erase_e1(self, user):
        tp = time.perf_counter()
        t1 = time.perf_counter()
        st = self.erase(user)
        t0 = time.perf_counter()
        st["e1_s"] = t0 - t1
        st["derived_maint_s"] = t1 - tp
        return st

    def drop(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def _fsize(self, *names):
        return sum(os.path.getsize(self.p(n)) for n in names if os.path.exists(self.p(n)))


# ============================================================================ API view
class ZDApi(_ZD, ZF.ZApi):
    layout = "api"

    def __init__(self, level=3, wlog=31, seek=False):
        ZF.ZApi.__init__(self, level, wlog)
        self._init(level, wlog, seek, f"zd{'seek' if seek else 'mono'}{level}_api")

    def _line(self, sid, t, body):
        return ('{"sid":%s,"t":%d,"messages":%s}\n' % (json.dumps(sid, ensure_ascii=False), t, body)).encode("utf-8")

    def build(self, d):
        t0 = time.perf_counter()
        if not self.seek:
            sids = []

            def gen():
                for sid, t, body in self._rows_from_stage(d):
                    sids.append(sid)
                    yield self._line(sid, t, body)
            n, raw = self._write_stream(self.p("api.zst"), gen())
            self._index(sids)
            self._write_idx(self.p("api.idx.zst"), self.first)
            rows = len(sids)
        else:
            rows = [0]
            raw = [0]

            def sessions():
                cur, buf = None, []
                for sid, t, body in self._rows_from_stage(d):
                    if cur is not None and sid != cur:
                        yield cur, b"".join(buf)
                        buf = []
                    cur = sid
                    ln = self._line(sid, t, body)
                    buf.append(ln)
                    rows[0] += 1
                    raw[0] += len(ln)
                if cur is not None:
                    yield cur, b"".join(buf)
            self.fidx = self._write_frames(self.p("api.zst"), sessions())
            self._write_idx(self.p("api.idx.zst"), self.fidx)
            rows, raw = rows[0], raw[0]
        self.raw = raw
        return {"ingest_s": time.perf_counter() - t0, "rows": rows, "raw_bytes": raw}

    def nbytes(self):
        return {"stream": self._fsize("api.zst"), "index": self._fsize("api.idx.zst")}

    def _scan(self):
        if not self.seek:
            for ln in self._stream_lines(self.p("api.zst")):
                yield self._parse(ln)
        else:
            for sid, data in self._iter_frames(self.p("api.zst"), self.fidx):
                for ln in data.split(b"\n"):
                    if ln:
                        yield self._parse(ln)

    def q1(self, sid, t):
        if not self.seek:
            target = self.first[sid] + t
            for i, ln in enumerate(self._stream_lines(self.p("api.zst"))):
                if i == target:
                    s, tt, body = self._parse(ln)
                    assert s == sid and tt == t
                    return body
            raise KeyError((sid, t))
        off, ln = self.fidx[sid]
        fd = os.open(self.p("api.zst"), os.O_RDONLY)
        try:
            data = self._frame_bytes(fd, off, ln)
        finally:
            os.close(fd)
        lines = data.split(b"\n")
        s, tt, body = self._parse(lines[t])
        assert s == sid and tt == t
        return body

    def visible(self, user):
        mk = marker(user).encode("utf-8")
        return sum(1 for s, t, body in self._scan() if mk in body)

    def erase(self, user):
        mk = marker(user).encode("utf-8")
        stats = {"rows_rewritten": 0}
        if not self.seek:
            ne = defaultdict(int)
            for s, t, body in self._scan():
                if mk in body:
                    if [m for m in json.loads(body) if m.get("user") != user]:
                        ne[s] += 1
                elif body != b"[]":
                    ne[s] += 1
                else:
                    ne[s] += 0
            sids = []

            def gen():
                for s, t, body in self._scan():
                    if ne[s] <= 0:
                        continue
                    if mk in body:
                        msgs = json.loads(body)
                        keep = [m for m in msgs if m.get("user") != user]
                        if len(keep) != len(msgs):
                            stats["rows_rewritten"] += 1
                            body = canonical_request_bytes(keep)
                    sids.append(s)
                    yield self._line(s, t, body.decode("utf-8") if isinstance(body, bytes) else body)
            n, raw = self._write_stream(self.p("api.zst"), gen())
            self._index(sids)
            self._write_idx(self.p("api.idx.zst"), self.first)
            return {"rows_rewritten": stats["rows_rewritten"], "full_rewrite_bytes": raw}
        # seekable: copy untouched frames, recompress affected ones
        old = self.fidx
        fd = os.open(self.p("api.zst"), os.O_RDONLY)
        d = zstd.ZstdDecompressor(max_window_size=1 << 27)
        copied = [0]

        def items():
            for sid, (off, ln) in old.items():
                raw_frame = os.pread(fd, ln, off)
                data = d.decompress(raw_frame)
                if mk not in data:
                    copied[0] += ln
                    yield sid, (raw_frame,)
                    continue
                out, ne = [], 0
                for line in data.split(b"\n"):
                    if not line:
                        continue
                    s, t, body = self._parse(line)
                    if mk in body:
                        msgs = json.loads(body)
                        keep = [m for m in msgs if m.get("user") != user]
                        if len(keep) != len(msgs):
                            stats["rows_rewritten"] += 1
                            body = canonical_request_bytes(keep)
                    if body != b"[]":
                        ne += 1
                    out.append(self._line(s, t, body.decode("utf-8") if isinstance(body, bytes) else body))
                if ne > 0:
                    yield sid, b"".join(out)
        try:
            new = self._write_frames(self.p("api.zst"), items())
        finally:
            os.close(fd)
        self.fidx = new
        self._write_idx(self.p("api.idx.zst"), new)
        return {"rows_rewritten": stats["rows_rewritten"], "frames_copied_bytes": copied[0]}


# ============================================================================ message view
class ZDNorm(_ZD, ZF.ZNorm):
    layout = "norm"

    def __init__(self, level=3, wlog=31, seek=False):
        ZF.ZNorm.__init__(self, level, wlog)
        self._init(level, wlog, seek, f"zd{'seek' if seek else 'mono'}{level}_norm")

    @staticmethod
    def _mline(js, o, m):
        return ('{"sid":%s,"ord":%d,"m":' % (js, o)).encode("utf-8") + m + b"}\n"

    @staticmethod
    def _rline(sid, t, ts, tok, ords):
        return (json.dumps({"sid": sid, "t": t, "ts": ts, "tok": tok, "ords": ords}, ensure_ascii=False,
                           separators=(",", ":")) + "\n").encode("utf-8")

    def build(self, d):
        t0 = time.perf_counter()
        raw = [0]
        sids = []
        from ..stage import assign
        sess = []

        def session_gen():
            for s in iter_stage(d):
                msgs, mj, blen, parent, req_ords, _ = assign(s)
                reqs = []
                for r in req_ords:
                    reqs.append((msgs[r[-1]]["ts"] if r else math.nan, sum(msgs[o]["tokens"] for o in r), r))
                yield s["sid"], msgs, reqs
        if not self.seek:
            reqs_l = []

            def gm():
                for sid, msgs, reqs in session_gen():
                    js = json.dumps(sid, ensure_ascii=False)
                    for o, m in enumerate(msgs):
                        yield ('{"sid":%s,"ord":%d,"m":%s}\n' % (js, o, mjson(m))).encode("utf-8")
                    reqs_l.append((sid, reqs))
            _, rawm = self._write_stream(self.p("msgs.zst"), gm())

            def gr():
                for sid, reqs in reqs_l:
                    for t, (ts, tok, ords) in enumerate(reqs):
                        yield self._rline(sid, t, ts, tok, ords)
            _, rawr = self._write_stream(self.p("reqs.zst"), gr())
            self.sids = [s for s, _ in reqs_l]
            self._write_idx(self.p("norm.idx.zst"), self.sids)
            raw[0] = rawm + rawr
        else:
            rq = {}

            def gm():
                for sid, msgs, reqs in session_gen():
                    js = json.dumps(sid, ensure_ascii=False)
                    rq[sid] = b"".join(self._rline(sid, t, ts, tok, ords) for t, (ts, tok, ords) in enumerate(reqs))
                    data = b"".join(('{"sid":%s,"ord":%d,"m":%s}\n' % (js, o, mjson(m))).encode("utf-8")
                                    for o, m in enumerate(msgs))
                    raw[0] += len(data) + len(rq[sid])
                    yield sid, data
            self.midx = self._write_frames(self.p("msgs.zst"), gm())
            self.ridx = self._write_frames(self.p("reqs.zst"), ((k, rq[k]) for k in self.midx))
            self.sids = list(self.midx)
            self._write_idx(self.p("norm.idx.zst"), {"m": self.midx, "r": self.ridx})
        self.raw = raw[0]
        return {"ingest_s": time.perf_counter() - t0, "rows": len(self.sids), "raw_bytes": raw[0]}

    def nbytes(self):
        return {"messages": self._fsize("msgs.zst"), "requests": self._fsize("reqs.zst"),
                "index": self._fsize("norm.idx.zst")}

    # ---- iterators used by the inherited queries
    def _reqs(self):
        if not self.seek:
            for ln in self._stream_lines(self.p("reqs.zst")):
                yield json.loads(ln)
        else:
            for sid, data in self._iter_frames(self.p("reqs.zst"), self.ridx):
                for ln in data.split(b"\n"):
                    if ln:
                        yield json.loads(ln)

    @staticmethod
    def _msg_of(ln):
        j = ln.index(b',"m":')
        head = json.loads(ln[:j] + b"}")
        return head["sid"], head["ord"], ln[j + 5:-1]

    def _msgs(self):
        if not self.seek:
            for ln in self._stream_lines(self.p("msgs.zst")):
                yield self._msg_of(ln)
        else:
            for sid, data in self._iter_frames(self.p("msgs.zst"), self.midx):
                for ln in data.split(b"\n"):
                    if ln:
                        yield self._msg_of(ln)

    def q1(self, sid, t):
        if not self.seek:
            return ZF.ZNorm.q1(self, sid, t)
        fdr = os.open(self.p("reqs.zst"), os.O_RDONLY)
        fdm = os.open(self.p("msgs.zst"), os.O_RDONLY)
        try:
            rd = self._frame_bytes(fdr, *self.ridx[sid]).split(b"\n")
            r = json.loads(rd[t])
            assert r["sid"] == sid and r["t"] == t
            md = self._frame_bytes(fdm, *self.midx[sid]).split(b"\n")
        finally:
            os.close(fdr)
            os.close(fdm)
        ords = r["ords"]
        got = {}
        need = set(ords)
        for ln in md:
            if not ln:
                continue
            s, o, m = self._msg_of(ln)
            if o in need:
                got[o] = m
        return b"[" + b",".join(got[o] for o in ords) + b"]"

    def visible(self, user):
        mk = marker(user).encode("utf-8")
        if not self.seek:
            return sum(1 for ln in self._stream_lines(self.p("msgs.zst")) if mk in ln)
        return sum(1 for sid, data in self._iter_frames(self.p("msgs.zst"), self.midx)
                   for ln in data.split(b"\n") if mk in ln)

    def erase(self, user):
        mk = marker(user).encode("utf-8")
        dead = defaultdict(dict)
        if not self.seek:
            for s, o, m in self._msgs():
                if mk in m:
                    mm = json.loads(m)
                    if mm.get("user") == user:
                        dead[s][o] = int(mm["tokens"])
            alive = set()
            if dead:
                for r in self._reqs():
                    dl = dead.get(r["sid"])
                    if dl is not None and any(o not in dl for o in r["ords"]):
                        alive.add(r["sid"])
            removed = {s for s in dead if s not in alive}
            surv = defaultdict(dict)

            def gm():
                for s, o, m in self._msgs():
                    dl = dead.get(s)
                    if dl is not None:
                        if s in removed or o in dl:
                            continue
                        mm = json.loads(m)
                        surv[s][o] = (mm["ts"], int(mm["tokens"]))
                    yield self._mline(json.dumps(s, ensure_ascii=False), o, m)
            _, rawm = self._write_stream(self.p("msgs.zst"), gm())
            sids = []

            def gr():
                cur, t = None, 0
                for r in self._reqs():
                    s = r["sid"]
                    if s in removed:
                        continue
                    if s != cur:
                        cur, t = s, 0
                        sids.append(s)
                    dl = dead.get(s)
                    if dl:
                        ords = [o for o in r["ords"] if o not in dl]
                        sv = surv[s]
                        ts = sv[ords[-1]][0] if ords else math.nan
                        tok = sum(sv[o][1] for o in ords)
                    else:
                        ords, ts, tok = r["ords"], r["ts"], r["tok"]
                    yield self._rline(s, t, ts, tok, ords)
                    t += 1
            # requests are read from the old file while the new one is written next to it
            _, rawr = self._write_stream(self.p("reqs.zst"), gr())
            self.sids = sids
            self._write_idx(self.p("norm.idx.zst"), self.sids)
            return {"messages_deleted": sum(len(v) for v in dead.values()), "sessions_affected": len(dead),
                    "sessions_removed": len(removed), "full_rewrite_bytes": rawm + rawr}
        # seekable: pass 1 finds the affected sessions (decompress message frames), pass 2 rewrites only those
        fdm = os.open(self.p("msgs.zst"), os.O_RDONLY)
        fdr = os.open(self.p("reqs.zst"), os.O_RDONLY)
        d = zstd.ZstdDecompressor(max_window_size=1 << 27)
        aff = {}
        for sid, (off, ln) in self.midx.items():
            data = d.decompress(os.pread(fdm, ln, off))
            if mk in data:
                aff[sid] = data
        for sid, data in aff.items():
            for ln in data.split(b"\n"):
                if mk in ln:
                    s, o, m = self._msg_of(ln)
                    mm = json.loads(m)
                    if mm.get("user") == user:
                        dead[s][o] = int(mm["tokens"])
        newm, newr_items, removed = {}, {}, 0
        for sid in list(dead):
            dl = dead[sid]
            rlines = [json.loads(x) for x in d.decompress(os.pread(fdr, *reversed(self.ridx[sid]))).split(b"\n") if x]
            if not any(any(o not in dl for o in r["ords"]) for r in rlines):
                removed += 1
                newm[sid] = None
                continue
            keepm, surv = [], {}
            js = json.dumps(sid, ensure_ascii=False)
            for ln in aff[sid].split(b"\n"):
                if not ln:
                    continue
                s, o, m = self._msg_of(ln)
                if o in dl:
                    continue
                mm = json.loads(m)
                surv[o] = (mm["ts"], int(mm["tokens"]))
                keepm.append(self._mline(js, o, m))
            newm[sid] = b"".join(keepm)
            out = []
            for t, r in enumerate(rlines):
                ords = [o for o in r["ords"] if o not in dl]
                ts = surv[ords[-1]][0] if ords else math.nan
                tok = sum(surv[o][1] for o in ords)
                out.append(self._rline(sid, t, ts, tok, ords))
            newr_items[sid] = b"".join(out)

        def items(fd, idx, repl):
            for sid, (off, ln) in idx.items():
                if sid in repl:
                    if repl[sid] is None:
                        continue
                    yield sid, repl[sid]
                else:
                    yield sid, (os.pread(fd, ln, off),)
        try:
            nm = self._write_frames(self.p("msgs.zst"), items(fdm, self.midx, newm))
            nr = self._write_frames(self.p("reqs.zst"), items(fdr, self.ridx, newr_items | {s: None for s, v in newm.items() if v is None}))
        finally:
            os.close(fdm)
            os.close(fdr)
        self.midx, self.ridx = nm, nr
        self.sids = list(nm)
        self._write_idx(self.p("norm.idx.zst"), {"m": nm, "r": nr})
        return {"messages_deleted": sum(len(v) for v in dead.values()), "sessions_affected": len(dead),
                "sessions_removed": removed}
