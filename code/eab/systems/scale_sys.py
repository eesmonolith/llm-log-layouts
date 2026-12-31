"""System variants for the scaling study (code/eab/scale3.py).

CH3Api   ClickHouse API layout as in v2.CH2Api (lightweight-delete E1) without the Q3-role materialized view,
         optionally with MergeTree SETTINGS min_compress_block_size = 64 KiB, max_compress_block_size = maxb.
Z3Api / Z3Norm  zstd stream files as in zfile.ZApi / ZNorm, with the same E1 semantics but a streaming
         copy-on-write rewrite (the phase-1 erase held the whole decompressed view in Python memory, which does not
         fit at 4-16x). Output bytes are identical to the phase-1 rewrite for the same input (same line format,
         same compressor parameters, same row order).
"""
from __future__ import annotations

import json
import math
import os
import time
from collections import defaultdict

from . import ch as CH
from . import v2 as V2
from .base import marker
from ..common import canonical_request_bytes, mjson


class CH3Api(V2.CH2Api):
    def __init__(self, level=3, maxb=None):
        super().__init__(level=level, variant="lwd", mv=False)
        self.maxb = maxb
        if maxb:
            self.t = f"api_z{level}_b{maxb >> 20}m"
            self.tables = [self.t]
            self.content_tables = [self.t]
            self.rr = f"{self.t}_rrole"
            self.derived_tables = [self.rr]
        self.settings_used = {"max_compress_block_size": maxb or 1048576,
                              "min_compress_block_size": 65536, "max_memory_usage": 4_000_000_000}

    def build(self, d):
        Z = self.Z
        self.cmd(f"drop table if exists {CH.DB}.{self.t} sync")
        extra = (f", min_compress_block_size = 65536, max_compress_block_size = {self.maxb}" if self.maxb else "")
        self.cmd(f"""create table {CH.DB}.{self.t} (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z},
                     ts Float64 {Z}, tokens Int64 {Z}, body String {Z}) engine = MergeTree order by (sid, turn)
                     {V2.CH_TBL_SETTINGS}{extra}""")
        t0 = time.perf_counter()
        # Bound each insert by both row count and payload size.
        import pyarrow as pa
        import pyarrow.compute as pc
        from .base import arrow_batches
        n = 0
        for b in arrow_batches(os.path.join(d, "api.parquet"), None, rows=500):
            t = pa.Table.from_batches([b])
            lens = pc.binary_length(t.column("body")).to_pylist()
            i = 0
            while i < len(lens):
                j, acc = i, 0
                while j < len(lens) and (j == i or acc + lens[j] <= (64 << 20)):
                    acc += lens[j]
                    j += 1
                self.c.insert_arrow(f"{CH.DB}.{self.t}", t.slice(i, j - i))
                i = j
            n += t.num_rows
        t_load = time.perf_counter() - t0
        t_opt = self._optimize()
        return {"ingest_s": time.perf_counter() - t0, "load_s": t_load, "optimize_s": t_opt, "rows": n}


class Z3Api(V2.Z2Api):
    def erase(self, user):
        mk = marker(user).encode("utf-8")
        ne = defaultdict(int)
        n_rw = 0
        for s, t, body in self._scan():
            if mk in body:
                msgs = json.loads(body)
                keep = [m for m in msgs if m.get("user") != user]
                if keep:
                    ne[s] += 1
            elif body != b"[]":
                ne[s] += 1
            else:
                ne[s] += 0
        sids = []
        stats = {"rows_rewritten": 0}

        def rows():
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
                yield s, t, body.decode("utf-8")
        self.blob, self.raw = self._comp(self._gen_lines(rows()))
        self._index(sids)
        return {"rows_rewritten": stats["rows_rewritten"], "full_rewrite_bytes": self.raw}


class Z3Norm(V2.Z2Norm):
    def erase(self, user):
        mk = marker(user).encode("utf-8")
        dead = defaultdict(dict)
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
        surv = defaultdict(dict)   # affected sessions only: ord -> (ts, tokens)

        def gm():
            for s, o, m in self._msgs():
                dl = dead.get(s)
                if dl is not None:
                    if s in removed or o in dl:
                        continue
                    mm = json.loads(m)
                    surv[s][o] = (mm["ts"], int(mm["tokens"]))
                yield ('{"sid":%s,"ord":%d,"m":' % (json.dumps(s, ensure_ascii=False), o)).encode("utf-8") + m + b"}\n"
        self.mblob, rawm = self._comp(gm())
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
                yield (json.dumps({"sid": s, "t": t, "ts": ts, "tok": tok, "ords": ords},
                                  ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
                t += 1
        self.rblob, rawr = self._comp(gr())
        self.sids = sids
        self.raw = rawm + rawr
        return {"messages_deleted": sum(len(v) for v in dead.values()), "sessions_affected": len(dead),
                "sessions_removed": len(removed), "full_rewrite_bytes": self.raw}
