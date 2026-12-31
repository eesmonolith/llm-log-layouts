"""CAS + FastCDC store over request bodies (AgentFootprint-style content-addressed chunk store).

Each request body (API view, as received) is split by FastCDC (python `fastcdc`, Cython, fat=False) with
min/avg/max = avg/4, avg, 4*avg. Chunks are addressed by SHA-256; a new chunk is appended to the open pack
(PACK_RAW raw bytes) and each sealed pack is one zstd frame (level 19, no dictionary). A request is the list
of its chunk ids. Persisted bytes:
  packs        compressed chunk payload
  chunk_index  per unique chunk: SHA-256 (32 B, kept so later ingests can deduplicate) + pack/offset/length
               varints, zstd-19
  requests     per request: chunk-id list (delta-zigzag varints) + per-session header (sid, n_requests), zstd-19
No message structure is used, so it needs no normalizer and is insensitive to message identity.
Q1 decompresses the packs holding the request's chunks (cold, no cache across calls).
"""
from __future__ import annotations

import hashlib
import json
import time

import numpy as np
import zstandard as zstd
from fastcdc import fastcdc

from k1.zutil import delta_ids, undelta_ids, vdec, venc

PACK_RAW = 4 << 20


class CAS:
    def __init__(self, avg=4096, level=19):
        self.avg, self.level = avg, level
        self.mn, self.mx = avg // 4, avg * 4
        self.cz = zstd.ZstdCompressor(level=level)
        self.index = {}
        self.loc = []          # (pack, off, len)
        self.packs = []
        self.buf = bytearray()
        self.req_ids = []      # per request: np.array of chunk ids
        self.sess = []         # (sid, n)
        self.first = {}
        self.ingest_s = 0.0
        self.raw = 0

    def _chunks(self, b: bytes):
        if len(b) <= self.mn:
            return [(0, len(b))]
        return [(c.offset, c.length) for c in fastcdc(b, min_size=self.mn, avg_size=self.avg, max_size=self.mx,
                                                     fat=False)]

    def add(self, sid, body: bytes):
        t0 = time.perf_counter()
        if not self.sess or self.sess[-1][0] != sid:
            self.first[sid] = len(self.req_ids)
            self.sess.append([sid, 0])
        self.sess[-1][1] += 1
        ids = []
        mv = memoryview(body)
        for off, ln in self._chunks(body):
            piece = mv[off:off + ln]
            d = hashlib.sha256(piece).digest()
            cid = self.index.get(d)
            if cid is None:
                cid = self.index[d] = len(self.loc)
                self.loc.append((len(self.packs), len(self.buf), ln))
                self.buf += piece
                if len(self.buf) >= PACK_RAW:
                    self._seal()
            ids.append(cid)
        self.req_ids.append(np.array(ids, dtype=np.int64))
        self.raw += len(body)
        self.ingest_s += time.perf_counter() - t0

    def _seal(self):
        if self.buf:
            self.packs.append(self.cz.compress(bytes(self.buf)))
            self.buf = bytearray()

    def finalize(self):
        t0 = time.perf_counter()
        self._seal()
        loc = np.array(self.loc, dtype=np.int64).reshape(-1, 3)
        digests = b"".join(sorted(self.index, key=self.index.get))
        self.idx_blob = self.cz.compress(digests + venc(loc[:, 0]) + venc(loc[:, 1]) + venc(loc[:, 2]))
        lens = np.array([len(r) for r in self.req_ids], dtype=np.int64)
        flat = np.concatenate(self.req_ids) if self.req_ids else np.zeros(0, np.int64)
        hdr = json.dumps(self.sess, ensure_ascii=False).encode()
        self.req_blob = self.cz.compress(venc(lens) + venc(delta_ids(flat)))
        self.hdr_blob = self.cz.compress(hdr)
        self._loc = loc
        self._lens = np.concatenate([[0], np.cumsum(lens)])
        self._flat = flat
        self.ingest_s += time.perf_counter() - t0

    def nbytes(self):
        return {"packs": sum(len(p) for p in self.packs), "chunk_index": len(self.idx_blob),
                "requests": len(self.req_blob) + len(self.hdr_blob)}

    def n_chunks(self):
        return len(self.loc)

    def q1(self, sid, t):
        i = self.first[sid] + t
        ids = self._flat[self._lens[i]:self._lens[i + 1]]
        dz = zstd.ZstdDecompressor()
        packs = {}
        out = []
        for c in ids.tolist():
            p, off, ln = self._loc[c]
            blob = packs.get(p)
            if blob is None:
                blob = packs[p] = dz.decompress(self.packs[p])
            out.append(blob[off:off + ln])
        return b"".join(out)

    def scan(self):
        """all request bodies in order (decompresses every pack once)"""
        dz = zstd.ZstdDecompressor()
        packs = [dz.decompress(p) for p in self.packs]
        loc = self._loc
        r = 0
        for sid, n in self.sess:
            for t in range(n):
                ids = self._flat[self._lens[r]:self._lens[r + 1]].tolist()
                yield sid, t, b"".join(packs[loc[c, 0]][loc[c, 1]:loc[c, 1] + loc[c, 2]] for c in ids)
                r += 1
