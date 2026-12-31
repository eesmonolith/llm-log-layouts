"""Shared storage layers used by B and D (so that their only differences are the
fragmenter and the request layer):

  ContentStore : de-duplicated byte fragments in zstd blocks, owner-clustered placement,
                 per-fragment refcount, physical erase by block rewrite.
  MsgTable     : de-duplicated message instances (meta JSON + fragment refs) in blocks of
                 `mblock` messages; numeric columns (tokens, ts, user, tool, role) in a
                 separate frame per block so Q2-tool/Q3 never touch payload or meta text.

Persisted bytes = what nbytes() counts. Digest->id hash maps are ingest-time indexes
(rebuildable by a scan) and are NOT counted, for every method alike.
"""
from __future__ import annotations

import json
import math

import numpy as np

from .zutil import delta_ids, h16, pack, undelta_ids, unpack, vdec, venc, zc, zd


class NameDict:
    def __init__(self):
        self.ids: dict = {}
        self.names: list = []

    def get(self, name) -> int:
        if name is None:
            return -1
        i = self.ids.get(name)
        if i is None:
            i = self.ids[name] = len(self.names)
            self.names.append(name)
        return i

    def lookup(self, name) -> int:
        if name is None:
            return -1
        return self.ids.get(name, -2)

    def tombstone(self, name):
        i = self.ids.pop(name, None)
        if i is not None:
            self.names[i] = None

    def blob(self, level):
        return zc(json.dumps(self.names, ensure_ascii=False).encode(), level)


class ContentStore:
    def __init__(self, level=19, block_size=1 << 18, placement="owner"):
        assert placement in ("owner", "ingest")
        self.level, self.block_size, self.placement = level, block_size, placement
        self.index: dict = {}
        self.digest: list = []
        self.loc_block: list = []
        self.loc_off: list = []
        self.loc_len: list = []
        self.rc: list = []
        self._buf: dict = {}
        self.blocks: list = []
        self.raw_bytes = 0
        self._meta_blob = b""

    # ---------------- ingest
    def add(self, data: bytes, owner: int) -> int:
        d = h16(data)
        fid = self.index.get(d)
        if fid is not None:
            self.rc[fid] += 1
            return fid
        fid = len(self.loc_len)
        self.index[d] = fid
        self.digest.append(d)
        key = owner if self.placement == "owner" else 0
        buf = self._buf.get(key)
        if buf is None:
            buf = self._buf[key] = [[], bytearray()]
        self.loc_block.append(-1)
        self.loc_off.append(len(buf[1]))
        self.loc_len.append(len(data))
        self.rc.append(1)
        buf[0].append(fid)
        buf[1] += data
        self.raw_bytes += len(data)
        if len(buf[1]) >= self.block_size:
            self._flush(key)
        return fid

    def _flush(self, key):
        fids, raw = self._buf.pop(key)
        bid = len(self.blocks)
        self.blocks.append(zc(bytes(raw), self.level))
        for f in fids:
            self.loc_block[f] = bid

    def finalize(self):
        for k in list(self._buf):
            self._flush(k)
        self.loc_block = np.array(self.loc_block, dtype=np.int64)
        self.loc_off = np.array(self.loc_off, dtype=np.int64)
        self.loc_len = np.array(self.loc_len, dtype=np.int64)
        self.rc = np.array(self.rc, dtype=np.int64)
        self._refresh_meta()

    def _refresh_meta(self):
        self._meta_blob = zc(pack([venc(self.loc_block + 1), venc(self.loc_off),
                                   venc(self.loc_len), venc(self.rc)]), self.level)

    # ---------------- read
    def block_raw(self, bid: int, cache: dict) -> bytes:
        key = ("c", bid)
        r = cache.get(key)
        if r is None:
            r = cache[key] = zd(self.blocks[bid])
        return r

    def get(self, fid: int, cache: dict) -> bytes:
        b = int(self.loc_block[fid])
        o = int(self.loc_off[fid])
        return self.block_raw(b, cache)[o:o + int(self.loc_len[fid])]

    def find(self, pat: bytes) -> np.ndarray:
        """fids whose bytes contain pat (scan every unique fragment once)."""
        hits = []
        lb, lo, ll = self.loc_block, self.loc_off, self.loc_len
        order = np.argsort(lb, kind="stable")
        bids = lb[order]
        bounds = np.searchsorted(bids, np.arange(len(self.blocks) + 1))
        for bid in range(len(self.blocks)):
            if not self.blocks[bid]:
                continue
            raw = zd(self.blocks[bid])
            members = order[bounds[bid]:bounds[bid + 1]]
            if members.size == 0:
                continue
            offs = lo[members]
            srt = np.argsort(offs)
            members, offs = members[srt], offs[srt]
            ends = offs + ll[members]
            i = raw.find(pat)
            while i >= 0:
                j = int(np.searchsorted(offs, i, side="right")) - 1
                if j >= 0 and i + len(pat) <= ends[j]:
                    hits.append(int(members[j]))
                    nxt = int(ends[j])  # skip rest of this fragment
                    i = raw.find(pat, max(nxt, i + 1))
                else:
                    i = raw.find(pat, i + 1)
        return np.unique(np.array(hits, dtype=np.int64))

    def all_fragments(self) -> set:
        """Set of stored fragment byte strings (used by erasure tests)."""
        out = set()
        cache: dict = {}
        for fid in np.flatnonzero(self.loc_block >= 0).tolist():
            out.add(self.get(fid, cache))
        return out

    def all_raw(self) -> bytes:
        return b"".join(zd(b) for b in self.blocks if b)

    def nbytes(self) -> dict:
        return {"content_blocks": sum(len(b) for b in self.blocks),
                "content_locators": len(self._meta_blob)}

    # ---------------- erase
    def release(self, fids) -> dict:
        """Decrement refcounts; physically remove fragments that reach zero."""
        fids = np.asarray(fids, dtype=np.int64)
        if fids.size:
            np.subtract.at(self.rc, fids, 1)
        dead = np.unique(fids[self.rc[fids] <= 0]) if fids.size else np.zeros(0, np.int64)
        stats = {"frags_freed": int(dead.size), "content_blocks_rewritten": 0,
                 "content_bytes_written": 0, "content_raw_processed": 0}
        if dead.size == 0:
            self._refresh_meta()
            return stats
        dead_set = set(dead.tolist())
        for bid in np.unique(self.loc_block[dead]).tolist():
            raw = zd(self.blocks[bid])
            stats["content_raw_processed"] += len(raw)
            members = np.flatnonzero(self.loc_block == bid)
            members = members[np.argsort(self.loc_off[members])]
            nb = bytearray()
            for f in members.tolist():
                if f in dead_set:
                    continue
                o, ln = int(self.loc_off[f]), int(self.loc_len[f])
                self.loc_off[f] = len(nb)
                nb += raw[o:o + ln]
            self.blocks[bid] = zc(bytes(nb), self.level) if nb else b""
            stats["content_blocks_rewritten"] += 1
            stats["content_bytes_written"] += len(self.blocks[bid])
        for f in dead.tolist():
            self.loc_block[f] = -1
            self.loc_off[f] = 0
            self.loc_len[f] = 0
            d = self.digest[f]
            if d is not None:
                self.index.pop(d, None)
                self.digest[f] = None
        self._refresh_meta()
        return stats


# column layout of a message block
_COLS = (("tokens", np.int64), ("ts", np.float64), ("user", np.int32),
         ("tool", np.int32), ("role", np.int16))


class MsgTable:
    def __init__(self, content: ContentStore, splitter, level=19, mblock=1024):
        self.content, self.split, self.level, self.mblock = content, splitter, level, mblock
        self.index: dict = {}
        self.digest: list = []
        self.users, self.tools, self.roles = NameDict(), NameDict(), NameDict()
        self.blocks: list = []  # dict(refs=blob, meta=blob, cols=blob)
        self._cur: list = []
        self.n = 0
        self._dict_blob = b""

    # ---------------- ingest
    def add(self, m: dict) -> int:
        keys = list(m.keys())
        if "content" in m:
            content = m["content"]
            cpos = keys.index("content") * 2 + (1 if content is None else 0)
            meta = {k: v for k, v in m.items() if k != "content"}
        else:
            content, cpos, meta = None, -1, m
        mj = json.dumps(meta, ensure_ascii=False, separators=(",", ":"))
        cb = content.encode("utf-8") if isinstance(content, str) else b""
        d = h16(mj.encode("utf-8") + b"\x00" + str(cpos).encode() + b"\x00" + cb)
        mid = self.index.get(d)
        if mid is not None:
            return mid
        mid = self.n
        self.n += 1
        self.index[d] = mid
        self.digest.append(d)
        uid = self.users.get(m.get("user"))
        fids = [self.content.add(ch, uid) for ch in self.split(cb)]
        ts = m.get("ts")
        self._cur.append((cpos + 1, fids, mj, int(m.get("tokens") or 0),
                          float(ts) if ts is not None else math.nan, uid,
                          self.tools.get(m.get("tool_name")), self.roles.get(m.get("role"))))
        if len(self._cur) >= self.mblock:
            self._flush()
        return mid

    def _encode_rows(self, rows):
        hdr = []
        flat = []
        for r in rows:
            hdr.append(r[0])
            hdr.append(len(r[1]))
            flat.extend(r[1])
        refs = pack([venc(hdr), venc(delta_ids(flat))])
        meta = "\n".join(r[2] for r in rows).encode("utf-8")
        cols = b"".join(np.array([r[3 + i] for r in rows], dtype=dt).tobytes()
                        for i, (_, dt) in enumerate(_COLS))
        return {"refs": zc(refs, self.level), "meta": zc(meta, self.level),
                "cols": zc(cols, self.level), "n": len(rows)}

    def _flush(self):
        if self._cur:
            self.blocks.append(self._encode_rows(self._cur))
            self._cur = []

    def finalize(self):
        self._flush()
        self._refresh_dicts()

    def _refresh_dicts(self):
        self._dict_blob = b"".join(d.blob(self.level) for d in (self.users, self.tools, self.roles))

    # ---------------- decode
    def _refs(self, bid, cache):
        key = ("r", bid)
        r = cache.get(key)
        if r is None:
            hdr, flat = unpack(zd(self.blocks[bid]["refs"]))
            hdr = vdec(hdr)
            cpos, nref = hdr[0::2], hdr[1::2]
            flat = undelta_ids(vdec(flat))
            off = np.zeros(nref.size + 1, dtype=np.int64)
            np.cumsum(nref, out=off[1:])
            r = cache[key] = (cpos, off, flat)
        return r

    def _meta(self, bid, cache):
        key = ("m", bid)
        r = cache.get(key)
        if r is None:
            r = cache[key] = zd(self.blocks[bid]["meta"]).decode("utf-8").split("\n")
        return r

    def _decode_rows(self, bid):
        cache: dict = {}
        cpos, off, flat = self._refs(bid, cache)
        metas = self._meta(bid, cache)
        cols = self._cols_block(bid)
        rows = []
        for i in range(len(metas)):
            rows.append((int(cpos[i]), flat[off[i]:off[i + 1]].tolist(), metas[i],
                         *(cols[name][i].item() for name, _ in _COLS)))
        return rows

    def _cols_block(self, bid):
        raw = zd(self.blocks[bid]["cols"])
        n = self.blocks[bid]["n"]
        out, pos = {}, 0
        for name, dt in _COLS:
            sz = np.dtype(dt).itemsize * n
            out[name] = np.frombuffer(raw[pos:pos + sz], dtype=dt)
            pos += sz
        return out

    def get(self, mid: int, cache: dict) -> dict:
        bid, i = divmod(mid, self.mblock)
        cpos, off, flat = self._refs(bid, cache)
        mj = self._meta(bid, cache)[i]
        cp = int(cpos[i]) - 1
        items = list(json.loads(mj).items())
        if cp >= 0:
            if cp & 1:
                content = None
            else:
                content = b"".join(self.content.get(f, cache)
                                   for f in flat[off[i]:off[i + 1]].tolist()).decode("utf-8")
            items.insert(cp >> 1, ("content", content))
        return dict(items)

    def all_cols(self) -> dict:
        parts = [self._cols_block(b) for b in range(len(self.blocks))]
        return {name: (np.concatenate([p[name] for p in parts]) if parts else np.zeros(0, dt))
                for name, dt in _COLS}

    def all_refs(self):
        """CSR over all messages: (nref per mid, flat fids)."""
        nrefs, flats = [], []
        cache: dict = {}
        for b in range(len(self.blocks)):
            cpos, off, flat = self._refs(b, cache)
            nrefs.append(np.diff(off))
            flats.append(flat)
            cache.clear()
        if not nrefs:
            return np.zeros(0, np.int64), np.zeros(0, np.int64)
        return np.concatenate(nrefs), np.concatenate(flats)

    def match_substring(self, pat: bytes, check_boundaries: bool) -> np.ndarray:
        """Boolean mask over mids: content contains pat. Scans each unique fragment once;
        if messages span several fragments, also checks each distinct fragment junction."""
        hit = self.content.find(pat)
        nref, flat = self.all_refs()
        mask_f = np.zeros(len(self.content.loc_len), dtype=bool)
        mask_f[hit] = True
        row = np.repeat(np.arange(nref.size), nref)
        mask = np.zeros(nref.size, dtype=bool)
        if flat.size:
            mask[row[mask_f[flat]]] = True
        if check_boundaries and len(pat) > 1 and flat.size:
            L = len(pat) - 1
            assert len(pat) <= self.split.min + 1 if hasattr(self.split, "min") else True
            same_row = row[1:] == row[:-1]
            a, b, r = flat[:-1][same_row], flat[1:][same_row], row[1:][same_row]
            cand = ~mask[r]
            a, b, r = a[cand], b[cand], r[cand]
            if a.size:
                pairs = np.unique(np.stack([a, b], 1), axis=0)
                cache: dict = {}
                good = set()
                for x, y in pairs.tolist():
                    s = self.content.get(x, cache)[-L:] + self.content.get(y, cache)[:L]
                    if pat in s:
                        good.add((x, y))
                if good:
                    ok = np.fromiter(((x, y) in good for x, y in zip(a.tolist(), b.tolist())),
                                     dtype=bool, count=a.size)
                    mask[r[ok]] = True
        return mask

    def nbytes(self) -> dict:
        return {"msg_refs": sum(len(b["refs"]) for b in self.blocks),
                "msg_meta": sum(len(b["meta"]) for b in self.blocks),
                "msg_cols": sum(len(b["cols"]) for b in self.blocks),
                "dicts": len(self._dict_blob)}

    # ---------------- erase
    def tombstone(self, mids) -> dict:
        """Physically remove message rows; return their fragment refs for release()."""
        mids = sorted(set(int(x) for x in mids))
        stats = {"msgs_tombstoned": len(mids), "msg_blocks_rewritten": 0, "msg_bytes_written": 0}
        freed = []
        by_block: dict = {}
        for m in mids:
            by_block.setdefault(m // self.mblock, []).append(m % self.mblock)
        for bid, idxs in by_block.items():
            rows = self._decode_rows(bid)
            for i in idxs:
                freed.extend(rows[i][1])
                rows[i] = (0, [], "", 0, math.nan, -1, -1, -1)
                d = self.digest[bid * self.mblock + i]
                if d is not None:
                    self.index.pop(d, None)
                    self.digest[bid * self.mblock + i] = None
            self.blocks[bid] = self._encode_rows(rows)
            stats["msg_blocks_rewritten"] += 1
            stats["msg_bytes_written"] += sum(len(self.blocks[bid][k]) for k in ("refs", "meta", "cols"))
        return stats, freed

    def all_meta_text(self) -> bytes:
        return b"\n".join(zd(b["meta"]) for b in self.blocks)
