"""Low-level helpers: zstd frames, vectorised LEB128 varints, zigzag, section packing."""
from __future__ import annotations

import hashlib

import numpy as np
import zstandard as zstd

_CC: dict = {}
_D = zstd.ZstdDecompressor()


def zc(data: bytes, level: int) -> bytes:
    c = _CC.get(level)
    if c is None:
        c = _CC[level] = zstd.ZstdCompressor(level=level)
    return c.compress(data)


def zd(blob: bytes) -> bytes:
    if not blob:
        return b""
    return _D.decompress(blob)


def h16(b: bytes) -> bytes:
    return hashlib.blake2b(b, digest_size=16).digest()


_U7 = np.uint64(7)
_M7 = np.uint64(0x7F)


def venc(vals) -> bytes:
    """LEB128-encode a sequence of non-negative integers (< 2**63)."""
    a = np.asarray(vals, dtype=np.uint64).ravel()
    if a.size == 0:
        return b""
    nb = np.ones(a.shape, dtype=np.int64)
    for k in range(1, 10):
        nb += a >= np.uint64(1 << (7 * k)) if 7 * k < 64 else 0
    starts = np.zeros(a.size, dtype=np.int64)
    np.cumsum(nb[:-1], out=starts[1:])
    out = np.zeros(int(nb.sum()), dtype=np.uint8)
    for k in range(int(nb.max())):
        m = nb > k
        v = (a[m] >> np.uint64(7 * k)) & _M7
        cont = (nb[m] > k + 1).astype(np.uint64) << _U7
        out[starts[m] + k] = (v | cont).astype(np.uint8)
    return out.tobytes()


def vdec(b: bytes) -> np.ndarray:
    """Inverse of venc. Returns int64 array."""
    arr = np.frombuffer(b, dtype=np.uint8)
    if arr.size == 0:
        return np.zeros(0, dtype=np.int64)
    ends = np.flatnonzero(arr < 128)
    starts = np.empty_like(ends)
    starts[0] = 0
    starts[1:] = ends[:-1] + 1
    ln = ends - starts + 1
    vals = np.zeros(ends.size, dtype=np.uint64)
    for k in range(int(ln.max())):
        m = ln > k
        vals[m] |= (arr[starts[m] + k].astype(np.uint64) & _M7) << np.uint64(7 * k)
    return vals.astype(np.int64)


def zz(x: np.ndarray) -> np.ndarray:
    x = np.asarray(x, dtype=np.int64)
    return ((x << 1) ^ (x >> 63)).astype(np.uint64)


def unzz(u: np.ndarray) -> np.ndarray:
    u = np.asarray(u, dtype=np.int64)
    return (u >> 1) ^ -(u & 1)


def zz1(x: int) -> int:
    return (x << 1) if x >= 0 else ((-x) << 1) - 1


def unzz1(u: int) -> int:
    return (u >> 1) if not (u & 1) else -((u + 1) >> 1)


def delta_ids(ids) -> np.ndarray:
    """zigzag(delta) of an id sequence, starting from 0."""
    a = np.asarray(ids, dtype=np.int64)
    if a.size == 0:
        return np.zeros(0, dtype=np.uint64)
    d = np.empty_like(a)
    d[0] = a[0]
    d[1:] = a[1:] - a[:-1]
    return zz(d)


def undelta_ids(u: np.ndarray) -> np.ndarray:
    return np.cumsum(unzz(u)) if len(u) else np.zeros(0, dtype=np.int64)


def pack(sections: list[bytes]) -> bytes:
    head = venc([len(sections)] + [len(s) for s in sections])
    return venc([len(head)]) + head + b"".join(sections)


def unpack(buf: bytes) -> list[bytes]:
    # first varint = header length
    i = 0
    hl = 0
    shift = 0
    while True:
        byte = buf[i]
        hl |= (byte & 0x7F) << shift
        i += 1
        if byte < 128:
            break
        shift += 7
    head = vdec(buf[i:i + hl]).tolist()
    pos = i + hl
    out = []
    for ln in head[1:]:
        out.append(buf[pos:pos + ln])
        pos += ln
    return out
