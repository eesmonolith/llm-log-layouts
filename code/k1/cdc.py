"""Content-defined chunking (vectorised windowed-sum hash; FastCDC-style min/avg/max).

The cut decision at position p depends only on the `window` bytes before p and on the
distance to the previous cut (min/max constraints). Hence two byte strings that share a
long common substring produce identical chunks inside it once a cut has re-synchronised.
"""
from __future__ import annotations

import numpy as np

_rng = np.random.default_rng(0x6B31)
GEAR = (_rng.integers(0, 2**62, size=256, dtype=np.uint64) << np.uint64(1)) | np.uint64(1)
MULT = np.uint64(0x9E3779B97F4A7C15)
_SH = np.uint64(40)


class Chunker:
    def __init__(self, min_size: int = 256, avg_size: int = 1024, max_size: int = 4096, window: int = 32):
        assert window <= min_size <= avg_size <= max_size
        self.min, self.avg, self.max, self.w = min_size, avg_size, max_size, window
        bits = max(1, int(round(np.log2(max(avg_size - min_size, 2)))))
        self.mask = np.uint64((1 << bits) - 1)

    def __repr__(self):
        return f"Chunker(min={self.min},avg={self.avg},max={self.max},w={self.w})"

    def cuts(self, b: bytes) -> list[int]:
        n = len(b)
        if n < 2 * self.min:
            return []
        arr = np.frombuffer(b, dtype=np.uint8)
        c = np.cumsum(GEAR[arr])  # wraps mod 2^64
        w = self.w
        s = c[w - 1:].copy()
        s[1:] -= c[:-w]
        h = (s * MULT) >> _SH
        cand = np.flatnonzero((h & self.mask) == 0) + w
        mn, mx = self.min, self.max
        out = []
        last = 0
        for p in cand.tolist():
            if p - last < mn:
                continue
            while p - last > mx:
                last += mx
                out.append(last)
            if p - last >= mn:
                out.append(p)
                last = p
        while n - last > mx:
            last += mx
            out.append(last)
        if out and out[-1] >= n:
            out.pop()
        return out

    def __call__(self, b: bytes) -> list[bytes]:
        if not b:
            return []
        cs = self.cuts(b)
        if not cs:
            return [b]
        prev = 0
        out = []
        for p in cs:
            out.append(b[prev:p])
            prev = p
        out.append(b[prev:])
        return out


def whole(b: bytes) -> list[bytes]:
    """Splitter used by message-hash baselines: one fragment per message content."""
    return [b] if b else []
