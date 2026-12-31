"""Request-body-only gateway normalizer.

Input: the stream of API requests as a gateway sees them: (sid, turn, tenant, body) where body is the request's
JSON bytes (a list of message objects). No message ids, no object identity, no trajectory structure.
The session id and turn order are assumed to be available as request headers (Langfuse/LiteLLM-style trace
id); matching across sessions is out of scope.

Per request:
  1. parse the body (json.loads) and re-serialise each message canonically (mjson); check that
     "[" + ",".join(mj) + "]" == body (canonical bodies; anything else is stored as an opaque row);
  2. digest each message (blake2b-128 of its canonical JSON);
  3. match against the previous request of the session, position by position (fast path for prefix
     extensions), then against the session's digest map (k-th occurrence rule of eab/stage.py: the k-th
     identical message inside a request maps to the k-th distinct row with that JSON);
  4. unmatched messages become new rows.
Mode "exact" stops there (this is the normalized message table of the paper, now inferred from bodies).
Mode "fb" adds two fallbacks for unmatched messages, both byte-exact:
  (a) content match: a row with the same (role, content) exists but the message JSON differs (key order,
      added field such as cache_control, re-stamped ts): store a META row = (base ord, meta template), where
      the template is the message JSON with the content value replaced by a sentinel;
  (b) longest common prefix: the content shares a prefix of >= LCP_MIN bytes and >= LCP_FRAC of its length
      with the content of the message at the same position (or the same-role message) of the previous
      request: store a PREFIX row = (base ord, lcp length in UTF-8 bytes, suffix, template).
Reconstruction resolves base chains; `verify` rebuilds every request and compares bytes.
"""
from __future__ import annotations

import hashlib
import json
import time
from collections import Counter, defaultdict

from k1.model import mjson

LCP_MIN = 64
LCP_FRAC = 0.5
SENT = "\u0000\u0001C\u0001\u0000"
SENT_J = json.dumps(SENT)  # '"\\u0000\\u0001C\\u0001\\u0000"'


def h16(b: bytes) -> bytes:
    return hashlib.blake2b(b, digest_size=16).digest()


def _template(m: dict):
    if not isinstance(m.get("content"), str):
        return None
    t = mjson({k: (SENT if k == "content" else v) for k, v in m.items()})
    if t.count(SENT_J) != 1:
        return None
    return t


def _lcp(a: bytes, b: bytes) -> int:
    n = min(len(a), len(b))
    if n == 0 or a[0] != b[0]:
        return 0
    lo, hi = 0, n  # binary search on prefix equality (memcmp-speed slices)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if a[:mid] == b[:mid]:
            lo = mid
        else:
            hi = mid - 1
    return lo


class Row:
    __slots__ = ("kind", "mj", "base", "lcp", "suffix", "tpl", "role", "tokens", "content_b")

    def __init__(self, kind, mj=None, base=-1, lcp=0, suffix=None, tpl=None, role=None, tokens=0, content_b=None):
        self.kind, self.mj, self.base, self.lcp, self.suffix, self.tpl = kind, mj, base, lcp, suffix, tpl
        self.role, self.tokens, self.content_b = role, tokens, content_b


class Normalizer:
    def __init__(self, mode="exact", keep=True):
        """keep=False: streaming gateway; a session's rows are released when the next session starts (used
        for the working-memory measurement: peak = one open session's state + one parsed request)."""
        assert mode in ("exact", "fb")
        self.mode = mode
        self.keep = keep
        self.sessions = []           # [(sid, tenant, rows, reqs)] ; reqs = [(ts, tokens, ords)]
        self.stats = Counter()
        self.parse_s = self.hash_s = self.match_s = 0.0
        self._cur = None

    # ------------------------------------------------------------------ ingest
    def _open(self, sid, tenant):
        if not self.keep and self.sessions:
            self.sessions.pop()
        self._cur = {"sid": sid, "tenant": tenant, "rows": [], "reqs": [], "by_h": defaultdict(list),
                     "by_c": {}, "prev": None}
        self.sessions.append(self._cur)

    def ingest(self, sid, turn, tenant, body: bytes):
        if self._cur is None or self._cur["sid"] != sid:
            self._open(sid, tenant)
        S = self._cur
        t0 = time.perf_counter()
        msgs = json.loads(body)
        mjs = [mjson(m) for m in msgs]
        canon = ("[" + ",".join(mjs) + "]").encode("utf-8") == body
        t1 = time.perf_counter()
        hs = [h16(x.encode("utf-8")) for x in mjs]
        t2 = time.perf_counter()
        self.parse_s += t1 - t0
        self.hash_s += t2 - t1
        if not canon:
            self.stats["noncanonical_bodies"] += 1
        prev = S["prev"]
        rows, by_h = S["rows"], S["by_h"]
        ords, cnt = [], Counter()
        for i, (m, mj, h) in enumerate(zip(msgs, mjs, hs)):
            k = cnt[h]
            cnt[h] += 1
            if prev is not None and i < len(prev[0]) and prev[1][i] == h and k == prev[2][i]:
                o = prev[0][i]
                self.stats["match_prefix"] += 1
            else:
                lst = by_h[h]
                if k < len(lst):
                    o = lst[k]
                    self.stats["match_lookup"] += 1
                else:
                    o = len(rows)
                    lst.append(o)
                    rows.append(self._new_row(S, m, mj, i, prev))
            ords.append(o)
        S["prev"] = (ords, hs, [cnt_k for cnt_k in self._kth(hs)], msgs)
        ts = float(msgs[-1]["ts"]) if msgs else float("nan")
        S["reqs"].append((ts, sum(int(m.get("tokens") or 0) for m in msgs), ords))
        self.match_s += time.perf_counter() - t2
        self.stats["requests"] += 1
        self.stats["messages_in"] += len(msgs)

    @staticmethod
    def _kth(hs):
        c = Counter()
        out = []
        for h in hs:
            out.append(c[h])
            c[h] += 1
        return out

    def _new_row(self, S, m, mj, i, prev):
        role = m.get("role")
        tok = int(m.get("tokens") or 0)
        c = m.get("content")
        cb = c.encode("utf-8") if isinstance(c, str) else None
        if self.mode == "fb" and cb is not None and len(cb) >= LCP_MIN:
            ck = h16(role.encode() + b"\x00" + cb)
            base = S["by_c"].get(ck)
            if base is not None:
                tpl = _template(m)
                if tpl is not None:
                    self.stats["new_meta_delta"] += 1
                    return Row("meta", base=base, tpl=tpl, role=role, tokens=tok, content_b=cb)
            # prefix match against the previous request: same position, then nearest same-role message
            if prev is not None:
                cands = []
                pords, pmsgs = prev[0], prev[3]
                if i < len(pmsgs):
                    cands.append(i)
                cands += [j for j in range(min(i, len(pmsgs)) - 1, -1, -1) if pmsgs[j].get("role") == role][:2]
                best, bo = 0, -1
                for j in cands:
                    pc = pmsgs[j].get("content")
                    if not isinstance(pc, str):
                        continue
                    l = _lcp(cb, S["rows"][pords[j]].content_b or b"")
                    if l > best:
                        best, bo = l, pords[j]
                # cut on a UTF-8 character boundary so that the suffix is valid text
                while 0 < best < len(cb) and (cb[best] & 0xC0) == 0x80:
                    best -= 1
                if best >= LCP_MIN and best >= LCP_FRAC * len(cb):
                    tpl = _template(m)
                    if tpl is not None:
                        S["by_c"].setdefault(ck, len(S["rows"]))
                        self.stats["new_prefix_delta"] += 1
                        return Row("prefix", base=bo, lcp=best, suffix=cb[best:], tpl=tpl, role=role, tokens=tok,
                                   content_b=cb)
            S["by_c"].setdefault(ck, len(S["rows"]))
        self.stats["new_full"] += 1
        return Row("full", mj=mj, role=role, tokens=tok, content_b=cb if self.mode == "fb" else None)

    # ------------------------------------------------------------------ outputs
    def row_json(self, rows, o, memo):
        r = memo.get(o)
        if r is not None:
            return r
        x = rows[o]
        if x.kind == "full":
            s = x.mj
        else:
            c = x.content_b if x.kind == "meta" else self.content_of(rows, x.base)[:x.lcp] + x.suffix
            s = x.tpl.replace(SENT_J, json.dumps(c.decode("utf-8"), ensure_ascii=False), 1)
        memo[o] = s
        return s

    def content_of(self, rows, o):
        x = rows[o]
        if x.kind == "full":
            return x.content_b
        if x.kind == "meta":
            return self.content_of(rows, x.base)
        return self.content_of(rows, x.base)[:x.lcp] + x.suffix

    def verify(self, bodies_iter):
        """bodies_iter yields (sid, turn, body) in ingest order -> number of byte-exact requests"""
        ok = n = 0
        it = iter(bodies_iter)
        for S in self.sessions:
            memo = {}
            for ts, tok, ords in S["reqs"]:
                sid, t, body = next(it)
                rec = ("[" + ",".join(self.row_json(S["rows"], o, memo) for o in ords) + "]").encode("utf-8")
                ok += rec == body
                n += 1
        return ok, n

    def persisted_raw(self):
        """raw bytes of the normalized output (message rows as stored + request rows), before compression"""
        mb = rb = 0
        for S in self.sessions:
            for x in S["rows"]:
                if x.kind == "full":
                    mb += len(x.mj.encode("utf-8")) + 1
                else:
                    mb += len(x.tpl.encode("utf-8")) + 12 + (len(x.suffix) if x.kind == "prefix" else 0)
            for ts, tok, ords in S["reqs"]:
                rb += 24 + 4 * len(ords)
        return mb, rb

    def message_view_raw(self):
        """eab message-view size of the inferred table: sum(len(message JSON) + 1) over distinct rows"""
        n = 0
        for S in self.sessions:
            memo = {}
            for o in range(len(S["rows"])):
                n += len(self.row_json(S["rows"], o, memo).encode("utf-8")) + 1
        return n
