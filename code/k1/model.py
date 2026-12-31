"""Uniform input interface for K1 and a brute-force oracle.

Loader contract (other agents write loaders that yield this):

    Session = {
        "sid":      str,                 # unique session / trace id
        "tenant":   str | None,          # project / org / app id (group-by key for Q3)
        "requests": [Request, ...],      # in issue order
    }
    Request = [Message, ...]             # the FULL context sent in that API call, in order
    Message = {
        "role":      str,                # system | user | assistant | tool | ...
        "content":   str | None,         # payload text (tool-call args / tool output included)
        "tool_name": str,                # optional
        "tokens":    int,                # token count of this message (loader-defined tokenizer)
        "ts":        float,              # timestamp (seconds); request ts := ts of its last message
        "user":      str,                # owner principal (erasure unit for Q4)
        ...                              # any further JSON-serialisable fields are kept verbatim
    }

Byte-exactness is defined on canonical_request_bytes(): json.dumps with the message dicts'
own key order, ensure_ascii=False, compact separators. All stores must reproduce exactly
these bytes for every (sid, t).

Semantics used by every store and by the oracle:
  Q1 reconstruct(sid, t)            -> Request
  Q2 q2_substring(pat, level)       -> sids (level='session') or {(sid,t)} (level='request')
     whose context contains a message whose content contains `pat`.
     q2_tool(name, level)           -> same with message.tool_name == name.
  Q3 q3(by, width, role, tool)      -> {group: sum over requests in group of sum of tokens of
     context messages satisfying role/tool predicate}. by in {session, tenant, time};
     time group = floor(ts(request)/width). Zero groups are omitted.
  Q4 erase(user)                    -> every message with message.user == user is removed from
     every request; requests keep their index (may become empty); sessions whose requests are
     all empty disappear.
"""
from __future__ import annotations

import json
import math
from collections import defaultdict
from typing import Iterable, Iterator

import numpy as np


def mjson(m: dict) -> str:
    return json.dumps(m, ensure_ascii=False, separators=(",", ":"))


def canonical_request_bytes(req: list) -> bytes:
    return json.dumps(req, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def request_ts(req: list) -> float:
    if not req:
        return math.nan
    v = req[-1].get("ts")
    return float(v) if v is not None else math.nan


def time_bucket(ts: np.ndarray, width: float) -> np.ndarray:
    return np.floor_divide(np.asarray(ts, dtype=np.float64), width)


def validate_session(s: dict) -> None:
    assert isinstance(s.get("sid"), str), "sid must be str"
    assert isinstance(s.get("requests"), list)
    for req in s["requests"]:
        assert isinstance(req, list)
        for m in req:
            assert isinstance(m, dict) and "role" in m
            c = m.get("content")
            assert c is None or isinstance(c, str)


def sessions_from_request_records(records: Iterable[tuple]) -> Iterator[dict]:
    """Adapter: (sid, tenant, messages) records sorted by (sid, t) -> Session dicts."""
    cur = None
    for sid, tenant, msgs in records:
        if cur is None or cur["sid"] != sid:
            if cur is not None:
                yield cur
            cur = {"sid": sid, "tenant": tenant, "requests": []}
        cur["requests"].append(list(msgs))
    if cur is not None:
        yield cur


def raw_jsonl_bytes(sessions: Iterable[dict]) -> int:
    """Size of the 'one JSON line per API request, full history' export (input to C)."""
    n = 0
    for s in sessions:
        for t, req in enumerate(s["requests"]):
            n += len(json.dumps({"sid": s["sid"], "t": t, "messages": req},
                                ensure_ascii=False, separators=(",", ":")).encode()) + 1
    return n


def normalized_bytes(sessions: Iterable[dict]) -> int:
    """Size of a 3NF message table: each distinct message (per session) once, as JSON."""
    n = 0
    for s in sessions:
        seen = set()
        for req in s["requests"]:
            for m in req:
                k = mjson(m)
                if k not in seen:
                    seen.add(k)
                    n += len(k.encode()) + 1
    return n


class Oracle:
    """Materialised brute-force reference implementation."""

    def __init__(self, sessions: Iterable[dict]):
        self.sessions = {}
        for s in sessions:
            self.sessions[s["sid"]] = {"sid": s["sid"], "tenant": s.get("tenant"),
                                       "requests": [list(r) for r in s["requests"]]}

    def sids(self):
        return list(self.sessions)

    def n_requests(self, sid):
        return len(self.sessions[sid]["requests"])

    def q1(self, sid, t):
        return self.sessions[sid]["requests"][t]

    def _q2(self, pred, level):
        out = set()
        for sid, s in self.sessions.items():
            for t, req in enumerate(s["requests"]):
                if any(pred(m) for m in req):
                    if level == "session":
                        out.add(sid)
                        break
                    out.add((sid, t))
        return out

    def q2_substring(self, pat: str, level="session"):
        return self._q2(lambda m: isinstance(m.get("content"), str) and pat in m["content"], level)

    def q2_tool(self, name: str, level="session"):
        return self._q2(lambda m: m.get("tool_name") == name, level)

    def q3(self, by="tenant", width=3600.0, role=None, tool=None):
        acc = defaultdict(int)
        for sid, s in self.sessions.items():
            for req in s["requests"]:
                tot = 0
                for m in req:
                    if role is not None and m.get("role") != role:
                        continue
                    if tool is not None and m.get("tool_name") != tool:
                        continue
                    tot += int(m.get("tokens") or 0)
                if not tot:
                    continue
                if by == "session":
                    k = sid
                elif by == "tenant":
                    k = s.get("tenant")
                else:
                    ts = request_ts(req)
                    if math.isnan(ts):
                        continue
                    k = int(time_bucket(np.array([ts]), width)[0])
                acc[k] += tot
        return {k: v for k, v in acc.items() if v}

    def erased(self, user: str) -> "Oracle":
        out = []
        for s in self.sessions.values():
            reqs = [[m for m in r if m.get("user") != user] for r in s["requests"]]
            if any(reqs):
                out.append({"sid": s["sid"], "tenant": s["tenant"], "requests": reqs})
        return Oracle(out)

    def as_sessions(self):
        return list(self.sessions.values())
