"""Shared helpers for the EAB package.

Message construction rule (all loaders): every message dict is built by `make_msg`, which fixes the key
order to  role, content, [tool_name], tokens, ts, user, <extras in source order>.  The normalized layouts
store exactly these columns plus `extra` (JSON object of the remaining keys, order preserved), so any
store can rebuild the dict and reproduce `k1.model.canonical_request_bytes` byte-exactly.

Request rule (semi-synthetic API view, used for every source that stores conversations or trajectories
rather than API calls): a session is an ordered message list m_0..m_{n-1}. An *assistant step* is a
maximal run of consecutive messages with role == "assistant". Request t is the prefix m_0..m_{e_t-1},
where e_t is the end of the t-th assistant step; i.e. the full input context before assistant step t
plus the step's own output, as an LLM gateway would log input and output of one call. Messages after
the last assistant step are never part of a call and are dropped (counted as `dropped_tail`).
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import sys

ROOT = os.environ.get("EAB_ROOT") or os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))   # artifact: set EAB_ROOT to the repo root
DS = os.environ.get("EAB_DATA") or os.path.join(ROOT, "data")   # artifact: set EAB_DATA to the public dataset directory
CODE = os.path.join(ROOT, "code")
PROCESSED = os.path.join(ROOT, "processed", "eab")
RESULTS = os.path.join(ROOT, "results", "eab")

if CODE not in sys.path:
    sys.path.insert(0, CODE)

from k1.model import mjson, canonical_request_bytes  # noqa: E402,F401  (re-export: one contract)

CORE_KEYS = ("role", "content", "tool_name", "tokens", "ts", "user")
SYNTH_T0 = 1735689600.0  # 2025-01-01T00:00:00Z, origin of synthetic timestamps


def est_tokens(*parts) -> int:
    """Approximate token count: ceil(utf8 bytes / 4) over the given strings (None ignored).
    Label: approximate, tokenizer-free; identical for every layout, so comparisons are unaffected."""
    n = 0
    for p in parts:
        if p is None:
            continue
        if not isinstance(p, str):
            p = json.dumps(p, ensure_ascii=False, separators=(",", ":"))
        n += len(p.encode("utf-8"))
    return (n + 3) // 4


def make_msg(role, content, tokens, ts, user, tool_name=None, extra=None) -> dict:
    m = {"role": role, "content": content}
    if tool_name is not None:
        m["tool_name"] = tool_name
    m["tokens"] = int(tokens)
    m["ts"] = float(ts)
    m["user"] = user
    if extra:
        for k, v in extra.items():
            if v is not None and k not in CORE_KEYS:
                m[k] = v
    return m


def split_msg(m: dict):
    """inverse of make_msg -> (role, content, tool_name, tokens, ts, user, extra_json|None)"""
    extra = {k: v for k, v in m.items() if k not in CORE_KEYS}
    return (m["role"], m.get("content"), m.get("tool_name"), int(m["tokens"]), float(m["ts"]),
            m["user"], json.dumps(extra, ensure_ascii=False, separators=(",", ":")) if extra else None)


def join_msg(role, content, tool_name, tokens, ts, user, extra) -> dict:
    m = {"role": role, "content": content}
    if tool_name is not None:
        m["tool_name"] = tool_name
    m["tokens"] = int(tokens)
    m["ts"] = float(ts)
    m["user"] = user
    if extra:
        m.update(json.loads(extra))
    return m


def requests_from_conv(msgs: list):
    """Apply the request rule. Returns (requests, dropped_tail)."""
    ends = []
    n = len(msgs)
    for i, m in enumerate(msgs):
        if m["role"] == "assistant" and (i + 1 == n or msgs[i + 1]["role"] != "assistant"):
            ends.append(i + 1)
    reqs = [msgs[:e] for e in ends]
    return reqs, (n - ends[-1]) if ends else n


def h64(s: str, salt: str = "eab") -> int:
    return int.from_bytes(hashlib.blake2b((salt + s).encode(), digest_size=8).digest(), "little")


def synth_ts(sid: str, i: int, step: float = 10.0, span_days: int = 30) -> float:
    """Synthetic timestamp of message i of session sid: session start uniform (by hash) over span_days
    from 2025-01-01, then `step` seconds per message. Labelled synthetic wherever used."""
    start = SYNTH_T0 + (h64(sid, "ts") % (span_days * 86400))
    return start + step * i


def synth_user(key: str, n_users: int = 500) -> str:
    return "su%04d" % (h64(key, "user") % n_users)


def prune_none(x):
    if isinstance(x, dict):
        return {k: prune_none(v) for k, v in x.items() if v is not None}
    if isinstance(x, list):
        return [prune_none(v) for v in x]
    return x


def isnan(x) -> bool:
    return isinstance(x, float) and math.isnan(x)
