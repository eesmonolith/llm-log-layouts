"""Common system interface and helpers.

Every system answers the same queries with the semantics of k1/model.py:
  q1(sid, t)        -> canonical request bytes (byte-exact)
  q2_tool(name)     -> set of sids whose context contains a message with tool_name == name
  q2_sub(pat)       -> set of sids whose context contains a message whose content contains pat
  q3_session()      -> {sid: billed context tokens}                     (= Oracle.q3(by="session"))
  q3_day()          -> {floor(ts/86400): billed context tokens}          (= Oracle.q3(by="time", 86400))
  q3_role(role)     -> {sid: tokens of context messages with that role}  (= Oracle.q3(by="session", role))
  erase(user)       -> stats; afterwards answers equal those on Oracle.erased(user)

Layouts:
  api   one row per request: (sid, turn, tenant, ts, tokens, body) with body = canonical request JSON.
        ts/tokens are request headers (ts of last message, sum of message tokens), as a gateway records
        usage next to the payload.
  norm  messages(sid, ord, parent, role, content, tool_name, tokens, ts, user, extra)
        + requests(sid, turn, ts, tokens, ords[])  (ords = message ords of the request, in order; this is
        the request->message index Q1 needs and its bytes are counted) + sessions(sid, tenant).
"""
from __future__ import annotations

import json
import math
import os

import pyarrow.parquet as pq

from ..common import canonical_request_bytes, join_msg, mjson

DAY = 86400.0


class System:
    name = "?"
    layout = "?"
    family = "?"

    def build(self, d: str) -> dict:
        raise NotImplementedError

    def nbytes(self) -> dict:
        raise NotImplementedError

    def server_pids(self):
        return []

    def drop(self):
        pass

    def supports(self, q: str) -> bool:
        return True


def body_of(rows) -> bytes:
    """rows: iterable of (role, content, tool_name, tokens, ts, user, extra) in request order"""
    return ("[" + ",".join(mjson(join_msg(*r)) for r in rows) + "]").encode("utf-8")


def marker(user: str) -> str:
    return '"user":' + json.dumps(user, ensure_ascii=False)


def tool_marker(tool: str) -> str:
    return '"tool_name":' + json.dumps(tool, ensure_ascii=False)


def erase_api_rows(rows, user):
    """client-side read-modify-write of API rows. rows: (sid, turn, body).
    -> list of (sid, turn, ts, tokens, new_body)"""
    out = []
    for sid, turn, body in rows:
        msgs = json.loads(body)
        keep = [m for m in msgs if m.get("user") != user]
        if len(keep) == len(msgs):
            continue
        ts = float(keep[-1]["ts"]) if keep else math.nan
        tok = sum(int(m.get("tokens") or 0) for m in keep)
        out.append((sid, turn, ts, tok, canonical_request_bytes(keep).decode("utf-8")))
    return out


def recompute_requests(req_rows, deleted, ts_of):
    """req_rows: (sid, turn, ords, tokens). deleted: {sid: {ord: tokens}}. ts_of: {(sid, ord): ts} of survivors.
    -> list of (sid, turn, ts, tokens, new_ords)"""
    out = []
    for sid, turn, ords, tok in req_rows:
        dl = deleted.get(sid)
        if not dl:
            continue
        ords = list(ords)
        new = [o for o in ords if o not in dl]
        if len(new) == len(ords):
            continue
        tok = int(tok) - sum(dl[o] for o in ords if o in dl)
        ts = float(ts_of[(sid, new[-1])]) if new else math.nan
        out.append((sid, turn, ts, tok, new))
    return out


def empty_sessions(rows):
    """rows: (sid, n_nonempty_requests) -> sids to delete"""
    return [sid for sid, n in rows if n == 0]


def dir_bytes(p: str) -> int:
    if os.path.isfile(p):
        return os.path.getsize(p)
    n = 0
    for root, _, files in os.walk(p):
        for f in files:
            try:
                n += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return n


def arrow_batches(path, cols=None, rows=20000):
    pf = pq.ParquetFile(path)
    yield from pf.iter_batches(batch_size=rows, columns=cols)
