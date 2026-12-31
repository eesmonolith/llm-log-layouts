"""Adapter for the in-memory Python prototypes of code/k1/stores.py (A, B, B+CDC, C, D, D-noCDC).
Bytes = the store's own persisted-byte accounting (total_bytes()); nothing is written to disk.
C answers only Q1 (Q2/Q3 are covered by the zfile layouts with real scans). Q4 exists for B and D only.
"""
from __future__ import annotations

import time

from k1.model import canonical_request_bytes
from k1.stores import StoreA, StoreB, StoreC, StoreD

from ..stage import iter_stage
from .base import DAY, System

KINDS = {"k1_A": (StoreA, {}), "k1_B": (StoreB, {}), "k1_B+CDC": (StoreB, {"cdc": True}),
         "k1_C": (StoreC, {}), "k1_D": (StoreD, {}), "k1_D-noCDC": (StoreD, {"cdc": False})}


class K1(System):
    family = "k1-prototype"
    layout = "proto"

    def __init__(self, kind="k1_B", level=19):
        self.name = kind
        self.cls, kw = KINDS[kind]
        self.kw = dict(kw, level=level)

    def supports(self, q):
        if self.name == "k1_C":
            return q == "q1"
        if q == "q4":
            return self.name.startswith(("k1_B", "k1_D"))
        return True

    def build(self, d):
        S = list(iter_stage(d))
        t0 = time.perf_counter()
        self.st = self.cls.build(S, **self.kw)
        return {"ingest_s": time.perf_counter() - t0, "rows": len(S)}

    def nbytes(self):
        nb = self.st.nbytes()
        return {k: int(v) for k, v in nb.items()} if isinstance(nb, dict) else {"total": int(self.st.total_bytes())}

    def q1(self, sid, t):
        return canonical_request_bytes(self.st.q1(sid, t, {}))

    def q2_tool(self, tool):
        return set(self.st.q2_tool(tool, "session"))

    def q2_sub(self, pat):
        return set(self.st.q2_substring(pat, "session"))

    def q3_session(self):
        return self.st.q3(by="session")

    def q3_day(self):
        return self.st.q3(by="time", width=DAY)

    def q3_role(self, role):
        return self.st.q3(by="session", role=role)

    def erase(self, user):
        r = self.st.erase(user)
        return {k: v for k, v in r.items() if k != "user"}

    def drop(self):
        self.st = None
