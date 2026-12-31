"""Reconstruct the S15 common probes and other frequency classes locally.

The ranking follows code/pvldb_tier2_query/patterns.py. No database or
network connection is needed. Keep the output outside the public repository.
"""
import argparse
import collections
import json
import os
from pathlib import Path
import re

import pyarrow.compute as pc
import pyarrow.parquet as pq


def select(stage, k=3):
    mt = pq.read_table(os.path.join(stage, "messages.parquet"), columns=["sid", "content"])
    sids = mt.column("sid").to_pylist(); contents = mt.column("content").to_pylist(); total = len(set(sids))
    last = {}; counts = collections.Counter()
    words = re.compile(r"(?<![A-Za-z0-9+/=_])[A-Za-z]{6,14}(?![A-Za-z0-9+/=_])")
    for sid, content in zip(sids, contents):
        if not content: continue
        for w in set(words.findall(content)):
            if last.get(w) != sid: last[w] = sid; counts[w] += 1
    out = {}
    for klass, (lo, hi) in {"rare": (0.01, 0.03), "medium": (0.2, 0.4), "common": (0.7, 0.95)}.items():
        pool = [(w, n) for w, n in counts.items() if lo * total <= n <= hi * total and n >= 2]
        if not pool: pool = [(w, n) for w, n in counts.items() if n >= 2 and n <= total * hi]
        pool.sort(key=lambda x: (abs(x[1] - (lo + hi) / 2 * total), x[0]))
        cand = []
        for w, _ in pool[:300]:
            m = pc.match_substring(mt.column("content"), w)
            ss = set(pc.unique(pc.filter(mt.column("sid"), m)).to_pylist())
            cand.append(dict(pattern=w, sessions=len(ss), sessions_total=total, session_frac=round(len(ss) / total, 4)))
        first = cand[0]  # the paper's procedure (closest word-session count to midpoint)
        # extra literals: substring-session fraction inside the class band, nearest the midpoint (distinct from first)
        mid = (lo + hi) / 2
        rest = [c for c in cand[1:] if lo <= c["session_frac"] <= hi]
        if len(rest) < k - 1: rest = cand[1:]
        rest.sort(key=lambda c: (abs(c["session_frac"] - mid), c["pattern"]))
        lits = [first] + rest[:k - 1]
        out[klass] = lits
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=Path, help="Staged Apr 21 directory")
    parser.add_argument("destination", type=Path, help="New private file for all probes")
    args = parser.parse_args()
    dest = args.destination.resolve()
    root = Path(__file__).resolve().parents[2]
    if dest.is_relative_to(root) and not dest.is_relative_to(root / "processed"):
        parser.error("Use a private path outside this checkout or under ignored processed/")
    probes = select(args.stage)
    dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with os.fdopen(os.open(dest, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as out:
        json.dump(probes, out, indent=1)
    print("C1-C3 session matches on Apr 21:", [p["sessions"] for p in probes["common"]])
