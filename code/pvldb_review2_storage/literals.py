#!/usr/bin/env python3
"""Regenerate the Q2 literals with the same deterministic procedure as code/pvldb_tier2_query/patterns.py (select()), write the literal text ONLY to
processed/pvldb_review2_storage/patterns_<tag>.json (private), and check sha256[:16]/len/session counts against results/pvldb_tier2_query/q2_literals_<tag>.json."""
import collections, json, re, os, hashlib, sys
import pyarrow.compute as pc, pyarrow.parquet as pq
ROOT = str(__import__("pathlib").Path(__file__).resolve().parents[2])
DIRS = {"ohs21": ROOT + "/processed/eab/openhands/ohs21", "v2r0421": ROOT + "/processed/eab/exgentic/v2r0421"}
def select(tag, k=3):
    mt = pq.read_table(DIRS[tag] + "/messages.parquet", columns=["sid", "content"])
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
        first = cand[0]; mid = (lo + hi) / 2
        rest = [c for c in cand[1:] if lo <= c["session_frac"] <= hi]
        if len(rest) < k - 1: rest = cand[1:]
        rest.sort(key=lambda c: (abs(c["session_frac"] - mid), c["pattern"]))
        out[klass] = [first] + rest[:k - 1]
    return out
if __name__ == "__main__":
    os.makedirs(ROOT + "/processed/pvldb_review2_storage", exist_ok=True)
    for tag in DIRS:
        sel = select(tag); p = ROOT + f"/processed/pvldb_review2_storage/patterns_{tag}.json"; json.dump(sel, open(p, "w"), indent=1); os.chmod(p, 0o600)
        ref = json.load(open(ROOT + f"/results/pvldb_tier2_query/q2_literals_{tag}.json")); ok = True
        for kl in ("rare", "medium", "common"):
            for a, b in zip(sel[kl], ref[kl]):
                same = (hashlib.sha256(a["pattern"].encode()).hexdigest()[:16] == b["sha256"] and len(a["pattern"]) == b["len"] and a["sessions"] == b["sessions"]); ok &= same
        print(tag, "digests equal to results/pvldb_tier2_query/q2_literals:", ok, {k: [x["sessions"] for x in v] for k, v in sel.items()})
