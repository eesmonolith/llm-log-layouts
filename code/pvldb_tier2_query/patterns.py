"""Select >=3 literals per selectivity class with the paper's deterministic procedure (rev11 prepare_patterns),
taking the 3 closest to each class midpoint. Literals are written ONLY to processed/ (private); results/ gets match counts + sha256 digests.
Use the independent source checks for exact agreement."""
import collections, json, re, os, hashlib, sys
import common as X
import pyarrow.compute as pc, pyarrow.parquet as pq
H = X.H
def select(tag, k=3):
    stage = os.path.join(X.REPO, "processed", "eab", H.WINDOWS[tag], tag)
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
    os.makedirs(X.WORK, exist_ok=True)
    for tag in X.TAGS:
        sel = select(tag)
        p = os.path.join(X.WORK, f"patterns_{tag}.json"); json.dump(sel, open(p, "w"), indent=1); os.chmod(p, 0o600)
        digest = {k: [dict(sha256=hashlib.sha256(x["pattern"].encode()).hexdigest()[:16], len=len(x["pattern"]), sessions=x["sessions"], sessions_total=x["sessions_total"], session_frac=x["session_frac"]) for x in v] for k, v in sel.items()}
        json.dump(digest, open(os.path.join(X.OUT, f"q2_literals_{tag}.json"), "w"), indent=1)
        print(tag, json.dumps(digest))
