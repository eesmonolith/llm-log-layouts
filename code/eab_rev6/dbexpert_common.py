"""Shared helpers for the rev6 DB-expert Q2-sub baselines (SWE-rebench full3g_v2, 3 GB request view).
Q2-sub(pat) = set of sessions having a message whose content contains pat as a substring (same semantics and oracle as rev5).
Oracle for the rev5 pattern = oracle_v2.json (pre.q2_sub); for the two extra patterns the truth is computed from messages.parquet with Arrow
match_substring (checked on the main pattern to equal the rev5 oracle)."""
import json, os, sys, time, statistics
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
import pyarrow.parquet as pq, pyarrow.compute as pc
ROOT = os.environ.get("EAB_ROOT", os.path.dirname(CODE))
D = os.path.join(ROOT, "processed", "eab", "swe_rebench", "full3g_v2")
OUT = os.path.join(ROOT, "results", "eab", "rev6", "dbexpert")
RAW = os.path.join(OUT, "raw")
PATS = {"main": "Traceback (most recent call last)", "mid": "FileNotFoundError", "rare": "RecursionError"}


def truth():
    t = pq.read_table(os.path.join(D, "messages.parquet"), columns=["sid", "content"])
    out = {k: set(pc.unique(pc.filter(t["sid"], pc.match_substring(t["content"], p))).to_pylist()) for k, p in PATS.items()}
    orc = set(json.load(open(os.path.join(D, "oracle_v2.json")))["pre"]["q2_sub"])
    assert out["main"] == orc, "arrow truth differs from rev5 oracle on the main pattern"
    return out


def pct(xs):
    s = sorted(xs); n = len(s)
    p95 = s[min(n - 1, int(round(0.95 * (n - 1))))] if n < 20 else s[int(0.95 * n)]
    return dict(n=n, p50_ms=round(statistics.median(s) * 1000, 2), p95_ms=round(p95 * 1000, 2), min_ms=round(s[0] * 1000, 2), max_ms=round(s[-1] * 1000, 2))


def append_rows(path, rows):
    import csv
    os.makedirs(os.path.dirname(path), exist_ok=True)
    old = list(csv.DictReader(open(path))) if os.path.exists(path) else []
    keys = list(old[0].keys()) if old else []
    for r in rows:
        for k in r:
            if k not in keys: keys.append(k)
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, keys, restval=""); w.writeheader(); w.writerows(old + rows)
