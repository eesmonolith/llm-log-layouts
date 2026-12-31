"""Rev3 copy of plant.py: NUSERS = 13 erasure users (1 warm-up + 12 timed) instead of 6, tag suffix _r3.

Phase-2 staged copies with planted erasure markers (processed/eab/<w>/<tag>_v2/).

For the E2 (physical erasure) check every Q4 user gets a unique marker string appended to the content of up
to 3 of its messages (first, middle, last in staging order). The marker is 14 Unicode private-use characters
(U+E000..U+EFFF, 42 UTF-8 bytes) with pairwise-distinct 2nd and 3rd UTF-8 bytes, so that
  * it never occurs in the data and cannot match a Q2 pattern,
  * no 3-byte substring repeats inside it (LZ codecs such as pglz/lz4 emit it as literals),
  * FSST-style codecs see bytes outside their symbol tables (escaped literals).
Tokens are not recomputed (token counts are header fields of the log, unchanged by the plant).
Q4 users are extended from the 4 of phase 1 to 6 (1 warm-up + 5 timed): ranks [3:9] of users by session
count (same rule as stage.py, which used [3:7]); the first 4 are asserted equal to phase 1.
The original staged directories are not modified. Restricted data: nothing but counts is printed.

usage: python -I code/eabcli.py plant <workload>/<tag> [...]
"""
from __future__ import annotations

import collections
import hashlib
import json
import os
import shutil
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from .common import PROCESSED
from . import stage as ST

SUFFIX = "_r3"
NUSERS = 13


def marker_of(user: str) -> str:
    h = hashlib.blake2b(("eab-e2-marker:" + user).encode(), digest_size=32).digest()
    mids = list(range(64))
    lows = list(range(64))
    # deterministic permutations from the hash -> distinct 2nd and 3rd bytes
    import random
    r = random.Random(h)
    r.shuffle(mids)
    r.shuffle(lows)
    cps = [0xE000 + (mids[i] << 6) + lows[i] for i in range(14)]
    return "".join(chr(c) for c in cps)


def plant(wl: str, tag: str, force=False) -> dict:
    src = os.path.join(PROCESSED, wl, tag)
    dst = os.path.join(PROCESSED, wl, tag + SUFFIX)
    if os.path.exists(os.path.join(dst, "api.parquet")) and not force:
        return json.load(open(os.path.join(dst, "plant.json")))
    os.makedirs(dst, exist_ok=True)
    for f in ("sessions.parquet", "requests.parquet", "selection.json", "subset_stats.json"):
        shutil.copy2(os.path.join(src, f), os.path.join(dst, f))
    params = ST.load_params(src)
    # users by #sessions (same ranking as stage.py)
    us = collections.defaultdict(set)
    for b in pq.ParquetFile(os.path.join(src, "messages.parquet")).iter_batches(columns=["sid", "user"], batch_size=200000):
        for s, u in zip(b.column(0).to_pylist(), b.column(1).to_pylist()):
            us[u].add(s)
    users = sorted(((u, len(v)) for u, v in us.items()), key=lambda kv: (-kv[1], kv[0]))
    q4 = [u for u, _ in users[3:3 + NUSERS]] if len(users) >= 3 + NUSERS else [u for u, _ in users[:NUSERS]]
    assert q4[:4] == params["q4_users"], (wl, tag, "q4 users differ from phase 1")
    # positions of each user's messages with string content
    pos = collections.defaultdict(list)
    i = 0
    for b in pq.ParquetFile(os.path.join(src, "messages.parquet")).iter_batches(columns=["user", "content"], batch_size=200000):
        for u, c in zip(b.column(0).to_pylist(), b.column(1).to_pylist()):
            if u in q4 and isinstance(c, str):
                pos[u].append(i)
            i += 1
    target = {}
    for u in q4:
        p = pos.get(u, [])
        for j in sorted({0, len(p) // 2, len(p) - 1} if p else set()):
            target[p[j]] = u
    pf = pq.ParquetFile(os.path.join(src, "messages.parquet"))
    w = pq.ParquetWriter(os.path.join(dst, "messages.parquet.tmp"), pf.schema_arrow, compression="zstd")
    i = 0
    planted = collections.Counter()
    for b in pf.iter_batches(batch_size=50000):
        t = pa.Table.from_batches([b])
        cont = t.column("content").to_pylist()
        hit = False
        for k in range(len(cont)):
            u = target.get(i + k)
            if u is not None:
                cont[k] = cont[k] + "\n" + marker_of(u)
                planted[u] += 1
                hit = True
        if hit:
            t = t.set_column(t.schema.get_field_index("content"), "content", pa.array(cont, pa.string()))
        w.write_table(t)
        i += len(cont)
    w.close()
    os.replace(os.path.join(dst, "messages.parquet.tmp"), os.path.join(dst, "messages.parquet"))
    params["q4_users"] = q4
    params["q4_user_sessions"] = [len(us[u]) for u in q4]
    params["phase1_q4_users"] = 4
    json.dump(params, open(os.path.join(dst, "params.json"), "w"))
    if os.path.exists(os.path.join(dst, "api.parquet")):
        os.remove(os.path.join(dst, "api.parquet"))
    ST.materialize_api(dst)
    info = {"source": f"{wl}/{tag}", "users": len(q4), "planted_messages": [planted[u] for u in q4],
            "marker_utf8_bytes": len(marker_of(q4[0]).encode()), "rule": __doc__.split("\n\n")[1]}
    json.dump(info, open(os.path.join(dst, "plant.json"), "w"), indent=1)
    return info


def main():
    for x in [a for a in sys.argv[1:] if not a.startswith("--")]:
        wl, tag = x.split("/")
        info = plant(wl, tag, force="--force" in sys.argv)
        print(x, {k: v for k, v in info.items() if k != "rule"}, flush=True)


if __name__ == "__main__":
    main()
