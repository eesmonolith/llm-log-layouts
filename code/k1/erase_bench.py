"""Q4 erasure cost on SYNTHETIC data: bytes rewritten and latency for B / D under
owner-clustered vs ingest-order fragment placement (Theorem 4 in design_K1.md).

usage: python -m k1.erase_bench --sessions 200 --turns 8 --users 5
"""
from __future__ import annotations

import argparse
import json
import os
from collections import Counter

from .model import Oracle, canonical_request_bytes as cb
from .stores import StoreB, StoreD
from .synth import generate

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bench_out")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sessions", type=int, default=200)
    ap.add_argument("--turns", type=int, default=8)
    ap.add_argument("--users", type=int, default=5)
    ap.add_argument("--level", type=int, default=19)
    ap.add_argument("--mutation", type=float, default=0.4)
    args = ap.parse_args()
    S = generate(n_sessions=args.sessions, turns=args.turns, mutation_rate=args.mutation,
                 multi_user_rate=0.2, seed=0)
    c = Counter(m["user"] for s in S for r in s["requests"][-1:] for m in r
                if not m["user"].startswith("sys:"))
    victims = [u for u, _ in c.most_common(args.users)]
    rows = []
    for name, cls, kw in [("B", StoreB, {}), ("D", StoreD, {})]:
        for pl in ("owner", "ingest"):
            st = cls.build(S, level=args.level, placement=pl, **kw)
            total = st.total_bytes()
            O = Oracle(S)
            for u in victims:
                r = st.erase(u)
                O = O.erased(u)
                rows.append({"method": name, "placement": pl, "user": u, "store_bytes": total,
                             **{k: r[k] for k in ("sessions_affected", "sessions_removed",
                                                  "msgs_tombstoned", "frags_freed",
                                                  "content_blocks_rewritten", "content_bytes_written",
                                                  "content_raw_processed", "req_blocks_rewritten",
                                                  "msg_blocks_rewritten", "bytes_written_total")},
                             "time_ms": round(r["time_s"] * 1000, 2)})
            # verify after all erasures
            for sid in O.sids()[:50]:
                for t in range(O.n_requests(sid)):
                    assert cb(st.q1(sid, t)) == cb(O.q1(sid, t))
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "erase_bench.json"), "w") as f:
        json.dump({"args": vars(args), "rows": rows}, f, indent=1)
    hdr = ["method", "placement", "user", "store_bytes", "sessions_affected", "msgs_tombstoned",
           "frags_freed", "content_blocks_rewritten", "content_raw_processed", "bytes_written_total",
           "time_ms"]
    lines = ["# Q4 erasure cost (SYNTHETIC)", "", f"args: {vars(args)}", "",
             "| " + " | ".join(hdr) + " |", "|" + "---|" * len(hdr)]
    for r in rows:
        lines.append("| " + " | ".join(str(r[h]) for h in hdr) + " |")
    md = "\n".join(lines)
    with open(os.path.join(OUT, "erase_bench.md"), "w") as f:
        f.write(md)
    print(md)


if __name__ == "__main__":
    main()
