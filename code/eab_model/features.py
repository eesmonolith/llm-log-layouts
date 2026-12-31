"""Workload features for the scope model (task 1).

Per (workload, tag): request/session statistics, and per stream (streams.py) the repetition segments
(saved to processed/eab_model/feat/<w>__<tag>.npz, an intermediate) plus scalar features:
  S        stream bytes, U novel bytes, R = S - U repeated bytes (exact copies at message/content level)
  dq_*     byte-weighted quantiles of the copy distance d over repeated bytes
  cov_*    fraction of repeated bytes with d <= x
  rho_<codec>_<chunk>  compressed/raw of the NOVEL bytes, compressed in independent chunks of that size
           (zstd via ZstdCompressor(level).compress -> parameters adapt to the chunk, as in CH/Parquet pages;
           'inf' = one stream, window_log 27 + LDM; level 19 on a <= 24 MB prefix of the novel stream).
Run: python -m eab_model.features [--tags smoke,full3g] [--jobs N]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from multiprocessing import Pool

import lz4.block
import numpy as np
import zstandard as zstd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from eab_model.streams import OUT_PROC, OUT_RES, build_streams, load, stage_dir  # noqa: E402

WORKLOADS = ["swe_rebench", "swe_agent", "swe_gym", "swe_smith", "nemotron", "toucan", "wildchat", "oasst2",
             "studychat", "sharechat", "devgpt"]
STREAMS = ["api_jsonl", "api_col", "norm_jsonl", "norm_col"]
CHUNKS = [("4K", 4 << 10), ("16K", 16 << 10), ("64K", 64 << 10), ("256K", 256 << 10), ("1M", 1 << 20),
          ("2M", 2 << 20), ("8M", 8 << 20), ("32M", 32 << 20), ("inf", None)]
SAMPLE19 = 24 << 20
SEG_ONLY = os.environ.get("EAB_MODEL_SEG_ONLY") == "1"
CHUNKS19 = ["16K", "64K", "256K", "1M", "8M", "inf"]


def wq(d, L, qs):
    """byte-weighted quantiles of d (weights L)"""
    if len(d) == 0:
        return [float("nan")] * len(qs)
    o = np.argsort(d)
    d, L = d[o], L[o]
    c = np.cumsum(L) / L.sum()
    return [float(d[min(np.searchsorted(c, q), len(d) - 1)]) for q in qs]


def zchunks(buf, level, chunk):
    if not buf:
        return 0
    if chunk is None:
        p = zstd.ZstdCompressionParameters.from_level(level, window_log=27, enable_ldm=True)
        return len(zstd.ZstdCompressor(compression_params=p).compress(buf))
    c = zstd.ZstdCompressor(level=level)
    mv = memoryview(buf)
    return sum(len(c.compress(mv[i:i + chunk])) for i in range(0, len(buf), chunk))


def lz4chunks(buf, chunk):
    mv = memoryview(buf)
    return sum(len(lz4.block.compress(mv[i:i + chunk], store_size=False)) for i in range(0, len(buf), chunk))


def one(args):
    w, tag = args
    d = stage_dir(w, tag)
    if not os.path.exists(os.path.join(d, "requests.parquet")):
        return None
    t0 = time.time()
    ses = load(d, with_extra=True)
    st = build_streams(ses)
    row = {"workload": w, "tag": tag}
    nreq = np.array([len(s[3]) for s in ses])
    nmsg = np.array([len(s[1]) for s in ses])
    body = []
    for sid, ms, cs, rq, *_ in ses:
        bl = [len(m.encode("utf-8")) for m in ms]
        for o in rq:
            body.append(2 + sum(bl[i] for i in o) + max(len(o) - 1, 0))
    body = np.array(body)
    row.update(sessions=len(ses), requests=int(nreq.sum()), messages=int(nmsg.sum()),
               req_per_sess_p50=float(np.median(nreq)), req_per_sess_p90=float(np.percentile(nreq, 90)),
               req_per_sess_mean=float(nreq.mean()),
               msgs_per_sess_p50=float(np.median(nmsg)),
               req_bytes_mean=float(body.mean()), req_bytes_p50=float(np.median(body)),
               req_bytes_p90=float(np.percentile(body, 90)), req_bytes_p99=float(np.percentile(body, 99)))
    arrs = {}
    for name in STREAMS:
        sw = st[name]
        L, D, V = sw.arrays()
        arrs[f"{name}_L"], arrs[f"{name}_D"], arrs[f"{name}_V"] = L, D, V
        P, Kk, K2, CO = sw.key_arrays()
        arrs[f"{name}_P"], arrs[f"{name}_K"], arrs[f"{name}_K2"], arrs[f"{name}_CO"] = P, Kk, K2, CO
        if SEG_ONLY:
            sw.novel = None
            continue
        S = int(L.sum())
        rep = D >= 0
        R = int(L[rep].sum())
        row[f"{name}_S"] = S
        row[f"{name}_U"] = S - R
        row[f"{name}_repfrac"] = R / S if S else 0.0
        qs = wq(D[rep], L[rep], [0.1, 0.5, 0.9, 0.99])
        for q, v in zip(["p10", "p50", "p90", "p99"], qs):
            row[f"{name}_dq_{q}"] = v
        for lab, x in [("64K", 64 << 10), ("1M", 1 << 20), ("2M", 2 << 20), ("8M", 8 << 20), ("128M", 128 << 20)]:
            row[f"{name}_cov_{lab}"] = float(L[rep & (D <= x)].sum() / R) if R else 1.0
        nov = sw.novel_bytes()
        sw.novel = None
        for lab, ch in CHUNKS:
            row[f"{name}_rho_z3_{lab}"] = zchunks(nov, 3, ch) / max(len(nov), 1)
        s19 = nov[:SAMPLE19]
        for lab, ch in CHUNKS:
            if lab not in CHUNKS19:
                continue
            row[f"{name}_rho_z19_{lab}"] = zchunks(s19, 19, ch) / max(len(s19), 1)
        for lab, ch in [("2K", 2 << 10), ("8K", 8 << 10), ("32K", 32 << 10), ("128K", 128 << 10), ("1M", 1 << 20)]:
            row[f"{name}_rho_lz4_{lab}"] = lz4chunks(nov, ch) / max(len(nov), 1)
        del nov, s19
    os.makedirs(os.path.join(OUT_PROC, "feat"), exist_ok=True)
    if SEG_ONLY:
        np.savez_compressed(os.path.join(OUT_PROC, "feat", f"{w}__{tag}.npz"), **arrs)
        print(w, tag, "segments only", round(time.time() - t0, 1), flush=True)
        return None
    row["api_over_msg"] = row["api_jsonl_S"] / row["norm_jsonl_S"]
    row["unique_z3_ratio"] = 1.0 / row["api_col_rho_z3_inf"]
    row["feat_s"] = round(time.time() - t0, 1)
    os.makedirs(os.path.join(OUT_PROC, "feat"), exist_ok=True)
    np.savez_compressed(os.path.join(OUT_PROC, "feat", f"{w}__{tag}.npz"), **arrs)
    print(w, tag, row["feat_s"], "s", flush=True)
    return row


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tags", default="smoke")
    ap.add_argument("--workloads", default=",".join(WORKLOADS))
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--out", default=os.path.join(OUT_RES, "features.csv"))
    a = ap.parse_args()
    jobs = [(w, t) for t in a.tags.split(",") for w in a.workloads.split(",")]
    with Pool(a.jobs) as p:
        rows = [r for r in p.imap(one, jobs) if r]
    if not rows:
        return
    import csv
    old = []
    if os.path.exists(a.out):
        old = [r for r in csv.DictReader(open(a.out)) if (r["workload"], r["tag"]) not in set(jobs)]
    keys = list(rows[0].keys())
    with open(a.out, "w", newline="") as fh:
        wr = csv.DictWriter(fh, fieldnames=keys, extrasaction="ignore")
        wr.writeheader()
        for r in old + rows:
            wr.writerow(r)


if __name__ == "__main__":
    main()
