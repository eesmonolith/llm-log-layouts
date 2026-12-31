"""H3 control: shift the Parquet compression unit (pyarrow data_page_size, write_batch_size=1, zstd level 3, no dictionary; pages are
the zstd unit) on one smoke workload at one N and check that stored bytes follow the in-scope fraction (copy in scope iff same
page, same file, d <= 2 MiB). DuckDB's ROW_GROUP_SIZE could not be used: sizes 8..2048 rows gave byte-identical files (row groups are
rounded to >= 2048 rows), see mechanism/h3_duckdb_rowgroup_null.csv.
usage: python -I code/eab_arrival/mech_h3_parquet.py <workload> <tag> <N> -> results/eab/rev3/mechanism/h3_parquet_page.csv"""
import csv
import os
import shutil
import sys
import time

import numpy as np
import pyarrow as pa

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival import core as C, layouts as LY  # noqa: E402
from eab_arrival.mech_scope import Lite, MIB, OUT  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402


def inscope(ws, perm, parts, pagebytes, hdr, line):
    base = np.concatenate([[0], np.cumsum(line[perm])])[:-1]
    pid = np.zeros(len(perm), dtype=np.int64)
    rgid = np.zeros(len(perm), dtype=np.int64)
    for k, (a, b) in enumerate(parts):
        pid[a:b] = k
        acc, pg, ids = 0, 0, np.zeros(b - a, dtype=np.int64)
        for j, x in enumerate(ws.body_len[perm[a:b]].tolist()):
            ids[j] = pg
            acc += x
            if acc >= pagebytes:
                pg, acc = pg + 1, 0
        rgid[a:b] = ids
    LP = np.full(len(ws.mlen), -1.0)
    LPid = np.full(len(ws.mlen), -1, dtype=np.int64)
    LRg = np.full(len(ws.mlen), -1, dtype=np.int64)
    R = ins = 0.0
    for i, r in enumerate(perm.tolist()):
        s = int(ws.req_sess[r])
        ix = ws.moff[s] + np.asarray(ws.ords[r], dtype=np.int64)
        ln = ws.mlen[ix]
        pos = base[i] + hdr[r] + 1 + np.cumsum(ln + 1) - (ln + 1)
        m = LP[ix] >= 0
        if m.any():
            d = pos[m] - LP[ix][m]
            w = ln[m]
            R += float(w.sum())
            ins += float(w[(d <= (1 << 21)) & (LPid[ix][m] == pid[i]) & (LRg[ix][m] == rgid[i])].sum())
        LP[ix], LPid[ix], LRg[ix] = pos, pid[i], rgid[i]
    return ins / R


def main():
    w, tag, N = sys.argv[1], sys.argv[2], int(sys.argv[3])
    ws = Lite(w, tag)
    api = pq.read_table(os.path.join(ws.d, "api.parquet"))
    hdr = np.array([28 + len(ws.sids[s]) + len(str(t)) for s, t in zip(ws.req_sess.tolist(), ws.req_turn.tolist())])
    line = ws.body_len + hdr
    perm, _, _ = C.arrival_order(ws.n_req, N)
    parts = ws.partitions(perm, 128 * MIB)
    rows = []
    for rg in (64 << 10, 256 << 10, 1 << 20, 4 << 20, 16 << 20, 64 << 20, 1 << 30):
        reps = []
        for rep in range(3):
            d = os.path.join(LY.SCRATCH, "h3")
            shutil.rmtree(d, ignore_errors=True)
            os.makedirs(d)
            tot = 0
            for i, (a, b) in enumerate(parts):
                t = api.take(pa.array(perm[a:b]))
                p = os.path.join(d, f"api_{i}.parquet")
                pq.write_table(t, p, compression="zstd", compression_level=3, use_dictionary=False, data_page_size=rg,
                               row_group_size=1 << 20, write_batch_size=1)
                tot += os.path.getsize(p)
            reps.append(tot)
            shutil.rmtree(d, ignore_errors=True)
        f = inscope(ws, perm, parts, rg, hdr, line)
        rows.append(dict(workload=w, tag=tag, N=N, n_files=len(parts), page_bytes=rg, stored_bytes=reps[0],
                         stored_bytes_reps=";".join(map(str, reps)), inscope_page_2MiB=f))
        print(rows[-1], flush=True)
    p = os.path.join(OUT, "h3_parquet_page.csv")
    new = not os.path.exists(p)
    with open(p, "a", newline="") as fh:
        wr = csv.DictWriter(fh, list(rows[0].keys()))
        if new:
            wr.writeheader()
        wr.writerows(rows)


main()
