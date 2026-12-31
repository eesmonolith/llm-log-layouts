"""H3 control for ClickHouse: vary max_compress_block_size = min_compress_block_size (MergeTree settings) for the time-key API table
of one smoke workload at one N, 1,000-request / 4 MiB insert batches in arrival order, merges stopped then OPTIMIZE FINAL (state
'final' = one part). In-scope: (1 - d / B)+ * [d <= 2 MiB]  (probability that both occurrences fall in the same block of B bytes, and the zstd-3 window of 2 MiB).
If the CSV exists, `--recompute` only refreshes the in-scope column from the stored bytes.
usage: python -I code/eab_arrival/mech_h3_ch.py <workload> <tag> <N>  -> results/eab/rev3/mechanism/h3_ch_block.csv"""
import csv
import os
import sys

import numpy as np
import pyarrow as pa

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival import core as C, layouts as LY  # noqa: E402
from eab_arrival.mech_scope import Lite, OUT  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402


def soft(ws, perm, hdr, line, B):
    base = np.concatenate([[0], np.cumsum(line[perm])])[:-1]
    LP = np.full(len(ws.mlen), -1.0)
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
            ins += float((w * np.clip(1 - d / B, 0, 1) * (d <= (1 << 21))).sum())    # zstd-3 window caps the scope at 2 MiB
        LP[ix] = pos
    return ins / R


def main():
    w, tag, N = sys.argv[1], sys.argv[2], int(sys.argv[3])
    ws = Lite(w, tag)
    api = pq.read_table(os.path.join(ws.d, "api.parquet"))
    hdr = np.array([28 + len(ws.sids[s]) + len(str(t)) for s, t in zip(ws.req_sess.tolist(), ws.req_turn.tolist())])
    line = ws.body_len + hdr
    perm, _, _ = C.arrival_order(ws.n_req, N)
    batches = ws.batches(perm)
    c = LY.ch_client()
    c.command(f"create database if not exists {LY.DB}")
    Z = "CODEC(ZSTD(3))"
    rows = []
    for B in (64 << 10, 256 << 10, 1 << 20, 4 << 20, 16 << 20):
        c.command(f"drop table if exists {LY.DB}.h3_api sync")
        c.command(f"""create table {LY.DB}.h3_api (sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z},
                      tokens Int64 {Z}, body String {Z}, seq UInt64 {Z}) engine = MergeTree order by (seq)
                      SETTINGS {LY.CH_SET}, min_compress_block_size = {B}, max_compress_block_size = {B}""")
        c.command(f"system stop merges {LY.DB}.h3_api")
        for a, b in batches:
            t = api.take(pa.array(perm[a:b])).append_column("seq", pa.array(np.arange(a, b, dtype=np.uint64)))
            c.insert_arrow(f"{LY.DB}.h3_api", t)
        pre = LY.ch_state(c, ["h3_api"])
        c.command(f"system start merges {LY.DB}.h3_api")
        c.command(f"optimize table {LY.DB}.h3_api final")
        fin = LY.ch_state(c, ["h3_api"])
        # body column bytes only
        col = c.query(f"select sum(data_compressed_bytes), sum(data_uncompressed_bytes) from system.columns where database='{LY.DB}' "
                      f"and table='h3_api' and name='body'").result_rows[0]
        rows.append(dict(workload=w, tag=tag, N=N, block_bytes=B, premerge_bytes=pre[0], premerge_parts=pre[1], final_bytes=fin[0],
                         final_parts=fin[1], body_col_compressed=int(col[0]), body_col_uncompressed=int(col[1]),
                         inscope_soft=soft(ws, perm, hdr, line, B)))
        print(rows[-1], flush=True)
        c.command(f"drop table if exists {LY.DB}.h3_api sync")
    p = os.path.join(OUT, "h3_ch_block.csv")
    new = not os.path.exists(p)
    with open(p, "a", newline="") as fh:
        wr = csv.DictWriter(fh, list(rows[0].keys()))
        if new:
            wr.writeheader()
        wr.writerows(rows)


def recompute():
    import pandas as pd
    w, tag, N = sys.argv[1], sys.argv[2], int(sys.argv[3])
    ws = Lite(w, tag)
    hdr = np.array([28 + len(ws.sids[s]) + len(str(t)) for s, t in zip(ws.req_sess.tolist(), ws.req_turn.tolist())])
    line = ws.body_len + hdr
    perm, _, _ = C.arrival_order(ws.n_req, N)
    p = os.path.join(OUT, "h3_ch_block.csv")
    d = pd.read_csv(p)
    d["inscope_soft"] = [soft(ws, perm, hdr, line, B) for B in d.block_bytes]
    d.to_csv(p, index=False)
    print(d)


if __name__ == "__main__":
    recompute() if len(sys.argv) > 4 and sys.argv[4] == "--recompute" else main()
