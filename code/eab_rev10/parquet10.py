"""Item 7: tuned Parquet. Session-sorted Parquet with tuned page / row-group / zstd level on the 8 independent windows, so that only ClickHouse was not tuned.
Writer: pyarrow ParquetWriter, compression zstd, dictionary OFF, write_batch_size = 8 rows (so the page-size limit is honoured at row granularity), one file per table.
Configs (page size, row-group bytes target, zstd level): default (1 MiB, 64 MiB rows-by-bytes, 3), p16 (16 MiB, 64 MiB, 3), p128 (128 MiB, 128 MiB, 3), p128l19 (128 MiB, 128 MiB, 19), p128l22 (128 MiB, 128 MiB, 22).
zstd searches matches only within its window: level 3 uses windowLog 21 (2 MiB), level 19 windowLog 23 (8 MiB), level 22 windowLog 27 (128 MiB) for large inputs; Parquet compresses every page as an independent frame,
so a page bounds the reach. Orders: 'sess' = staged session order (bulk), 'real' = real arrival order (calls.parquet ts) for p128 and p128l22.
Views: req = api table (sid, turn, tenant, ts, tokens, body); msg = messages + requests tables (sizes summed). Output bytes only (write_s is informational, machine not quiet).
Check: every file is read back; rows and sum of body / content lengths equal the staged table.
usage: python -I parquet10.py <tag>[,..] [--cfgs ...] [--views req,msg]"""
import os, sys, argparse, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common10 import *
ap = argparse.ArgumentParser(); ap.add_argument("tags"); ap.add_argument("--cfgs", default="default,p16,p128,p128l19,p128l22"); ap.add_argument("--views", default="req,msg"); ap.add_argument("--out", default="parquet"); a = ap.parse_args()
import numpy as np, pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
CF = {"default": (1, 64, 3), "p16": (16, 64, 3), "p128": (128, 128, 3), "p128l19": (128, 128, 19), "p128l22": (128, 128, 22)}
REALCF = {"p128", "p128l22"}
OUT = os.path.join(RES, a.out); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, "parquet_tuned.csv"); SCR = os.path.join(ROOT, "processed", "eab", "rev10_pq"); os.makedirs(SCR, exist_ok=True)
def write(tbl, path, page_MiB, rg_MiB, level):
    nb = max(1, tbl.nbytes); rows_rg = max(1, int(tbl.num_rows * (rg_MiB * MIB) / nb))
    with pq.ParquetWriter(path, tbl.schema, compression="zstd", compression_level=level, use_dictionary=False, data_page_size=page_MiB * MIB, write_batch_size=8) as w:
        for s in range(0, tbl.num_rows, rows_rg): w.write_table(tbl.slice(s, rows_rg), row_group_size=rows_rg)
    md = pq.ParquetFile(path).metadata
    return os.path.getsize(path), md.num_row_groups, rows_rg
for tag in a.tags.split(","):
    W = Win(tag, orders=("bulk", "real")); ws = W.ws
    for order in ("sess", "real"):
        o = "bulk" if order == "sess" else "real"; perm, msg_order, newc, _ = W.orders[o]
        tabs = {"req": [("api", ws.api.take(pa.array(perm)))], "msg": [("msg", ws.msg.take(pa.array(msg_order))), ("req", ws.req.take(pa.array(perm)))]}
        for view in a.views.split(","):
            for cn in a.cfgs.split(","):
                if order == "real" and cn not in REALCF: continue
                if (tag, view, order, cn) in done_keys(CSV, ["tag", "view", "order", "cfg"]): continue
                page, rg, lvl = CF[cn]; total = 0; ngr = 0; t0 = time.time(); ok = True
                for nm, t in tabs[view]:
                    p = os.path.join(SCR, f"{tag}_{view}_{nm}_{order}_{cn}.parquet"); sz, n_rg, rows_rg = write(t, p, page, rg, lvl); total += sz; ngr += n_rg
                    r = pq.read_table(p); big = "body" if nm == "api" else ("content" if nm == "msg" else None)
                    ok &= r.num_rows == t.num_rows and (big is None or pc.sum(pc.binary_length(r.column(big).cast(pa.large_string()))).as_py() == pc.sum(pc.binary_length(t.column(big).cast(pa.large_string()))).as_py())
                    del r; os.remove(p)
                append_csv(CSV, dict(tag=tag, view=view, order=order, cfg=cn, page_MiB=page, rowgroup_MiB_target=rg, zstd_level=lvl, bytes=total, row_groups=ngr, write_s=round(time.time() - t0, 1), verified=int(ok), loadavg=round(loadavg()[0], 2), requests=len(perm)))
                log(tag, view, order, cn, total, ngr, int(ok))
print("DONE", a.tags, flush=True)
