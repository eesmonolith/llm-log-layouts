"""ClickHouse codec-scope sweep with clickhouse-local (embedded; own --path under processed/eab_model/chl/,
never the shared server). Same schemas as code/eab/systems/ch.py (API: one table; norm: messages, requests,
sessions). For each cell: CREATE with MergeTree SETTINGS {min,max}_compress_block_size, index_granularity,
index_granularity_bytes, INSERT from the staged parquet, OPTIMIZE FINAL, read bytes_on_disk of active parts
and per-column data_compressed_bytes, DROP.
Run: python -m eab_model.sweep_ch [--workloads ..] [--tag smoke] [--jobs 4] [--plan main|gran]
"""
from __future__ import annotations

import argparse
import csv
import os
import shutil
import subprocess
import sys
import time
from multiprocessing import Pool

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from eab_model.features import WORKLOADS  # noqa: E402
from eab_model.streams import OUT_PROC, OUT_RES, stage_dir  # noqa: E402

K = 1 << 10
M = 1 << 20
DEFAULT = dict(minb=64 * K, maxb=1 * M, gran=8192, granb=10 * M)


def plan(name):
    cells = []
    if name in ("main", "all", "main3"):
        for lv in ((3,) if name == "main3" else (3, 19)):
            for mx in (64 * K, 256 * K, 1 * M, 4 * M, 16 * M, 64 * M):
                cells.append(dict(DEFAULT, level=lv, maxb=mx, series="max_block"))
    if name in ("gran", "all"):
        for gb in (1 * M, 10 * M, 64 * M):
            for g in (1024, 8192):
                cells.append(dict(DEFAULT, level=3, maxb=128 * M, minb=64 * K, gran=g, granb=gb, series="granule"))
        cells.append(dict(DEFAULT, level=3, maxb=4 * M, minb=4 * M, series="min=max"))
        cells.append(dict(DEFAULT, level=19, maxb=4 * M, minb=4 * M, series="min=max"))
    return cells


def ddl(view, c, sfx):
    Z = f"CODEC(ZSTD({c['level']}))"
    st = (f"SETTINGS min_compress_block_size={c['minb']}, max_compress_block_size={c['maxb']}, "
          f"index_granularity={c['gran']}, index_granularity_bytes={c['granb']}")
    if view == "api":
        return {f"api{sfx}": (f"(sid String {Z}, turn Int32 {Z}, tenant Nullable(String) {Z}, ts Float64 {Z}, "
                              f"tokens Int64 {Z}, body String {Z}) ENGINE = MergeTree ORDER BY (sid, turn) {st}",
                              "api.parquet", "sid, turn, tenant, ts, tokens, body", "sid, turn")}
    return {
        f"msg{sfx}": (f"(sid String {Z}, ord Int32 {Z}, parent Int32 {Z}, role LowCardinality(String) {Z}, "
                      f"content Nullable(String) {Z}, tool_name Nullable(String) {Z}, tokens Int64 {Z}, "
                      f"ts Float64 {Z}, usr String {Z}, extra Nullable(String) {Z}) "
                      f"ENGINE = MergeTree ORDER BY (sid, ord) {st}", "messages.parquet",
                      "sid, ord, parent, role, content, tool_name, tokens, ts, user AS usr, extra", "sid, ord"),
        f"req{sfx}": (f"(sid String {Z}, turn Int32 {Z}, ts Float64 {Z}, tokens Int64 {Z}, ords Array(Int32) {Z}) "
                      f"ENGINE = MergeTree ORDER BY (sid, turn) {st}", "requests.parquet",
                      "sid, turn, ts, tokens, ords", "sid, turn"),
        f"ses{sfx}": (f"(sid String {Z}, tenant Nullable(String) {Z}) ENGINE = MergeTree ORDER BY sid {st}",
                      "sessions.parquet", "sid, tenant", "sid"),
    }


def run_cells(args):
    w, tag, cells = args
    d = stage_dir(w, tag)
    path = os.path.join(OUT_PROC, "chl", f"{w}__{tag}")
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path)
    rows = []
    for i, c in enumerate(cells):
        for view in ("api", "norm"):
            tabs = ddl(view, c, f"_{i}")
            q = []
            for t, (cols, src, sel, order) in tabs.items():
                q.append(f"CREATE TABLE {t} {cols};")
                q.append(f"INSERT INTO {t} SELECT {sel} FROM file('{os.path.join(d, src)}', Parquet) ORDER BY {order} "
                         f"SETTINGS max_insert_block_size=1048576, min_insert_block_size_bytes={256 * M};")
                q.append(f"OPTIMIZE TABLE {t} FINAL;")
            names = ",".join(f"'{t}'" for t in tabs)
            q.append(f"SELECT 'P', table, sum(bytes_on_disk), count() FROM system.parts WHERE active AND table IN ({names}) "
                     f"GROUP BY table FORMAT TSV;")
            q.append(f"SELECT 'C', table, name, sum(data_compressed_bytes), sum(data_uncompressed_bytes) FROM system.columns "
                     f"WHERE table IN ({names}) GROUP BY table, name FORMAT TSV;")
            for t in tabs:
                q.append(f"DROP TABLE {t} SYNC;")
            t0 = time.time()
            r = subprocess.run(["clickhouse", "local", "--path", path, "--multiquery", "--query", "\n".join(q)],
                               capture_output=True, text=True)
            if r.returncode:
                rows.append(dict(workload=w, tag=tag, view=view, **c, bytes_total=-1, error=r.stderr[-300:]))
                continue
            tot, parts, colb = 0, 0, {}
            for ln in r.stdout.splitlines():
                f = ln.split("\t")
                if f[0] == "P":
                    tot += int(f[2]); parts += int(f[3])
                elif f[0] == "C":
                    colb[f[2] if view == "api" else f"{f[1].split('_')[0]}.{f[2]}"] = (int(f[3]), int(f[4]))
            main_col = colb.get("body") if view == "api" else colb.get("msg.content")
            ords = colb.get("req.ords", (0, 0))
            rows.append(dict(workload=w, tag=tag, view=view, **c, bytes_total=tot, parts=parts,
                             main_col_bytes=main_col[0] if main_col else -1,
                             main_col_raw=main_col[1] if main_col else -1,
                             ords_bytes=ords[0], ords_raw=ords[1], secs=round(time.time() - t0, 1), error=""))
            print(w, tag, view, c["series"], c["level"], c["maxb"], c["granb"], tot, rows[-1]["secs"], flush=True)
    shutil.rmtree(path, ignore_errors=True)
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workloads", default=",".join(WORKLOADS))
    ap.add_argument("--tag", default="smoke")
    ap.add_argument("--plan", default="main")
    ap.add_argument("--jobs", type=int, default=4)
    ap.add_argument("--out", default=os.path.join(OUT_PROC, "sweep_ch_{plan}_{tag}.csv"))
    a = ap.parse_args()
    cells = plan(a.plan)
    jobs = [(w, a.tag, cells) for w in a.workloads.split(",")]
    out = a.out.format(plan=a.plan, tag=a.tag)
    allrows = []
    with Pool(a.jobs) as p:
        for rows in p.imap_unordered(run_cells, jobs):
            allrows += rows
            with open(out, "w", newline="") as fh:
                keys = sorted({k for r in allrows for k in r})
                wr = csv.DictWriter(fh, fieldnames=keys)
                wr.writeheader()
                wr.writerows(allrows)


if __name__ == "__main__":
    main()
