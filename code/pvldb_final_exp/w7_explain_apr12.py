"""Diagnose the earlier DuckDB 1.4.5 Parquet probe (results/pvldb_tier2_storage/w5_duckdb_summary.csv: Apr 12 (v2r0412), level 1: request 13,878,350 B vs 993,710 B at level 3; ohs21 level 1: 97.4 MB).
Writes the request table for v2r0412 and ohs21 at ZSTD levels 1,3,19 (row group 122,880, as W5), then reports per-column-chunk metadata (encodings, page sizes, compression), and compresses the same body column
page-wise with the zstandard library at levels 1/3 with explicit window logs to test whether the level-1 gap comes from ZSTD's level-1 window (windowLog 19 = 512 KiB) versus the repeated-content distance.
Output: results/pvldb_final_exp/w7_apr12_explain.csv. Aggregates only (no content)."""
import os, sys, csv, io, time, json
import duckdb, pyarrow.parquet as pq, zstandard as zs
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
WORK = os.path.join(REPO, "processed", "pvldb_final_exp", "explain"); OUT = os.path.join(REPO, "results", "pvldb_final_exp"); os.makedirs(WORK, exist_ok=True)
LOGS = {"v2r0412": "exgentic", "v2r0421": "exgentic", "ohs21": "openhands"}
rows = []; con = duckdb.connect(); con.execute("set threads=2; set memory_limit='9GB'; set preserve_insertion_order=false; set temp_directory='%s/tmp_duck'; set max_temp_directory_size='4GiB'" % os.path.join(REPO, "processed", "pvldb_final_exp"))
for tag, stg in LOGS.items():
    d = os.path.join(REPO, "processed", "eab", stg, tag) + "/"
    api = f"read_parquet('{d}api.parquet')"
    for lv in (1, 3, 19):
        p = f"{WORK}/{tag}_z{lv}.parquet"; print('copy', tag, lv, flush=True)
        con.execute(f"COPY (SELECT sid, turn, tenant, ts, tokens, body FROM {api} ORDER BY sid, turn) TO '{p}' (FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL {lv}, ROW_GROUP_SIZE 122880)")
        md = pq.ParquetFile(p).metadata; rg = md.row_group(0); bi = [rg.column(i).path_in_schema for i in range(rg.num_columns)].index("body"); cc = rg.column(bi)
        rows.append(dict(log=tag, probe=f"duckdb_parquet_z{lv}", file_bytes=os.path.getsize(p), row_groups=md.num_row_groups, body_comp_B=cc.total_compressed_size, body_uncomp_B=cc.total_uncompressed_size, body_encodings="|".join(sorted(map(str, cc.encodings))), body_has_dict=int(cc.has_dictionary_page), note="duckdb COPY"))
        os.remove(p)
    # direct ZSTD on the body column in 1 MiB / 8 MiB / whole-column chunks, level 1 vs 3, default window vs explicit large window
    bodies = [b.encode() for b in pq.read_table(d + "api.parquet", columns=["sid", "turn", "body"]).sort_by([("sid", "ascending"), ("turn", "ascending")]).column("body").to_pylist()]
    raw = b"".join(bodies)
    for lv in (1, 3):
        for chunk_mib in (1, 8, 0):
            for wl in (0, 27):
                params = zs.ZstdCompressionParameters.from_level(lv, window_log=wl) if wl else zs.ZstdCompressionParameters.from_level(lv)
                cctx = zs.ZstdCompressor(compression_params=params); step = chunk_mib << 20 if chunk_mib else len(raw); n = 0
                for i in range(0, len(raw), step): n += len(cctx.compress(raw[i:i + step]))
                rows.append(dict(log=tag, probe=f"zstd_lib_level{lv}_chunk{chunk_mib or 'all'}MiB_windowLog{wl or 'default'}", file_bytes=n, body_uncomp_B=len(raw), note="independent frames per chunk"))
    del bodies, raw
shutil_rm = __import__("shutil").rmtree(WORK, ignore_errors=True)
keys = sorted({k for r in rows for k in r}, key=lambda k: ["log", "probe"].index(k) if k in ("log", "probe") else 9)
with open(os.path.join(OUT, "w7_apr12_explain.csv"), "w", newline="") as f: w = csv.DictWriter(f, fieldnames=keys); w.writeheader(); w.writerows(rows)
for r in rows: print({k: v for k, v in r.items() if k != "note"})
