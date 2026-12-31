#!/usr/bin/env python3
"""Calibration on the small public OH-replay set: (a) validate analytic U per column vs system.columns data_uncompressed_bytes of a real stored table,
(b) per-column CH-E estimate vs stored per-column compressed bytes (system.columns data_compressed_bytes) after OPTIMIZE FINAL.
Temp ClickHouse data under the scratchpad (removed at the end). Output results/pvldb_che/calibration_oh_anchor.csv"""
import sys, os, shutil, csv, subprocess
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from che_lib import *
SRC = ROOT + "/processed/eab/rev14/staged/main_v3/oh_anchor"
DATA = SCR + "/calib_chdata"; shutil.rmtree(DATA, ignore_errors=True); os.makedirs(DATA)
CFG = {"default": ("ZSTD(3)", None, MIB), "B16_W16": ("ZSTD(3, 24)", 16, 16 * MIB), "B128_W128": ("ZSTD(3, 27)", 128, 128 * MIB)}
TABS = {"api": ("api.parquet", S_API14, "sid, turn"), "msg": ("messages.parquet", S_MSG14, "sid, ord"), "req": ("requests.parquet", S_REQ14, "sid, turn")}
def ch(q):
    p = subprocess.run(["clickhouse", "local", "--path", DATA, "--query", q, "--format", "JSONEachRow"], capture_output=True, text=True)
    if p.returncode: raise RuntimeError(p.stderr[:600])
    return p.stdout
rows = []
for cfg, (codec, bm, blk) in CFG.items():
    for tn, (f, schema, order) in TABS.items():
        tbl = f"t_{cfg}_{tn}"
        ddl = ",".join(f"{n} {t} CODEC({codec})" for n, t in schema)
        st = f", min_compress_block_size={bm<<20}, max_compress_block_size={bm<<20}" if bm else ""
        ch(f"DROP TABLE IF EXISTS {tbl} SYNC")
        ch(f"CREATE TABLE {tbl} ({ddl}) ENGINE=MergeTree ORDER BY ({order}) SETTINGS old_parts_lifetime=1{st}")
        sel = ",".join(("user AS usr" if n == "usr" else n) for n, _ in schema)
        ch(f"INSERT INTO {tbl} SELECT {sel} FROM file('{SRC}/{f}', Parquet)")
        ch(f"OPTIMIZE TABLE {tbl} FINAL")
        meas = {r["name"]: r for r in map(__import__("json").loads, ch(f"SELECT column AS name, sum(column_data_compressed_bytes) c, sum(column_data_uncompressed_bytes) u FROM system.parts_columns WHERE active AND table='{tbl}' GROUP BY column").splitlines())}
        tot = int(__import__("json").loads(ch(f"SELECT sum(bytes_on_disk) b FROM system.parts WHERE active AND table='{tbl}'"))["b"])
        sel2 = ",".join(f"CAST({n} AS {t}) AS {n}" if n != "usr" else "CAST(user AS String) AS usr" for n, t in schema)
        n_, res, dt = est_query(f"SELECT {sel2} FROM file('{SRC}/{f}', Parquet) ORDER BY {order}", schema, {"c": {"*": (codec, blk)}})
        for n, t in schema:
            e = res[("c", n)]
            rows.append(dict(cfg=cfg, table=tn, col=n, type=t, U_analytic=int(e["U"]), U_stored=int(meas[n]["u"]), est_B=round(e["est_B"]), stored_compressed_B=int(meas[n]["c"]),
                             est_over_stored=round(e["est_B"] / max(1, int(meas[n]["c"])), 3), table_bytes_on_disk=tot))
        print(cfg, tn, "wall", round(dt, 1), "sum est", round(sum(res[("c", n)]["est_B"] for n, _ in schema)), "stored cols", sum(int(m["c"]) for m in meas.values()), "bytes_on_disk", tot, flush=True)
with open(OUTDIR + "/calibration_oh_anchor.csv", "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
shutil.rmtree(DATA, ignore_errors=True)
