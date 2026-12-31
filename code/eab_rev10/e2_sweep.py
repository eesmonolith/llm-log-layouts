"""E2 (gate): block x window sweep with a per-column variant. Real order, merges stopped during load then released (as rev9), states premerge / merged / final.
Windows (default): v2d0224 ohs21 v2d0423 v2r0421 v2r0125; views req msg; keys sess time; configs:
  B1..B128: table-level min=max_compress_block_size = B MiB, every column ZSTD(3, ceil(log2 B))      (B = 1, 4, 16, 64, 128)
  B128w0  : B = 128 MiB table-level, ZSTD(3) (default window)
  percol  : body / content column only: block 128 MiB (column-level SETTINGS) and ZSTD(3,27); every other column ZSTD(3) with default blocks
usage: EAB10_SLOT=k python -I e2_sweep.py <tag>[,<tag>] [--views req,msg] [--keys sess,time] [--cfgs all]   (resumable; out <RES>/e2/e2_cells.csv per slot file e2_cells_slot<k>.csv)"""
import os, sys, argparse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common10 import *
ap = argparse.ArgumentParser(); ap.add_argument("tags"); ap.add_argument("--views", default="req,msg"); ap.add_argument("--keys", default="sess,time"); ap.add_argument("--cfgs", default="all"); ap.add_argument("--out", default="e2"); a = ap.parse_args()
CFGS = {f"B{b}": dict(name=f"B{b}", codec=f"ZSTD(3, {w})", block_MiB=b) for b, w in ((1, 20), (4, 22), (16, 24), (64, 26), (128, 27))}
CFGS["B128w0"] = dict(name="B128w0", codec="ZSTD(3)", block_MiB=128)
CFGS["percol"] = dict(name="percol", codec="ZSTD(3)", big_codec="ZSTD(3, 27)", big_block_MiB=128)
sel = list(CFGS) if a.cfgs == "all" else a.cfgs.split(",")
# extra (not part of the 140-cell E2 grid): codec level at the tuned scope, so that ClickHouse gets the same zstd level range as the tuned Parquet writer (item 7 follow-up, E8)
CFGS["B128l19"] = dict(name="B128l19", codec="ZSTD(19, 27)", block_MiB=128); CFGS["B128l22"] = dict(name="B128l22", codec="ZSTD(22, 27)", block_MiB=128)
start(); LY = patch(); OUT = os.path.join(RES, a.out); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, f"e2_cells_slot{SLOT}.csv")
for tag in a.tags.split(","):
    done = done_keys(CSV, ["tag", "view", "order", "key", "cfg_name", "state"]); W = None
    for view in a.views.split(","):
        for key in a.keys.split(","):
            for cn in sel:
                if (tag, view, "real", key, cn, "final") in done: continue
                W = W or Win(tag, orders=("real",)); rows = None
                for attempt in range(2):
                    try: rows = run_cell(LY, W, "real", view, key, CFGS[cn], CSV, {}); break
                    except Exception as e:
                        log("RETRY", tag, view, key, cn, attempt, repr(e)[:300]); time.sleep(10)
                log(tag, view, key, cn, [(r["state"], r["bytes"], r["parts"]) for r in rows] if rows else "FAILED", (rows[-1].get("merge_peak_all_B"), rows[-1].get("failed_all"), rows[-1].get("rss_final_B")) if rows else "")
print("DONE", a.tags, flush=True)
