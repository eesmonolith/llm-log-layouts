"""rev9 item 2 (W2): session-keyed ClickHouse with partitioned tables and capped merges, both views, both orders, default and tuned configuration.
default = every column CODEC(ZSTD(3)), default compress blocks (rev7 matrix cell); tuned = 128 MiB compress blocks + CODEC(ZSTD(3, 27)) (rev5 sorted_tuned cell).
variants: base (no partition, no cap) | cap1/cap4/cap16 : MergeTree setting max_bytes_to_merge_at_max_space_in_pool = 1/4/16 MiB (source-part bytes_on_disk; no partition) |
 day / hour / q15 : PARTITION BY toDate / toStartOfHour / toStartOfFifteenMinutes of toDateTime(ts) (ts = request/message timestamp column of the table, epoch seconds) |
 hour+cap4.
States: premerge (merges stopped during load), merged (background merges settled), final (OPTIMIZE FINAL). Recorded per state: bytes, parts, partitions, parts of the big table,
and per-session spread (distinct parts holding a session's rows; p50, p95, max, mean).
usage: python -I code/eab_rev9/i2_caps.py <tag>[,<tag>...] (resumable; results/eab/rev9/i2_caps/caps_cells.csv)"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common9 import *
import env9
LY = env9.patch(); OUT = os.path.join(RES, "i2_caps"); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, "caps_cells.csv")
VARIANTS = [("base", "none", None), ("cap16", "none", 16), ("cap4", "none", 4), ("cap1", "none", 1), ("day", "day", None), ("hour", "hour", None), ("q15", "q15", None), ("hour+cap4", "hour", 4)]
CFG = {"default": ("ZSTD(3)", None), "tuned": ("ZSTD(3, 27)", 128)}
for tag in sys.argv[1].split(","):
    W = None
    for view in ("req", "msg"):
        for order in ("real", "bulk"):
            for cfg, (codec, blk) in CFG.items():
                for vname, part, cap in VARIANTS:
                    done = done_keys(CSV, ["tag", "view", "order", "cfg", "variant", "state"])
                    if (tag, view, order, cfg, vname, "final") in done: continue
                    W = W or Win(tag)
                    rows = None
                    for attempt in range(3):
                        try: rows = run_cell(LY, W, order, view, "sess", codec, blk, part, cap, CSV, dict(cfg=cfg, variant=vname)); break
                        except Exception as e:
                            print('RETRY', attempt, repr(e)[:200], flush=True); time.sleep(20)
                    if rows is None: print('FAILED', tag, view, order, cfg, vname, flush=True); continue
                    print(tag, view, order, cfg, vname, [(r["state"], r["bytes"], r["parts"], r["spread_p95"]) for r in rows], flush=True)
print("DONE", sys.argv[1], flush=True)
