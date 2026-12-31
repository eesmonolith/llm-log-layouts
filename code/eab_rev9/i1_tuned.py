"""rev9 item 1 (W1): tuned session-keyed (and time-keyed) ClickHouse on every window, both views, both orders, states premerge / merged / final.
Tuned = min_compress_block_size = max_compress_block_size = 128 MiB, every column CODEC(ZSTD(3)) or CODEC(ZSTD(3, 27)) exactly as results/eab/rev5/blocks/sorted_tuned.csv
(code/eab_rev5/sorted_tuned.py: same schema, same <=1000 request / 4 MiB batches, merges stopped, then OPTIMIZE FINAL).
usage: python -I code/eab_rev9/i1_tuned.py <tag>[,<tag>...]   (resumable; output results/eab/rev9/i1_tuned/tuned_cells.csv)"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common9 import *
import env9
LY = env9.patch(); OUT = os.path.join(RES, "i1_tuned"); os.makedirs(OUT, exist_ok=True); CSV = os.path.join(OUT, "tuned_cells.csv")
for tag in sys.argv[1].split(","):
    done = done_keys(CSV, ["tag", "view", "order", "key", "codec", "state"]); W = None
    for view in ("req", "msg"):
        for order in ("bulk", "real"):
            for key in ("sess", "time"):
                for codec in ("ZSTD(3)", "ZSTD(3, 27)"):
                    if (tag, view, order, key, codec, "final") in done: continue
                    W = W or Win(tag)
                    rows = None
                    for attempt in range(3):
                        try: rows = run_cell(LY, W, order, view, key, codec, 128, "none", None, CSV, {}); break
                        except Exception as e:
                            print('RETRY', attempt, repr(e)[:200], flush=True); time.sleep(20)
                    if rows is None: print('FAILED', tag, view, order, flush=True); continue
                    print(tag, view, order, key, codec, [(r["state"], r["bytes"], r["parts"]) for r in rows], flush=True)
print("DONE", sys.argv[1], flush=True)
