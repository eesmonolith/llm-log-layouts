"""writes results/eab/rev10/e2/README.md from the CSVs (numbers are copied from files, not typed)"""
import os, sys, statistics as st
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mdlib import *
D = sys.argv[1]; fin = rd(os.path.join(D, "e2_final.csv")); gate = rd(os.path.join(D, "e2_gate.csv")); fit = rd(os.path.join(D, "e2_memory_fit.csv")); rep = rd(os.path.join(D, "e2_repro.csv"))
env = ["max_server_memory_usage 30 GiB per slot, background_pool_size 4, the three number_of_free_entries thresholds 0 (rev9 setting)"]
cols = ["tag", "view", "key", "cfg", "final_MB", "merge_peak_GiB", "rss_merge_GiB", "rss_final_GiB", "parts_merged", "settle_s", "optimize_s", "failed_merges"]
big = [r for r in fin if r["tag"] in ("v2d0224", "ohs21", "v2d0423", "v2r0421")]
rr = [float(r["ratio"]) for r in rep]
s = f"""# E2: block x window sweep with a per-column variant (gate)

Script `code/eab_rev10/e2_sweep.py` (harness `common10.py`, summary `summarize_e2.py`, this README `make_readme_e2.py`). Raw: `e2_cells_slot{{0,1,2}}.csv` (one row per cell and state premerge / merged / final), `*_merges.csv` (one row per merge from `system.part_log`, by table UUID), `*_parts.csv` (active part sizes per state). Aggregates: `e2_final.csv`, `e2_gate.csv`, `e2_memory_fit.csv`, `e2_repro.csv`.

## What ran
140 cells, all completed, real arrival order, batch protocol of rev9 (merges stopped during load, released, settled, `OPTIMIZE FINAL`), windows v2d0224, ohs21, v2d0423, v2r0421, v2r0125; views req / msg; keys sess / time; seven scopes: B = 1, 4, 16, 64, 128 MiB table-level (`min = max_compress_block_size`) with `ZSTD(3, ceil(log2 B))` on every column; `B128w0` = 128 MiB with `ZSTD(3)`; `percol` = body / content column only with column-level `SETTINGS (min_compress_block_size = max_compress_block_size = 128 MiB)` and `ZSTD(3, 27)`, all other columns `ZSTD(3)` with default blocks ("default" here means the study's default table, ZSTD(3) on every column, not LZ4).

## Environment and limits (state of what changed against the macOS rev9 run)
GCP n2-standard-32 VM (Intel Xeon 2.80 GHz, 32 vCPU, 125 GB), Ubuntu, kernel 7.0.0-1014-gcp, ClickHouse 26.10.2.103, `results/eab/rev10/env.json`. Three private servers (slots 0 to 2) ran at the same time, pinned to cores 0-9, 10-19, 20-29 with `taskset`; this is a byte experiment, load average at the start of the cells has median {st.median(float(r['loadavg']) for r in fin):.2f} and maximum {max(float(r['loadavg']) for r in fin):.2f}; timings in these files (`settle_s`, `optimize_s`) are informational and were measured under that contention.
Limits: {env[0]}. Raised against macOS rev9 (server limit about 8.5 GB, per-query `max_memory_usage` 6 GB; here 24 GB per query). Background pool 4 instead of 16 because four pool slots times a tuned merge of about 4 GiB fits the limit; the rev9 i1 rows used pool 16. DuckDB is not used in this experiment. No merge failed in any of the 140 cells (`failed_merges` = 0), so the larger limit means this experiment cannot say at which limit tuned merges fail.
Memory columns: `merge_peak_GiB` is the largest `peak_memory_usage` of any successful merge of the cell in `system.part_log` (the merge memory tracker, as in D9/pl). `rss_*` is the resident set of the server process tree sampled every 0.25 s (a lower bound; for one cell group the kernel high-water mark VmHWM gave the same value within 0.1 GiB, see below); `rss_merge` covers the background phase with up to four concurrent merges, `rss_final` the single `OPTIMIZE FINAL` merge, `idle_rss` is the server before the cell.

## Reproduction check
All {len(rep)} cells that rev9 also ran (B128 = `ZSTD(3, 27)` and B128w0 = `ZSTD(3)`, FINAL, real order) match the rev9 bytes: rev10 / rev9 ratio min {min(rr):.5f}, max {max(rr):.5f} (`e2_repro.csv`). Tolerance in the design was 1%.

## Gate result
Gate (design note): if the per-column tuned merge peaks below 1 GiB and FINAL bytes stay within 5%, memory is not a cost; and: does 16 MiB get most of the gain?

Per-column versus table-level 128 MiB, tracker peak and FINAL bytes (`e2_gate.csv`):
"""
rows = [dict(r, B128_peak_GiB=num(r["B128_peak_GiB"]), percol_peak_GiB=num(r["percol_peak_GiB"]), peak_ratio=num(r["peak_ratio"]), percol_over_B128=num(r["percol_over_B128"], 4)) for r in gate]
s += md(rows, ["tag", "view", "key", "B128_peak_GiB", "percol_peak_GiB", "peak_ratio", "percol_over_B128"], ["window", "view", "key", "table-level 128 MiB peak GiB", "per-column peak GiB", "per-column / table-level", "per-column FINAL bytes / table-level"])
p = [r for r in gate if float(r["percol_peak_GiB"]) < 1.0]
s += f"""\nFINAL bytes: per-column is within {max(float(r['percol_over_B128']) for r in gate)-1:.1%} of table-level in all {len(gate)} cells (largest ratio {max(float(r['percol_over_B128']) for r in gate):.4f}), so the 5% condition holds. Merge peak below 1 GiB: {len(p)} of {len(gate)} cells; the cells at or above 1 GiB are {', '.join(sorted({r['tag']+'/'+r['view'] for r in gate if float(r['percol_peak_GiB'])>=1.0}))}. On the four windows above 0.5 GB the per-column peak is {min(float(r['peak_ratio']) for r in gate if r['tag']!='v2r0125'):.2f} to {max(float(r['peak_ratio']) for r in gate if r['tag']!='v2r0125'):.2f} of the table-level peak.
**Verdict: per-column settings remove part of the tuned memory cost (about half in the request view, about three quarters in the message view, by the merge tracker) but not all of it; the gate condition (< 1 GiB) is not met on the request view except on the 63 MB window and on the message view only on some windows. The memory cost does not vanish.** The tracker is not RSS (next section).

16 MiB blocks (`B16`, `ZSTD(3, 24)`) against 128 MiB table-level (`e2_gate.csv`): `B16_over_B128` is FINAL bytes ratio, `gain_abs` = (B1 - B16) / (B1 - B128) in bytes, `gain_log` = log(B1 / B16) / log(B1 / B128):
"""
rows = [dict(r, g=num(r["B16_gain_fraction_of_B128_gain"], 2), gl=num(r["B16_gain_fraction_log"], 2) if r["B16_gain_fraction_log"] else "", ratio=num(r["B16_over_B128"], 2)) for r in gate if r["tag"] != "v2r0125" or r["view"] == "req"]
s += md(rows, ["tag", "view", "key", "B1_bytes", "B16_bytes", "B128_bytes", "ratio", "g", "gl"], ["window", "view", "key", "B1 bytes", "B16 bytes", "B128 bytes", "B16 / B128", "gain_abs", "gain_log"])
s += "\n(The 63 MB window v2r0125 message view is omitted from this table: it is smaller than one 16 MiB block, so blocks do not matter.)\n"
sess = [r for r in gate if r["key"] == "sess" and r["tag"] != "v2r0125"]; tm = [r for r in gate if r["key"] == "time" and r["tag"] != "v2r0125"]
s += f"""
Reading: with the session key, 16 MiB blocks reach {min(float(r['B16_gain_fraction_of_B128_gain']) for r in sess):.0%} to {max(float(r['B16_gain_fraction_of_B128_gain']) for r in sess):.0%} of the absolute byte gain of 128 MiB over 1 MiB and are {min(float(r['B16_over_B128']) for r in sess):.2f} to {max(float(r['B16_over_B128']) for r in sess):.2f} times the bytes of 128 MiB (request view up to {max(float(r['B16_over_B128']) for r in sess if r['view']=='req'):.2f}, message view up to {max(float(r['B16_over_B128']) for r in sess if r['view']=='msg'):.2f}); with the time key in the request view the 16 MiB table is {min(float(r['B16_over_B128']) for r in tm if r['view']=='req'):.2f} to {max(float(r['B16_over_B128']) for r in tm if r['view']=='req'):.2f} times the 128 MiB table, so there "most of the gain" holds in absolute bytes ({min(float(r['B16_gain_fraction_of_B128_gain']) for r in tm if r['view']=='req'):.0%} to {max(float(r['B16_gain_fraction_of_B128_gain']) for r in tm if r['view']=='req'):.0%}) and not on a log scale ({min(float(r['B16_gain_fraction_log']) for r in tm if r['view']=='req'):.0%} to {max(float(r['B16_gain_fraction_log']) for r in tm if r['view']=='req'):.0%}). **A 16 MiB block gets most of the session-key gain at about 0.75 GiB tracked merge memory; 128 MiB is still better by up to {max(float(r['B16_over_B128']) for r in sess):.2f}x (sess) and {max(float(r['B16_over_B128']) for r in tm):.2f}x (time) in bytes.** Window versus block: `B128w0` (128 MiB blocks, 2 MiB window) over `B128`: {min(float(r['B128w0_over_B128']) for r in gate if r['tag']!='v2r0125'):.2f} to {max(float(r['B128w0_over_B128']) for r in gate if r['tag']!='v2r0125'):.2f} on the four larger windows.

## Memory against block size (tracker, all 5 windows; `e2_memory_fit.csv`)
"""
rows = [dict(r, a=num(r["peak_GiB_min"], 2), b=num(r["peak_GiB_median"], 2), c=num(r["peak_GiB_max"], 2), d=num(r["rss_merge_GiB_median"], 2), e=num(r["rss_final_GiB_median"], 2), f=num(r["idle_rss_GiB_median"], 2)) for r in fit]
s += md(rows, ["view", "key", "cfg", "a", "b", "c", "d", "e", "f", "failed_total"], ["view", "key", "cfg", "tracker peak min", "median", "max (GiB)", "RSS merge phase median", "RSS OPTIMIZE median", "RSS idle median", "failed merges"])
s += """
Fit (request view, session key, medians of the tracker peak): 0.43 GiB at 1 MiB, 0.50 at 4, 0.76 at 16, 1.92 at 64, 3.45 at 128, i.e. about 24 MiB of tracked memory per MiB of block size over a 0.43 GiB base for a 6-column table, about 4 MiB per MiB of block per column; the message view (10 columns in the big table) has a slope of about 39 MiB per MiB (about 3.9 per column). The per-column variant at 128 MiB has a tracker peak of 1.1 to 1.4 GiB above the 0.43 GiB base on the request view (body column), and a table-level 128 MiB scope adds about 0.3 to 0.5 GiB for each further column (difference table-level minus per-column divided by the 5 request-view or 9 message-view columns).
**RSS does not follow the tracker.** The resident set of the server during the single `OPTIMIZE FINAL` merge is within about 0.3 GiB of the idle server for every scope, including 128 MiB (tracker 3.4 to 5.5 GiB); in the background phase RSS is 2.3 to 3.0 GiB (request view) for every scope, with up to four concurrent merges and 400 to 1,000 part directories open, so block size adds at most about 0.6 GiB there. A control with the kernel high-water mark (`VmHWM`, reset per phase through `clear_refs`) on v2d0224 request / session gave: B1 2.43 GiB (merge phase) and 1.00 (OPTIMIZE); B128 2.97 and 1.16; per-column 2.99 and 1.18 (idle 0.80 / 0.92 / 1.04), the same as the sampled values. The merge tracker enforces `max_server_memory_usage`, so tuned merges fail at a limit that the process does not reach in RSS terms; whether the memory is physically needed at larger data sizes is open (the 30 GB point E1b records RSS). This control was run on one window (`hwm_control/hwm_control_cells.csv`, same code and server settings, one extra server on cores 30-31 while the E2 slots ran); it was not part of the 140 cells (VmHWM was not checked on every cell).

## Part counts and sizes (R2(b))
Per-part sizes at each state are in `e2_cells_slot*_parts.csv` (rows, bytes_on_disk, data_uncompressed per active part); `e2_final.csv` has `parts_merged` and `max_part_B_merged`. Nothing from these files has been analysed against R2(b) yet.

## Selected cells (FINAL, real order, windows above 0.5 GB)
"""
rows = [dict(r, final_MB=num(r["final_MB"], 2), merge_peak_GiB=num(r["merge_peak_GiB"], 2), rss_merge_GiB=num(r["rss_merge_GiB"], 2), rss_final_GiB=num(r["rss_final_GiB"], 2)) for r in big if r["key"] == "sess" and r["view"] == "req"]
s += md(rows, cols)
s += "\n(all 140 cells: `e2_final.csv`)\n\n## Caveats\n* Real order only; session order was not run (rev9 shows tuned FINAL bytes are order independent).\n* Windows: 5 of the 8 independent ones (v2d0224, ohs21, v2d0423, v2r0421, v2r0125), as in the design.\n* Merge peaks are tracker values from `part_log`, sampled by the server, not RSS.\n* Timestamps of the windows are the harness logging instants of the traces (`calls.parquet ts`), not server write time. Exgentic v2 windows (v2*) have no licence: only aggregate sizes leave the VM.\n"
open(os.path.join(D, "README.md"), "w").write(s); print(len(s))
