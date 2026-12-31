# E1b: 21-day Exgentic v2 log (30 GB logical), tuned ClickHouse, live merges, real order (serial, quiet VM)

Script `code/eab_rev10/e1_live.py` with window `v2all` (`launch_e1b_sync.sh`, `summarize` here: `make_readme_e1b.py`); raw `e1_summary_slot0.csv`, `raw/series_*.csv` (1 Hz), `raw/merges_slot0.csv` (every merge). 2026-11-04. Derived data stayed on the VM (`~/icde/work/v2all`); Exgentic v2 has no licence, so only aggregate byte counts and timings leave the VM.

## What ran
All 21 UTC days of Exgentic agent-llm-traces-v2 as ONE log in true call-time order (9,078 sessions, 206,915 calls, 102.9-day span, mean N_a 18.8, see `results/eab/linux/v2_all/README.md`), real order only. Live merges (never stopped), harness batches paced at 20 MiB/s of request-body bytes (about 25 minutes of ingest per request-view cell), then settle (poll every 2 s, up to 1 h) and one `OPTIMIZE FINAL`. Cells: tuned (128 MiB blocks, `ZSTD(3, 27)` every column) x {req, msg} x {sess, time}, plus `tunedpart` (= tuned session key, request view, `PARTITION BY toDate(toDateTime(ts))`). Nothing else ran on the VM (all 32 cores available to the one server, `taskset 0-31`); `loadavg_mean` per cell below. Server: default `background_pool_size` 16 and default merge thresholds, `max_server_memory_usage` 40 GiB (macOS rev9 about 8.5 GB; raised; the harness process holds the 30 GB window in memory next to the server), per-query limit 24 GB, `EAB_CH_PARTS_LIMIT` = 1,000,000 (raises the insert part-count limits only; with live merges the part count is reported as `peak_parts` in the raw summary), `old_parts_lifetime` 1 s. DuckDB not used.

## Result per cell
| cell | logical GB | FINAL MB | settled / FINAL | parts at settle | A_w | A_r | peak merge GiB (tracker) | peak RSS GiB (kernel HWM) | peak du / FINAL | merges | failed merges | ingest s | pace_ratio | OPTIMIZE s | load avg mean | settle timeout |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| req / sess / tuned | 30.00 | 180.3 | 1.012 | 8 | 11.36 | 12.24 | 3.73 | 3.5 | 2.01 | 1464 | 0 | 1430.3 | 1.0 | 76.8 | 1.23 | 0 |
| req / time / tuned | 30.00 | 234.3 | 1.003 | 8 | 9.58 | 10.93 | 4.26 | 3.3 | 2.00 | 1472 | 0 | 1430.3 | 1.0 | 69.5 | 1.02 | 0 |
| msg / sess / tuned | 30.00 | 133.9 | 0.994 | 15 | 33.16 | 42.43 | 5.54 | 2.5 | 1.99 | 6043 | 0 | 1430.3 | 1.0 | 13.2 | 1.0 | 0 |
| msg / time / tuned | 30.00 | 135.5 | 1.009 | 15 | 42.10 | 35.69 | 6.01 | 2.1 | 2.01 | 6758 | 20 | 1430.4 | 1.0 | 12.2 | 0.77 | 0 |

## Failures in E1b (reported, not hidden)
* `tunedpart` (tuned session key, request view, PARTITION BY toDate(ts)), real order, FAILED at 10:23 UTC with code 241: `(total) memory limit exceeded: would use 39.68 GiB (attempt to allocate chunk of 128.01 MiB), current RSS: 39.91 GiB, maximum: 40.00 GiB` (`logs/e1b.log`). The server RSS itself reached the 40 GiB limit with 21 daily partitions (each partition builds 128 MiB-block parts and merges). No result row exists for this cell. This is a finding at the 40 GiB limit (the limit was raised from the macOS 8.5 GB); it was not rerun at a higher limit.
* `msg / time / tuned` completed but had live_failed_merges = 20 (code 241, merge tracker peak 6.0 to 6.5 GiB at the 40 GiB limit alongside the server's other memory); the merges were retried by the server and the cell reached FINAL, so its bytes are valid, but its A_w excludes the failed attempts.
* One server-start message `Failed to flush system.part_log ... code 241` at 08:17:41 occurred while the harness loaded the window; the part_log rows of the cells are present (merge counts above).

## Kill test: does the request / message collapse and the substitution hold at 30 GB?
* Tuned session key, request / message FINAL bytes: 180.3 MB / 133.9 MB = 1.35x. Default scope at the same log (`results/eab/linux/v2_all/inflation.csv`, CH session key FINAL, real order): request 1393.4 MB, message 210.9 MB = 6.61x. Scope gain (default / tuned) at this size: request 7.73x, message 1.57x.
* Tuned time key over tuned session key: request 1.30x, message 1.01x (default scope at this log: request 1.93x, message 1.43x).
* References at the same log (bytes only, `results/eab/linux/v2_all`): stream `zstd-3 long27` request 178.8 MB, message 138.4 MB; `long31` request 150.5 MB, message 121.8 MB.

Memory: the merge-tracker peak and the kernel high-water RSS of the server are in the table (RSS includes the idle server and the part metadata). Failed merges are counted per cell; a failure at this size would be a finding and is listed in REPORT.md.

## Caveats
* One run per cell (no repetition: 3 to 4 hours of VM time per cell group); the E1 repetitions on the small windows show A_w ratios varying by about +-0.07.
* Real order only; the session-order counterpart at 30 GB is not run for the tuned scope, so the kill condition of E1 is not tested at this size (only the byte collapse is).
* Timestamps are harness logging instants (call end times), not server write times; the 102.9-day span has 21 active days, so the 20 MiB/s pace is a replay speed, not the original rate.
* Exgentic v2: no licence, aggregates only.
