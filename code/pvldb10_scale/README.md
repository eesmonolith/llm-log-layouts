# S30. Serial C1 searches and retrieval in a 30 GB log

## Check the saved measurements

From the repository root with CPython 3.11 and assertions enabled, run both checks.

```sh
python3.11 -IB code/pvldb10_scale/check.py
python3.11 -IB code/pvldb10_scale/focus_report.py
```

In the archive, the first check audits the schedule, verification flags, server query log and timing summaries for the [three-layout control](../../results/pvldb10_scale/rounds.csv). The second checks the separate [two-layout series](../../results/pvldb10_scale/focused_summary.csv). Only fresh measurement can recheck the returned bytes or session identities. The published observations carry probe numbers and counters. No raw requests or search literals are included.

## What was held fixed

The input is the S15 and S19 Exgentic stage. Its 9,078 sessions across 21 UTC dates contain 206,915 requests (29,996,366,328 canonical bytes). Span end time denotes completion. We inserted by session. Each B16 table was built once, merged to one active part, and kept for every test here. The [load ledger](../../results/pvldb10_scale/build/wall.csv) includes decoding the stage and constructing transport data through the final merge and checks. Source processing, assigning message identifiers and creating the stage are excluded. There was no service arrival replay.

All operations used a single loopback client, no query cache, no skipping filter and a warm file cache. Two full warm-up rounds verified all 30 retrieval probes and C1 on each layout before timing. We touched all pages of each layout's active part files and used mincore to verify residency before each layout block. The same 30 targets were shuffled once per round, with the same order on each layout. C1 matched 8,194 sessions. Searches used a six-thread limit and a processing batch target of 256 rows. Retrieval used the automatic cap of 12. Results were checked after stopping the client clock. Each reconstructed byte string had to equal the canonical reference, and the search had to return the exact session set without duplicates.

## Two-layout series

Each round pairs typed requests and messages with client assembly. Layout order alternates. Both layouts run 30 retrievals and one C1 search per round. There are no intervening scans of JSON requests or SQL assembly tests. Each series starts a fresh server on the same files, warms it twice and waits for a three-second interval with zero system swap-in and swap-out. We sampled the system counters before and after each pair. We retained all 12 timed pairs. The [rule for a second series](../../results/pvldb10_scale/attempts.json) was set before starting the first focused series. If fewer than ten pairs had zero swap events, we ran exactly one more series of 12. The rule led to [a second series](../../results/pvldb10_scale/focused2_rounds.csv) after the [first](../../results/pvldb10_scale/focused_rounds.csv). Both series kept all observations. Their estimates were 1.355% and 1.466%. Pooling all 24 rounds yielded 1.410%. Each had eight pairs with zero swap events and four with system swap-ins. Neither had any swap-outs during the measured interval. The separate sensitivity result uses the 16 pairs with no swap events and gives 1.435%. The host had preexisting swap allocations and other page activity.

The break-even percentage is 100 times the extra mean retrieval time divided by that extra time plus the time saved per search. The combined estimate uses all 24 paired rounds, which share targets, files and a host. It is a ratio of time differences calculated from pooled means. The round-level range describes variation on the same input. The latency sheets give sample standard deviations of round means and per-call medians and nearest-rank p95 values in milliseconds.

## Three-layout control and database assembly

For the three-way comparison we scheduled every ordering of JSON requests (r), typed requests (t) and messages (m) twice over 12 rounds. Within each typed or message block we ran both client assembly and SQL assembly, reversing their order each round. C1 was then measured once for that layout. The SQL alternative formats the typed tuples on the server and, for shared messages, joins identifiers with their positions, sorts by position and serializes the resulting array. It uses one client round trip. The [first warm-up](../../results/pvldb10_scale/attempts.json) exposed a timestamp formatting problem in the older SQL. Integer-valued floating timestamps lost the .0 suffix. After correction we checked all 60 SQL outputs and repeated warm-up from the beginning.

System swap counters were checked before and after each layout block. The cumulative 256 MiB swap-out guard stopped the original server before round 10. The [first nine rounds](../../results/pvldb10_scale/paired/host.csv) were kept. After the two-layout test we [resumed](../../results/pvldb10_scale/continuation/host.csv) on the same tables with a fresh server, two warm-ups, and the three remaining orders and seeds. After the typed and JSON blocks in round 12, the same guard stopped the last segment. We retained all partial observations and excluded round 12 from comparisons. The [three-way means](../../results/pvldb10_scale/latency.csv) use the 11 complete rounds. Their order counts are therefore not exactly balanced. The host reported 23,704 swap-out pages during these rounds and 27,216 more in the excluded JSON block. The three-way figures include both segments and system paging. They should be distinguished from the focused client-only control. Page and swap counters are for the entire host. In these three-way ledgers the ch_rss_B field measures the server watchdog. The separate RSS samples distinguish the watchdog from the server child. The first sampling process attached during the second warm-up and the continuation monitor attached at startup. In the focused ledgers the field measures the child directly. Sampled resident sizes do not bound peaks. Relative clock origins can differ by process.

## New measurements on private stages

Use the [S19 dependencies](../pvldb6_scale/README.md) and the [package guide](../../README.md) through the scripts/prepare_scale.py step. Enter the fresh private workspace. The measured machine used macOS 26.5.1 on Apple M4 Pro, 24 GiB RAM, CPython 3.9.6 and ClickHouse 26.10.2.103. The [build protocol](../../results/pvldb10_scale/build/protocol.json) lists dependency versions. Use trusted local stages, an idle machine, at least 10 GiB of free disk after staging and no other ClickHouse process. Keep loopback ports 19870–19871, 19876–19877 and 19880–19885 free. The following commands assume the measurement Python environment is active. Run them one stage at a time, and investigate any failure before continuing. Start the RSS monitor before its corresponding timing process. It observes the ClickHouse server child after startup.

```sh
python -Bu code/pvldb10_scale/build.py
python -Bu code/pvldb10_scale/sample.py &
monitor=$!
python -Bu code/pvldb10_scale/paired.py
wait "$monitor"
python -Bu code/pvldb10_scale/focused.py
```

If the three-way run completes in one process, do not run a continuation. If the swap guard stops the first run specifically after nine complete rounds, retain its ledgers and server directory, run the focused checks as above, and use the following historical continuation on the same files.

```sh
python -Bu code/pvldb10_scale/sample.py --continue-run &
monitor=$!
python -Bu code/pvldb10_scale/continuation.py
wait "$monitor"
```

If the continuation itself stops at the same guard after the JSON block of round 12, run `python -Bu code/pvldb10_scale/recover.py` on the unchanged server directory with ports 19886–19887 free. This exports the stored query profile and marks the measurements partial. The checker verifies all calls and uses only complete three-layout rounds. For any other stop point, preserve the failed run and start a new experiment in a separate workspace when the host is quiet. Do not combine incomplete results. To create missing summary files after a successful run, run both checks above with --create appended. The private workspace contains the source stages, database files and query text. Keep the entire workspace private.
