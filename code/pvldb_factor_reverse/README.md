# Apr 21 filter order and isolated space check

This run uses the [original same-host workload, definitions and dependencies](../pvldb_factor/README.md). It changes the order and builds an isolated copy for each filter size. All inputs are the staged public Exgentic v2 Apr 21 sample. The order for loading follows recorded UTC call end time. These timestamps do not measure ingestion delay. Query schedules are controlled. No data or literal strings are distributed by this control.

## Procedure

1. Rebuild all three tables from scratch with session sorting, 64 rows per index granule, 16 MiB compression blocks and ZSTD(3, 24). Measure active bytes after OPTIMIZE FINAL. Include the request reconstruction index with the message layout. Then add and materialize just the 16 KiB 4-gram filter (three hashes, seed 0) at one filter per granule. Record active bytes and the filter's actual compressed payload and marks.
2. Restart the private loopback server. Verify in system.disks that the path is the intended scratch directory. Verify the DDL, exactly one skip index per representation, part counts and bytes. Use the original driver for all 54 query conditions and three timed rounds after verification. All scans explicitly disable skip indexes on the physically indexed tables. Indexed SQL forces ix. An empty forced setting in system.query_log does not establish use or non-use. The audit independently matches every selected mark count to the EXPLAIN count for the corresponding literal, layout and scan setting.
3. Shut down the server, copy the offline fixture into a new private directory, drop the filter only on the copy, verify removal and measure active bytes. Install only the 256 KiB version, repeat the same validation and run the full workload again. The original 16 KiB fixture remains available in the build directory.
4. Join the measurements to the original 256-first, 16-second trial. The first trial had both indexes physically installed in the second pass, with the larger one ignored. Here each pass has one filter. File cache state, load and time may also differ. This design checks for qualitative replication across orders. It cannot estimate an isolated causal effect of order. Both trials reuse the exact same sample, query targets and schedules.

Serial Q1 has 50 warmups per representation and 150 timed calls per representation. Q2 uses a warmup of all 54 representation, literal and index pairs, then three shuffled rounds of 54 cells. There are 9, 12 or 32 calls per burst at 1, 4 or 32 clients. Throughput is the arithmetic mean of three burst rates, with sample standard deviation and range in each q2_summary.csv. Pooled p50 and p95 use nearest ranks. Burst rates do not measure sustained capacity. The workload does not mix Q1 and Q2. QSTAR.csv reports serial additive estimates using the mean Q1 difference a = message - request and Q2 difference b = request - message. The crossing fraction is a / (a + b) where both have the same nonzero sign. Dominance cases have a blank crossing. The individual timestamps are not independent workload samples.

## Replay

From the root, choose a fresh name. The staged sample, original workload dependencies, and preserved results/pvldb_factor/apr21 baseline with matching validation manifest are required for the comparison. Verify idle host, free ports 19320 through 19327 on loopback, and over 2 GiB free locally. All four database phases run sequentially. Run the comparison only after they finish. Do not run benchmarks concurrently.

    mkdir -p processed/pvldb_factor_reverse results/pvldb_factor_reverse
    sh code/pvldb_factor_reverse/run.sh apr21
    processed/pvldb_final_exp2/venv/bin/python -B code/pvldb_factor_reverse/compare.py apr21

The shell driver redirects diagnostics to unique files in processed/pvldb_factor_reverse. Keep the scratch directory local. The query server starts on 127.0.0.1 for each phase and shuts down afterward. The names of the phase-specific result directories are smallfirst, replacement and largeafter. The initial build records live at the top level under the run name. Time-series and summary CSVs contain only ordinal IDs and aggregates.

## Tables

- STORAGE.csv compares recorded active bytes with the original 16 KiB implied total or original 256 KiB measured total. The implied total adds the original small-filter increment to the unindexed FINAL total.
- PAIRED.csv and Q1.csv match the same cells between the two runs. Changes are relative to the original value. RANKS.csv compares each request encoding against the message layout. INDEX_VS_SCAN.csv compares the filter with a scan within each representation. Ratios divide the first quantity by the second for all metrics. DIRECTIONS.csv counts sign agreement over affected pairs. These are descriptive counts without significance tests.
- QSTAR.csv compares state, means' differences and crossing percentage. REPORT.md is generated from the same records. VALIDATION.json captures source and output hashes. The preserved digest for the original validation pins the previous run.
- QSTAR_ROUNDS.csv repeats the serial calculation within each trial and each of the three matched rounds of 50 Q1 and 9 Q2 calls per condition. Use the spread to inspect sensitivity. These rounds do not support confidence intervals over independent samples.
