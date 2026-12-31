# Matched 30 GB B16 checks

This replay compares typed requests with messages and the request index. It uses the same 21 UTC dates and 30 request probes as the all-days benchmark. The sessions overlap the daily experiments. Exgentic v2 records a call at the span end. This is a completion timestamp. The benchmark loads in session order and measures local query latency.

## Requirements

The measured host ran macOS 26.5.1 on arm64 with 12 cores and 24 GiB RAM. Put ClickHouse 26.10.2.103 on PATH. The private loopback server uses a 13 GiB limit, one background worker and port pairs 19682–19683, 19684–19685 and 19686–19687 in sequence. Use a quiet host without another ClickHouse process. Reserve at least 3 GiB free after staging. The page controls in `code/pvldb3_ops/pages.py` require macOS.

The measured environment used CPython 3.9.6, clickhouse-connect 0.15.1, psutil 7.2.2, zstandard 0.25.0, pyarrow 21.0.0, urllib3 2.6.3 and numpy 2.0.2. Follow the all-days harness setup for the loader and dependencies. Keep Python assertions enabled.

Use a new workspace with the following inputs.

* The licensed local copy of the nine pinned Exgentic v2 train shards at revision `ccd4c607cb708b4bb9e043bdc63a9013df35a9bc`. The source directory is read from `processed/eab/exgentic/v2r0421/loader_stats.json`.
* The locally generated April patterns in `processed/pvldb_final_exp/patterns_v2r0421.json`. Run the all-days stage in `code/pvldb3_scale/stage.py` first. Only use locally produced trusted stage files. They contain pickled objects. The inputs include `processed/pvldb3_scale/index.json`, nine stage files and `results/pvldb3_scale/stage.json`.
* The two all-days B16 reference sheets at `results/pvldb3_scale/H/typ16/sizes.csv` and `results/pvldb3_scale/G/msg16/sizes.csv`. The replay checks their row and part counts and records physical size differences.
* The original harness imports in `code/pvldb3_scale/run.py`, including the rev10 server, typed DDL and query implementations, plus `code/pvldb3_ops/pages.py`.

## Run

From the workspace root, with both `processed/pvldb6_scale` and `results/pvldb6_scale` absent, run

```sh
python -Bu code/pvldb6_scale/replay.py
```

The script rejects existing outputs. It verifies source hashes, stage hashes, probe identity and row counts. It builds the two layouts once, requires one active part per table, derives five literal targets, compares the complete logical RowBinary streams and verifies all canonical bodies against the source loader. It then runs the cache and burst trials, validates every measured result and regenerates both summary tables.

The historical `base.py` preserves a strict check on ClickHouse's uncompressed part statistic. It stopped after loading the second layout. The measured run continued with `stream.py stream 19684` for complete byte comparisons before `timing.py timed 19686`. The source comparison in `source.py` ran after timing to keep other work off the measured host. The new entry point moves that check before timing. A change in the physical statistic is reported separately. Any logical mismatch fails the replay.

For a completed run with local inputs, verify the pinned files, physical differences and recorded evidence without starting ClickHouse.

```sh
python -Bu code/pvldb6_scale/replay.py --check
```

To check summaries offline from the existing result ledgers, source scripts and all-days stage manifest, run

```sh
python -I -B code/pvldb6_scale/report.py --check
```

The offline command only audits evidence already recorded. It reads neither the source traces nor database files. Both checks preserve outputs. Keep local source files, stages, database paths and query literals private. The scripts perform no downloads or uploads.
