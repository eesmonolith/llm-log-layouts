# Apr 21 session search with 42 filters on each layout

## Check the published aggregates

Run from the package root with CPython 3.11.

```sh
python3.11 -IB code/pvldb9_filter/check.py
```

The check reconstructs [best_filters.csv](../../results/pvldb9_filter/best_filters.csv) from the indexed calls in S12a/b and S12f/g. For each frequency class and client count, it chooses each layout's higher mean throughput over 16 and 256 KiB. It does this separately for the original and reversed size order. This comparison describes the two measured choices. It has no holdout tuning set. The check also reconstructs [throughput.csv](../../results/pvldb9_filter/throughput.csv) for the new experiment from the verified burst durations.

## What changed

The earlier S12 filters each cover one primary granule, or at most 64 rows. That gives the 7,984 typed requests 125 filters and the 45,600 messages 713. The new experiment times that setting again (the `fact_` rows) and measures a second setting (the `equal_` rows) in the same server. Each filter now covers up to three granules on typed requests and 17 on messages. Both layouts then have exactly 42 filters of 16 KiB each, or 688,128 uncompressed filter bytes. The driver checks these numbers against ClickHouse and the on-disk compressed stream headers. It verifies that the compressed column streams within each layout remain identical across settings.

Changing how many rows a filter covers also changes its contents and the amount of data a positive match can admit. Equal filter count therefore controls the uncompressed bit budget while leaving selectivity, index packing, mark bytes and compressed size free to differ. This single-log control covers B16 typed requests and messages. JSON and the larger 256 KiB filters appear only in the earlier S12 comparison.

Each of three rounds randomizes 36 bursts over layout, filter setting, frequency class and 1, 4 or 32 clients. The corresponding bursts contain 9, 12 or 32 queries. Each uses three literals from its class. We report the arithmetic mean and sample standard deviation of the three burst rates, each computed from the first client start through the last completion. These are repeated warm measurements on one host. Each timed query forces the skip index, uses one query thread and sets `max_block_size=16`. The result is the set of sessions with at least one matching message. The runner checks every set and its cardinality against both a message scan and an independent scan of the serialized requests. It keeps individual queries and server logs private.

## Fresh measurement

Obtain the pinned Exgentic data separately. Follow the [S20 preparation](../pvldb6_append/README.md) through the Exgentic loader using a private absolute WORK path. For this comparison only Apr 21 is needed. Complete its stage with the command below. The database runner needs ClickHouse 26.10.2.103 on PATH, the Python measurement dependencies and free loopback ports 19463 and 19464. The server allocation limit is 5 GiB. The [environment receipt](../../results/pvldb9_filter/env.json) records the timing host, input hashes and package versions. Archive the working directory privately after the server stops.

```sh
umask 077
python3.11 -IB code/pvldb6_append/prepare.py --work "$WORK" --samples v2r0421
python3 -IB code/pvldb9_filter/run.py --work "$WORK" --name apr21
python3.11 -IB code/pvldb9_filter/check.py \
  --export "$WORK/processed/pvldb9_filter/apr21" --dest "$WORK/filter_aggregates"
```

The published run used a private copy-on-write clone of the stopped S12 reverse-order 16 KiB fixture. The default fresh path builds those tables from the staged Parquet files with the S12 loader. Build, cache state and timing can vary. The runner checks the selected literals against the existing public digest and session-count receipt. It creates a new private directory per name and refuses to reuse one. The public checks verify aggregates and recorded counts. Rechecking the full result sets requires the authorized inputs.
