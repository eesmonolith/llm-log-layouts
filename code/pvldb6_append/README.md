# Parent chains as a third storage layout

This comparison inserts a row for each previously unseen (session, prefix) and one terminal node number per request. Each new node links to the preceding node. Identical prefixes share their paths. If a request edits an earlier message, it branches at the first changed message. Even an unchanged suffix after that edit can need new nodes. Nodes and terminal pointers cover all retained turns. These are immutable append-only rows, with the usual physical part rewrites of MergeTree.

The other layouts store complete JSON requests or one message table plus ordered identifier lists. The test uses the same session keys, message columns, server version, codec, and full merge policy. Request timestamps and token counts are retained. The aggregate-only session/tenant map is excluded for both message representations. The JSON layout includes the tenant column. Ingest order and the number of intermediate parts can differ between representations. The test measures final bytes on disk, including indexes and metadata, and verifies query answers. It does not time the query paths.

## Check the saved results

Run from the package root with CPython 3.11. The checks do not need the public source datasets.

```sh
python3.11 -IB code/pvldb6_append/trie.py
python3.11 -IB code/pvldb6_append/report.py
```

The first command tests edits, branching, repeated identical messages, empty requests, absent values, a negative parent sentinel, and cycle rejection. The second checks the 48 receipts, ClickHouse settings and source identities, then regenerates and compares the summary and validation files. It uses the private stage hashes in the eight saved source-audit receipts. No message or query text from the source logs is included in these receipts.

## Rerun locally with authorized sources

The fresh runner requires the package's measurement dependencies, CPython 3.11, PyArrow 23.0.1, ClickHouse 26.10.2.103 on PATH, and free local ports 18647, 19647 and 19548. Obtain the pinned public sources separately following the package instructions. The steps below assume already verified downloads in the package's download layout. Set DOWNLOADS to that directory and WORK to an absolute, new private path. Keep the work tree outside the package. Staging and database scratch contain trace data and must remain private.

```sh
set -eu
umask 077
export EAB_ROOT="$WORK"
export EAB_DATA="$WORK/data"
python3.11 -IB scripts/exgentic/check_exgentic.py --downloads "$DOWNLOADS" --workdir "$WORK" --windows v2d0128 v2d0224 v2d0423 v2d0503 v2r0125 v2r0412 v2r0421
REV=$(python3.11 -IB -c 'import json; print(json.load(open("data/sources.json"))["sources"]["openhands"]["revision"])')
RUN="$DOWNLOADS/openhands/$REV/outputs/SWE-bench_Lite-test/CodeActAgent/claude-3-5-sonnet-20241022_maxiter_100_N_v2.1-no-hint"
python3.11 -IB code/eab_rev6/openhands_loader.py "$RUN" ohs21
python3.11 -IB code/pvldb6_append/prepare.py --work "$WORK"
python3.11 -IB code/pvldb6_append/run.py round_b16 --work "$WORK" --blocks 16
python3.11 -IB code/pvldb6_append/b128.py round_b128 --work "$WORK" --samples v2r0412 v2r0125 ohs21 v2r0421 v2d0503 v2d0423 v2d0224 v2d0128
python3.11 -IB code/pvldb6_append/report.py --base "$WORK/results/pvldb6_append" --write
```

The existing loaders produce the request and message Parquet files. The OpenHands loader also generates its full-request file. The preparation script generates missing Exgentic request bodies, recomputes private search literals for OH and Apr 21, and verifies their digest. The runner requires byte-identical staged Parquet inputs and compares the canonical body stream with the independent source-audit digest. A different Parquet writer can produce different file hashes even when the logical data are unchanged. Keep such a mismatch visible and check the writer version. Each fresh build has one final active part per table. The B16 runner uses a 16 GiB server allocation limit. The B128 runner combines Arrow chunks before inserting each batch and uses a 21 GiB server limit. Both use one query thread and the same 14 GB query memory limit. The 64 MiB target is an input batching threshold. The two tested Zstandard compression block sizes are 16 and 128 MiB at level 3. The server starts in temporary private storage for each cell and stops before the directory is removed. The additional comparison allows small byte differences from prior measurements because the batching and merge steps can change frame boundaries.

For every cell, the program compares all request keys and per-request SHA-256 digests against the staged canonical arrays. For the two message representations it reconstructs all the answers in memory from the stored ClickHouse rows. It also executes the session-search SQL and checks full result sets. The control strings consist of a fixed error word and a negative control on every input, plus the nine existing strings each on OH and Apr 21. A small check may use `run.py pilot --work "$WORK" --samples v2r0125 --blocks 16`. The reporting script requires the full matched matrix.
