# Counters for the nested-size retrieval test

This diagnostic replay uses the 30 targets and three nested inputs described in [S32](../pvldb31_size/README.md). The original S32 ledgers include logical bytes and rows read. They do not include decompressed bytes. We measured those counters separately by rebuilding the same nine B16 tables, repeating the retrievals and omitting all searches. This check does not re-estimate the serial search threshold.

## Verify the retrieval replay in S34

Run from the repository root with Python 3.11. These checks work offline without ClickHouse or raw logs.

~~~sh
python3.11 -IB code/pvldb32_reads/check_reads.py
python3.11 -IB code/pvldb32_reads/contrast.py
python3.11 -IB code/pvldb32_reads/table9b.py
~~~

The last command prints the three rows in [S34](../../supplement/SUPPLEMENT.md#s34-retrieval-costs-by-log-size) and checks them against the [LaTeX rows](../../paper_pvldb/tables/v32_retrieval.tex). The public statement files omit the unused `result_bytes` column. The visit and completion hashes cover these exported files. Local measurements retain the original counter schema and must stay private.

## Repeat the retrievals

Follow [S32](../pvldb31_size/README.md#measure-a-new-run) to stage the public input in a fresh private workspace using [prepare_scale.py](../../scripts/prepare_scale.py). After staging, copy the entire [saved S32 reference directory](../../results/pvldb31_size/) from the release into the workspace under `results/pvldb31_size`. The preparation script copies the code but omits these reference files. Run the measurement commands below from the workspace root. Use the S32 host, software and disk requirements and available loopback ports 19972–19989. The output folders processed/pvldb32_reads and results/pvldb32_reads must be absent or empty.

~~~sh
python -Bu code/pvldb32_reads/rebuild.py
python -Bu code/pvldb32_reads/probe.py
python -IB code/pvldb32_reads/check_reads.py --create
python -IB code/pvldb32_reads/frames.py
python -IB code/pvldb32_reads/contrast.py --create
~~~

The first two commands require ClickHouse, local input data and the Python measurement environment. The third command verifies the order, number of calls, byte-equivalence flags, part counts and correspondence with S32. Run it without --create to compare existing aggregate tables against the statement ledgers. The fourth inspects compressed data file headers in the private tables. The last command summarizes client-side SQL time differences and checks per-statement event stability after warm-up. Omit --create when checking an existing contrast table. Keep input values, SQL, query logs, database files and client data in the private workspace.

The replay alternates layouts while preserving the retrieval order in each S32 round. Each visit warms up twice, then measures six paired rounds. The second visit per size uses the opposite size order. Retrieval time includes client reconstruction. Separate SQL times run from the Python client's query call until its result rows are materialized. For messages we time the request index followed by the message body. The difference between the total and the SQL times includes client processing. The measured calls do not include the final byte-for-byte comparison with the expected request.

In system.query_log we sum the events for completed statements per retrieval. CompressedReadBufferBytes counts decompressed output. CompressedReadBufferBlocks counts compressed blocks read. ReadCompressedBytes counts compressed input and differs from disk traffic. The average output bytes per block use the ratio of the two sums. Data size, table boundaries, session mix and the sets of blocks read can change together. These observations locate extra time within the retrieval but cannot isolate the cost of decompression.


The [summary](../../results/pvldb32_reads/summary.csv) and [visits](../../results/pvldb32_reads/visits.csv) omit warm-ups. In the typ and msg rows, mean_ms includes reconstruction and mean_sql_client_ms sums the SQL times. In the index and body rows both time columns refer to a single SQL call. The [S32 comparison](../../results/pvldb32_reads/checks.csv) includes warm-ups. Its final column counts stable retrieval totals per target and layout among 60 combinations at each size. In [contrast.csv](../../results/pvldb32_reads/contrast.csv), stability refers to 90 target and statement pairs per size after warm-up. It also checks compressed input. The [frame summary](../../results/pvldb32_reads/frames.csv) describes data streams on disk and differs from the blocks fetched by a particular retrieval.
