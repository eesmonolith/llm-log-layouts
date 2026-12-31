# 30 GB B16 cache and concurrency check

On 2026-12-28 the local run compared one new merged build of each layout. Both use a session key, session-order loading and ZSTD(3, 24) with 16 MiB blocks. The hosted input contains 9,078 sessions and 206,915 canonical logged calls over 21 UTC dates. These dates overlap the daily samples. The Exgentic v2 loader uses UTC span completion times and joins the recorded inputs and outputs. Query dispatch follows a synthetic benchmark schedule.

## Integrity and build discrepancy

The original build script exited with an assertion after both layouts loaded. No database errors occurred, and each table had one active part. The message table's uncompressed part statistic exceeded the previous B16 value by 576 B. The table occupied 161 B less on disk. The physical cause remains unresolved.

| Table | Rows | Earlier disk B | Current disk B | Current RowBinary B |
|---|---:|---:|---:|---:|
| Typed requests | 206,915 | 231,748,843 | 231,748,843 | 27,004,235,662 |
| Messages | 914,671 | 142,500,255 | 142,500,094 | 2,442,504,249 |
| Request index | 206,915 | 1,997,699 | 1,997,699 | 45,939,203 |

Before measurement, the full sorted RowBinary stream of each table matched the corresponding staged insertion stream byte for byte. After timing, the source check reread the nine pinned Parquet files with the same v2 loader. It compared each canonical logged call with its reconstruction from each verified representation, independently decoding the typed fields. All 29,996,366,328 canonical bytes matched across 9,256,975 ordered message occurrences. This check concerns these two new B16 layouts. It does not validate every call of the earlier six layouts or claim fidelity to provider wire traffic. The 30 timed probes also matched the canonical bytes. The five search results matched complete session ID sets independently recomputed from source.

## Serial measurements

The 30 probes use the same sampled requests as the all-days experiment. Retrieval includes client-side reconstruction and serialization. The message layout reads the request index and then gathers messages. Search returns distinct sessions with a case-sensitive substring in message content. It uses six threads at most, max_block_size 256 and no skip indexes. The original April candidates hit 12, 99, 83, 3,095, 3,549, 3,357, 8,194, 6,255 and 6,058 sessions. Of the three April low-frequency literals, one hit 1–3% on the full trace. To fill the two remaining slots, the script counted session occurrences of whole ASCII words of length 6–14, shortlisted twelve candidates nearest 2%, then selected the two eligible exact substrings closest to 2%. The middle control was closest to 30% among the April middle group. The high control was the first high-frequency literal. Frequency groups contain different words and do not isolate a causal effect of selectivity.

After 70 warm-up calls, three shuffled rounds measured each layout and target with cold then warm pages. Preparation and result validation occurred outside each client timer. A cold trial cleared the private server mark cache and invalidated only active part files of the queried layout. A warm trial touched each file page immediately after its paired cold query. All 210 cold trials had zero resident target pages before dispatch and positive mark misses. All 210 warm trials had full page residency and zero mark misses. Device caches and other metadata remained uncontrolled. Query-result, condition and uncompressed caches were disabled.

| Operation | Observations per layout and state | Cold typed ms | Cold messages ms | Warm typed ms | Warm messages ms |
|---|---:|---:|---:|---:|---:|
| Retrieve | 90 | 31.45 | 39.58 | 27.90 | 33.27 |
| Search 99, 182 and 184 sessions | 9 | 699.33 | 142.82 | 669.63 | 117.65 |
| Search 3,095 sessions | 3 | 804.43 | 153.86 | 650.80 | 132.39 |
| Search 8,194 sessions | 3 | 1,110.85 | 158.59 | 869.78 | 140.51 |

These are arithmetic means. The three low-frequency strings have equal weight. The single high-frequency control differs from the earlier benchmark's three-string average.

## Concurrent searches

Each warm burst launched one search per client for a single literal with one thread per query and max_block_size 256. The four clients issued one warm-up burst per layout and literal. Each measured configuration ran three times. All 12 four-client groups overlapped at both the client and database. Each group rate divides its call count by elapsed time from the earliest client start to the last response. The mean and sample standard deviation describe three group rates in calls per second. These short synchronized bursts establish neither sustained throughput nor a mixed-load break-even point.

| Matching sessions | Clients | Typed | Messages |
|---|---:|---:|---:|
| 99 | 1 | 0.414 ± 0.008 | 2.303 ± 0.055 |
| 99 | 4 | 1.444 ± 0.014 | 8.849 ± 0.283 |
| 8,194 | 1 | 0.427 ± 0.016 | 1.880 ± 0.021 |
| 8,194 | 4 | 1.264 ± 0.066 | 6.905 ± 0.170 |

## Evidence

The stage manifest, `build/protocol.json`, two build ledgers, `stream/complete.json`, `source.json` and `oracle.json` hold the source pins, physical observations, checks and aggregate targets. The `timed` directory contains the raw observation ledgers, seed, settings and query profiles. The final profile includes the serial checkpoint. Do not concatenate the two files. The `report` directory contains the serial and burst summaries plus a validation manifest. Summaries use the median, nearest-rank p95 and sample standard deviation. With three repetitions the p95 equals the maximum. The query ledger covers 776 SQL statements including 86 warm-up calls. After verification the private database was stopped and its regenerable physical tables were removed. Input stages, logs and result ledgers remain available locally. See `code/pvldb6_scale/README.md` for audit and replay commands.
