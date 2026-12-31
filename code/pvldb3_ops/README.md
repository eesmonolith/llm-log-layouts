# Request-level search and cache controls

The Apr 21 public Exgentic stage uses the recorded span end time in UTC for load order. These times do not measure arrival at a model provider. Inputs and harness versions are pinned in the build and timing env.json files. Use the original rev10 loader dependencies and the ClickHouse 26.10.2.103 macOS binary on an isolated timing slot. The page protocol uses Darwin system calls. Choose fresh build and timing names with no competing jobs or port users.

```
umask 077
PY=processed/pvldb_final_exp2/venv/bin/python
"$PY" -B code/pvldb3_ops/base.py apr21
"$PY" -B code/pvldb3_ops/run.py apr21 trial2
"$PY" -B code/pvldb3_ops/report.py apr21 trial2
```

The server binds loopback ports 19368/19369 during the build. Timing uses 19370/19371 to avoid conflicting with recently closed sockets. OPS_PORTS overrides timing ports with a comma-separated HTTP and TCP pair. Staged data and database files stay under processed/. The project artifact has separate licensing and privacy checks.

The common build uses ClickHouse MergeTree with session ordering, 64 rows per granule and Zstandard level 3 with 16 MiB blocks and window (B16). Each table has one active part after OPTIMIZE FINAL. We used no skipping filters. One loopback HTTP client used one query thread with max_block_size 16. Timings include transfer and reconstruction up to the complete byte array or list of identifiers. Validation, preparation of the cache state, and summary calculations fall outside each timed call.

We retained the 50 original Apr 21 retrieval probes. The JSON path returns the stored request. The typed path serializes the returned tuples on the client or uses an SQL expression to produce canonical JSON. Client retrieval on the message layout first fetches its ordered index and then requests the referenced messages. The single-query SQL counterpart joins each request position to a message, applies canonical escaping, sorts the results by position and assembles the array. Each output must equal the canonical request bytes.

Case-sensitive substring search examines the content field of each message. We used Error and the first pinned rare literal from the W10 manifest. A call is a unique pair of session and turn. The message query groups matching ordinals per session and tests for any overlap with each request's ordered index. SQL returns identifiers for every matching call or distinct sessions, including calls that carried an earlier matching message. These counts cannot establish which calls generated errors. The oracle scans the canonical JSON arrays outside ClickHouse and compares complete sets and cardinalities for every query.

After checking all targets in an excluded warm-up, we shuffled layout, operation and target triplets for each of three rounds. Every triplet ran first cold and then warm. For the cold run we dropped this private server's mark cache and evicted the active part files of the current layout using msync(MS_SYNC | MS_INVALIDATE) on read-only shared mappings. Before the warm run we touched every page of those files. We verified the resident count with mincore immediately before each timed call and again after it. Query result, condition and uncompressed caches were disabled throughout. Metadata outside those files, device caches and the server process could remain warm. The fixed order permits temporal effects. The workload ran on a shared desktop and excluded concurrent project performance tests. Latencies pool observations within each condition. The nearest-rank 95th percentile for three searches is the maximum.

Run `python3 -IB code/pvldb3_ops/check.py apr21 trial2` from the project root to check statement-level mark hits and misses, input hashes and summary statistics. Compare its output with the saved CACHE_CHECK.json. The first launcher attempt used the recently closed build port. The bind check returned errno 48 before any query. Its environment and driver survive in trial1. All observations come from trial2.
