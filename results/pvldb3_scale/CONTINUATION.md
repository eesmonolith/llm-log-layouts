# Continuation and post hoc replication plan

The first B128 typed build with 11 GiB and regular writes ended with ClickHouse 241 on insert. No latency observations were collected. The port was still busy during the second preflight. The 13 GiB plan in C uses staged input parts, resumes merges after removing the load overrides and requires successful final compaction. Its first cell, typed B128, passed. Keeping the same server for a second cell caused ClickHouse 241 during the message B128 merge, before timing. The failed build and original logs are retained. From D onward we start a new server for every cell. All accepted cells are the first comparison on a fresh process. The host, server limits, loaded representation, Q1 and Q2 code and all-days input are fixed across the six accepted comparisons.

| Purpose | Process | Layout | Setting |
| --- | --- | --- | --- |
| Primary | C | typed | B128 |
| Primary | D | messages | B128 |
| Primary | E | JSON | B128 |
| Primary | F | JSON | B16 |
| Primary | G | messages | B16 |
| Primary | H | typed | B16 |
| Replicate Q1 | I | messages | B128 |
| Replicate Q1 | J | typed | B128 |

B128 message retrieval in D was faster than typed retrieval in C. To investigate the ordering, after the six planned primary cells we will rebuild those two layouts in reverse order and rerun the same 30 Q1 targets with one warm-up per target and three repetitions. We will report the arithmetic mean, p50, p95 and count of probes with lower message mean in each build. The two new builds will not replace or be pooled with the first measurements. The supplementary query-log diagnostic aggregates the single query for typed or JSON and both client requests for messages. The two-query peak is the larger peak. Reading the logs is independent of the latency timer. In particular, CompressedReadBufferBytes counts output bytes from decompression, not disk traffic or compressed storage.
