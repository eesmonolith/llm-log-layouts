# Apr 21 matched ClickHouse control

The same Apple M4 Pro served the two layouts with B16 compression and session sorting. Each pass has 54 search conditions and three randomized rounds after verification. Every condition uses three existing substrings from the W10 selection. Each of the rare strings matches 6 of 287 sessions, each medium string 86, and the common strings 237, 237 and 239. The JSON predicate extracts candidate content in a single parse. These times apply to the SQL and 64-row granules of this control.

Each pass includes 450 timed serial retrievals and 2,862 timed Q2 searches. Results were checked against canonical bytes or the exact matching session set. An additional 150 Q1 and 54 Q2 calls warmed each pass. For all timed searches, returned row counts and selected marks match the oracle and EXPLAIN. Short homogeneous bursts use 9, 12 or 32 calls at 1, 4 or 32 clients, respectively, repeated three times. Caches for query results, query conditions and uncompressed blocks were disabled. See [protocol](../../../code/pvldb_factor/README.md) for caveats.

## Index footprint and pruning

The 256 KiB pass ran before the 16 KiB pass. The smaller filter was added separately and the earlier one was disabled for the second pass. The larger-index total includes the reconstruction index for the message layout. Separate filter charges below include marks. The second pass did not build an isolated copy without the original filter.

| Representation | Merged B before indexes | 256 KiB total B | 256 KiB filter + marks B | 16 KiB filter + marks B | Granules |
|---|---:|---:|---:|---:|---:|
| JSON | 8240553 | 24813765 | 16573212 | 2056235 | 125 |
| Typed | 7853684 | 24249174 | 16395490 | 2056199 | 125 |
| Message | 6076482 | 66913806 | 60837324 | 11077260 | 713 |

The same filter budget per granule requires more filters for the message table. See [skip fractions](../../../supplement/data/S12a_skip.csv). The smaller filter has independently measured payload and marks. The 256 KiB setting came from the earlier Tier-2 control. Neither setting was optimized per representation.

## 256 KiB per granule

Q1 serial means in ms were JSON 3.505, Typed 7.719, Message 9.124.

| Representation | Selectivity | Scan → filter, serial mean ms | Scan → filter, 4 clients calls/s | Scan → filter, 32 clients calls/s | Scan → filter, 32 clients p95 ms |
|---|---|---:|---:|---:|---:|
| JSON | rare | 87.67 → 49.65 | 40.12 → 75.39 | 66.39 → 128.64 | 471.80 → 243.78 |
| JSON | medium | 267.19 → 241.57 | 13.69 → 13.70 | 30.16 → 31.18 | 1072.69 → 1013.69 |
| JSON | common | 504.72 → 534.95 | 7.32 → 6.98 | 15.84 → 15.25 | 2058.35 → 2141.69 |
| Typed | rare | 83.01 → 37.17 | 42.16 → 96.33 | 63.63 → 147.92 | 499.61 → 220.64 |
| Typed | medium | 82.59 → 73.44 | 41.58 → 45.70 | 62.54 → 70.62 | 505.85 → 455.26 |
| Typed | common | 75.02 → 90.71 | 45.95 → 36.62 | 60.26 → 53.19 | 548.86 → 592.40 |
| Message | rare | 46.39 → 85.83 | 75.67 → 43.55 | 106.81 → 90.06 | 296.35 → 362.64 |
| Message | medium | 46.85 → 114.11 | 68.57 → 34.45 | 103.25 → 68.71 | 304.11 → 466.56 |
| Message | common | 53.28 → 132.07 | 65.86 → 28.99 | 98.95 → 57.23 | 314.17 → 561.91 |

[Cell means, p50, p95 and replicate ranges](../../../supplement/data/S12a_q2_summary.csv) · [Serial estimates](../../../supplement/data/S12a_qstar.csv) · [Verification](measured/VALIDATION.json)

## 16 KiB per granule

Q1 serial means in ms were JSON 3.390, Typed 7.842, Message 9.302.

| Representation | Selectivity | Scan → filter, serial mean ms | Scan → filter, 4 clients calls/s | Scan → filter, 32 clients calls/s | Scan → filter, 32 clients p95 ms |
|---|---|---:|---:|---:|---:|
| JSON | rare | 87.79 → 35.95 | 42.16 → 103.38 | 66.50 → 180.09 | 475.41 → 168.17 |
| JSON | medium | 247.71 → 232.65 | 13.81 → 14.15 | 28.70 → 30.95 | 1289.62 → 1049.19 |
| JSON | common | 514.32 → 514.41 | 7.34 → 7.30 | 15.50 → 16.24 | 2271.87 → 1969.31 |
| Typed | rare | 83.00 → 21.82 | 44.22 → 159.97 | 57.24 → 218.94 | 693.74 → 144.09 |
| Typed | medium | 80.16 → 64.85 | 43.28 → 50.62 | 62.74 → 73.86 | 504.93 → 424.01 |
| Typed | common | 73.88 → 74.14 | 46.70 → 46.72 | 59.38 → 59.81 | 543.97 → 560.90 |
| Message | rare | 42.93 → 14.96 | 76.70 → 240.09 | 101.73 → 426.87 | 319.95 → 71.29 |
| Message | medium | 46.89 → 40.25 | 66.52 → 88.08 | 98.36 → 147.15 | 333.23 → 220.28 |
| Message | common | 52.42 → 53.79 | 62.05 → 65.63 | 93.52 → 108.52 | 342.22 → 292.73 |

[Cell means, p50, p95 and replicate ranges](../../../supplement/data/S12b_q2_summary.csv) · [Serial estimates](../../../supplement/data/S12b_qstar.csv) · [Verification](smalltimed/VALIDATION.json)

## Scope and deviations

A preliminary local schema probe occupied the original port briefly. A busy-port check stopped the first build attempt before any benchmark calls. The new private ports are listed in the protocol. After the build the read-only free-space check was adjusted, with the original helper retained. All measured episodes completed without query or oracle errors. Index build timings are single observations, excluded from performance comparisons.

The 16 KiB follow-up was added after seeing the 256 KiB results. It uses a fresh server and its own paired scan. The two passes share logs, targets and seeds and are not independent samples. The physical settings and query paths differ from the earlier ClickHouse VM. Search-only burst rates and p95 do not predict sustained mixed-workload throughput. Serial thresholds are conditional on the measured retrieval and substring mix.
