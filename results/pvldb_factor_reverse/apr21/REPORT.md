# Apr 21 isolated filter replication

The 16 KiB filter ran first and the 256 KiB filter ran second on the same Apple M4 Pro. The original trial used the opposite order. All three representations used session sorting, B16 compression and 64 rows per granule. We matched software, machine configuration, staged data, seed, per-client assignments, target ordinals, hit counts and selected marks. Both trials reuse the same 287 sessions. See the [protocol](../../../code/pvldb_factor_reverse/README.md).

## Active parts with one filter

The earlier 16 KiB comparison used the increment from a second filter on the same table. Here the active parts contained only the target filter and the underlying data. Message totals include the reconstruction index. The 256 KiB installation used an offline copy stripped of its earlier filter.

| Representation | Filter KiB | Unindexed B | Filter and marks B | Total B | Difference from earlier total B |
|---|---:|---:|---:|---:|---:|
| JSON | 16 | 8,240,553 | 2,056,235 | 10,296,788 | 0 |
| JSON | 256 | 8,240,553 | 16,573,212 | 24,813,765 | 0 |
| Typed | 16 | 7,853,684 | 2,056,199 | 9,909,883 | 0 |
| Typed | 256 | 7,853,684 | 16,395,490 | 24,249,174 | 0 |
| Message | 16 | 6,076,482 | 11,077,260 | 17,153,742 | 0 |
| Message | 256 | 6,076,482 | 60,837,324 | 66,913,806 | 0 |

## Search and retrieval across trial orders

Values are original → reverse. The serial mean and 32-client p95 are in milliseconds. Throughput is the mean calls/s across three 32-client bursts. Each indexed search has a same-pass scan control in [PAIRED.csv](PAIRED.csv). The serial crossover is an estimate from separate Q1 and Q2 means. The same filters need not be optimal for each representation.

### 16 KiB per granule

All 2,862 timed searches and 450 timed retrievals passed the oracle. The 32-client burst reached 32 overlapping calls in 54 of 54 bursts.

Q1 serial means in ms were JSON 3.390 → 3.735, Typed 7.842 → 8.017, Message 9.302 → 9.352.

| Representation | Indexed Q2 | Serial mean ms | 32-client p95 ms | 32-client calls/s | Serial crossing, % |
|---|---|---:|---:|---:|---:|
| JSON | rare | 35.95 → 35.38 | 168.17 → 173.79 | 180.09 → 179.47 | 21.97 → 21.83 |
| JSON | medium | 232.65 → 233.92 | 1049.19 → 1008.64 | 30.95 → 31.72 | 2.98 → 2.81 |
| JSON | common | 514.41 → 517.84 | 1969.31 → 2088.17 | 16.24 → 15.84 | 1.27 → 1.19 |
| Typed | rare | 21.82 → 22.12 | 144.09 → 155.99 | 218.94 → 207.04 | 17.55 → 16.30 |
| Typed | medium | 64.85 → 66.28 | 424.01 → 419.17 | 73.86 → 75.60 | 5.60 → 4.81 |
| Typed | common | 74.14 → 74.88 | 560.90 → 522.11 | 59.81 → 61.18 | 6.70 → 5.82 |
| Message | rare | 14.96 → 15.27 | 71.29 → 77.63 | 426.87 → 409.39 | reference |
| Message | medium | 40.25 → 39.87 | 220.28 → 207.10 | 147.15 → 152.82 | reference |
| Message | common | 53.79 → 53.28 | 292.73 → 296.63 | 108.52 → 107.64 | reference |

### 256 KiB per granule

All 2,862 timed searches and 450 timed retrievals passed the oracle. The 32-client burst reached 32 overlapping calls in 54 of 54 bursts.

Q1 serial means in ms were JSON 3.505 → 3.774, Typed 7.719 → 8.164, Message 9.124 → 9.497.

| Representation | Indexed Q2 | Serial mean ms | 32-client p95 ms | 32-client calls/s | Serial crossing, % |
|---|---|---:|---:|---:|---:|
| JSON | rare | 49.65 → 51.00 | 243.78 → 228.97 | 128.64 → 135.85 | request dominates → request dominates |
| JSON | medium | 241.57 → 245.75 | 1013.69 → 994.02 | 31.18 → 32.01 | 4.22 → 4.06 |
| JSON | common | 534.95 → 530.35 | 2141.69 → 2115.75 | 15.25 → 15.45 | 1.38 → 1.40 |
| Typed | rare | 37.17 → 36.74 | 220.64 → 212.04 | 147.92 → 154.89 | request dominates → request dominates |
| Typed | medium | 73.44 → 75.13 | 455.26 → 441.18 | 70.62 → 71.85 | request dominates → request dominates |
| Typed | common | 90.71 → 91.77 | 592.40 → 566.07 | 53.19 → 55.82 | request dominates → request dominates |
| Message | rare | 85.83 → 86.53 | 362.64 → 352.20 | 90.06 → 92.33 | reference |
| Message | medium | 114.11 → 110.38 | 466.56 → 465.68 | 68.71 → 68.69 | reference |
| Message | common | 132.07 → 128.57 | 561.91 → 604.45 | 57.23 → 54.95 | reference |

## Direction of observed differences

Each entry counts the pairs that retained the same ordering under reversal. The layout comparison covers both scan and indexed Q2 for JSON and typed requests against messages. The second comparison covers all three representations and frequency classes. Small differences can change sign across trials.

| KiB | Comparison | Serial mean | 4 clients calls/s | 32 clients calls/s | 32 clients p95 |
|---|---|---:|---:|---:|---:|
| 16 | request vs message | 12/12 | 12/12 | 12/12 | 12/12 |
| 16 | index vs scan | 8/9 | 7/9 | 9/9 | 8/9 |
| 256 | request vs message | 12/12 | 12/12 | 11/12 | 11/12 |
| 256 | index vs scan | 9/9 | 9/9 | 9/9 | 9/9 |

The second trial also changed the physical installation of the smaller filter. File caches and background load can differ. Two orders on the same workload test whether the observed ordering recurs under those changes. They cannot assign a change exclusively to order, establish sustained capacity or validate a mixed-traffic threshold.
