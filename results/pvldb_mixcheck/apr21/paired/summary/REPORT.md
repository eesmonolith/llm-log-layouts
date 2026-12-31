# Apr 21 rare-search mixes

The [plan](../../PLAN.md) fixed seven search shares around the earlier 17.55% serial estimate. This run used only the 16 KiB index on the session-sorted B16 tables. Each rare string matched six of 287 sessions. The client checked 106 warm-ups, 354 serial calls and 20,160 calls in 126 bursts (14,184 retrievals and 5,976 searches). All calls passed. The server query log was disabled to avoid recording query text and targets. EXPLAIN showed the intended filter for both layouts on all three strings.

## Serial prediction before the bursts

Entries give mean latency in ms and the search share at which the two weighted means agree.

| Round | Typed Q1 | Message Q1 | Typed Q2 | Message Q2 | Crossing |
|---|---:|---:|---:|---:|---:|
| 1 | 8.250 | 9.120 | 21.688 | 15.235 | 11.88% |
| 2 | 7.930 | 9.299 | 21.822 | 15.174 | 17.08% |
| 3 | 8.062 | 9.137 | 21.923 | 15.018 | 13.46% |
| pooled | 8.081 | 9.185 | 21.811 | 15.142 | 14.21% |

## Paired finite bursts

Ratios divide message throughput by typed throughput within each round. Above 1 favors messages. The mean and sample SD describe three paired ratios. Agreement counts compare individual pair winners with the same-server pooled serial prediction. The p95 entries pool the 480 calls in each layout and cell and use the nearest rank.

| Clients | Search % | Ratios in round order | Mean ± SD | Message wins | Agreement | Calls/s typed, msg | p95 ms typed, msg |
|---:|---:|---|---|---:|---:|---|---|
| 1 | 0 | 0.796, 0.854, 0.842 | 0.831 ± 0.030 | 0/3 | 3/3 | 126.80, 105.34 | 9.72, 11.26 |
| 1 | 5 | 0.898, 0.889, 0.894 | 0.894 ± 0.005 | 0/3 | 3/3 | 117.41, 104.91 | 10.66, 13.88 |
| 1 | 10 | 0.950, 0.895, 0.929 | 0.925 ± 0.028 | 0/3 | 3/3 | 107.88, 99.73 | 22.27, 15.69 |
| 1 | 17.5 | 1.002, 1.044, 0.999 | 1.015 ± 0.025 | 2/3 | 2/3 | 95.34, 96.75 | 23.24, 15.73 |
| 1 | 25 | 1.065, 1.041, 1.064 | 1.056 ± 0.014 | 3/3 | 3/3 | 87.75, 92.71 | 23.16, 15.87 |
| 1 | 50 | 1.187, 1.225, 1.208 | 1.207 ± 0.019 | 3/3 | 3/3 | 65.62, 79.17 | 23.81, 16.23 |
| 1 | 100 | 1.436, 1.425, 1.435 | 1.432 ± 0.006 | 3/3 | 3/3 | 45.86, 65.66 | 23.70, 16.24 |
| 4 | 0 | 0.759, 0.786, 0.842 | 0.796 ± 0.042 | 0/3 | 3/3 | 420.93, 334.99 | 12.21, 14.86 |
| 4 | 5 | 0.918, 0.889, 0.858 | 0.888 ± 0.030 | 0/3 | 3/3 | 378.73, 336.21 | 20.41, 15.86 |
| 4 | 10 | 0.987, 0.915, 0.920 | 0.941 ± 0.040 | 0/3 | 3/3 | 373.84, 351.65 | 23.74, 15.84 |
| 4 | 17.5 | 1.011, 1.048, 1.036 | 1.031 ± 0.019 | 3/3 | 3/3 | 321.14, 331.23 | 25.07, 16.45 |
| 4 | 25 | 1.182, 1.156, 1.059 | 1.132 ± 0.065 | 3/3 | 3/3 | 284.94, 322.12 | 25.64, 16.91 |
| 4 | 50 | 1.218, 1.274, 1.284 | 1.259 ± 0.036 | 3/3 | 3/3 | 236.77, 297.96 | 26.20, 17.04 |
| 4 | 100 | 1.536, 1.519, 1.562 | 1.539 ± 0.022 | 3/3 | 3/3 | 160.47, 246.92 | 27.84, 17.74 |
| 32 | 0 | 0.701, 0.771, 0.686 | 0.719 ± 0.045 | 0/3 | 3/3 | 717.40, 514.35 | 69.93, 84.25 |
| 32 | 5 | 0.733, 0.827, 0.819 | 0.793 ± 0.052 | 0/3 | 3/3 | 676.36, 534.71 | 72.71, 82.51 |
| 32 | 10 | 0.924, 0.834, 0.819 | 0.859 ± 0.057 | 0/3 | 3/3 | 634.38, 543.67 | 77.04, 81.50 |
| 32 | 17.5 | 0.977, 0.858, 0.911 | 0.915 ± 0.059 | 0/3 | 0/3 | 561.94, 514.03 | 93.89, 90.45 |
| 32 | 25 | 0.978, 1.042, 1.160 | 1.060 ± 0.093 | 2/3 | 2/3 | 508.66, 537.68 | 99.68, 86.26 |
| 32 | 50 | 1.380, 1.347, 1.294 | 1.341 ± 0.043 | 3/3 | 3/3 | 380.81, 509.96 | 137.88, 96.19 |
| 32 | 100 | 1.956, 2.061, 1.895 | 1.971 ± 0.084 | 3/3 | 3/3 | 230.10, 453.16 | 232.14, 108.49 |

## Grid reversals and uncertainty

Each interval links adjacent tested shares where the faster layout changed. T denotes typed and M denotes message. The last column uses the mean of paired throughput ratios. An interval is descriptive and does not locate an exact crossing.

| Clients | Round 1 | Round 2 | Round 3 | By mean ratio |
|---:|---|---|---|---|
| 1 | T→M 10–17.5% | T→M 10–17.5% | T→M 17.5–25% | T→M 10–17.5% |
| 4 | T→M 10–17.5% | T→M 10–17.5% | T→M 10–17.5% | T→M 10–17.5% |
| 32 | T→M 25–50% | T→M 17.5–25% | T→M 17.5–25% | T→M 17.5–25% |

- At 1 client, 20/21 pairs followed the new serial prediction and 19/21 followed the earlier one. The mean number of calls in flight ranged from 1.00 to 1.00 across cells and layouts. Winners varied across rounds at 17.5%.
- At 4 clients, 21/21 pairs followed the new serial prediction and 18/21 followed the earlier one. The mean number of calls in flight ranged from 3.53 to 3.96 across cells and layouts. Each grid point had a unanimous winner.
- At 32 clients, 17/21 pairs followed the new serial prediction and 20/21 followed the earlier one. The mean number of calls in flight ranged from 27.10 to 28.89 across cells and layouts. Winners varied across rounds at 25%.

Each synthetic burst contained 160 calls. The 32-client bursts gave each worker five calls. Dispatch, client reconstruction, checks between requests and the final drain affect throughput. The three rounds reuse one sample, server and machine. The ranges and SD describe those repeats. These data cannot establish sustained capacity, a confidence interval or a general rule for other workloads.

See [validation](VALIDATION.json), [serial estimates](../../../../../supplement/data/S13_serial.csv), [burst timings](../../../../../supplement/data/S13_bursts.csv), [pairs](../../../../../supplement/data/S13_paired.csv), [ratios](../../../../../supplement/data/S13_ratios.csv) and [layout statistics](../../../../../supplement/data/S13_layouts.csv).
