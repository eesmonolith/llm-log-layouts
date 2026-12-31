# Mixed calls and build costs on 21 Exgentic dates

This experiment is a new B16 build of the two S19 layouts. The 30 GB is the sum of canonical body sizes before compression (29,996,366,328 bytes from 206,915 requests in 9,078 sessions). These are the same sessions used in S15 and S19. Dates are UTC. The Exgentic v2 timestamps represent call completion. The build loads in session order and the replay uses synthetic query sequences.

## Check the published measurements

From the package root, with Python 3.11 and the standard library, run

```sh
python3.11 -IB code/pvldb9_scale/check.py
```

The checker uses the [build ledger](../../results/pvldb9_scale/build/wall.csv), [replay runs](../../results/pvldb9_scale/mix/runs.csv) and [timing rows](../../results/pvldb9_scale/mix/calls.csv). Each timing row records the relative test probe number (−1 for search), local client, monotonic times and verification status. The checker reconstructs the scheduled lists, pairs the two layouts and recalculates [throughput](../../results/pvldb9_scale/summary.csv) and [operation latency](../../results/pvldb9_scale/latency.csv). Fresh query verification requires a local stage.

## Repeat on private stages

Follow the [S19 requirements](../pvldb6_scale/README.md) and the 30 GB preparation instructions in the [package guide](../../README.md) through the `scripts/prepare_scale.py` step. This copies the necessary code to a new private workspace outside the repository. Only use trusted stages generated locally. The measured host used a 12-core Apple M4 Pro, 24 GiB memory, macOS 26.5.1 and ClickHouse 26.10.2.103. The local server cap was 13 GiB with one merge worker. Keep at least 6 GiB of free disk after staging to allow for temporary parts and swap. Use a quiet machine with ports 19728–19731 free and no other ClickHouse process. From the fresh private workspace, using the S19 environment with assertions enabled, run

```sh
python -Bu code/pvldb9_scale/build.py
python -Bu code/pvldb9_scale/mix.py
python -IB code/pvldb9_scale/check.py --create
```

Keep the entire processed directory private. The workspace must have no existing experiment output under `processed/pvldb9_scale` or `results/pvldb9_scale`. The build reads the same stage as S19. It checks the stage and pattern hashes, creates the typed layout first and the message layout second, and requires a single merged part per table. The row counts, sizes and timing phases are in the [typed](../../results/pvldb9_scale/build/typ16/sizes.csv) and [message](../../results/pvldb9_scale/build/msg16/sizes.csv) receipts.

## What was timed

Each layout had one new build. Wall time includes table creation, reading and converting staged records, local transport, insertion, final merging, count checks and schema capture. It excludes preparation of the input stage, starting the server and estimating the query mix. The message timer includes both the message table and the ordered request index. The new measured times were 74.65 s for typed requests and 18.56 s for messages. The load order was fixed. These are observations for this driver and machine, not a throughput limit.

A fresh server opened the merged tables. For each layout we warmed and checked all 30 S15 targets and C1 before measuring. The search used a six-thread limit, a processing batch target of 256 rows, and no skipping filter. The S19 dedicated concurrent search used a one-thread limit. The new six-thread limit matches the serial search setting. Four closed-loop clients in one Python process drew work from a shared queue. Retrieval includes Python serialization or reassembly. After every call we checked the canonical bytes or all 8,194 matching sessions against the staged answers. Per-call timing ends before verification. Burst throughput includes the intervening checks and spans first dispatch to last reply.

Each 200-call list contains 1, 2 or 4 C1 searches. A seeded shuffle gives both layouts the same list, with nested search positions across the three shares. Each of three rounds reshuffles the probes and share order. The layout tested first alternates across pairs. Standard deviations refer to three run means in queries per second. Per-operation latency pools the three bursts and uses the median and nearest-rank p95. At most 12 searches contribute to each search latency cell, so tail estimates have limited resolution.

At 0.5% searches, throughput ranges overlap and counting only call time changes the ranking in individual rounds (Supplement S28). The results leave the faster layout unclear. At 1% and 2% the message layout led in every pair. These short replays do not identify a concurrent crossing or establish a service traffic distribution. Free disk space fell during the run and host paging was uncontrolled. No timed call failed or mismatched. The full source-to-stage validation belongs to S19. This run independently checks the selected answers and the sizes of the loaded tables.
