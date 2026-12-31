# Accounting for the session-to-tenant table

The request layout stores a tenant key in every row. The two main queries on shared messages do not consult this key. This sensitivity check adds a separate table to the message layout so that the tenant of every request can also be recovered. The staged tenant keys are proxies derived by the loaders from a session prefix in Exgentic and the evaluation run name in OpenHands. Their cardinality and lengths can differ from those of customer identifiers in production.

For each of the eight samples, the script reads the session and tenant columns of the staged sessions and requests. Every session occurs once in the map. Each of the 83,279 requests must have the tenant specified by its session. The script uses the session table schema from code/eab/systems/ch.py and applies B128 to both columns. One Arrow insert followed by OPTIMIZE FINAL leaves a single active Compact part. Each build reads back every pair and checks it against the staged map. The reported size is system.parts.bytes_on_disk including the index and metadata. One warm-up and three further builds per sample yielded identical sizes for the three measured builds. No latency was measured.

The [summary](../../results/pvldb7_map/summary.csv) subtracts the measured table size from each original B128 saving in S1. All eight savings remain positive. On Jan 25 the table occupied 1,621 B for 52 sessions, reducing the saving from 68,570 to 66,949 B. Across samples the adjusted saving was 10.4–38.5% of the matched request table. This is an additive storage check. It does not alter the original measurements of the two main layouts.

## Offline checks

From the public package root with CPython 3.11 and assertions enabled, run

```sh
python3.11 -IB code/pvldb7_map/check.py
```

The checker reads the aggregate receipt and verifies the counts against the existing eight-sample prefix-tree comparison. It uses the original S1 byte totals as the baseline. A second check reads two existing pairs in results/eab/rev10/e7. No new database execution is needed.

## Fresh measurement

Prepare the private inputs following the [staging steps](../pvldb6_append/README.md) through prepare.py. Use the same ClickHouse 26.10.2.103 executable and PyArrow 23.0.1. The dedicated temporary server needs free loopback ports 18747, 19747 and 19548. Use a fresh private output directory.

```sh
set -eu
umask 077
mkdir "$WORK/map"
python3.11 -IB code/pvldb7_map/measure.py --data "$WORK/processed/eab" --output "$WORK/map/measured.json"
python3.11 -IB code/pvldb7_map/check.py --base "$WORK/map" --write
```

## Existing trajectory replays

The [replay check](../../results/pvldb7_map/replay.csv) selects the bulk load, session key, W27 window and final state from slots 0 and 2. Each pair uses Zstandard level 3 and 128 MiB blocks and windows. The original request and message layouts saved in the E7 files exclude a separate map for messages. Relative to the request layout, shared messages saved 25.4% on the SWE-agent replay and 28.7% on the SWE-rebench replay. Both replays use approximately 3 GB of requests constructed from public trajectories and loaded one session at a time. These are secondary storage checks. They provide no information about the arrival times, cache behavior or retention decisions of deployed services. They are excluded from the eight-sample range.
