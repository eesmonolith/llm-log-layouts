# S32. Serial retrieval and search at three log sizes

## Recalculate the summaries

Run from the repository root.

~~~sh
python3.11 -IB code/pvldb31_size/verify_size.py
~~~

The offline check verifies input, build, schedule and call-ledger identities, counts, target indices, execution order, positive timings, residency counters, statement counts and saved answer-verification flags. It reproduces the [pooled comparison](../../results/pvldb31_size/summary.csv), [per-visit means](../../results/pvldb31_size/visits.csv), [round diagnostics](../../results/pvldb31_size/rounds.csv) and [call-level latency statistics](../../results/pvldb31_size/latency.csv). Only a fresh measurement directly checks the query answers against private local reference data.

## Design

We used the same Exgentic stage, search string C1 and 30 retrieval targets as [S30](../pvldb10_scale/README.md). The recorded time of each call is its span completion time. The full input spans 21 UTC dates. We first included the 30 sessions containing the targets. Starting with the remaining sessions sorted by session ID, we shuffled them using Python's random generator with seed 20261231. We added whole sessions from the end until the cumulative size of the canonical requests reached 3 GB and then 10 GB. The final size includes all sessions. The [subsets](../../results/pvldb31_size/input.csv) are nested, share the probe sessions, and have different content and result counts. They provide a sensitivity check within one input. They cannot determine an effect of size alone or predict a production threshold.

For each size we loaded the sessions in ID order into separate B16 tables for typed requests and for messages plus their request index. ClickHouse merged each table into [one active part](../../results/pvldb31_size/parts.csv). Both formats used the same 16 MiB compression block and window at Zstandard level 3. Searches used a single client, six threads, a 256-row processing target, no skipping filter and no result cache. Retrieval used the automatic thread cap of 12. Each timed retrieval included client assembly. We stopped the clock before comparing the reconstructed request with the canonical bytes. Each C1 query had to return the matching set of session identifiers without duplicates.

To reduce sensitivity to a time trend, we visited the sizes in increasing and then decreasing order. Each visit started a new local server on the same merged files. We alternated the layout order each round. A round on each layout comprised 30 lookups in the same shuffled order and one C1 search. We touched the active part files and verified page residency before and after each layout block. Both warm-up rounds checked every answer before the six measured rounds. The operating system swap counters cover the entire host.

For each size we first pooled the measured times across visits. Let a be the mean extra retrieval time for messages relative to typed requests and b the mean time saved per search. Where both are positive, the estimated search share at equal mean serial time is 100a/(a+b) percent. An empty round estimate denotes no such crossover in that round. Each latency row shows the mean and sample standard deviation of round means, with the median and nearest-rank p95 over individual calls. The search p95 uses only 12 calls. Logical bytes read come from ClickHouse query logs and include both statements where retrieval requires two queries. They do not measure physical disk traffic.

## Measure a new run

Use the repository's measurement dependencies and [scale preparation](../../scripts/prepare_scale.py) to create a new private workspace on macOS. Only load stages produced locally from verified inputs. The [environment record](../../results/pvldb31_size/design.json) describes historical versions for attribution. Use the updated dependency pins in the repository for new installations. The timed driver reads staged messages and calls a local server. Use the same 12-core configuration and ClickHouse version. Leave at least 10 GiB free after staging, with no ClickHouse process and ports 19950–19955 and 19960–19971 unused. In the new workspace, both results/pvldb31_size and processed/pvldb31_size must be absent or empty.

~~~sh
python -Bu code/pvldb31_size/load_size.py
python -Bu code/pvldb31_size/measure_size.py
python -IB code/pvldb31_size/verify_size.py --create
~~~

The timing driver requires three seconds without swap-ins or swap-outs after warm-up. It aborts if that fails within twenty attempts, or if system swap-outs within a visit reach 256 MiB. Retain unsuccessful attempts separately. The main estimates use every complete timed round. [Quiet pairs](../../results/pvldb31_size/quiet.csv) restrict to rounds with no change in either swap counter. Do not distribute the private workspace, which contains input data, active tables and database logs.
