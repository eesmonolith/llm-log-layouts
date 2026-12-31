# Session histories, serial estimates and accounting checks (S28)

Run python3.11 -IB code/pvldb10_checks/check.py from the repository root. Only the standard library is needed. The script verifies totals, changes across rounds, the three-layout decision boundaries and both mixed-query comparisons. It checks the published CSV files against stored observations.

## Inputs without recorded responses

To reproduce [the counts](../../results/pvldb10_checks/inputs.csv), use the public downloads, local stages and Python dependencies in the [S27 guide](../pvldb9_daily/README.md). With EXG set to the directory containing the nine pinned data/train shards, run the command below in a private workspace. The output file must be new.

~~~sh
python3.11 -IB code/pvldb10_checks/inputs.py --source "$EXG" --work "$WORK" --out "$WORK/inputs.csv"
cmp "$WORK/inputs.csv" results/pvldb10_checks/inputs.csv
~~~

The loader verifies source and stage digests, associates successful spans in stable end-time order and reads the number of output messages directly from each span. For OH, the synthetic request boundary follows a maximal run of assistant events. The input omits that entire run. Each of the 83,279 retained calls had one such output. Keep all earlier turns, system messages and tool definitions. The comparison uses every canonical field. A transition fails if the full prior array is no longer an exact prefix, including truncations. We count a session once if any transition fails. Sessions with one call remain in the denominator. The test cannot distinguish a change in content from a change in serialization.

## Accounting

[Round estimates](../../results/pvldb10_checks/rounds.csv) use only rounds 1–3 of the cache test. Round zero was warm-up. Each estimate uses 30 retrieval times and one search per layout for a given string. Computing the crossing from pooled means differs from averaging three individual crossings. In the [queue diagnostic](../../results/pvldb10_checks/queue.csv), positions start at one. We divide four by mean call latency in seconds. This removes time outside the calls, including scheduling, verification and the idle tail. It cannot recreate a steady stream. [Loading times](../../results/pvldb10_checks/loads.csv) sum insertion and final merging for every table in a layout. Preparation includes message identification and precedes timing.
