# Which copy instructions can be paired?

## Checking the published results

Run from the repository root with CPython 3.11 and assertions enabled.

```sh
python3.11 -IB code/pvldb10_sequence/check.py
```

The checker compares the [event groups](../../results/pvldb10_sequence/groups.csv) with [the S18 totals](../../results/pvldb6_sequence/SUMMARY.csv), the [per-sample summary](../../results/pvldb10_sequence/summary.csv), S10 level 3 and the S23 replacement of Jan 25. It checks the stored frame digests against the [independent S18 replay](../../results/pvldb6_sequence/REPLAY.json). It also compares the four [replay measurements](../../results/pvldb10_sequence/replays.json) with the corresponding historical session-order B128 table sizes. Checking saved aggregates requires the Python standard library alone. Reconstructing the event groups from source data requires private, locally prepared stages.

## What we can match

The 512 MiB window controls in S18 use one Zstandard 1.5.7 frame per request body stream, level 3 with long-distance matching. Wide retains all message occurrences and First keeps the first occurrence of each message identifier in its session. These names refer to two streams in the offline comparison. ClickHouse part types play no role in their comparison. Our restored streams must match the two S18 input digests and all measured section totals.

We built a deletion map while reconstructing the two arrays for each call. The map keeps both brackets and retains a comma with a surviving message only if another surviving message precedes it in that array. Each kept byte therefore has one known position in First. Matching by text alone would conflate identical copies. The diagnostic uses the output coordinates of every decoded sequence, including its preceding literals and copied bytes. To count a pair, the entire output span must survive contiguously and a First instruction must emit exactly the mapped span with the same literal length and match length. Spans can cross message or request boundaries. This is an operational definition of a pair. The encoder can choose a new source even for a paired destination.

We count eight disjoint groups across the two streams.

| Group | Interpretation |
|---|---|
| omitted | Every byte emitted by this Wide instruction was deleted. |
| mixed | Only part of the output survived. |
| other_before | All output survived, but First used different sequence boundaries or a different split between literals and copied bytes. |
| other_after | A First instruction with no paired Wide instruction. |
| same_source_before and same_source_after | Paired instructions for which the earlier source span also survives and maps to the source used by First. |
| other_source_before and other_source_after | Paired instructions for which that source test fails. |

The map has an exhaustive toy interval test and a synthetic test of deleted, mixed, paired and resegmented instructions. The decoder compares each copy with the corresponding source bytes. The sum of the five Wide groups must reproduce Wide and the sum of the three First groups must reproduce First, including counts of sequences, matched bytes and each kind of extra bit.

## Accounting for shared coding

Offset, literal-length and match-length extra bits are read directly from each instruction. We track them separately from the shared entropy coding states, table descriptions, section headers and padding. Two paired instructions have identical length fields. Their extra bits can differ only in the offset field, including changes in the use of repeat offsets.

Let E be a group's total number of extra bits. The decrease in sequence-section bits equals

```
  E(omitted) + E(mixed)
+ E(other_before) - E(other_after)
+ E(same_source_before) - E(same_source_after)
+ E(other_source_before) - E(other_source_after)
+ shared bits in Wide - shared bits in First.
```

The paired contribution is the sum of the two paired differences. In the summary, paired_delta_pct_of_section divides this by the net decrease in sequence-section bits. The denominator of paired_delta_pct_of_offset is just the net decrease in offset extra bits. The numerator counts decreases minus increases. The quantities fewer, same and more refer to paired destinations requiring fewer, equal or more offset extra bits in First. The per-event means exclude shared bits. None of these measurements assigns a total code length to an individual instruction. The previous symmetric decomposition into event count and average cost describes the same total and also reflects the changing population of instructions.

## Replay controls

The [replay comparison](../../results/pvldb10_sequence/replay_comparison.csv) tests whether the sign of reduced sequence-section bytes minus stored index bytes agrees with the measured sign of total B128 storage savings. We used WildChat dialogue, generated ToolBench trajectories, an OpenHands subset and a separate single-turn control. The same level-3 one-frame procedure measures sequence-section bytes for each replay. Each restored request is checked against its staged full body. Actual index and total storage are the final merged ClickHouse measurements at session order, B128_W128 in each cohort's cells_parts.csv. The diagnostic combines a 512 MiB window for request bodies with an index measured under B128. It omits representation changes, literal sections, frame boundaries and metadata, so it cannot predict the magnitude of total savings. These checks reuse workloads whose storage outcomes were already known.

## Recounting with local data

Use the eight input stages described in the [S18 instructions](../pvldb6_sequence/README.md) for the original samples. The second command also requires the four main replay directories from the [cohort preparation script](../eab_rev14/stage_cohorts.py) with each STAGE.json and the associated Parquet files. Complete local staging of the replays is a separate prerequisite. Consult [the data access notes](../../DATA_LICENSES.md) before obtaining any inputs.

Use a C++17 compiler and the static libzstd 1.5.7 library, including FSE symbols, plus the Python dependencies in [the environment record](../../results/pvldb10_sequence/environment.json). If Homebrew does not provide the library, set ZSTD_PREFIX to its installation prefix. The program instruments the pinned S18 decoder at compile time to capture output coordinates and the lengths of extra fields. It processes one sample at a time in anonymous memory. The largest decoded original stream alone is about 3.31 GB. Use a new private directory for each run and set DATA and REPLAYS to the two directories of staged inputs.

```sh
out=$(mktemp -d)
python3.11 -IB code/pvldb10_sequence/recount.py --data "$DATA" --scratch "$out/work" --out "$out"
python3.11 -IB code/pvldb10_sequence/replays.py --data "$REPLAYS" --out "$out"
python3.11 -IB code/pvldb10_sequence/check.py --root "$out" --create
for f in groups.csv summary.csv replays.json replay_comparison.csv; do
  cmp "$out/$f" "results/pvldb10_sequence/$f" || exit 1
done
```

The two position streams, raw inputs, individual offsets and instruction records stay local and are never written to the aggregate outputs. Scratch receipts support resuming a run with the same program and inputs. Program, environment and digest checks do not measure query performance.
