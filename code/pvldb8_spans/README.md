# Width of content differences between adjacent calls

For each session we follow the [S21 alignment](../pvldb7_edits/profile.py) in recorded turn order. Exgentic uses span completion times and OpenHands uses action timestamps after a response. Neither records arrival at the provider. A pair consists of two nonempty content fields in the same array position of consecutive calls, with matching roles and tool names. We remove the longest identical UTF-8 byte prefix and then the longest identical suffix of the remainders. The width is the length in bytes of the longer remainder. Two distant changes can therefore enclose unchanged bytes. Insertions, array shifts and replacements can all produce a difference. These counts cannot establish how often a user edited a message.

The [per-sample counts](../../results/pvldb8_spans/spans.csv) cover 3,016,264 aligned positions. Among them, 27,819 differed (0.9223%). The following percentages use the 27,819 differing positions as the denominator. Each count includes both endpoints of its interval.

| Width in bytes | Positions | Share of differences |
|---|---:|---:|
| 1 | 14 | 0.05% |
| 2–32 | 1,371 | 4.93% |
| 33–256 | 10,171 | 36.56% |
| 257–1,024 | 7,980 | 28.69% |
| 1,025–4,096 | 3,087 | 11.10% |
| 4,097 or more | 5,196 | 18.68% |

The [controlled edits](../pvldb7_edits/README.md) use one or 32 bytes. The observed span exceeded 32 bytes in 95.02% of differing positions. The experiment therefore tests sensitivity to small changes. It does not simulate the full observed distribution.

## Check the saved counts

From the repository root, use CPython 3.11 with assertions enabled. This command needs only the standard library.

```sh
python3.11 -IB code/pvldb8_spans/spans.py
```

The command verifies [recorded digests](../../results/pvldb8_spans/env.json), bin boundaries and the [S21 totals](../../results/pvldb7_edits/profile.csv) for each sample. It can check the sum of the four intervals above 32 bytes from the earlier profile. Reproducing the split among those intervals requires the staged inputs.

## Recompute from the public samples

Use the [S20 preparation instructions](../pvldb6_append/README.md) through the staging step, including the pinned PyArrow version. Set WORK to the private directory containing the eight prepared samples under `processed/eab`. No database is needed after staging. Use a fresh directory for the two output files.

```sh
OUT=$(mktemp -d)
python3.11 -IB code/pvldb8_spans/spans.py --work "$WORK" --out "$OUT"
cmp "$OUT/spans.csv" results/pvldb8_spans/spans.csv
```

The program checks both Parquet file hashes for each sample and compares all original profile fields before writing the counts. The environment receipt can differ across machines. The analysis is a deterministic count over the saved samples. It involves no timing measurements or synthetic edits.
