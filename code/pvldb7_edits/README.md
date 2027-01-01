# S21. Changes between successive requests

[Observed counts](../../results/pvldb7_edits/profile.csv) · [Figure 3 data](../../results/pvldb7_edits/sweep.csv) · [Build receipts](../../results/pvldb7_edits/cells/)

## What counts as a small difference?

Within each session we compare every consecutive pair of recorded calls. We align positions with equal roles, equal tool names and nonempty content in both calls. This gives 3,016,264 comparable pairs across eight samples after excluding 21,267 positions with a role or tool mismatch. Strip the longest common UTF-8 byte prefix and a nonoverlapping common suffix. Use the length of the longer remainder. There were 1,385 spans of 1–32 bytes (0.04592% pooled) including 14 of one byte. The shaded band in Figure 3 shows the range across the eight samples (0–0.20815%). This proxy includes insertions and deletions. Messages that move can be misaligned and separated edits can produce one long span. The records do not identify author intent. These adjacent pairs share histories and are dependent.

The current Figure 3 uses [Wide parts for Jan 25](../../results/pvldb8_wide/sweep.csv). For the separate comparison with automatic part selection use the original Jan 25 rows here. See the [manuscript map](../../README.md#manuscript-evidence) for the current renderer.

## What changes in the replay?

We deliberately selected the two extremes of the original B128 storage savings. Jan 25 and Apr 12 are both Exgentic logs. Within a session, a position qualifies for injection when it retains its original message identifier from the preceding call and contains a run of at least 32 printable ASCII bytes excluding double quotes and backslashes. Both widths use this same population. This stricter filter differs from the printable-ASCII diagnostics in profile.csv. Jan 25 has 40,630 eligible recurrences out of 42,649 comparable pairs and Apr 12 has 24,651 out of 29,296.

Each seed shuffles the eligible pairs once. Each rate selects a nested prefix of that permutation. We choose a random valid start and replace one or 32 consecutive bytes with different alphanumeric bytes. We keep the change at the same array position until the original identifier changes or the run ends. A later edit at that position acts on the current version. We preserve the original metadata, including token counts, and check every serialized request length. These are synthetic content changes. The replay does not simulate model outputs or retokenization.

The target percentage applies to eligible recurrences. The plotted percentage is 100 times the actual number of injected edits divided by all aligned pairs in that log. Rounding to an integer number of edits and the eligibility restriction explain why the curves end below 100%. The x coordinate counts *additional* edits. The shaded observational reference uses the same denominator but includes a broader set of differences. The plot uses log(1+x) spacing with x in percentage points. Lines join observations. No continuous crossing or monotonic response is assumed.

For each condition we kept complete JSON requests and recorded one row per distinct version of each original session message plus the ordered request index. Every request was reconstructed from both physical representations and checked against the modified canonical array by digest. The unmodified control also matches every original request. Both use a session sort key, ClickHouse 26.10.2.103, Zstandard level 3 with 128 MiB blocks and windows, one merged part per table and the same 64 MiB input batch target as S20. Savings are 100 times the difference in final bytes on disk divided by the JSON table size. The separate map is excluded as in the primary comparison. The two fresh controls can differ slightly in bytes from S1 because of row numbering, insertion and merge histories. The controls round to the same 10.7% and 38.8%. As more rows accumulate, ClickHouse can also change physical formats. For example Jan 25 uses Compact message parts at target 10% and Wide parts at 25%. We measure the whole layout response and do not isolate this transition.

There is one unmodified control per log. At each positive level we used three seeds (20261228, 20261229, 20261230) and the same edits for the two layouts. The saved ranges describe these draws. We refined the grid after the initial sweep near the first sign changes and at low rates. The summaries do not estimate population uncertainty.

## Verification and fresh runs

Run these checks in the package root with CPython 3.11. Figure regeneration additionally needs TeX Live with standalone, TikZ and Linux Libertine.

```sh
python3.11 -IB code/pvldb7_edits/profile.py
python3.11 -IB code/pvldb7_edits/report.py
python3.11 -IB code/pvldb7_edits/figure.py /tmp/edits.pdf
```

For fresh measurement follow the [S20 preparation steps](../pvldb6_append/README.md) through prepare.py, including the pinned input and writer versions. Use a new private WORK directory and the Mac setup described in S20. Only one local experiment should use the loopback ports 18847, 19847 and 19548. The server allocation limit is 21 GiB. Each successful paired receipt is written only after verification. The controller can resume from its own receipts in the same work directory. Avoid untrusted intermediate files.

```sh
set -eu
umask 077
OUT="$WORK/results/pvldb7_edits"
python3.11 -IB code/pvldb7_edits/profile.py --work "$WORK" --out "$OUT"
python3.11 -IB code/pvldb7_edits/fresh.py --work "$WORK" --tags v2r0125 --rates 0 1 2 3 4 5 10 25 50 75 100 --seeds 20261228 20261229 20261230
python3.11 -IB code/pvldb7_edits/fresh.py --work "$WORK" --tags v2r0412 --rates 0 1 5 10 25 40 50 60 75 100 --seeds 20261228 20261229 20261230
python3.11 -IB code/pvldb7_edits/low.py --work "$WORK" --seeds 20261228 20261229 20261230
python3.11 -IB code/pvldb7_edits/report.py --base "$OUT" --write
```

The initial sweep used one persistent server for the first 17 successful pairs. After a memory-limit failure, we used a new server for each remaining pair. The fresh commands use the latter lifecycle throughout. The [attempt log](../../results/pvldb7_edits/attempts.json) records failed attempts separately. Recheck rates and signs from the paired receipts. Timings, memory peaks and exact byte identity across machines are outside the scope of this experiment.
