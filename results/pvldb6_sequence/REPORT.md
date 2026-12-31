# Where repeated copies still cost bytes

[Procedure and replay](../../code/pvldb6_sequence/README.md) · [Per-sample counts](SUMMARY.csv) · [Length distribution](BINS.csv) · [Paired changes](DECOMPOSITION.csv) · [Arithmetic checks](VALIDATION.json) · [Parquet replay](REPLAY.json)

## Scope

We analyzed the request body stream of each of the eight fully merged, session-sorted public log samples reconstructed in S9. The B128 condition uses Zstandard 1.5.7 at level 3 with long-distance matching and a 128 MiB window. The Exgentic input order follows call-end times in UTC and the OpenHands order uses the action time after each response. All comparisons here use the final session order. We measured bytes offline. The timings and the physical request index are outside this diagnostic.

For each sequence we decoded the match length and offset and verified that the earlier bytes reproduce the copied range. All 12,520,643 sequences in 84 original body frames passed across 83,279 requests. The level-3 Wide and First controls passed for 11,051,238 and 10,324,744 sequences, respectively. A second path reconstructed both input streams from the public-source message and request Parquet stages. The concatenation of the re-encoded Zstandard frames matched its retained counterpart for every B128 sample. The reconstructed files serve as the reference because the original historical database files did not survive.

## Short matches account for most instructions

In B128, requests averaged 95.6–236.4 sequences and the sequence sections used 3.08–3.76 B per sequence across samples. These ratios divide each sample's totals by its request count or sequence count. A sequence can describe bytes across message or request boundaries. We did not assign individual sequences to calls. The mean instruction cost includes shared coding tables, section headers and padding.

The median match length was only 9–25 B. The mean was 373–2,509 B. Matches of at least 1 KiB made up 1.68–12.35% of sequences but carried 93.64–98.45% of matched bytes. Thus most copied bytes moved in long runs while the decoder processed many shorter instructions. The length distributions describe all matches in the body stream. They cannot identify whether an individual match came from a repeated message.

| Sample | Sequences per request | Section B per sequence | Median match B | p95 B | Matches ≥1 KiB (%) | Matched bytes in those matches (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Feb 24 | 95.57 | 3.76 | 25 | 3829 | 12.35 | 96.75 |
| Jan 28 | 109.02 | 3.39 | 9 | 123 | 2.90 | 97.12 |
| May 3 | 181.58 | 3.27 | 10 | 164 | 1.81 | 95.40 |
| Apr 23 | 217.03 | 3.29 | 10 | 210 | 2.22 | 96.36 |
| Jan 25 | 103.41 | 3.20 | 10 | 95 | 2.08 | 94.80 |
| Apr 12 | 152.31 | 3.29 | 11 | 271 | 3.25 | 98.45 |
| Apr 21 | 236.37 | 3.24 | 10 | 119 | 1.68 | 93.64 |
| OH | 228.24 | 3.08 | 10 | 108 | 2.44 | 98.03 |

Percentiles use nearest ranks among decoded sequences within each sample. Bins include both endpoints. The last two columns use counts of all decoded sequences and bytes copied by all decoded sequences, respectively. Limits such as 1 KiB summarize the distribution and carry no claim of an optimal cutoff.

## Which bits disappeared when later copies were omitted?

We compared the same joined 512 MiB-window request stream before and after omission of later occurrences within each session. We retained the first occurrence of each message and preserved request boundaries with empty arrays when necessary. Each bit category in the [paired ledger](DECOMPOSITION.csv) is the difference between Wide and First. This order matches the repetition term in S10. We divided bit differences by eight times the reduction in sequence-section bytes. The other bytes saved by omission include literal sections and block overhead.

Offset extra bits had the largest reduction of the six categories on all eight samples. Their decrease accounted for 42.5–65.6% of the sequence-section reduction, equivalent to 30.0–58.0% of the full reduction from omitting repeats. These are the bits that follow offset symbols. The calculation keeps finite-state entropy (FSE) coding states for all three symbol types in a separate category. The metadata category covers sequence counts, mode flags and coding table descriptions. Other categories contain the extra match-length bits, extra literal-length bits, and the end marker with padding. All categories together reconcile exactly to the section length. Recompression can change both match selection and coding of the retained text, so this comparison cannot attach a specific set of bits to an individual omitted message.

A second accounting identity separates the number of instructions from their average cost. With N sequences and c sequence-section bytes per sequence, the decrease in Nc equals the decrease in N times the two-condition mean of c plus the decrease in c times the two-condition mean of N. This symmetric split gives each factor half the interaction. The contribution of lower mean cost was 44.6–86.9% of the section reduction and exceeded half on seven samples. For Apr 21, sequences per request fell from 225.39 to 222.24 and bytes per sequence fell from 3.278 to 2.985. Lower mean cost accounted for 86.9% under this split. The split and the bit categories describe the same total and cannot be added together.

## Verification

The [environment record](ENVIRONMENT.json) describes the local run. The [frame reference](REFERENCE.json) contains aggregate sizes and whole-stream digests. The B128 re-encoding test covers the Zstandard frames only. The archived Wide and First observations preserve counters rather than their original compressed frames. For those controls we checked decoded-stream digests, round trips, section totals, copied bytes and sequence counts. The two current paths use the same decoder with the [RFC 8878 sequence format](https://www.rfc-editor.org/rfc/rfc8878.html#section-3.1.1.3). No new database build or performance measurement was required.
