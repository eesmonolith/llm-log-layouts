# Interpreting the B128 attribution table

The [sample ledger](ATTRIBUTION.csv) uses the eight public log samples at Zstandard level 3. The source experiment sorted the merged parts by session. Event order used Exgentic call-end times and OpenHands action creation times after the response. Date assignment used UTC. These records describe benchmark events. We derived the new columns from existing aggregate measurements without loading records or repeating the benchmark.

## Which reduction is the denominator?

Omitting later occurrences in the joined 512 MiB request-body stream reduced sequence-section sizes by 70.6–88.5% **of the bytes saved by this step**. The table's sequence-to-net ratio divides exactly the same byte reduction by the original B128 net saving, after charging the index. Six of the eight ratios fell below 50%. This ratio describes one contribution to a signed sum. It differs from the physical sequence-section size difference between the original request and message tables, which also includes the effects of changing layout and compression scope.

On Jan 25, 79,059 sequence bytes divided by a net saving of 68,570 B gives 115.3%. The five terms in bytes were −42,200 for boundaries, 0 for window size, +89,597 for repeated messages, +37,759 for other layout differences and −16,586 for the index. Opposing contributions allow a single term to exceed the net. On Feb 24, the corresponding ratio was 18.2%. The other layout differences accounted for 837,496 B, or 46.7% of the net. They included 699,563 B in sequence sections, 141,383 B in literal sections, −6 B in raw or run-length blocks, 556 B in headers and −4,000 B in fixed charges. The comparison jointly changes fields and serialization, so the separate effect of each remains unknown. Shared coding tables also prevent assigning these bytes to individual messages.

## What changes across orders?

The five signed terms derive from S10. The frame and window terms vary compression scope on both layouts, including the request index. Each signed term and the net saving use the original request table as denominator for percentage points. The sequence-to-net column instead uses the original net saving.

The final two columns derive from S9. They report the minimum and maximum marginal contributions of omitting repeats and joining frames over the six orders of joining frames, widening the window and omitting repeats **on request bodies alone**. Both ranges use the entire original request table as denominator. On Jan 25, all requests already fit in one body frame, so the request-body frame term stayed at zero while the two-layout frame term was −6.6 percentage points. A single displayed value means all six orders agreed. Each order gives the same total change from the original body to the shortened Wide body. The endpoints for different operations can occur in different orders and should not be added together. The six orders reuse each sample and give descriptive sensitivity ranges.

## Reproduction

Run from the project root with Python 3 and the standard library.

```
python3 -IB paper_pvldb/scripts/pvldb4_attribution.py --check
```

Omit `--check` to regenerate the bilingual rows, aggregate CSV and [validation record](VALIDATION.json). The default input directory is `supplement/data`. Use `--data DIR` to read an identical copy. The checks verify all sample keys, all six permutations per sample, integer byte identities, the request-body endpoints and changes in sequence-section sizes. The supplement's four CSV inputs matched the parsed historical rows in [S9](../pvldb_mechanism/20261227/native_eight/REPORT.md) and [S10](../pvldb_symmetric/20261227/REPORT.md). The seven existing columns matched the English and Korean sym_terms.tex files before adding the three new columns.

The standalone terminology check flagged OH in the final row. Section 3 introduces OpenHands (OH) before the results. The English and Korean rows retain the same sample labels as the preceding tables.
