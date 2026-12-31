# S9. Where the ClickHouse B128 saving comes from

## Target and evidence

The reference measurements are the timestamp-loaded, session-keyed, fully merged ZSTD(3, 27) rows in [tuned_cells.csv](../../../eab/rev9/i1_tuned/tuned_cells.csv). The request table R has one active part. Normalized storage comprises the message table D (the larger part) and the request index I (the smaller part). The exact net saving is R − D − I. All percentages and signed percentage points in the manuscript table use the original R as the denominator.

The historical loader dropped its tables. [REBUILDS.csv](REBUILDS.csv) records the initial trials and subsequent merge replays. Selection checks both bytes_on_disk and the uncompressed merge output, including the uncompressed marks and primary index, against the [selected historical size targets](TABLE_CHECKS.csv). Each selected receipt identifies its component runs. Matching these sizes constrains the reconstruction. The historical compressed files have no surviving hashes for a direct comparison. A replay is a reconstruction conditional on the archived results, so the match rate is not an estimate of performance reproducibility on a fresh host.

## Two ways of accounting for the same bytes

[PHYSICAL.csv](PHYSICAL.csv) partitions the measured saving by the storage structures that contain it. For each component we subtract the message table's byte count from the request table's. We deduct the original index once, in full. [TABLE_CHECKS.csv](TABLE_CHECKS.csv) reports all three tables separately. Each table's data files consist of 25-byte ClickHouse block envelopes and Zstandard frames. We count frame and block headers and checksums, the bodies of raw and run-length blocks, and complete literal and sequence sections, following [RFC 8878 §3.1.1](https://www.rfc-editor.org/rfc/rfc8878.html#section-3.1.1). A sequence section includes the count, coding tables and encoded instructions. Its bytes cannot be assigned to individual messages. We add physical marks, the primary index and the remaining counted files (count, serialization metadata, packed statistics). ClickHouse excludes some auxiliary files from bytes_on_disk. The calculation targets this reported metric.

[ATTRIBUTION.csv](ATTRIBUTION.csv) answers a different question. It measures how the compressed request body changes when we alter its representation. All other request charges, including lengths, marks and the 25-byte envelopes, stay fixed. The manipulated byte streams are diagnostic controls. A deployable alternative would have to rebuild offsets and access paths. The two ledgers cover the same saving and must never be added.

* A is the sum of the original Zstandard frames in the rebuilt request-body stream. We read their actual boundaries and compare each compressed byte against a one-shot re-encoding with level 3, long-distance matching enabled and a 128 MiB window. The implementation follows the [ClickHouse 26.10.2.103 codec](https://raw.githubusercontent.com/ClickHouse/ClickHouse/v26.10.2.103-stable/src/Compression/CompressionCodecZSTD.cpp).
* J joins that stream into one frame at the same window. W widens the window of this continuous frame to 512 MiB. These operations can affect compressor choices as well as the available history.
* F compresses the same sequence of JSON arrays in one frame at 512 MiB after dropping later occurrences of each session-local ordinal. The first occurrence retains its original bytes. An empty array preserves a request boundary when no new object remains. We parse the concatenated arrays without a side channel of new lengths. For each session the decoder consumes one new object the first time it sees an ordinal, then uses the retained object on subsequent visits. Every restored request is checked against its staged SHA-256 and the entire concatenation against the decoded native body.

The accounting identity is

    R − D − I = (A − J) + (J − W) + (W − F) + (R − A + F − D) − I.

The first three terms give the successive reductions from joining frames, widening the window and omitting repeated objects. The fourth compares the retained JSON arrays and unchanged request charges with the stored message table. It can have either sign. Fields beginning with other_ in the CSV further divide this term into storage components. The last term pays for the request index. The calculation uses integer bytes before any rounding.

[ORDER_SENSITIVITY.csv](ORDER_SENSITIVITY.csv) evaluates all six orders of these three changes using the eight combinations of two frame policies, two windows and two payloads per sample. To omit repeats before joining frames, we map each retained byte to its initial frame, keeping the comma immediately before each retained object except the first one in an array. Empty projected frames are skipped. An order-specific contribution is the difference of two measurements differing by one step. Interactions can move bytes between contributions. Every order sums to the same A − F. These are alternative decompositions of a single observation per sample.

## Results

All 24 final parts matched both historical size targets after schedule replay for nine tables. Of 103 replayed merges, 90 matched archived events from the target runs. The other 13, on Jan 28, were inferred from separate runs and matched those runs on fan-in, read bytes and both output sizes. The [schedule audit](logs/AUDIT_SCHEDULES.txt) records the distinction. The 222 selected data files contained 376 frames, including 84 request-body frames. All 376 reproduced byte for byte under one-shot recompression. We independently checked the frame lengths with the ClickHouse compressor. All 83,279 requests reconstructed from the shortened arrays matched the input hashes.

Each row below sums in integer bytes. Positive values favor message normalization. The index appears as a negative charge.

| Sample | Join frames | Widen window | Omit repeats | Other layout costs | Index | Net B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| v2d0224 | 724,325 | 159,846 | 462,125 | 541,634 | -94,262 | 1,793,668 |
| v2d0128 | 1,202,654 | 1,128,579 | 3,965,002 | 460,646 | -337,177 | 6,419,704 |
| v2d0503 | 218,307 | 34,880 | 391,531 | 245,316 | -79,203 | 810,831 |
| v2d0423 | 468,175 | 147,772 | 1,159,710 | 483,936 | -161,569 | 2,098,024 |
| v2r0125 | 0 | 0 | 89,597 | -5,436 | -15,591 | 68,570 |
| v2r0412 | 119,289 | 15,324 | 110,437 | 24,430 | -17,806 | 251,674 |
| v2r0421 | 199,118 | 123,203 | 681,324 | 434,945 | -119,792 | 1,318,798 |
| ohs21 | 810,305 | 289,230 | 1,233,957 | 252,746 | -74,516 | 2,511,722 |

In the continuous 512 MiB control, dropping later occurrences saved 5.9–17.2 percentage points of original request storage. Of this step's savings, 70.6–88.5% came from reducing sequence sections, measured as repeat_seq_B divided by repeats_B. These percentages describe that step alone. Omitting repeated objects saved bytes in every sample under all six intervention orders. The largest distance to the previous occurrence of the same ordinal in the continuous body was 2,452,564 B. A 128 MiB window already covered these nearest copies. Widening the window can influence other matches and encoder choices. The window contribution does not count same-ordinal messages that became reachable.

On Jan 25, joining and widening saved zero bytes. Omitting repeated objects saved 89,597 B, of which 79,059 B were sequence bytes. The switch to the physical message layout and the index offset 5,436 and 15,591 B respectively, leaving 68,570 B. The distinct physical comparison shows a 100,347 B difference in sequence sections between the two actual tables before the index, including field and encoding differences. These two sequence numbers have different baselines.

On Apr 12, joining frames saved 119,289 B. Widening the window saved an additional 15,324 B. Omitting repeats then saved 110,437 B. The other layout effects contributed 24,430 B, and the index cost 17,806 B. The resulting saving was 251,674 B. Omitting repeats first would have yielded 117,580 B with the projected boundaries. After joining at 128 MiB, the same step saved 125,761 B.

The earlier S8 two-endpoint checks used different materializations and a streaming compressor. The S9 attribution starts from the reconstructed B128 files with a byte-exact reset control. Only matched/ supplies S9 measures. The pilot/ directory preserves earlier diagnostic attempts and is excluded.

## Regeneration

The first step below works with only the retained aggregates and the two historical CSVs. Run it from the project root. The two optional TeX paths receive the same values with English and Korean date labels (use ko.tex for Korean). Use a new directory for generated files.

```sh
base=results/pvldb_mechanism/20261227/native_eight
out=$(mktemp -d)
python3.11 -I code/pvldb_mechanism/attribute_native.py --root "$base/matched" --out "$out" --tex "$out/en.tex" --tex "$out/ko.tex"
for f in ATTRIBUTION.csv TABLE_CHECKS.csv PHYSICAL.csv ORDER_SENSITIVITY.csv SUMMARY.json; do cmp "$out/$f" "$base/$f"; done
cmp "$out/en.tex" paper_pvldb/tables/attribution_rows.tex
cmp "$out/ko.tex" paper_pvldb/ko/tables/attribution_rows.tex
```

For fresh measurement, follow [the reconstruction protocol](logs/REBUILD.md) in a separate workspace with the pinned public stages. The temporary part directories contain log records. Keep them private and remove temporary databases after measurement. The present local verification retains only selected final parts in a restricted directory outside the aggregate results. Exclude these serialized inputs from distribution. The stored absolute paths in the local receipts are run-specific. Use fresh receipts for these operations. ClickHouse 26.10.2.103 and libzstd 1.5.7 were used locally. The library path in native_regroup.py is the Homebrew installation on Apple Silicon. Python 3.11 requires NumPy and PyArrow.

```sh
base="$work"  # Parent of the fresh receipts directory in logs/REBUILD.md
python3.11 -I code/pvldb_mechanism/select_receipts.py --root "$base"
python3.11 -I code/pvldb_mechanism/section_ledger.py --root "$base/matched"
python3.11 -I code/pvldb_mechanism/elide_body.py --receipts "$base/matched/receipts" --output "$base/matched/projected"
python3.11 -I code/pvldb_mechanism/attribute_native.py --root "$base/matched" --out "$base"
python3.11 -I code/pvldb_mechanism/audit_native.py --base "$base"
```

The selection script builds a composite receipt only when all three tables match the recorded targets. If a new run differs, retain the mismatch in REBUILDS.csv. Automatic merging can produce a different tree even with the same batch order. The diagnostic uses just the selected parts, never the sum of artifacts across attempts. Each row in TABLE_CHECKS.csv also links to the exact archived merge by table, time of day, byte count and UUID.

The [merge ledger](../../../eab/rev10/e0/draft9_out/rev9_partlog_merges.csv) contains the 24 selected merge events, one per table in TABLE_CHECKS.csv. Other merge events are excluded.
