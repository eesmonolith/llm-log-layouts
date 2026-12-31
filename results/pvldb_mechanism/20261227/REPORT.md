# S8. Why the storage saving persists at matched B128

## Findings

Limited compression reach can increase the saving from normalization. Removing that limit within the tested conditions does not eliminate the saving. With one continuous Zstandard frame per stream and a 512 MiB window, ordinal references used 7.0–21.7% fewer bytes than repeated message objects with the same per-object encoding in eight public samples. In either continuous request serialization, the nearest earlier occurrence of every repeated session-local ordinal was within 2.34 MiB. Such copies were already in reach with a 128 MiB window. Copy availability does not reveal which matches the compressor chose or what their individual codes cost. The format stores copy instructions using offsets and lengths. [RFC 8878, sequence format](https://www.rfc-editor.org/rfc/rfc8878.html#section-3.1.1.3.2)

In a fresh Jan 25 ClickHouse B128 build the request body had one Zstandard frame whose window covered all 63,034,794 decoded bytes. Requests and normalized tables occupied 643,041 and 574,570 B, respectively, a 10.65% reduction. On Apr 12, recompressing actual native serialized streams produced an initial difference of 259,951 B. Removing resets at the same 128 MiB window left 144,104 B. Widening the continuous window to 512 MiB left 123,632 B. The first reduction is 44.6% of the initial recompressed difference. The combined intervention left 47.6% of that difference. Jan 25's native-stream comparison moved in the other direction, from 76,055 B to 118,850 B, because the request body had no reset and the resulting normalized streams shrank.

Re-encoding complete requests from JSON to typed fields retained a 33.54% saving from normalization on OH and 14.88% on Apr 21, relative to the typed request bytes. In a separate Apr 21 B128 control, typed complete requests and typed prefixes used the same Array(Tuple) fields, compression settings, and sort key. Storing a parent reference and suffix saved 297,463 B compared with storing the full typed arrays. This shows that representation and explicit reuse affect the gap with compression already applied.

## Measurement and denominators

1. **Original physical tables.** The original ClickHouse B128 pairs remain the primary storage comparison. The two normalized component sizes come from the final parts ledger. The request-index table includes its own metadata and physical overhead. It occupies 1.55–4.48% of normalized bytes across the eight samples and offsets 2.88–18.53% of the size difference measured before including the index.
2. **Portable compression.** Session sorts use canonical arrays framed with unsigned LEB128 lengths. Normalized streams contain length-framed canonical message objects and a separate, count-delimited ordinal index. Both layouts share session order and omit native columns and metadata outside the canonical arrays. For each of 83,279 reconstructed bodies we matched SHA-256 against the staged input. All profiles use the same streaming API at level 3, one thread, no content-size flag or checksum, and fixed long-distance settings (HashLog 20, MinMatch 64, BucketSizeLog 3, HashRateLog 7).
3. **Same-object comparison.** The repeated payload emits the same length-prefixed object at every occurrence, with request lengths stored separately. The normalized representation uses the same object encoding in a dictionary and stores ordered ordinals. Input file and compressor hashes match the array control.
4. **Native serialized streams.** We recompressed each physical file independently from its actual decoded ClickHouse bytes. The controls preserve the original resets or join frames and use libzstd 1.5.7, level 3, with LDM. The measurements omit native envelopes, marks, and table metadata. In Compact parts, joining frames can also carry context across internal column boundaries. Recompressed streams were decoded and verified in memory with SHA-256. The Apr 21 B128 and Apr 12 B512 native insert attempts exhausted the 8 GiB cap and have no native size comparison. [Native protocol](natively_serialized/README_native.md)

Let S be compressed request bytes minus compressed dictionary and index bytes. We measured S with 128 MiB frames and window, then with one frame at the same window, then with one frame at a 512 MiB window. Each reduction is the difference between adjacent outcomes. Frame removal reduced the initial absolute portable difference by 0–59.7% (median 26.1%). After both changes the median sample retained 63.2% of its initial absolute difference. The sum of per-sample changes and the remaining difference recovers the starting difference. These changes depend on intervention order, and the medians need not add. Offsetting the first split by 64 MiB changed initial differences by −19.6% to +8.4%, with all eight still positive. The relative savings 7.0–21.7% divide by the repeated-object bytes at the wider setting. None of these percentages should be applied to the original native 10.7–38.8% as a complete causal decomposition.

## Reproduce locally

Reuse the existing public stages in processed/eab/exgentic and processed/eab/openhands. The run used macOS arm64, Python 3.11, PyArrow 23.0.1, libzstd 1.5.7 and native ClickHouse 26.10.2.103. The commands generate new aggregate receipts in scratch, leaving the staged inputs and these measurements unchanged. The libzstd prefix below is for this host.

~~~sh
work=$(mktemp -d)
zstd_prefix=/opt/homebrew/opt/zstd
clang++ -std=c++17 -O3 -Wall -Wextra \
  -I"$zstd_prefix/include" -L"$zstd_prefix/lib" -Wl,-rpath,"$zstd_prefix/lib" \
  code/pvldb_mechanism/stream_sizes.cpp -lzstd -o "$work/stream_sizes"
python3.11 -B code/pvldb_mechanism/measure_serializations.py \
  --project "$PWD" --binary "$work/stream_sizes" --output "$work/serializations"
python3.11 -B code/pvldb_mechanism/measure_same_objects.py \
  --project "$PWD" --binary "$work/stream_sizes" --output "$work/same_objects"
python3.11 -B code/pvldb_mechanism/audit_window_reach.py \
  --project "$PWD" --output "$work/WINDOW_REACH.json"
python3.11 -B code/pvldb_mechanism/summarize.py \
  --project "$PWD" --results "$work" --tex "$work/mechanism_rows.tex"
~~~

[Exact aggregate bytes](MECHANISM.csv) · [Native encoding controls](NATIVE_ENCODINGS.csv) · [Distance audit](WINDOW_REACH.json) · [Native rebuild receipts](natively_serialized/native_mechanism_summary.csv)
