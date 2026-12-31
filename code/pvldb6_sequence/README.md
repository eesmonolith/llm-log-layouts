# Request-body sequence accounting

This local analysis uses the eight reconstructed B128 request streams in S9. It reads no service logs. It never writes decoded messages, per-request keys or compressed streams. The analytical inputs and DB parts must remain local. Results in `results/pvldb6_sequence` contain aggregate measurements only.

## Running the checks

The existing research workspace supplies the pinned request and message Parquet stages, the S9 aggregate receipts and the retained native parts. The S10 aggregate files serve as separate checks. Build with C++17, the static Zstandard 1.5.7 library with FSE symbols, Python 3.11, and PyArrow. The build accepts `ZSTD_PREFIX` and otherwise locates the library using Homebrew. The existing S9 Python reader also requires its configured shared library for Zstandard 1.5.7. From the project root run

```sh
sh code/pvldb6_sequence/build.sh
python3.11 -IB code/pvldb6_sequence/analyze.py v2r0125 v2r0412 v2d0503 v2r0421 v2d0423 v2d0224 ohs21 v2d0128
python3.11 -IB code/pvldb6_sequence/report.py
python3.11 -IB code/pvldb6_sequence/report.py --check
```

The decoder writes one new local summary per sample. Add `--check` to the second command when these summaries already exist. Processing reads native frames sequentially. To reproduce S10's single-shot compressor, the code keeps one sample's decoded body stream in anonymous memory until its Wide comparison finishes. The largest decoded stream is about 3.31 GB. It never retains all eight streams together. The first-occurrence control rebuilds the much smaller stream separately from ordered message identifiers and content. The two input streams must match the S9 SHA-256 digests. Prior S9 reconstruction checks for these same streams covered the canonical requests.

## Validation scope

The [Zstandard format specification](https://www.rfc-editor.org/rfc/rfc8878.html#section-3.1.1.3) defines literal, offset and match length codes, entropy tables, bitstream order and repeat offsets. The decoder uses the pinned library's FSE count reader to recover normalized counts. It builds the decoding tables, tracks repeat offsets and verifies each decoded match by comparing the source and destination bytes in the full decoded stream. It checks the unconsumed bit count at the end of every compressed block. It accepts only trusted, dictionary-free inputs processed in this study. It is an analysis helper and does not replace a general-purpose decoder.

Each B128 native frame undergoes independent section accounting. The re-encoded 512 MiB window streams retain all occurrences (Wide) or the first occurrence of each message in its session (First). Each S10 stream must round-trip byte for byte and match all archived section counters. The work measures no latencies. It makes no assertion of byte identity to discarded historical database files or historical Wide compressed bitstreams.

## Independent route from reconstructed public inputs

This route needs only the Zstandard 1.5.7 static library, C++17, Python 3.11, PyArrow, the generated aggregate reference directory and the two canonical Parquet stages for each public sample. It has no dependency on ClickHouse, retained database files or the local S9 scripts. The tested Parquet layout under the data root is `exgentic/<sample>/` for each of the seven public dates and `openhands/ohs21/` for OpenHands. In each directory `requests.parquet` supplies session, turn and ordered identifiers. `messages.parquet` supplies the corresponding fields for each identifier. Use the public log preparation steps to generate these files locally. No raw or staged records accompany these aggregate checks.

```sh
sh code/pvldb6_sequence/build.sh
python3.11 -IB code/pvldb6_sequence/check_tables.py results/pvldb6_sequence
python3.11 -IB code/pvldb6_sequence/replay.py \
    --data processed/eab --reference results/pvldb6_sequence \
    v2r0125 v2r0412 v2d0503 v2r0421 v2d0423 v2d0224 ohs21 v2d0128
```

For systems without Homebrew, set `ZSTD_PREFIX` to the directory containing `include/zstd.h` and `lib/libzstd.a` before invoking the build script. The static library must provide the internal FSE count reader and support linking into a shared object. The recorded run used Apple Silicon and the compiler in the environment record. Run the largest sample separately if memory is constrained. Replaying a sample requires room for its decoded request stream, first-occurrence stream, staged messages and the Zstandard working set in memory. The script writes no raw records and reports only the sample name, request count and aggregate frame digests.

`REFERENCE.json` lists the per-frame decoded byte counts and SHA-256 digests for the concatenated original request stream, shortened stream and the concatenation of the original Zstandard frames in order. It excludes the 25-byte ClickHouse envelope around each frame. The research-only script `reference.py` extracts these values from the S9 records. Every original cut uses 128 MiB except the last cut in a file. The replay checks the SHA-256 of both decoded streams, re-encodes the original cuts and requires the compressed frame digest to match. It then re-encodes the Wide contrasts. Each of the three passes independently checks the counts, size, bit components, length quantiles and bins against the aggregate tables. The two routes share the same FSE parser. The comparisons validate the input reconstruction and the resulting aggregates without claiming a second implementation of that parser.
