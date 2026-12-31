# Storage by date and changes to a session's history

## Check the aggregate results

From the package root run the following with CPython 3.11. The checker uses only the standard library, validates the receipts and compares the two CSV files byte for byte. Missing CSVs are created.

```sh
python3.11 -IB code/pvldb9_daily/check.py
```

In `storage.csv`, each UTC date is a separate build of Exgentic v2. Each session belongs to the first UTC date with a retained span end time in S15. Sessions crossing midnight stay intact. The 21 dates partition the pooled log. Seven overlap the original eight samples. The other fourteen expand coverage of the same source. The `ohs21` row covers the original OpenHands run, separately. OpenHands action times mark creation after a response. The loader interprets naive local timestamps as UTC for ordering. Neither source measures arrival at a model provider.

Each build uses session order, one local ClickHouse process, and B128 with Zstandard level 3 and a 128 MiB window. The JSON request, typed request and message tables start with Compact parts. We force Wide parts before the final merge of each body table and verify the output format. The preliminary attempts using Wide parts at insertion encountered a ClickHouse allocation failure. We excluded those attempts and restarted all builds under the same revised protocol. See `attempts.json`. The request index uses ClickHouse's part selection. The typed request stores an array of tuples with role, content, tool name, token count, timestamp and user. Each request table includes the tenant column. The message layout includes its ordered request index. The separate tenant map for aggregation is excluded. The measure is active part bytes on disk including metadata after OPTIMIZE FINAL, one part per table. The denominator is the matching request table. Negative saving means that the message layout is larger. The two signed differences in bytes split the JSON saving between compressed data (`system.parts.data_compressed_bytes`) and all remaining part bytes, including indexes and metadata. For January 20, compressed data shrinks by 3,103 B but remaining bytes grow by 4,645 B.

We measure bytes once per date and repeat January 25 and April 21 twice more to check build variation. The CSV uses the first completed build for every date. The checker reports the range in bytes by table for the repeats. Each insert is verified by comparing SHA-256 digests of the complete input and sorted RowBinary readback. The input uses the S15 encoders and the S20 OpenHands stage. For all eight original samples we also verify the length-prefixed canonical request stream against the S14 digest in source order. We record native compression frame sizes independently of the SQL settings. This is a storage control with session-grouped writes. It does not measure latency or replay source arrival.

In `prefix.csv`, a session counts once if any adjacent pair of calls fails to retain the entire earlier message array as an exact prefix. Pure truncation counts. Unchanged arrays and exact extensions pass. The main denominator includes single-call sessions. Separate columns use multicall sessions and adjacent call pairs. Comparison covers the staged canonical message fields. The Exgentic loader retains metadata at unchanged positions based on role and content, so the role-and-content check has the same counts by construction. The OpenHands arrays are cumulative event histories. This diagnostic does not identify the reason for a change. An omission, a replacement or a changed position can all break a prefix.

## Rerun privately

Use the package's pinned public source downloads and measurement dependencies, CPython 3.11, PyArrow 23.0.1, libzstd 1.5.7 and ClickHouse 26.10.2.103. Keep data, stages and scratch outside the package in private directories. Do not accept untrusted stages. Prepare the seven Exgentic samples and OpenHands in a new absolute `WORK` directory by following the S20 instructions in [pvldb6_append](../pvldb6_append/README.md) through its `prepare.py` step. Set `SCALE_WORK` to a second, unused absolute path. Run these commands from the package root.

```sh
set -eu
umask 077
python3.11 -IB scripts/prepare_scale.py --work "$SCALE_WORK" --downloads "$DOWNLOADS"
ln -s "$SCALE_WORK/processed/pvldb3_scale" "$WORK/processed/pvldb3_scale"
python3.11 -IB code/pvldb9_daily/prefix.py --work "$WORK"
python3.11 -IB code/pvldb9_daily/storage.py --work "$WORK"
python3.11 -IB code/pvldb9_daily/check.py "$WORK/results/pvldb9_daily"
```

Use an idle machine with free loopback ports 18848, 19848 and 19548. The server has one merge worker and a 21 GiB allocation limit. A separate guard stops the dedicated server when the combined resident size of the Python and ClickHouse processes exceeds 4 GiB at a periodic check. Supply `--scratch` with a private directory for transient database files as needed. The recorded run used a separate 4.8 GiB scratch volume. If a build fails, preserve the failure log and rerun the same storage command. The RSS guard interrupted the first February 23 insert of JSON requests. On resuming the final three dates, we set `MALLOC_CONF=dirty_decay_ms:100,muzzy_decay_ms:100` in the environment and retained the same ClickHouse settings and RSS limit. Only completed builds have receipts. Previously completed builds are skipped after a script identity check.
