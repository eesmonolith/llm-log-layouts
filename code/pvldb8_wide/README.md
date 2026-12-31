# January 25 part-format control

`check.py` derives the two storage tables from aggregate receipts. Python 3.11 with its standard library suffices. Run from the package root. Existing CSVs are compared in memory. Missing CSVs are created exclusively.

```sh
python3.11 -IB code/pvldb8_wide/check.py results/pvldb8_wide
```

For new measurements, start from the pinned S21 January 25 stage in a separate work tree. Set `WORK` to its absolute root. The four inputs are `processed/eab/exgentic/v2r0125/{api,messages,requests,calls}.parquet`. Stage hashes must match. Keep the source data and the entire processed directory private. Use ClickHouse 26.10.2.103 on PATH, PyArrow 23.0.1, NumPy, and libzstd 1.5.7. Use free localhost ports 18947, 19947 and 19548, a single idle host, and at least 3 GiB of free scratch space. The local server has a 21 GiB memory limit. Run sequentially and enable Python assertions. On memory-limit failure, preserve the run log and rerun the same command. Successful cells are skipped after checking the runner digest.

```sh
python3.11 -IB code/pvldb8_wide/edits.py --work "$WORK" --rates 0 0.1 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 20 25 50 75 100
python3.11 -IB code/pvldb8_wide/original.py --work "$WORK"
python3.11 -IB code/pvldb8_wide/grid.py "$WORK"
python3.11 -IB code/pvldb8_wide/check.py "$WORK/results/pvldb8_wide"
```

The S21 comparison holds the eligible positions fixed for both replacement widths. Each replacement persists until the next edit or source change. The horizontal coordinate divides induced edits by 42,649 aligned pairs. The rate parameter selects a percentage of the 40,630 eligible positions. The zero condition is deterministic. Each positive rate uses three seeds. Every point checks all 1,472 JSON arrays against both layouts after FINAL. Hashes of the unedited source arrays must agree before the zero point can pass. Every cell verifies that the request and dictionary payloads use Wide parts. The request index stays Compact. The size of an active part includes metadata.

The S1 comparison replays the recorded Exgentic span end times (UTC), with original row position breaking ties. Timestamps represent span completion. Each insert contains at most 1,000 requests or 4 MiB of request bodies, using the original batch boundaries. The insertion key stores the arrival rank and assigns each new message the rank at first occurrence. Both keys use the same order of arrival. The tree control follows S20's session-grouped load. Each storage experiment uses a warm-up build (rep 0) followed by three builds. Search checks compare the complete sets for one probe and a negative control. These runs measure disk bytes only.

The S10 counterfactual re-encodes the session-sorted Wide build (rep 1). It validates byte identity against the native level-3 data files before changing the level. Levels 9 and 19 are offline recompressions that hold the ClickHouse overhead fixed. The first-occurrence stream must match the S9 digest. The 512 MiB window intervention is distinct from the Wide part format. Native data files remain private under `$WORK/processed/pvldb8_wide/private`.
