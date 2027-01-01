# Supplement to *Why Message Normalization Can Save Space in Compressed LLM Logs*

This supplement documents the article’s measurements and additional controls. Each table below uses aggregate results from the research workspace. The [rebuild ledger](REBUILD.json) records input hashes and output row counts. Files in [data/](data/) contain only selected aggregate fields. They can be inspected without database software or source datasets. Run `python3.11 -IB check_claims.py` in this directory to verify the ledger entries and recalculate the key storage and query comparisons.

S1–S34 refer to sections of this supplement. Table and figure numbers without an S refer to the manuscript. Q1 retrieves a single canonical request, and Q2 returns each session containing the search string once.

| Manuscript | Supporting measurements |
|---|---|
| Tables 1–3. Request example, samples and accounting | S1, S9–S10, S14 and S23 |
| Section 4.1, Table 4 and Figure 1. Matched storage and sorting | S1–S2, S8, S22–S23, S27, S31 and S33 |
| Section 4.2, Table 5 and Figure 2. Compression scope and copy instructions | S9–S10, S18, S23, S29 and S33 |
| Section 4.3, Table 6 and Figure 3. Replay, edits and ordering | S2, S10, S21–S23, S27–S28 and S31 |
| Section 4.4, Tables 7–8. Formats, filters, concurrency and maintenance | S4–S5, S12–S13, S15, S19, S24–S26, S28, S30 and S32–S34 |

Use S23 for the Jan 25 Wide measurements in place of the automatic part selection in S1, S10 and S21. S7 describes the measurement environments and what can be checked offline. S33 gives the calculation for the last column of Table 5a and the procedure for selecting search strings.

- [S1. Paired storage and byte accounting](#s1-paired-storage-and-byte-accounting)
- [S2. Storage controls, replays, and interleaving](#s2-storage-controls-replays-and-interleaving)
- [S3. Storage estimator](#s3-storage-estimator)
- [S4. Serial queries and thresholds](#s4-serial-queries-and-thresholds)
- [S5. Concurrency, scale, and maintenance](#s5-concurrency-scale-and-maintenance)
- [S6. Supporting query checks](#s6-supporting-query-checks)
- [S7. Rebuild and artifact coverage](#s7-rebuild-and-artifact-coverage)
- [S8. Matched encoding tests](#s8-matched-encoding-tests)
- [S9. B128 reconstruction](#s9-b128-reconstruction)
- [S10. Symmetric compression](#s10-symmetric-compression)
- [S11. Retrieval diagnostics](#s11-retrieval-diagnostics)
- [S12. Indexed search](#s12-indexed-search)
- [S13. Mixed calls with one filter](#s13-mixed-calls-with-one-filter)
- [S14. Checks before normalization](#s14-checks-before-normalization)
- [S15. Matched scale comparison](#s15-matched-scale-comparison)
- [S16. Predicting two storage costs](#s16-predicting-two-storage-costs)
- [S17. Call search and cache state](#s17-call-search-and-cache-state)
- [S18. Copy instructions](#s18-copy-instructions)
- [S19. 30 GB cache and concurrent searches](#s19-30-gb-cache-and-concurrent-searches)
- [S20. Prefix trees](#s20-prefix-trees)
- [S21. Small edits](#s21-small-edits)
- [S22. Customer keys and replay controls](#s22-customer-keys-and-replay-controls)
- [S23. Jan 25 Wide parts and observed differences](#s23-jan-25-wide-parts-and-observed-differences)
- [S24. Four builds and query protocols](#s24-four-builds-and-query-protocols)
- [S25. Mixed queries and loading](#s25-mixed-queries-and-loading)
- [S26. Equal filter counts](#s26-equal-filter-counts)
- [S27. Daily storage and session histories](#s27-daily-storage-and-session-histories)
- [S28. Sensitivity and loading](#s28-sensitivity-and-loading)
- [S29. Matching copy instructions](#s29-matching-copy-instructions)
- [S30. Balanced orders and server assembly](#s30-balanced-orders-and-server-assembly)
- [S31. Independent HTTP captures](#s31-independent-http-captures)
- [S32. Log size](#s32-log-size)
- [S33. Interpreting the comparisons](#s33-interpreting-the-comparisons)
- [S34. Retrieval costs by log size](#s34-retrieval-costs-by-log-size)

## S1. Paired storage and byte accounting

The [screening and query audit](data/sampling.json) reports the initial ranks and random draw. The four dates retained from initial screening ranked 1, 3, 5 and 6 by preliminary peak concurrency. Preliminary intervals extend from first to last call start, using half-open intervals. Table 2 uses the retained calls and end times. Removing 978 sessions with no eligible call left the Jan 28 preliminary peak at 212. Using only eligible calls at their end times yielded a peak of 28. We sampled three of 13 eligible dates uniformly without replacement using seed 20261102. Apr 21 ranked seventh in the screen and entered through this random draw. The audit gives the 30 GB query counts and warm timings separately.

The [daily screening aggregates](data/S1_screening_days.csv) group sessions by the UTC date of the first span start. The staged windows use the first span end. The four initial dates were already staged when we drew the other three. Of the remaining dates, 13 had at least 20 sessions and an estimated input size of at most 3.5 GB. From the repository root, run `python3.11 -IB scripts/check_sampling.py` to verify the ranks, eligibility and staged counts against the [window list](../data/exgentic/windows.json) and [S14 counts](data/S14_samples.csv). With NumPy installed, run `python3.11 -IB scripts/check_sampling.py --redraw` to repeat the draw in chronological candidate order. These checks start with day aggregates. They cannot reconstruct the original session intervals or the choice of the four initial dates. The [table ledger](data/all_evidence.json) identifies earlier inputs by digest. See S7 for the scope of `make verify PY=python3.11`.

The [message overlap matrix](data/S1_message_overlap.csv) restricts the aggregate matrix from [i1_overlap.py](../code/eab_rev8/i1_overlap.py) to the eight samples in Table 2. For each message in sample A, the script checks whether the 64-bit hash of its role and content occurs in sample B. It divides the UTF-8 content bytes of matching messages in A by all message content bytes in A. Each message row in A contributes its own byte count. The largest off-diagonal fraction is 0.353 (35.3%), from Apr 23 to May 3. This directed measure of content overlap does not imply that sessions overlap or that requests are identical.

The storage denominators for eight samples are the fully merged request table and the combined message table and reconstruction index, both ordered by the session key. Decimal MB is one million bytes. R/M means request bytes divided by message layout bytes. The Exgentic 21-day log includes the daily samples and is a separate scale comparison.

| Sample | Default requests, MB | Default messages, MB | Default R/M | B128 requests, MB | B128 messages, MB | B128 R/M | B128 reduction vs. requests, % |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Feb 24 | 94.09 | 22.41 | 4.20 | 7.88 | 6.09 | 1.29 | 22.8 |
| Jan 28 | 152.29 | 23.41 | 6.51 | 23.57 | 17.15 | 1.37 | 27.2 |
| May 3 | 15.51 | 4.02 | 3.85 | 3.54 | 2.72 | 1.30 | 22.9 |
| Apr 23 | 64.19 | 10.12 | 6.34 | 8.68 | 6.58 | 1.32 | 24.2 |
| Jan 25 | 1.51 | 0.59 | 2.58 | 0.64 | 0.57 | 1.12 | 10.7 |
| Apr 12 | 15.94 | 1.15 | 13.85 | 0.65 | 0.40 | 1.63 | 38.8 |
| Apr 21 | 27.89 | 8.42 | 3.31 | 7.06 | 5.74 | 1.23 | 18.7 |
| OH | 110.56 | 7.71 | 14.35 | 7.16 | 4.65 | 1.54 | 35.1 |
| Exgentic 21 days | 1,393.4 | 210.9 | 6.61 | 180.3 | 133.9 | 1.35 | 25.7 |

[Exact byte totals and comparisons](data/S1_matched_paired_bytes.csv) recompute the B128 reduction with automatic part selection (10.7–38.8%, median 23.5%) and the shrinkage of absolute normalization savings from Default to B128 (92.6–98.3%). The file also identifies the six samples where B128 requests are smaller than Default messages. Jan 25 used a Compact message part with a 1 MiB compression block limit. The nominal B128 setting did not give both layouts the same physical block size. For Table 4 and Figure 1, the S23 replacement gives a 17.4–38.8% range. See S10 and S23 for the separate frame comparison. The 21-day storage measurement is separate from the Runpod query measurements in S5.

[Column and request-index accounting](data/S1_b128_column_accounting.csv) uses the separate B128 materialization. Of eight samples, five support a complete column breakdown, the Jan 25 result lacks separately reported message-content bytes, and two B128 request builds failed (OH and Jan 28). Failed or unavailable entries have no invented byte total. On Apr 21, the two payload columns differ by 1,534,017 B. Other columns and metadata absorb 95,457 B of this gap, and the request index absorbs 119,792 B, leaving a net difference of 1,318,768 B. This is an accounting identity for stored bytes. This comparison alone does not separate changes to frame boundaries from changes in encoded content. See S9 and S10 for the additional controls.

### Additional storage checks

[Repeated builds](data/S1_repeated_builds.csv) use the three earlier Linux VM loading runs summarized in the linked CSV. The [first run](../results/eab/rev10/e1/) also has per-slot summaries. We used only 20 MiB/s, timestamp-ordered input, session sorting and the final merged sizes. The slot and line numbers refer to e1_summary_slotN.csv, with the header at line 1. All three runs include B128, and only the first also includes Default. For each sample we compared the saving rate in each B128 run with the corresponding original rate in S1. All 24 differences were smaller than 0.030 percentage points in magnitude. The first run also reproduced six one-sided reversals and a 92.6–98.3% decrease in absolute saving. The runs reuse the same eight samples.

[Tenant-column sensitivity](data/S1_tenant_sensitivity.csv) deducts the compressed customer identifier payload from request storage while holding metadata fixed. This accounting check uses the recorded column sizes in the rebuilt parts. The charge never exceeded 0.039% of request storage. The message layout remained smaller on all eight samples. A schema rebuild could also change metadata and frame placement.

## S2. Storage controls, replays, and interleaving

The [observed key comparison](data/S2b_ORDER.csv) pairs the same eight inputs in recorded time order under two sort keys at B128. The insertion-order key adds an unsigned 64-bit position column. Each message takes the position of its first request. Ratios divide insertion-order bytes by session-order bytes within each layout. The two saving rates divide the difference between layouts by request bytes under each respective key. Only Jan 25 had a lower saving rate under the insertion-order key. These are fully merged sizes from the Mac. The schedules below vary times independently. [Source rows and checks](../results/pvldb4_order/VALIDATION.json).

### Sorting, block and window size, and encodings

The [experiment guide](../docs/EXPERIMENTS.md) lists both VM protocols for the combined log under `e1b` and `v2_all`. For the 30 GB row of Table 4, use the [VM results](../results/eab/rev10/e1b/e1_summary_slot0.csv) for `v2all`, `tuned`, `real`. The [schema](../code/eab_rev10/common10.py) uses the insertion sequence column `seq` for the key called `time` in this file. For each key, subtract message bytes from JSON bytes and divide by JSON bytes. Both byte counts come from `final_bytes`.

| B128 sort key | JSON bytes | Message bytes including index | Saving |
|---|---:|---:|---:|
| Session (`sess`) | 180,316,552 | 133,898,701 | 25.7% |
| Insertion (`time`) | 234,328,311 | 135,504,205 | 42.2% |

The server retried 20 failed background merges for insertion-ordered messages and completed the final merge. These sizes cover the finished tables. The recorded write counts omit the failed attempts. The [run report](../results/eab/rev10/e1b/README.md) also documents a separate daily-partitioned run that failed and supplied no size for this comparison.

With 128 MiB blocks, B128/W2 has a 2 MiB window with long-distance matching (LDM) off. B128 uses a 128 MiB window with LDM on. The table compares complete requests under different physical sort keys. The insertion-order key follows the timestamp-order input used here.

| Sample | B128/W2 insertion, MB | B128/W2 session, MB | Insertion/session | B128 insertion, MB | B128 session, MB | Insertion/session |
| --- | --- | --- | --- | --- | --- | --- |
| Feb 24 | 103.38 | 10.74 | 9.62 | 14.22 | 7.88 | 1.80 |
| Jan 28 | 82.40 | 29.00 | 2.84 | 26.21 | 23.57 | 1.11 |
| May 3 | 14.94 | 4.63 | 3.23 | 4.08 | 3.54 | 1.15 |
| Apr 23 | 105.15 | 10.89 | 9.65 | 13.75 | 8.68 | 1.58 |
| Jan 25 | 0.77 | 0.76 | 1.02 | 0.65 | 0.64 | 1.01 |
| Apr 12 | 1.96 | 1.05 | 1.86 | 0.69 | 0.65 | 1.07 |
| Apr 21 | 47.74 | 8.14 | 5.87 | 8.86 | 7.06 | 1.26 |
| OH | 153.91 | 17.59 | 8.75 | 13.38 | 7.16 | 1.87 |

The external codec test used recorded OH event order and a fixed SWE-agent schedule targeting 100 active sessions. It used independent 128 MiB frames. Request inputs and frame size were held fixed while codec window and LDM were varied. This test does not include a message layout.

| Input | LDM | 2 MiB window, MB | 128 MiB window, MB |
| --- | --- | --- | --- |
| OH | Off | 153.26 | 14.05 |
| OH | On | 143.31 | 13.29 |
| SWE-agent | Off | 70.38 | 26.33 |
| SWE-agent | On | 72.08 | 25.21 |

Changing the input sequence with the same logical records changed the stored body when the key encoded insertion order. The fixed timestamp key gave the same decompressed stored stream and compressed body size in both loads. Protocol: `code/eab_rev12/timestamp_control.py`. Source: `results/eab/rev12/20261105_night_abeb28/timestamp/cells.csv`.

| Key | Session-order load, body MB | Timestamp-order load, body MB | Stored stream digest equality |
| --- | --- | --- | --- |
| Timestamp | 13.25 | 13.25 | Same |
| Insertion order | 8.44 | 13.25 | Different |

| Control | Scope | Result |
| --- | --- | --- |
| Compression level | ClickHouse estimates at levels 1, 3 and 9 on eight logs, plus 19 on four logs | Within each log and setting, the ratios varied by up to 16.1% and remained above 1. |
| Second engine | DuckDB 1.4.5 with session-sorted Parquet, 122,880 rows per group, on OH and four Exgentic logs | Ratios of 1.20–3.43 at levels 3, 9 or 19. Level 1 reached 12.10 on OH and 12.14 on Apr 12. |
| Schema sort keys | OTel traces, Helicone, Langfuse observations and Opik keys mapped to both layouts on Apr 21 | Ratios fell from 3.18–7.51 at Default to 1.15–2.74 when B128 was applied to body and content columns. |
| Load order | OH B128 request body, loaded by session or recorded time | 8.44 vs. 13.25\,MB under the insertion-order key. Both were 13.25\,MB under the timestamp key. |
| Cross-session sharing | Three layouts built on OH, Apr 21 and Feb 24 | The largest ratios of session-local to cross-session bytes were 3.04 (Default), 1.21 (B16) and 1.08 (B128), all on Feb 24. |

- [Level sweep estimates](data/S2_estimated_level_sweep.csv) vary the Zstandard level at the same tracked scope. [Materialized second-engine sizes](data/S2_parquet_storage.csv) specify storage level and row-group length. [Block, window, and LDM materializations](data/S2_window_materialization.csv) preserve success and failure statuses. Supported ClickHouse codec syntax encodes some windows using ZSTD's second argument. For example, two-argument `ZSTD(3, 27)` requests a 128 MiB window and enables LDM. The linked CSV records outcomes for the window tests. The original runner is unavailable here.
- [Matched production schema sort keys](data/S2_schema_keys_paired.csv) compare representations adapted to the published key shape. The request-only mappings below come from `results/eab/rev10/e4`. The mappings do not execute the products themselves.

| Design family | Mapped key | Default request MB | Body-only B128 request MB | Default/body-only B128 |
| --- | --- | --- | --- | --- |
| Time-based mappings | four mapped keys | 68.49–231.41 | 7.69–14.27 | 8.90–17.22 |
| Langfuse observations | tenant, day, random | 117.14–266.67 | 21.72–65.64 | 3.75–5.39 |
| Langfuse events | tenant, minute, trace hash | 64.42–134.53 | 8.83–14.02 | 7.29–10.20 |
| Opik spans | tenant, trace | 27.96–110.73 | 7.13–8.77 | 3.92–15.31 |
| Laminar spans | tenant, trace | 27.96–110.73 | 7.13–8.77 | 3.92–15.30 |

[Cross-session estimates](data/S2_cross_session_estimates.csv) and [materialized checks](data/S2_cross_session_materialized.csv) retain three alternative global dictionaries. `global_h_first` uses hash references and stores payloads in first-occurrence order; `global_h_hord` uses hash references and sorts payloads by the hash; `global_id` uses dense integer references and orders payloads by those integers. Each layout includes request reconstruction metadata. A missing materialized value is a missing or failed build. The separate W3 run has a failed February 24 local-message materialization in some scopes. That does not change the main paired-storage cells in S1. These two CSVs support comparisons of the reported sizes. The original dictionary builders are unavailable here.

### Four replay datasets

The cohorts are the English noncoding WildChat dialogue selection, generated tool trajectories from the pinned ToolBench mirror, 42 complete OH sessions, and the single-turn WildChat selection. Each cohort holds the reconstructed message lists fixed across both layouts and sort orders. The `layout_time` values in the CSV come from an assigned replay clock. The frozen OH subset achieved 26.80 open sessions on average. The single-turn layout used sequential events and an average of one open session.

Below, positive values are the percentage of request storage saved by normalization. Negative values show a message layout larger than the complete-request layout.

| Replay cohort | Default reduction, % | B16 reduction, % | B128/W2 reduction, % | B128 reduction, % |
| --- | --- | --- | --- | --- |
| Dialogue | 11.45 | 8.90 | 8.33 | 8.87 |
| Generated tools | 14.03 | 14.32 | 12.54 | 12.35 |
| OH replay | 90.86 | 50.64 | 53.25 | 22.98 |
| Single-turn | 0.02 | -0.16 | 0.27 | -0.56 |

[Exact storage bytes for all 64 conditions](data/S2_replay_storage.csv) give four compression settings as columns and both sort keys and layouts as rows. [Replay query summaries](data/S2_replay_query_cells.csv) keep warm, cold, and selectivity groups separate. The measured query protocol uses 20 deterministic retrieval targets, five warm repetitions per target, and five guest-cold targets. The test ran in a local Linux ARM guest with 6 CPUs and 16 GiB RAM. For Q2, the saved protocol used 32 rows per read block, a 1 MiB preferred size and one execution thread. The [query summaries](../results/eab/rev14/20261109_generalization_v1/all_query_summaries.csv) cover measured cells after recovery from the initial preflight failures.

For the single-turn session key at B128, the index offsets the message table's smaller payload size and makes the combined storage larger. Net saving takes the request table bytes less both normalized tables. The [single-turn accounting](data/S2_single_turn_accounting.csv) uses the three final table sizes after merging.

| Setting | Requests, B | Messages, B | Request index, B | Net saving, B |
| --- | --- | --- | --- | --- |
| Default | 16583222 | 16193256 | 385978 | 3988 |
| B128 | 13387741 | 13077198 | 385979 | -75436 |

### Interleaving and modeled copy reach

The schedule experiments preserve message lists and assign synthetic timings. The paired layout observation uses one SWE-agent schedule per target. The request-only sort-key comparison uses three seeds for SWE-agent and SWE-rebench. The high targets are stress tests relative to the observed range of 2.3–30.1 mean open sessions. The model distinguishes bytes beyond the window from bytes within the window that cross a frame boundary. Read the two reach tables and [prediction versus measured growth](data/S2_model_and_measured_ratios.csv) together. The reach outputs are model estimates rather than compressor match logs. See the [schedule code](../code/eab_rev12/) and the [reach, model and schedule results](../results/eab/rev12/20261105_night_abeb28/).

- [Measured and predicted B128 request bytes at target 400 divided by bytes at 100 for each seed, Figure S2b](data/S2_growth.csv)
- [SWE-agent modeled reach](data/S2_chunk_model_swe_agent.csv)
- [SWE-rebench modeled reach](data/S2_chunk_model_swe_rebench.csv)

### Storage ratios for simulated schedules

Figure S2a compares the two layouts on SWE-agent in insertion order. Each entry divides full-request bytes by message-layout bytes on the same [schedule](../results/pvldb5_displays/order.csv). Each target is the intended mean number of open sessions per request.

| Compression setting | Target 25 | Target 100 | Target 400 |
| --- | ---: | ---: | ---: |
| B128 | 1.58 | 1.87 | 2.64 |
| B128/W2+LDM | 2.76 | 4.40 | 9.04 |

The following S2 comparison fixes the JSON request layout and B128. For each [simulated schedule](../results/eab/rev12/20261105_night_abeb28/e7_resume/e7_cells_slot7.csv), divide final bytes in insertion order (key `time`) by final bytes in session order (key `sess`). Entries give the median [minimum–maximum] across three seeds.

| Log | Target 100 | Target 400 |
| --- | ---: | ---: |
| SWE-agent | 1.73 [1.73–1.74] | 2.56 [2.55–2.59] |
| SWE-rebench | 2.50 [2.49–2.51] | 4.87 [4.85–5.00] |

The [growth ratios](data/S2_growth.csv) keep insertion order fixed and compare target 400 with target 100 for each seed.

### Frame model and the interleaving comparison

[Figure S2](figures/fig_s2_interleaving.pdf) shows two distinct comparisons. Panel (a) divides request layout bytes by message layout bytes on the same schedule. Panel (b) compares two schedules within the request layout alone. Both ratios in panel (b) use target 400 in the numerator and target 100 in the denominator. The targets specify the intended mean number of open sessions. The high targets use simulated start times and recorded gaps between calls.

Suppose a request in session s only appends messages to the preceding request. Write x(s,t) for the concatenated message bytes of turn t and G(s,t) for the number of intervening bytes in the chosen order. For a shared prefix, the distance between copies is the length of x(s,t−1) plus G(s,t). For edits that interrupt a prefix we instead compute the distance between repeated chunks in the serialized message stream.

The [chunk implementation](../code/eab_rev8/model/xchunk.py) computes a rolling hash over each 16-byte window wholly within a message, with seed 20261103. A cut occurs after a window when the six selected bits of the hash are zero. Every message boundary also ends a chunk. This gives a target mean length of 64 B. We locate the nearest earlier occurrence of each chunk identifier in stream order. Distances in this model describe the JSON stream. The physical offsets in ClickHouse may differ.

With frame size F and codec window Wc, set W = min(F, Wc). For a uniformly random frame offset, a repeat at distance d is reachable with probability π(d) = max(0, 1 − d/F) when d ≤ W, and zero otherwise. For input size T, the model assigns residual weight H = T − Σ wπ(d), where w is the repeated chunk's byte length. This calculation gives reachable copies zero cost. It omits the copy instructions measured in S10. For d > W the model attributes the entire lost weight w to distance. For d ≤ W it attributes w(1 − π(d)) to frame boundaries.

For B128, both F and Wc equal 128 MiB. The modeled ratio is H(400)/H(100), and the measured ratio uses fully merged request storage in insertion order. The last column divides the boundary loss by all unreachable repeated bytes at target 400. This denominator excludes first occurrences and reachable copies.

| Log | Seed | Measured ratio | Modeled ratio | Boundary share of unreachable bytes at 400 (%) |
| --- | --- | --- | --- | --- |
| SWE-agent | 1 | 1.4729 | 1.5601 | 62.64 |
| SWE-agent | 2 | 1.4776 | 1.5810 | 62.95 |
| SWE-agent | 3 | 1.5015 | 1.5904 | 62.42 |
| SWE-rebench | 1 | 1.9959 | 2.0587 | 63.08 |
| SWE-rebench | 2 | 1.9512 | 2.0283 | 62.38 |
| SWE-rebench | 3 | 1.9398 | 1.9991 | 62.71 |

The model overestimated growth on all six schedules. The measurements spanned 1.47–1.50 for SWE-agent and 1.94–2.00 for SWE-rebench. The corresponding predictions were 1.56–1.59 and 2.00–2.06. Boundary losses accounted for 62.38–63.08% of the modeled unreachable weight at target 400. The [calculation](../code/eab_rev12/reach_decompose.py) also records a separate session-prefix control. The same traces recur across seeds.

## S3. Storage estimator

We sorted the input by the intended key. For each column we divided uncompressed bytes by the ratio from ClickHouse’s `estimateCompressionRatio` and summed these estimates, including the request index in the message layout. OpenHands run 2 (`ohs22` in the non-Exgentic cells) served only to check this estimate. The main storage and query comparisons use run 1. The held-out comparison is against fully merged stored size. Signed relative error is 100 times estimated bytes minus measured bytes, divided by measured bytes.

| Group | Non-Exgentic conditions | Exgentic conditions |
| --- | ---: | ---: |
| All configurations | 188 | 252 |
| Requests | 94 | 126 |
| Messages plus index | 94 | 126 |
| Median absolute error, all columns | 0.24% | 0.61% |
| Maximum absolute error, all columns | 14.12% | 13.24% |

The 188 cells group the reference replays, block-size sweeps, order comparisons, and controlled schedules. The 252 Exgentic results include 140 paired-layout order and key conditions and 112 block-sweep cells (four logs × seven settings × two layouts × two keys). The counts describe evaluated configurations and include intersecting source records. For Apr 12 B128/W2, the estimate exceeded measured request storage by 13.24%. Some non-Exgentic B128/W2 request estimates were low by up to 14.12%, and message estimates for selected Jan 25 conditions were low by 8.03–10.37%. Report negative values as underestimation and positive as overestimation. The order comparison preserves 102 pairwise ranks over 28 ratios. Use the cell tables rather than these summary medians when screening close candidates.

- [188 per-cell errors](data/S3_non_exgentic_estimator_cells.csv) and [grouped errors](data/S3_non_exgentic_estimator_summary.csv)
- [252 Exgentic per-cell errors](data/S3_exgentic_estimator_cells.csv) and [grouped errors](data/S3_exgentic_estimator_summary.csv)
- [Measured and estimated insertion-to-session ratios](data/S3_estimator_sort_key_ratios.csv) and [estimator timing versus original build time](data/S3_estimator_timing.csv)

The [CH-E table generator](../paper_pvldb/scripts/che_tables.py) uses [saved measurements](../results/pvldb_che/). The historical window controls are available as aggregate results in S2.

## S4. Serial queries and thresholds

### Matched ClickHouse, typed requests, and DuckDB

A local Python client fetched request bytes over HTTP on the Linux virtual machine (VM). For the message layout the client fetched the ordered identifiers, read the matching rows and rebuilt the array. Both layouts used the same 50 retrieval targets, sampled uniformly with replacement using seed 7. The 50 targets were distinct. For search we chose the word nearest the midpoint of each target frequency band (rare 1–3%, medium 20–40%, common 70–95%), falling back to the nearest word below an empty band. The words matched 6, 122 and 250 of 300 OpenHands (OH) sessions and 6, 86 and 237 of 287 Apr 21 sessions. In this comparison the JSON scan first located candidate bodies and then checked their messages. S17 describes the separate full-parse control.

The VM warm Q1 time includes receipt and reconstruction of the full canonical request. The table shows the mean and SD of target means across 50 targets, five timings per target. VM Q2 uses one common literal per log; the reported SD is over five warm timings. The OH literal matched 250/300 sessions and the Apr 21 literal matched 237/287. See the [verified observations](../results/eab/rev11/20261105_845d8da0/practical/observations.csv) for the other search bands.

| Sample | Setting | Stored R/M | Request retrieval ms | Message retrieval ms | Request search ms | Message search ms |
| --- | --- | --- | --- | --- | --- | --- |
| OH | B16 | 2.72 | 11.30 ± 2.21 | 29.27 ± 5.47 | 1551.23 ± 109.07 | 88.72 ± 6.26 |
| OH | B128 | 1.54 | 32.46 ± 6.04 | 65.19 ± 3.93 | 1524.69 ± 86.97 | 91.70 ± 1.11 |
| Apr 21 | B16 | 1.36 | 11.60 ± 2.92 | 29.41 ± 5.37 | 2530.02 ± 267.27 | 134.72 ± 13.70 |
| Apr 21 | B128 | 1.23 | 41.40 ± 9.84 | 79.31 ± 7.03 | 2441.37 ± 254.59 | 155.08 ± 16.79 |

The two diagnostic ratio tables below preserve the earlier run summaries. For the per-layout arithmetic means in S24 use the [measurement ledger](data/pairs_evidence.json). In particular, DuckDB retrieval means average all 750 observations per layout and condition. The earlier ratios below use the original summaries, which aggregate the run means by their median. Both ratio tables divide request time by message time. A ratio above one means the message layout was faster. In the typed comparison, the request representation is assessed within the Mac run against client reconstruction of normalized messages. OH uses the corrected 256-row Q2 rerun; the default-cap OH search measurements with errors are excluded. The Apr 21 measurements use the default read cap. The Q2 read cap and compression scope are independent settings.

| Request representation | OH Q1 R/M | OH Q2 R/M | Apr 21 Q1 R/M | Apr 21 Q2 R/M |
| --- | --- | --- | --- | --- |
| JSON | 0.35 | 42.86 | 0.36 | 47.06 |
| Typed, client | 0.70 | 4.29 | 0.80 | 5.02 |
| Typed, server | 1.38 | 4.29 | 1.53 | 5.02 |

DuckDB's measurements use its in-process interface. The storage and interface differ from the ClickHouse HTTP/client measurements. Q1 favored messages in 11 of 12 cases. Default native DuckDB on Apr 21 is the exception.

| DuckDB layout | OH Q1 R/M | OH Q2 R/M | Apr 21 Q1 R/M | Apr 21 Q2 R/M |
| --- | --- | --- | --- | --- |
| Parquet ZSTD 1 | 9.07 | 37.82 | 1.67 | 8.32 |
| Parquet ZSTD 3 | 4.54 | 36.61 | 1.57 | 8.32 |
| Parquet ZSTD 19 | 4.23 | 40.10 | 1.67 | 8.98 |
| Parquet ZSTD 3 (1,024) | 11.14 | 63.52 | 6.60 | 15.58 |
| Native default | 5.43 | 56.12 | 0.17 | 12.25 |
| Native ZSTD | 9.22 | 36.24 | 6.33 | 8.19 |

Per-layout results include [typed storage](data/S4_typed_storage.csv), [typed Q1](data/S4_typed_q1.csv), [Apr 21 typed Q2](data/S4_typed_q2_default_read_cap.csv), [OH typed Q2](data/S4_typed_q2_256_rows.csv), [DuckDB Q1](data/S4_duckdb_q1.csv), and [DuckDB Q2](data/S4_duckdb_q2.csv). See the historical [typed layout driver](../code/pvldb_final_exp/typed.py) and [DuckDB driver](../code/pvldb_final_exp/w7_duckdb.py) for the original queries.

### Serial break-even shares

Each percentage is the share of calls that are searches at the crossing of serial mean times. Rare, medium, and common refer to the fraction of sessions that contain the literal, a separate quantity. A dash means the cell is unreported for that log, setting, and string class. The two entries in the Mac encoding-control read cap column refer to OH and Apr 21 respectively.

| Comparison | Host | Request encoding | Compression | Q2 read rows | OH rare | OH medium | OH common | Apr 21 rare | Apr 21 medium | Apr 21 common | 21-day strings |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Primary | VM | JSON | B16 | Default | 10.04 | 1.88 | 1.21 | 7.95 | 1.25 | 0.74 | – |
|  | VM | JSON | B128 | Default | 12.00 | 2.88 | 2.23 | 13.23 | 2.86 | 1.63 | – |
| Encoding control | Mac | JSON | B16 | 256 / Default | 6.43 | 1.41 | 0.75 | 9.68 | 1.18 | 0.55 | – |
|  | Mac | Typed | B16 | 256 / Default | 7.75 | 5.77 | 4.26 | 6.12 | 5.61 | 1.94 | – |
|  | Runpod | Typed | B128 | 65,409 | – | – | – | 17.18 | 11.70 | 8.23 | – |
|  | Runpod | Typed | B128 | 256 | – | – | – | 17.88 | 15.99 | 14.11 | – |
| Client / scan | Mac | JSON | B16 | Default | 9.15 | 1.13 | 0.82 | 10.60 | 1.06 | 0.59 | – |
| Server / scan | Mac | JSON | B16 | Default | 18.94 | 2.79 | 1.89 | 22.07 | 2.66 | 1.38 | – |
| Client / n-gram | Mac | JSON | B16 | Default | 14.14 | 1.34 | 0.86 | 11.88 | 1.04 | 0.62 | – |
| Server / n-gram | Mac | JSON | B16 | Default | 27.65 | 3.01 | 1.98 | 24.32 | 2.60 | 1.48 | – |
| Replay reference | Mac | JSON | B16 | 256 | 12.57 | – | 0.69 | 7.90 | – | 0.52 | – |
| 21-day log | Runpod | JSON | B16 | 256 | – | – | – | – | – | – | 0.29 |
|  | Runpod | JSON | B128 | 256 | – | – | – | – | – | – | 0.56 |

The VM has one selected string per class. The Mac encoding and Runpod Apr 21 studies use three equally weighted strings per class. The Mac encoding rows combine the means as documented in the W10 summaries. For historical comparison the Runpod typed and Mac replay rows here retain medians of three within-run crossings. See S5 for the current estimates based on mean times. The baseline for mixed Mac replay uses the selected rare or common literal from that experiment. In the VM OH B16 data, recombining repeated timings at the same setting yielded 1.09–1.38% for the common string and 9.01–10.71% for the rare string. Different log classes and cap settings may differ in both Q1 and Q2, so compare like-for-like cells. The [Runpod pilot](data/S4_runpod_pilot_thresholds.csv), [separate Runpod rebuild](data/S4_runpod_extended_thresholds.csv), and [Mac replay reference](data/S4_mac_serial_replay_baseline.csv) give the complete saved summaries.

### Serial estimates and replay results

These nine serial estimates cover five settings with matched replays in S5 and S13. We show one share per setting here. S5 gives all eight error-free common-string comparisons, and S13 covers rare strings with filters. The Rows column gives the search setting `max_block_size`, a target limit on rows per query block. The filter allocation is per 64 rows. R denotes requests and M denotes messages. For each comparison, a is the mean extra retrieval time for M and b is the mean search time saved by M. Both are positive in these rows, so the estimated serial crossing q* is 100a/(a+b) percent of calls. We computed each crossing before rounding the differences. M has a lower estimated serial time above q*. For example, at 1% searches in the VM comparison on Apr 21, this estimate favors R for the rare word and M for the common word.

The tested share q and predicted winner refer to the same call mix. Observed denotes the winner by mean throughput. The last two columns span three four-client runs in calls per second. A dash in these columns means that no corresponding replay is reported. A dash in the filter column means a scan without a search filter.

| Log | Host | Request | Setting | Rows | Filter (KiB) | String | a (ms) | b (ms) | q* (%) | q (%) | Serial | Observed | R calls/s | M calls/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Apr 21 | VM | JSON | B16 | Default | — | Rare | 17.81 | 206.33 | 7.95 | — | — | — | — | — |
| Apr 21 | VM | JSON | B16 | Default | — | Common | 17.81 | 2395.29 | 0.74 | — | — | — | — | — |
| OH | Mac | JSON | B16 | 256 | — | Common | 6.33 | 875.86 | 0.72 | 0.5 | R | M | 188.9–222.6 | 399.9–420.8 |
| Apr 21 | Mac | JSON | B16 | 256 | — | Common | 5.52 | 991.74 | 0.55 | 0.5 | R | R | 432.7–446.4 | 410.7–414.5 |
| Apr 21 | Runpod | Typed | B128 | 65,409 | — | Common | 8.58 | 94.74 | 8.30 | 10 | M | M | 93.8–103.5 | 111.4–124.0 |
| Apr 21 | Runpod | Typed | B128 | 256 | — | Common | 8.58 | 51.32 | 14.32 | 10 | R | M | 107.3–112.7 | 111.8–116.0 |
| Apr 21 | Mac | Typed | B16 | 16 | 16 initial | Rare | 1.46 | 6.86 | 17.55 | — | — | — | — | — |
| Apr 21 | Mac | Typed | B16 | 16 | 16 rebuilt | Rare | 1.34 | 6.85 | 16.30 | — | — | — | — | — |
| Apr 21 | Mac | Typed | B16 | 16 | 16 replay | Rare | 1.10 | 6.67 | 14.21 | 17.5 | M | M | 315.0–327.3 | 324.6–339.1 |

The initial pass used the smaller filter while the larger one remained disabled. The rebuilt pass installed the smaller filter first on a separate build. The replay pass measured serial times just before mixing the calls on the same server. The three pooled serial estimates for typed requests versus messages were 17.55% on the initial pass, 16.30% on the rebuilt pass and 14.21% on the replay pass. The four-client comparison in S13 uses the estimate from the replay pass. S12 documents the two installation orders. S13 gives all rare-string mixtures.

The entries below show crossings calculated within each round. Each pooled estimate above combines the timing differences first. The [Mac serial measurements](data/S4_mac_serial_replay_baseline.csv), [common-string ledger](data/pairs_evidence.json), [two filter passes](data/S12h_QSTAR_ROUNDS.csv) and [same-server serial measurements](data/S13_serial.csv) give the source values. The VM rows use five warm timings per search word and 50 target means for retrieval.

| Log | Host | Rows | Filter (KiB) | Round 1 (%) | Round 2 (%) | Round 3 (%) |
| --- | --- | --- | --- | --- | --- | --- |
| OH | Mac | 256 | — | 0.66 | 0.69 | 0.82 |
| Apr 21 | Mac | 256 | — | 0.52 | 0.50 | 0.64 |
| Apr 21 | Runpod | 65,409 | — | 8.53 | 8.14 | 8.23 |
| Apr 21 | Runpod | 256 | — | 15.17 | 13.71 | 14.11 |
| Apr 21 | Mac | 16 | 16 initial | 16.82 | 20.76 | 14.36 |
| Apr 21 | Mac | 16 | 16 rebuilt | 10.36 | 18.80 | 18.70 |
| Apr 21 | Mac | 16 | 16 replay | 11.88 | 17.08 | 13.46 |

## S5. Concurrency, scale, and maintenance

### Mixed and dedicated retrieval throughput

The S5 replay compares the serial estimate in S4 with mean throughput for four clients. We used the mean retrieval penalty and mean search saving before calculating the crossing. The [Mac serial records](data/S4_mac_serial_replay_baseline.csv) give 0.72% on OH and 0.55% on Apr 21 for JSON versus messages at B16. The [Runpod estimates](data/S5_thresholds.csv) for typed B128 requests versus messages on Apr 21 are 8.30% and 14.32% for the default and 256-row limits, respectively.

On the Mac, each layout ran 4,000 queries per round with 20, 40, 80 or 200 common-string searches (0.5%, 1%, 2% or 5%). The [run summaries](data/S5_mac_common_runs.csv) use A for OH and B for Apr 21. Runpod used 30 searches in 300 queries on Apr 21. The same call lists went to both layouts. These shares are experimental choices.

Each replay uses four clients, each waiting for a reply before issuing another call. Both hosts report arithmetic mean throughput across three runs. Rows spanning several search shares show the range of these means. Error counts replace unusable throughput estimates. Parentheses give Q2 `max_block_size` on Runpod. The Mac used a limit of 256 rows for both logs. See the [measurement ledger](data/pairs_evidence.json) for per-run throughput, serial estimates, retrieval means in DuckDB and five-log merge comparisons.

| Sample and host | String class | Search calls, % | Requests, calls/s | Messages, calls/s |
| --- | --- | --- | --- | --- |
| OH (Mac) | Common | 0.5 | 205.5 | 412.8 |
| OH (Mac) | Common | 1 | 120.9 | 408.7 |
| OH (Mac) | Common | 2 | 1 error | 401.0 |
| OH (Mac) | Common | 5 | 21 errors | 3 errors |
| Apr 21 (Mac) | Common | 0.5 | 437.6 | 412.0 |
| Apr 21 (Mac) | Common | 1–5 | 70.4–267.7 | 371.9–399.1 |
| Apr 21 (Mac) | Rare | 0.5–5 | 491.4–991.8 | 386.8–415.0 |
| Apr 21 (Runpod) | Common (65,409) | 10 | 98.0 | 117.1 |
| Apr 21 (Runpod) | Common (256) | 10 | 110.7 | 114.4 |

Eight common-string conditions had three error-free rounds in both layouts. Two rankings differed from the serial estimates. On OH at 0.5%, messages led JSON with disjoint throughput ranges. On Apr 21 at 10% with the Runpod 256-row limit, messages led typed requests with overlapping ranges. All four Apr 21 JSON comparisons on the Mac agreed with the serial estimate. The OH conditions at 2% and 5% had errors and are excluded from the eight. The Mac [full mixed summary](data/S5_mac_mixed.csv) preserves the failed OH common runs and the OH rare cells flagged in the protocol as affected by high host load. The [Runpod paired summary](data/S5_runpod_mixed.csv) includes per-run p50/p95 summaries, throughput medians and run ranges. The S5 Mac summary uses the 8 GiB run. For unfiltered rare searches on Apr 21, JSON led messages at all four search shares from 0.5% to 5% (491–992 versus 387–415 queries/s). On OH, JSON led through 2% and messages led at 5% (392.7 versus 320.9 queries/s). The reported OH rare layout points are affected by host load and are not included in the error-free common-string comparison in S5.

The separate VM retrieval-only test used 32 clients. The throughput entries are medians across three episodes and peak RSS is per server process. Peak RSS is distinct from event-level allocations for an individual merge.

| Sample | Compression | Request calls/s | Message calls/s | Request peak RSS GiB | Message peak RSS GiB |
| --- | --- | --- | --- | --- | --- |
| A (OH) | Default | 552 | 185 | 1.48 | 1.46 |
| A (OH) | B16 | 488 | 175 | 2.07 | 2.05 |
| A (OH) | B128 | 211 | 143 | 5.27 | 2.98 |
| B (Apr 21) | Default | 862 | 314 | 1.65 | 1.48 |
| B (Apr 21) | B16 | 667 | 273 | 2.20 | 2.39 |
| B (Apr 21) | B128 | 210 | 162 | 5.70 | 4.70 |

### 30 GB observed scale and synthetic OH controls

Runpod used the same 21-day input as the Mac format comparison (S15, Table 7). Each Q1 value averages 90 verified timed calls over 30 requests. Each Q2 value averages nine over three equally weighted strings whose session matches are 8,194, 6,255, and 6,058 out of 9,078. Both layouts and both compression settings used the same real 21-day input before compression and the same 256-row search read cap. Warm means and nearest-rank quantiles are reported separately.

| Setting | Storage layout | Storage MB | Mean retrieval ms | Mean search ms |
| --- | --- | --- | --- | --- |
| B16 | JSON request | 248.06 | 7.70 | 9,966.97 |
| B16 | Normalized messages | 144.50 | 36.26 | 174.89 |
| B128 | JSON request | 180.32 | 14.86 | 9,147.49 |
| B128 | Normalized messages | 133.90 | 64.85 | 191.58 |

For JSON versus messages, the estimated search shares at equal mean serial time were 0.29% at B16 and 0.56% at B128 on Runpod. We applied the serial estimate in S4 to the warm means above, weighting C1–C3 equally. The corresponding Mac estimates were 0.19% and 0.32% (S15). These separate runs do not isolate a hardware effect.

- [Observed 21-day storage, process outcomes and warm quantiles](data/S5_observed_21day_quantiles.csv). Nine searches per cell are too sparse for a stable tail estimate.
- [OH source subset and synthetic copies](data/S5_oh_subset_and_replications.csv). The 1.005 GB input comprises a real subset of 109 OH sessions. The 4.342, 15.198, and 30.395 GB inputs keep repeated copies of the 300 OH sessions, with synthetic IDs and scheduled offsets. At approximately 30.40 GB, the request/message byte ratio was 2.80 for synthetic copies compared with 1.35 in the Exgentic 21-day recorded input. This difference informs sensitivity to content reuse.
- The Runpod study’s 19,860 verified timed observations include overlapping probes and repeat calls across conditions. The [21-day quantiles](data/S5_observed_21day_quantiles.csv) describe the scale tests.

### Compression and maintenance

[Figure S1. Paired storage, retrieval, and merge costs](figures/fig_s1_vm_costs.pdf) compares the request and message layouts in the same VM run on OH and Apr 21 at Default, B16, B128, and body-only B128. Storage (decimal MB) and warm retrieval p50 (ms) use logarithmic axes to show absolute sizes and times. Whiskers in the retrieval panel span five round medians across the same 50 targets. Peak merge memory (GiB) is the maximum recorded allocation for a successful merge in each cell. The figure is rebuilt separately from the aggregate tables below.

The [merge-memory experiment](../results/eab/rev10/e2/e2_final.csv) was designed for five logs (Feb 24, OH, Apr 23, Jan 25 and Apr 21), two layouts, two sort keys and seven compression settings, giving 140 configurations. The session-key comparison below includes all five planned logs. The other three storage samples were outside this design. For body-only B128 the storage increases relative to B128 are below 0.02% in the request layout and 0.54–2.07% in the message layout. Ratios below are rounded to two decimals. Memory columns give the median of individual successful merge allocation peaks, one peak per configuration. Normalized storage includes its ordered reconstruction index.

| Setting | Request bytes / B128 request bytes | Message bytes / B128 message bytes | Request peak GiB | Message peak GiB |
| --- | --- | --- | --- | --- |
| B1 | 2.32–14.92 | 1.00–3.49 | 0.43 | 0.16 |
| B4 | 1.37–4.60 | 1.00–1.65 | 0.50 | 0.28 |
| B16 | 1.13–1.87 | 1.00–1.17 | 0.76 | 0.76 |
| B64 | 1.00–1.14 | 1.00–1.03 | 1.92 | 2.68 |
| B128 | 1.00 | 1.00 | 3.45 | 4.95 |
| B128/W2 | 1.15–2.46 | 1.02–1.33 | 3.69 | 4.95 |
| Body-only | 1.00 | 1.01–1.02 | 1.68 | 0.98 |

In the live loading control, write amplification from background merges is the sum of compressed background merge outputs before the forced final merge divided by final stored bytes. Each number below is the median across eight samples, session key, timestamp-order input and 20 MiB/s. The Default comparison uses run 1 because the two repeat runs only cover B128 at the matched key and order.

| Live run | Setting | Request rewrite ratio | Message rewrite ratio |
| --- | --- | --- | --- |
| 1 | Default | 3.541 | 7.749 |
| 1 | B128 | 8.893 | 13.017 |
| 2 | B128 | 8.930 | 13.017 |
| 3 | B128 | 8.907 | 13.017 |

[Per-cell live ratios and their two byte counts](data/S5_live_rewrite_cells.csv) cover the three runs in S1. More byte rewrites per final stored byte can occur even when the final table becomes smaller. The [client-side ingestion setup](data/S5_ingest_client.csv) and [ingestion execution summary](data/S5_ingest_insert.csv) retain idle inserts, load concurrency, and merge conditions. They are a later and separate Mac comparison.

The 30 GB capped VM build is a separate capacity test. The error code below identifies the original memory-limit failure. It is separate from the successful Runpod online-query results.

| Partitioning | Outcome | Final MB | Error code |
| --- | --- | --- | --- |
| Unpartitioned | Complete | 180.32 | – |
| Daily partitions | Failed | – | 241 |

## S6. Supporting query checks

| Evidence | Where to inspect | Scope |
| --- | --- | --- |
| Range and aggregate range operations | [Times, read bytes and selected granules](data/S6_range_queries.csv) | `q4a` returns token sum and request count over a logged time range; `q4b` reads the bodies in that range. Each row holds query and compression setting fixed while switching the key. See the [recorded queries](../results/eab/rev13/20261106_night_722424/A/queries.csv). |
| Counts by role and tool, header-token aggregates | [Paired request/message timings](data/S6_aggregation.csv) | Mac ClickHouse comparisons. Times depend on projected columns and grouping keys. |
| Prefix delta | [Parent and chain statistics](data/S6_prefix_delta.csv) | The parent is the most recent stored prefix. The Apr 21 shape leaves about 65% of requests without a matched parent. Q1 also pays to resolve the chain. See the [chain measurement driver](../code/pvldb_final_exp/measure_dlt.py). |

For B16 body retrieval within a time range (`q4b`), the timestamp key reduced median OH latency from 28.42 to 12.51 ms at 0.1% selectivity and increased it from 98.29 to 139.75 ms at 10%. On Apr 21 the corresponding results were 30.85 to 12.41 ms and 56.69 to 70.26 ms. Both comparisons are within the same request layout and each duration is a median across anchor summaries.

## S7. Rebuild and artifact coverage

A separate pinned OH check reproduced B128 request layout storage exactly. Message layout storage differed by at most 0.0015%. Twelve public sweep cells reproduced VM storage within 0.0262%. The Runpod checks covered 19,860 timed calls against canonical request bytes or full session sets. S9 records separate B128 rebuild checks.

The inputs have fixed source revisions or releases and per-file SHA-256 hashes. The package fetches public inputs from their sources and redistributes no source records. The pinned Exgentic v2 revision had no license field. Consult the [source terms and access notes](../DATA_LICENSES.md) before downloading it.

### Operating conditions and the comparison to use

| Service condition | Which comparison to use | What the evidence supports |
| --- | --- | --- |
| Retrieval dominates | [Serial query measurements](#s4-serial-queries-and-thresholds) | JSON requests had lower retrieval latency on the ClickHouse VM. The 30 GB Mac comparison in S15 also shows a reversal between typed requests and messages when moving from B16 to B128. DuckDB favored normalized messages in 11 of 12 retrieval comparisons. Engine and retrieval path therefore matter. |
| Common-string search is frequent and requests are JSON strings | [Matched primary VM thresholds](#serial-break-even-shares) | Under the tested settings, the estimated serial crossing for the common strings ranged from 0.74% to 2.23% of calls. The search scans were unindexed and the literal's selectivity was measured separately. |
| Request fields can be stored with explicit types | [Typed-control comparisons](#matched-clickhouse-typed-requests-and-duckdb) and [mixed runs](#mixed-and-dedicated-retrieval-throughput) | Typed fields reduced search overhead. At the tested Runpod 10% mix and 256-row cap, normalized messages sustained higher throughput even though the serial estimate favored typed requests. The throughput crossing is unmeasured. |
| Offline construction or live merging has a small memory budget | [Maintenance sweep](#compression-and-maintenance) | Applying B128 only to the body and content columns reduced median peak merge allocation from 3.45 to 1.68 GiB for requests and from 4.95 to 0.98 GiB for normalized messages. Logged query latency and throughput remain separate measures. |
| The application requires insertion order and many sessions interleave | [Sort-key control and schedules](#sorting-block-and-window-size-and-encodings) | Comparing on the required key captures effects hidden by session clustering. Targets 100 and 400 test further than the observed maximum mean of 30.1. |
| Most sessions have a single turn | [Single-turn replay](#four-replay-datasets) | With no successive requests to share in-session context, index cost can outweigh savings. At B128 the normalized result was larger by 75,436 B for the tested cohort. |

### Measurement environments

The Mac used an SSD. The original VM had 32 Xeon vCPUs and 125.9 GiB of visible RAM. The VM disk type was not recorded. See [hardware receipts](../docs/ENVIRONMENT.md). The figures below describe the original measurements. They are host and database caps, not resources required to regenerate this note. The memory unit is GiB unless marked GB. Decimal MB and GB are used for reported input and stored sizes.

| Experiment | Original environment and measured configuration | Protocol location |
| --- | --- | --- |
| Eight-sample comparison | Apple M4 Pro, 12 cores and 24 GiB RAM. Mac storage cap 7.92; 21-day B128 comparison used a VM under a 40 GiB cap. | S1 and the saved paired byte ledger. |
| Key/window, shared dictionaries, mapped keys and estimator | Mac storage controls use 7.92–13; some mapped-key controls use VM 30. CH-E runs used a 13.04 GiB per-query limit. | S2–S3 and [CH-E measurements](../results/pvldb_che/). |
| Four replay datasets | ARM Lima guest, 6 CPUs and 16 GiB RAM; the effective ClickHouse server limit was 13.08 GiB in the reported ARM guest example. Session-key and replay-time-key results are separate. | S2 and [replay query summaries](../results/eab/rev14/20261109_generalization_v1/all_query_summaries.csv). |
| Main query and merge experiments | Linux GCP n2-standard-32, Xeon 2.80 GHz, 32 vCPUs and about 125.9 GiB RAM. VM query jobs used 16 vCPUs under a 60 GiB cap; the maintenance and scheduling groups used 30–40 GiB caps. | [VM measurements](../results/eab/rev11/20261105_845d8da0/practical/), [earlier controls](../results/eab/rev10/) and [experiment guide](../docs/EXPERIMENTS.md). |
| Mac query variants, encoding controls, and mixed replay | Tier-2 serial variants use 18 GiB. Final typed ClickHouse comparisons use 8.5 GiB; DuckDB uses 8 GB. The mixed replay group uses 8 GiB. The aggregation and insert groups vary by pass between 8 and 10 GiB. | S4–S6 and [mixed replay results](data/S5_mac_mixed.csv). |
| Runpod | EPYC 9655, 16 vCPUs, 64 GB RAM, 100 GB temporary disk, ClickHouse cap 32 GiB and two merge workers. For paired read-cap experiments, Q2 uses the default reader limit or a 256-row limit; the 21-day scale tests use 256 rows. | S4–S5 and [Runpod results](data/S5_runpod_mixed.csv). |

### Verification and scope

Run `make verify PY=python3.11` at the public repository root. The command checks the saved evidence, including the two controls in S21 and S22. From this directory, `python3.11 -IB controls.py` separately recalculates S2, S4 and S16 from supplied aggregates. The [ledger](REBUILD.json) identifies the original measurement files by digest. The [main guide](../README.md) describes which measurements can be repeated from separately obtained public sources. [Figure S1](figures/fig_s1_vm_costs.pdf), [Figure S2](figures/fig_s2_interleaving.pdf) and their [source points](figures/figure_sources.json) are included.

## S8. Matched encoding tests

The [encoding study](../results/pvldb_mechanism/20261227/REPORT.md) holds the message objects constant. At level 3, using one frame per stream with a 512 MiB window and identical length-prefixed encodings saved 7.0–21.7% across eight inputs. This stream comparison excludes native column and table overhead. The [per-sample measurements](data/S8_MECHANISM.csv) and [native serialization controls](data/S8_NATIVE_ENCODINGS.csv) distinguish this comparison from the ClickHouse totals in S9.

The Runpod B128 comparisons used 6,994,706 B for typed requests and 4,649,027 B for messages on OH, and 6,741,204 B and 5,738,149 B on Apr 21. Relative to typed requests, the reductions were 33.5% and 14.9%. The two samples give an encoding check separate from the 30 GB Mac comparison. The Mac prefix run recorded background merge failures, listed in the native serialization file.

The offline control encoded each identical message object with a length prefix. One representation kept every occurrence and used counts to separate requests. The other retained each object once per session and kept an ordered list of identifiers for each request. We compressed each stream in a single frame with a 512 MiB window. Sharing saved 7.0–21.7% relative to the stream with every occurrence.

## S9. B128 reconstruction

This section preserves the earlier request-body-only analysis and the check over six intervention orders. S10 supplies the current table of signed contributions for both layouts. The two analyses agree on total bytes at level 3. Their frame, window, other and index terms have different definitions.

All 24 rebuilt tables matched historical compressed and uncompressed merge sizes. Nine tables required selected merge orders. For Jan 28, 13 intermediate merges were inferred from separate runs. Recompression reproduced all 376 rebuilt data frames byte for byte, including 84 request-body frames. All 83,279 reconstructed requests matched their source hashes. The historical part files are unavailable for an independent file hash comparison.

For each sample we applied frame joining, window widening and omission of repeats in all six orders at level 3. If omission came first, we projected the retained bytes onto their original frames and skipped empty frames. At each step we divided the byte decrease by the initial request table size. Removing repeats reduced storage in all 48 cases. For Jan 28, joining frames saved 5.1–12.5 percentage points depending on the order. The ranges describe interactions for the same request bodies. The signed frame contribution in S10 also changes the message table and index.

The [reconstruction report](../results/pvldb_mechanism/20261227/native_eight/REPORT.md) details the intervention order and limitations. See [contributions in bytes](data/S9_ATTRIBUTION.csv), [all six orders](data/S9_ORDER_SENSITIVITY.csv), [physical components](data/S9_PHYSICAL.csv), [rebuilds](data/S9_REBUILDS.csv), and [table checks](data/S9_TABLE_CHECKS.csv). The five contributions in this earlier protocol add to the measured saving for each specified order. They depend on the order in which the three changes are applied.


## S10. Symmetric compression

The [level 3 denominator and order checks](data/S10c_ATTRIBUTION.csv) join the physical byte decomposition with the six request-body orders in S9. Dividing the change in sequence bytes by the reduction from removing repeats alone gives 70.6–88.5%. Dividing by the original net saving gives 18.2–115.3%. In the Jan 25 sample, 79,059 B divided by 68,570 B exceeds one because negative terms offset part of the saving. The order checks change the request bodies alone and use the original request size as denominator. In S10 and S16, Wide denotes a 512 MiB compressor window. S23 uses Wide for a physical ClickHouse part format. [Derivation](../results/pvldb4_attribution/REPORT.md).

The [protocol and checks](../results/pvldb_symmetric/20261227/REPORT.md) cover all 24 combinations of eight public samples and three levels. The reference measurement is fully merged B128 at level 3. We preserved overhead outside the compressed data frames and changed the compressed streams offline. All 376 original rebuilt frames matched when recompressed at level 3. Results at levels 9 and 19 describe recompression, with no latency or merge claims.

For each compression level, Δ₀, Δ₁ and Δ₂ denote the net saving in bytes with the initial frame boundaries, after joining frames within each file, and after widening the window to 512 MiB, respectively. At the final scope, R, D and I are the sizes of the request table, message table and request index. F is the size of the request table after removing later occurrences of each message from its arrays while holding the other charges fixed. The signed terms in Tables 3 and 5a are Frame boundary (Δ₀ − Δ₁), Window (Δ₁ − Δ₂), Repeats (R − F), Representation (F − D) and Request index (−I). Their sum is Net saving (Δ₀). A negative frame contribution means that joining frames saved more bytes in the message layout. Message identity and order remain defined by the request index.

- [Signed contributions, per request and per sample](data/S10_SYMMETRIC.csv)
- [Three paired stages per condition](data/S10_STAGES.csv)
- [Compressed sequence costs](data/S10_SEQUENCES.csv)
- [Summary ranges and denominators](data/S10_SUMMARY.csv)
- [Single-turn control, level 3](data/S10_SINGLE_TURN.csv)

At level 3, using the Jan 25 replacement from S23, copy instructions account for 70.6–88.5% of the bytes saved by removing repeated messages. The sequence share divides the change in sequence section bytes by the total reduction from omitting repeats. The original and widened percentages each use the request layout at the indicated level and scope. The sample decomposition divides every term by the original level-3 request bytes. Table 5a uses the Jan 25 replacement from S23 and a distinct copy share with Δ₂ as its denominator (S33). The eight samples are descriptive observations and may share content.

For Figure 2b, use the level-3 OH row in [S10](data/S10_SYMMETRIC.csv). The JSON request sizes in bytes were 7,159,390, 6,349,085 and 6,059,855. The corresponding message sizes including the index were 4,647,668, 4,647,862 and 4,647,862. The differences give Δ₀, Δ₁ and Δ₂. The 194-byte increase came entirely from the index. Figure 2a illustrates the example in Table 1. Its box widths do not represent byte counts.

In the joined, 512 MiB window control at level 3, the sequence sections that encode copy instructions accounted for 78.9–91.4% of the reduction **before subtracting the request index cost**. This comparison combines removal of repeated messages and the change in representation. It excludes the effects of joining frames and widening windows. The share is a net change in encoded bytes.

For each sample divide `repeat_seq_B + other_sequence_B` by `repeats_B + other_B`. The denominator equals `wide_request_B - wide_message_B`. Use [S10](data/S10_SYMMETRIC.csv) with the [S23 Wide part row](../results/pvldb8_wide/SYMMETRIC.csv) for Jan 25.

| Sample | Sequence bytes saved | Total bytes saved before index | Share |
|---|---:|---:|---:|
| v2d0224 | 1,026,003 | 1,299,621 | 78.9% |
| v2d0128 | 4,187,860 | 5,050,881 | 82.9% |
| v2d0503 | 582,046 | 636,847 | 91.4% |
| v2d0423 | 1,572,043 | 1,758,250 | 89.4% |
| v2r0125 | 114,658 | 127,653 | 89.8% |
| v2r0412 | 108,416 | 134,867 | 80.4% |
| v2r0421 | 1,018,214 | 1,116,269 | 91.2% |
| ohs21 | 1,249,948 | 1,486,703 | 84.1% |

In all 24 Wide comparisons, even the sequence-section reduction alone exceeded the Wide request index cost. Dividing `repeat_seq_B` by `wide_request_index_B` gives ratios of 2.47–14.15 across samples and levels. At level 19 the sequence-section reduction accounted for 58.4–75.1% of the bytes saved by the omission step. Raising the level from 3 to 19 reduced repeat cost per request on every sample. With the original frames, the absolute saving decreased on all eight samples while the percentage rose on five because the request table also shrank. With one frame per file and a 512 MiB window, the level-19 savings were 13.1–23.7%.

### Window size and long-distance matching

We fixed the original frame cuts on every physical stream of all eight samples, including message rows and request indexes. At Zstandard level 3 we crossed 2 and 128 MiB windows with long-distance matching (LDM) explicitly enabled or disabled. We retained the original overhead outside compressed frames. The 128 MiB case with LDM enabled must recover the original compressed data on all 376 rebuilt frames. The verification decodes each of the four encodings and checks its contents against the original decoded frame. These are offline interventions, so they do not measure query latency or merge memory.

[Protocol](../code/pvldb_ldm_check/README.md) · [Paired grid](data/S10b_GRID.csv) · [Single-factor changes](data/S10b_EFFECTS.csv) · [Interaction](data/S10b_INTERACTION.csv) · [Ranges](data/S10b_RANGES.csv)

Widening the window from 2 to 128 MiB reduced normalization savings by 2.07–34.18 percentage points with LDM disabled and 9.50–43.80 points with LDM enabled. With a fixed 128 MiB window, enabling LDM reduced request storage by 2.06–5.10% and normalized storage by 1.94–9.31%. The saving rate rose on seven samples. At 2 MiB, request storage increased on seven samples when LDM was enabled. The rate uses the request size in each condition. Neither main effect can be inferred from the joint change alone.

## S11. Retrieval diagnostics

See [S24](#s24-four-builds-and-query-protocols) for the DuckDB measurements, including the OH level 3 change from 87.0 to 41.2 ms when row groups were limited to 1,024 rows.

We used DuckDB 1.4.5 in the Mac client process with six threads and an 8 GB memory limit. The full-log tests timed five warm calls for each of 50 targets per log in three runs. Native tables used default compression or Zstandard. Parquet used Zstandard levels 1, 3 and 19 with 122,880 rows per group and an additional level-3 condition with 1,024 rows per group. In separate component tests each of three connections ran a warm-up pass and a timed pass over the same targets. Timings distinguish SQL execution, fetching and client reconstruction.

The [original DuckDB protocol](../code/pvldb_duck_cause/README.md), [continuation](../code/pvldb_duck_cause/CONTINUATION.md) and [measurement report](../results/pvldb_duck_cause/report_final/REPORT.md) document the diagnostic runs. The twelve original means per layout in S4 use 750 calls per condition. We kept the same 50 probes and took 150 timed observations per condition for each diagnostic path.

In the paired-column experiment, 40 complete Apr 21 sessions supplied 2,024 requests and 18,954 messages. Each request appeared in two columns of the same native row group. All bodies matched after reopening the database. For the same lookup predicate, mean direct retrieval was 0.115 ms for the uncompressed column and 14.554 ms for the Zstd column. The message layout was unchanged at 1.743 ms. SQL execution includes planning and result materialization. Physical placement also changes with the column. These measurements do not identify a pure decompression cost. All three paths preserved the rank in each of the three runs. See [path means](data/S11_dual_summary.csv) and [per-run means](data/S11_dual_run_means.csv).

All twelve full-log controls reproduced the original ranking and the byte totals for all 36 physical tables. In the eleven conditions where messages were faster, executing the request query took 5.90–186.09 ms more than the two message queries together. Six local HTTP controls also preserved the ranking. We verified 7,200 timed retrievals and 1,800 turn-only diagnostics in addition to the 1,350 paired-column retrievals. The earlier OH native Zstd build ran out of space, the Parquet 19 check stopped before its build, and native default was deferred. The continuation used a build-time checkpoint change for the native conditions. We excluded an intermediate native build that differed in size before running its timed queries. The completed pairs and earlier attempts remain separate in the [continuation record](../results/pvldb_duck_cause/report_final/continuation.json).

- [Full-log contrasts and turn-only projection](data/S11_contrasts.csv)
- [Execution, fetch and reconstruction](data/S11_components.csv)
- [Serialization and local transport](data/S11_routes.csv)
- [Stored sizes](data/S11_sizes.csv) and [physical encodings and actual row counts](data/S11_physical.csv)

## S12. Indexed search

The [aggregate results](../results/pvldb_factor/apr21/REPORT.md) and [run instructions](../code/pvldb_factor/README.md) describe a single Mac, the complete Apr 21 sample (287 sessions, 7,984 calls) and ClickHouse B16 after merging. The three representations are JSON requests (req), typed requests (typ) and messages with their request index (msg). Nine ASCII words match 6, 86 or 237–239 sessions. Results apply to this literal set and the content verification plan used here. The query plan differs from the earlier VM study.

The search used three hash functions for each four-character substring. With only 7,984 requests, a granule of 8,192 rows could cover the request table, so the study used 64 rows per granule. We verified candidate JSON requests against the message content in one parse, checked the complete hit sets, and inspected plans and rows read. We used one query thread per call and `max_block_size` of 16 under an 8 GiB memory limit. Each round also measured serial retrieval on 50 targets.

Both passes compare a scan to an enabled 4-gram Bloom filter using the same physical tables within a pass. Pass A has a 256 KiB filter for each 64-row granule. After inspecting Pass A, we added Pass B. It uses a 16 KiB filter and ignores the larger filter. Settings are uniform per granule. More granules in the message table mean more filters. The [original and indexed sizes](data/S12_sizes.csv) include the request index where applicable. [Pass B storage](data/S12c_sizes.csv) gives incremental bytes on top of the larger index. It does not measure the complete size of a separate build with only the smaller filter.

The driver issued 9, 12 and 32 searches per burst at 1, 4 and 32 clients. Each of three rounds included every condition. Reported p95 uses nearest ranks over 27, 36 or 96 calls. Burst rates average three runs and include dispatch. Within each pass, serial break-even estimates use the arithmetic means of the Q1 and Q2 timings. Blank crossing values indicate that one layout led for both operations. These short bursts and serial estimates do not establish sustained capacity. The two passes ran in sequence, so compare to each pass’s own scan.

| Aggregate | Pass A, 256 KiB | Pass B, 16 KiB |
|---|---|---|
| Serial retrieval | [Q1](data/S12a_q1_summary.csv) | [Q1](data/S12b_q1_summary.csv) |
| Search means, tails, throughput and rows read | [Q2](data/S12a_q2_summary.csv) | [Q2](data/S12b_q2_summary.csv) |
| Layout ratios | [Ratios](data/S12a_q2_comparisons.csv) | [Ratios](data/S12b_q2_comparisons.csv) |
| Serial thresholds and dominant layouts | [Thresholds](data/S12a_qstar.csv) | [Thresholds](data/S12b_qstar.csv) |
| Peak overlapping calls per burst | [Overlap](data/S12a_overlap.csv) | [Overlap](data/S12b_overlap.csv) |

[Query plan summary for both sizes](data/S12a_skip.csv) adds counts for the three terms in each frequency class. The 256 KiB and 16 KiB filters both skip 87.2% of request granules and 96.0% of message granules for rare words. Reading fewer rows need not reduce latency.

### Reverse order and separate filter installations

In a fresh build, we ran the 16 KiB filter first. We then replaced it with the 256 KiB filter on a copy. Each timed table contained one index on the search column. The request index for reconstruction was retained in the message layout. We checked the size after startup and compared disabled and enabled queries in each pass. This design addresses the earlier test order and storage of an unused filter. It does not randomize elapsed time or replicate a second host.

| Aggregate | 16 KiB first | 256 KiB second |
| --- | --- | --- |
| Standalone totals | [Sizes](data/S12d_sizes.csv) | [Sizes](data/S12e_sizes.csv) |
| Request retrieval | [Q1](data/S12f_q1_summary.csv) | [Q1](data/S12g_q1_summary.csv) |
| Search, p95, burst rates and rows read | [Q2](data/S12f_q2_summary.csv) | [Q2](data/S12g_q2_summary.csv) |
| Estimated serial search shares | [Thresholds](data/S12f_qstar.csv) | [Thresholds](data/S12g_qstar.csv) |


The [replication report](../results/pvldb_factor_reverse/apr21/REPORT.md) links the trial inputs and settings. [Storage totals](data/S12h_STORAGE.csv) independently reproduce the earlier arithmetic estimate for the smaller filter and the measured larger-filter sizes. [Rankings](data/S12h_RANKS.csv) and [counts of unchanged directions](data/S12h_DIRECTIONS.csv) compare each request encoding to messages, for each search frequency, filter size and enabled state. All 24 serial mean comparisons agreed across orders. At 32 clients, 23 of 24 comparisons agreed for both p95 and throughput. The exception used typed requests and common strings with the 256 KiB filter enabled. Throughput in calls/s for typed requests and messages was 53.19 and 57.23 originally, then 55.82 and 54.95 in the reverse order. This difference changed sign. Both the order and the physical installation of the small filter changed.

For rare strings and the 16 KiB filter, [mean-time crossings](data/S12h_QSTAR.csv) for typed requests against messages were 17.55% originally and 16.30% in the follow-up. The [six individual rounds](data/S12h_QSTAR_ROUNDS.csv) ranged from 10.36% to 20.76%. Those endpoints describe observed variation with repeated targets and strings.

## S13. Mixed calls with one filter

For the four-client test with rare strings, the mean of three paired message-to-typed throughput ratios agreed in direction with the serial estimate at all seven search shares. Table 8 shows the S13 point at 17.5% for four and 32 clients. The eight common-string cases in S5 use a different workload. The throughput ranges span three runs per layout. S4 reports the three filtered serial estimates. The [S13 throughput ratios](data/S13_ratios.csv) cover all seven search shares.

The [recorded design](../results/pvldb_mixcheck/apr21/PLAN.md) uses one 16 KiB Bloom filter per 64 rows and the three rare terms from Apr 21. The original estimate was 17.55% with the larger filter installed but disabled. The new server had only the small filter and a separate series of serial measurements before the mixed calls. This keeps the estimate tied to the measured system.

Each of three rounds tested 1, 4 and 32 clients and search shares of 0%, 5%, 10%, 17.5%, 25%, 50% and 100%. At each point, the two layouts received the same 160 calls in the same per-client order. Each client waited for its response before issuing the next call. Layout order alternated within each pair across rounds. Calls per second include startup skew and the wait for the last call to finish. The ratio divides the message rate by the typed request rate within a round. The observed range across rounds describes repeated executions of the same workload. It does not give an interval for a population crossover.

[Reproduction](../code/pvldb_mixcheck/README.md) · [Serial times](data/S13_serial.csv) · [All 63 pairs](data/S13_paired.csv) · [Throughput ratios by mix](data/S13_ratios.csv) · [Latency by layout](data/S13_layouts.csv) · [Bursts](data/S13_bursts.csv)

The same-server estimate was 14.21% (rounds 11.88–17.08%). At 17.5% searches the message-to-typed throughput ratios averaged 1.015, 1.031 and 0.915 at 1, 4 and 32 clients. The message layout won two, three and zero of three pairs, respectively. Agreement with the same-server serial estimate was 20/21, 21/21 and 17/21. The 17.5% grid point lies below the earlier 17.55% estimate and above 14.21%. The predicted winner at 17.5% therefore depends on the serial measurements used.

The [report](../results/pvldb_mixcheck/apr21/paired/summary/REPORT.md) covers 20,160 mixed calls, 354 serial calls and 106 warm-ups. With 32 clients, mean in-flight work ranged from 27.10 to 28.89 calls. Swap occupancy was 7.66–7.68 GiB. We did not measure swap I/O. We verified the index in query plans and disabled the database query log for this mixed run to avoid retaining target identifiers or search strings. The mixed test has no per-call count of actual marks read.

## S14. Checks before normalization

The [Exgentic loader](../code/eab_rev6/exgentic_loader.py) compares each entry with the same position in the immediately preceding call in its session. Equal role and content preserve the previous object and its timestamp. Other entries receive the current span end time. A moved message can therefore acquire a new timestamp. The [numbering step](../code/eab/stage.py) reuses known objects and matches other entries by full message JSON, including time, in occurrence order. The [token estimate](../code/eab/common.py) rounds the UTF-8 content length in bytes divided by four up to the next integer. [Customer keys](../code/pvldb7_map/README.md) use Exgentic session prefixes or OpenHands run names as proxies.

The staged request table is itself built from normalized message rows. Comparing reconstructed bytes against that table alone could miss errors introduced during normalization. This audit also serializes requests straight from the pinned public loaders before message identifiers are assigned. It compares request keys and UTF-8 bytes in sequence with the staged API table. It separately computes matching session sets from the loader and from staged message content on both main query samples. The checks share the loader and canonical serialization convention with the original pipeline. They test preservation across staging and cannot recover fields that the public logs omit.

[Source checks](../code/pvldb_source_oracle/README.md) · [Requests by sample](data/S14_samples.csv) · [Search set comparisons](data/S14_q2.csv)

All 83,279 keys and 10,667,001,454 body bytes from the eight samples matched. The sums of their per-sample session counts came to 3,678. For nine strings on OH and nine on Apr 21, matching substrings in message content returned the same session sets before and after numbering. Those 18 comparisons include the six predicates used in the VM experiment. The [verification record](../results/pvldb_source_oracle/20261227/report/VALIDATION.json) covers the eight storage samples. The separate 21-day query comparison is outside this audit.

## S15. Matched scale comparison

[Configuration and commands](../code/pvldb3_scale/README.md) · [Build decisions](../results/pvldb3_scale/CONTINUATION.md) · [Six conditions](data/S15_summary.csv) · [By target](data/S15_by_probe.csv) · [Ratios](data/S15_ratios.csv) · [Read counters](data/S15_diagnostics.csv) · [Reversed build order](data/S15b_summary.csv)

The Mac ran ClickHouse 26.10.2.103 with a 13 GiB limit and one background worker. Searches used six threads, no filters and a query block limit of 256 rows. The JSON path checked messages inside candidate bodies. Typed requests exposed content fields directly. The 21-day public input contains 206,915 requests over 9,078 sessions. The format comparison covers six conditions, one for each combination of three storage formats and two compression settings. We started a fresh local ClickHouse process for each condition and fully merged the parts. Sessions were loaded in session order. After a warm-up we timed three repetitions for 30 request targets and three common strings. Each string received equal weight in the aggregate search mean. Table 7 identifies the strings by session counts. Compute the retrieval SD in Table 7 across 30 target means from the by-target CSV. The summary CSV instead gives the SD of all 90 retrieval calls. Each string's SD is across three timed calls. The earlier Runpod measurements in S4 and S5 use a different host and do not supply the JSON baseline for the Mac comparison.

Table 7 reports the six conditions in the format comparison. For each compression setting, divide the difference in storage by the size of the corresponding request table. The B128 JSON table occupied 180,293,364 bytes in this query experiment and 180,316,552 bytes in the separate storage experiment in S1. Both comparisons give a saving of 25.7% after rounding. Comparing B16 messages with B128 JSON on the same S15 input gives a 19.9% storage saving, calculated as 100 × (180,293,364 − 144,497,954) / 180,293,364. This comparison changes both the layout and the compression setting. Mean retrieval times were 27.59 and 11.10 ms, respectively.

The [individual search times](data/S15_by_probe.csv) and the [means over three strings](data/S15_summary.csv) yield slightly different [serial estimates](../results/pvldb8_queries/crossings.csv) at B16. Relative to typed requests, messages saved 37.6% of storage and added 7.5154 ms per retrieval. For C1, messages saved 495.9920 ms per search, giving a crossing at 1.4926%. Averaging C1–C3 first gives a saving of 495.5007 ms and a crossing at 1.4941%. Both estimates round to 1.49%.

For B16 and C1, applying the S4 serial estimate to JSON and typed requests gives 0.1184%. For JSON versus messages, the [C1 estimate](../results/pvldb8_queries/crossings.csv) is 0.1723%. For typed requests versus messages the [S30 alternating-order test](#s30-balanced-orders-and-server-assembly) gives 1.41% over 24 rounds. The 1.4926% estimate above is from the separate S15 format comparison. For JSON versus messages, averaging C1–C3 first gives 0.19% at B16 and 0.32% at B128. Messages were faster than typed requests on both operations at B128.

The comparison of typed and message retrieval at B128 prompted two additional builds in reverse order. The separate CSV retains both original and repeated observations. CompressedReadBufferBytes reports decompressed output from ClickHouse buffers. For two-query retrieval, counters are summed per request. These counts cannot identify how many milliseconds decompression contributed. The original build failures before timing remain in the build record. The individual request arrays and the search literals are excluded.

## S16. Predicting two storage costs

[Analysis and commands](../results/pvldb3_model/REPORT.md) · [Features](data/S16_features.csv) · [Main comparison](data/S16_comparison.csv) · [Level 3](data/S16_level3.csv) · [Per-fold results](data/S16_folds.csv) · [Pooled fits](data/S16_all_fit.csv) · [Errors](data/S16_scores.csv) · [Sensitivity](data/S16_sensitivity.csv) · [Index check](data/S16_index_profile.csv) · [Index with replay timestamps](data/S16_profile_with_layout.csv)

### Observed and predicted bytes per request

For each sample, we counted repeated occurrences per request and summed the serialized lengths of those occurrences in KiB per request, excluding array delimiters. At level 3 we fitted nonnegative least squares with no intercept. We weighted each sample equally. On all eight samples the fitted repeat cost in bytes per request was 1.63 times reuse count plus 0.21 times reused KiB. The table gives held-out predictions from separate fits, each trained on the other seven samples. The single-turn replay entered no training fold. Its zero repeat cost follows from its construction.

| Sample | Reused count | Reused KiB | Repeat B | Repeat estimate B | Index B | Index estimate B |
| --- | --- | --- | --- | --- | --- | --- |
| Feb 24 | 28.3 | 181.5 | 60.4 | 89.8 | 12.3 | 12.3 |
| Jan 28 | 27.7 | 73.2 | 95.9 | 58.1 | 8.2 | 8.1 |
| May 3 | 38.2 | 88.6 | 80.1 | 81.2 | 16.2 | 16.2 |
| Apr 23 | 64.3 | 149.6 | 111.1 | 155.1 | 15.5 | 15.5 |
| Jan 25 | 29.0 | 39.4 | 60.9 | 54.7 | 10.6 | 12.4 |
| Apr 12 | 28.8 | 287.4 | 109.2 | 106.5 | 17.6 | 20.5 |
| Apr 21 | 38.0 | 71.6 | 85.3 | 75.4 | 15.0 | 15.0 |
| OH | 46.1 | 240.7 | 145.6 | 119.2 | 8.8 | 8.9 |
| Single turn | 0.0 | 0.0 | 0.0 | 0.0 | 27.1 | 27.5 |

Repeat bytes measure the reduction from omitting later occurrences in the Wide request stream. The index columns use the original B128 index and the calibrated ordered-column estimate described below. The settings differ, so subtracting these columns cannot predict net savings. Jan 25 and Apr 12 both reused about 29 messages per request. On Apr 12 the corresponding text was 7.30 times as long and repeat cost was 1.79 times as high.

### Sensitivity to sample selection

In leave-one-out tests on the eight samples, mean absolute error (MAE) in bytes per request was 25.02 for the training mean, 26.87 for count alone, 44.12 for length alone and 19.69 for both predictors. The two-variable model had lower absolute error than the mean in five of eight folds. Its largest error was 43.96 B per request on Apr 23.

We repeated the entire analysis after removing one sample at a time. Each deletion excludes one sample from both training and evaluation. The remaining seven each serve as the held-out sample once, with the other six used for fitting and for the baseline mean. The two MAE columns are in bytes per request. Wins count held-out samples on which the two-variable model had the smaller absolute error.

| Removed before refitting | Evaluated samples | Training mean MAE | Count + length MAE | Model wins |
| --- | --- | --- | --- | --- |
| None | 8 | 25.02 | 19.69 | 5 |
| Feb 24 | 7 | 23.69 | 21.49 | 4 |
| Jan 28 | 7 | 28.75 | 17.69 | 5 |
| May 3 | 7 | 26.62 | 23.47 | 5 |
| Apr 23 | 7 | 25.84 | 17.19 | 5 |
| Jan 25 | 7 | 23.76 | 21.96 | 5 |
| Apr 12 | 7 | 26.21 | 26.72 | 3 |
| Apr 21 | 7 | 27.62 | 21.71 | 5 |
| OH | 7 | 19.28 | 24.03 | 3 |

Removing OH reversed the ordering. On the seven Exgentic dates, MAE was 24.03 B for the two-variable model and 19.28 B for the training mean. The reversal also holds using the one-decimal inputs in the displayed table. Removing Apr 12 gave a smaller reversal. These predictions depend on the sample composition, and the training sets overlap. This exploratory check cannot establish an advantage on a new service.

### Index estimation and ordering

For the B128 index, a model based on new-message and session counts per request with a nonnegative intercept had MAE 5.71 B. A subsequent model using the repeat count and length had MAE 4.10 B. The training mean had MAE 3.49 B. The [sensitivity file](data/S16_sensitivity.csv) identifies the reuse-based index fit by `target=index` and `include_edit=False`.

In an exploratory check we compressed ordered index columns alone in 1 MiB blocks at level 3 with a 128 MiB window. We added the training samples’ median difference in total bytes between the actual and proxy index before dividing by the held-out request count. MAE fell from 2.10 B to 0.61 B. This method requires constructing the ordered columns first. Shuffling the identifiers within each request increased their compressed size on every coding sample, even with counts and lengths fixed. The replay tables contain an extra timestamp column omitted in the first calculation. The table above uses the corrected file including that column. Three other replays in the same file extend only the index check.

## S17. Call search and cache state

[Protocol and commands](../code/pvldb3_ops/README.md) · [Aggregate observations](data/S17_summary.csv) · [Answer checks](../results/pvldb3_ops/apr21/trial2/report/VALIDATION.json) · [Residency checks](../results/pvldb3_ops/apr21/trial2/report/CACHE_CHECK.json)

We tested JSON requests, typed requests and messages at B16 with one thread, 64-row groups, a 16-row query block limit and no search filters. To return calls, the message layout matched the identifiers of messages containing the literal against each request’s ordered index. Both JSON searches parsed every request without a candidate filter. We checked all distinct session and turn pairs against the canonical scan. For server reconstruction, a single SQL query serialized typed fields or joined the message rows to index positions and restored their order.

We excluded 280 warm-up calls. All 1,572 timed results passed the byte or identifier-set checks. Within each randomized round we ran each target cold and then warm. Before each cold call we cleared the ClickHouse mark cache and evicted active data files from the operating system page cache. We used `mincore` to check resident pages and server counters to check cache hits. Device caches remained uncontrolled, and fixed cold-before-warm ordering limits causal interpretation.

Across three Apr 21 rounds, each of the 50 retrieval targets returned canonical JSON. The directly stored JSON needs no assembly. Typed and message data were assembled either in the client or in SQL. A case-sensitive search for the substring `Error` in message content matched 215 sessions and 5,628 calls. The rare string matched 6 sessions and 108 calls. A matching call may carry an earlier error in its history. Distinct call identifiers do not count independent error events.

The underlying record contents are excluded. These local checks do not certify an external release.


## S18. Copy instructions

[Decoder and reproduction instructions](../code/pvldb6_sequence/README.md) · [Results](../results/pvldb6_sequence/REPORT.md) · [Stream totals and match-length quantiles](../results/pvldb6_sequence/SUMMARY.csv) · [Length bins](../results/pvldb6_sequence/BINS.csv) · [Changes by component](../results/pvldb6_sequence/DECOMPOSITION.csv)

We checked 12,520,643 instructions in 84 reconstructed B128 request frames across eight samples. In each sample, matches of at least 1 KiB accounted for 1.68–12.35% of instructions and 93.64–98.45% of copied bytes. Means per request divide stream totals by the request count. Instructions can cross request boundaries. The two input paths used the same decoder. [Frame replay](../results/pvldb6_sequence/REPLAY.json) checks the reconstructed compressed streams against the rebuilt frames. In the [symmetric decomposition](../results/pvldb6_sequence/DECOMPOSITION.csv), fewer instructions account for 13.1–55.4% of the net decline in sequence bytes, and lower mean bytes per instruction for 44.6–86.9%. The second share exceeds half on seven samples. These shares split the net change in the sequence section. They do not allocate individual instructions to messages.

For the separate single-frame, 512 MiB window comparison at level 3, removing repeated messages reduced the sequence section by 42.67–121.78 bytes per request. Additional bits for copy distances accounted for 42.5–65.6% of this reduction. Dividing by all bytes saved in the repeat-removal step gives 30.0–58.0%. Neither denominator includes the other changes contributing to net storage savings. The symmetric count and mean-size decomposition and the bit-level accounting describe the same reduction and must not be added together.

## S19. 30 GB cache and concurrent searches

[Methods](../code/pvldb6_scale/README.md) · [Verification](../results/pvldb6_scale/report/VALIDATION.json) · [Results](../results/pvldb6_scale/REPORT.md) · [Serial latency](../results/pvldb6_scale/report/serial.csv) · [Burst throughput](../results/pvldb6_scale/report/bursts.csv)

We used new B16 builds for typed requests and messages. Reading the nine pinned shards again verified all 206,915 canonical requests, 29,996,366,328 body bytes and five matching session sets. Separate database checks compared the complete ordered byte streams for both representations. Retrieval timing used the same 30 targets as S15. The 30 GB format comparison used the default `index_granularity` of 8,192 rows per index entry. The Apr 21 filter comparison in S26 used 64. The message part differed by 161 stored bytes from the earlier build. We retained this discrepancy and kept the timings separate from S15. For the serial tests each cold call preceded its warm counterpart. Pages and mark-cache misses were checked. Device caches remained uncontrolled. The concurrent tests measured short synchronized searches for one rare and one common string. They do not measure sustained capacity.

### Warm serial estimates in the cold/warm test

The three rows summarize the B16 comparison of typed requests with messages (37.6% storage saving). Arrows run from typed requests to messages. Each warm query followed a cold run. For the rare group we averaged three search times before computing the crossing. The [pooled means](../results/pvldb8_queries/crossings.csv) and [round measurements](../results/pvldb10_checks/rounds.csv) use the same targets.

| Search | Retrieval (ms) | Search (ms) | Pooled share | Rounds 1 / 2 / 3 (%) |
| --- | ---: | ---: | ---: | ---: |
| C1 | 27.90 → 33.27 | 869.8 → 140.5 | 0.73% | 1.33 / 0.72 / 0.38 |
| Medium | 27.90 → 33.27 | 650.8 → 132.4 | 1.03% | 1.44 / 0.96 / 0.68 |
| Rare mean | 27.90 → 33.27 | 669.6 → 117.6 | 0.96% | 1.45 / 0.94 / 0.58 |

## S20. Prefix trees

[Rebuild instructions](../code/pvldb6_append/README.md) · [Measurements and exclusions](../results/pvldb6_append/README.md) · [Layout sizes](../results/pvldb6_append/summary.csv) · [Verification](../results/pvldb6_append/VALIDATION.json) · [Preliminary attempts](../results/pvldb6_append/ATTEMPTS.json)

A node represents one distinct prefix within a session. An append operation reuses the longest existing prefix before adding the suffix. The single terminal link is sufficient for an empty or edited history as well. We compared each setting across three layouts within the same build protocol, including each layout's ordered list or terminal index. The 48 cells use 83,279 distinct requests six times. Intermediate failed attempts are excluded from storage comparisons. The tree saved 0.08–1.48% of the bytes of the list-based layout across 16 pairs. Latency of parent traversal was not measured. The original tree reduced storage by 0.08–1.48% at B16 and 0.08–0.73% at B128. On Apr 21 at B128, the tree required 565 additional nodes and 6,430 extra data bytes. Its index shrank by 48,094 bytes, saving 41,664 bytes overall. See S23 for the separate Jan 25 rebuild.

## S21. Small edits

[Protocol and replay commands](../code/pvldb7_edits/README.md) · [Observed differences](../results/pvldb7_edits/profile.csv) · [Storage measurements](../results/pvldb7_edits/sweep.csv) · [Original plot](../displays/v7_edits.pdf) · [Attempts](../results/pvldb7_edits/attempts.json)

The S21 Jan 25 edit sweep used automatic part selection. Figure 3 uses the fixed-format sweep in S23 for Jan 25 and retains the Apr 12 sweep below. Across eight logs, 27,819 of 3,016,264 aligned pairs differed (0.92%, at most 2.33% per log). The differing span was 1–32 bytes in 1,385 pairs (0.046% of all pairs) and longer in 95.0% of changed pairs. We then edited two logs selected for their low and high original savings. Adding about 0.1% edits left positive savings for both edit sizes on both logs. At 3.81% on Jan 25, all six comparisons favored messages. At 4.76%, all six favored requests. On Apr 12, all six favored messages at 33.66%. At 42.07%, one-byte edits gave median savings of −0.48% (range −0.88% to 3.21%) and 32-byte edits gave 0.53% (0.36% to 3.01%). All six favored requests at 50.49%. The curves are nonmonotonic. On Jan 25 the message part was Compact at the 10% target and Wide at 25%. The sweep does not isolate the effect of this transition or establish why savings rose again at high edit rates. These measurements bound changes in ranking between tested conditions, with no universal threshold. The 128 pairs include repeated builds of the same original calls. The 160,295 checks per layout count those calls repeatedly.

## S22. Customer keys and replay controls

[Design and limitations](../code/pvldb7_map/README.md) · [Map costs](../results/pvldb7_map/summary.csv) · [Trajectory replays](../results/pvldb7_map/replay.csv)

Adding each benchmark session-to-tenant table to the original message representation left 10.4–38.5% of request bytes saved across the eight samples. All 83,279 requests matched their session's tenant key. In the separate 3 GB trajectory replays, savings were 25.4% on SWE-agent and 28.7% on SWE-rebench with a session key and B128. These reconstructed inputs are outside the eight-sample range and do not provide independent measurements from a deployed service. See S23 for the revised map-inclusive range.

## S23. Jan 25 Wide parts and observed differences

The [level 3 frame ledger](../results/pvldb8_wide/grid_3.json) records the request index under `layout.req_idx`. Combining five frames into one reduced the sequence count from 3,570 to 3,513 but increased the sequence section by 645 bytes and the literal section by 387 bytes. Frame and block headers together shrank by 37 bytes. Thus the index grew by 995 bytes. These are observed changes in encoding size. They do not isolate one compression decision.

[Measurement and check commands](../code/pvldb8_wide/README.md) · [Merged sizes](../results/pvldb8_wide/builds.csv) · [Edit sweep](../results/pvldb8_wide/sweep.csv) · [Observed differences](../results/pvldb8_spans/spans.csv)

### Replacing one storage comparison

The original Jan 25 message table used a Compact part. Its 1 MiB compression block limit prevented the intended B128 setting from taking effect on the payload. The revised test set `min_bytes_for_wide_part=0` and `min_rows_for_wide_part=0` on both payload tables. A ClickHouse Wide part stores columns in separate files. This change is distinct from widening the Zstandard window in S10.

For the session and insertion keys we replayed the same 1,472 requests in 16 original batches ordered by UTC span end time, breaking ties by source position. Each batch held at most 1,000 requests or 4 MiB of request bodies. After a warm-up build we recorded three fully merged builds per setting. The request index remained Compact unless specified. The measurements include its bytes and all active-part metadata.

| Setting and key | Request bytes | Message bytes including index | Index bytes | Saved |
|---|---:|---:|---:|---:|
| B128, session | 643,140 | 531,078 | 15,591 | 17.42% |
| B128, session, Wide index | 643,140 | 531,301 | 15,814 | 17.39% |
| B128, insertion | 652,274 | 551,546 | 24,613 | 15.44% |
| B16, session | 727,141 | 531,078 | 15,591 | 26.96% |
| Default, session | 1,509,578 | 583,525 | 18,959 | 61.35% |

For Table 4 and Figure 1, replace the Jan 25 Default and B128 rows in S1 with the session-key results above. The order comparison in Table 4 uses the two B128 keys with a Compact index. On Jan 25, B128 saved 112,062 bytes versus 68,570 in the original build. Across eight samples the revised level-3 saving was 17.4–38.8% of request bytes. Switching both layouts from Default to B128 reduced the absolute saving by 87.9–98.3%. Including the [session-to-customer tables](../results/pvldb7_map/summary.csv) adds 1,621 bytes on Jan 25 and leaves 17.2–38.5% saved across samples. The other seven samples are unchanged. S1's earlier VM repeats used the original protocol.

For Table 5a, the [revised components](../results/pvldb8_wide/SYMMETRIC.csv) at level 3 sum to 112,062 bytes. Each body column already fit in one frame. Joining frames within each file left both body sizes unchanged and increased the request index from 15,591 to 16,586 bytes. This accounts for the entire 995-byte drop in the saving (0.2 percentage points after rounding). The [stage sizes](../results/pvldb8_wide/STAGES.csv) show no further change from widening the window. Omitting repeats saved 89,597 bytes and the remaining representation differences saved 38,056 bytes. The joined index offsets 16,586 bytes of these savings. The [sequence data](../results/pvldb8_wide/SEQUENCES.csv) use the same intervention order as S10. Levels 9 and 19 are offline recompressions with overhead held fixed. The separate tree control used session-grouped loading as in S20 and occupied 530,567 bytes at both B16 and B128.

### Observed widths and injected edits

The [alignment procedure](../code/pvldb8_spans/README.md) compares adjacent requests in each session, at positions with the same role and tool name and two nonempty content fields. After removing a common byte prefix and a disjoint suffix, the width is the longer remaining UTF-8 byte length. Shifts, replacements and distant edits can all produce long spans. Among 3,016,264 comparable positions, 27,819 differed (0.92%). Only 1,385 differed over 1–32 bytes (0.046% of all positions). The distribution below conditions on a difference.

| Width in bytes | 1 | 2–32 | 33–256 | 257–1,024 | 1,025–4,096 | 4,097 or more |
|---|---:|---:|---:|---:|---:|---:|
| Differing positions | 14 | 1,371 | 10,171 | 7,980 | 3,087 | 5,196 |

Figure 3 tests sensitivity to small edits. It combines the Jan 25 Wide sweep in S23 with the Apr 12 sweep in S21. Both edit widths use the same eligible positions. The Jan 25 generator selected from 40,630 eligible recurrences and divided the number changed by all 42,649 comparable positions. The unmodified edit control used a separate loading procedure. For each positive rate we compared the same edited requests across both layouts for each of three seeds.

All three seeds favored messages at 14.29% added one-byte changes and requests at 15.24%. For 32-byte changes the corresponding limits were 15.24% and 16.19%. These intervals bracket observed rank changes. The earlier 3.81–4.76% interval in S21 applies only to automatic part selection. The high-rate curves are nonmonotonic even under forced Wide parts. This experiment does not establish the cause of the upturn.

## S24. Four builds and query protocols

[Format comparison by target](data/S15_by_probe.csv) · [Cold/warm test by cache state](../results/pvldb6_scale/report/serial.csv) · [Crossing calculations](../results/pvldb8_queries/crossings.csv) · [Table generator](../paper_pvldb/scripts/pvldb8_queries.py)

Archived CSV files identify the four tests by number in the order shown below. Each test used its own tables.

| Test | Purpose on the same 30 GB input | Results |
| --- | --- | --- |
| Format comparison | Three formats, B16 and B128, three warm trials | Table 7, S15 |
| Cold/warm test | Fresh B16 tables, three paired cold and warm rounds | S19 |
| Mixed workload | B16, four clients mixing retrieval and search over three rounds per share | S25 |
| Alternating-order test | B16, 24 alternating rounds and a separate 11-round three-format test | S30 |

### Comparing the same search across builds

The S15 format comparison and S19 cold/warm test use the 30 GB Mac input from 21 UTC days, including Apr 21. The format comparison covers the six layout and compression combinations in S15. The cold/warm test uses the separate pair of B16 tables in S19. Both used the same 30 retrieval targets and complete session sets for substring search. Retrieval includes client reconstruction. The queries below ran serially without search filters. Each search used up to six threads with `max_block_size` set to 256 rows. This processing limit is separate from the compression block size.

The format comparison used a warm-up followed by three calls per target. The three common strings C1, C2 and C3 matched 8,194, 6,255 and 6,058 of 9,078 sessions. The cold/warm test paired each cold call with a warm repeat in three shuffled rounds. It included C1, a medium string matching 3,095 sessions and three rare strings matching 99, 182 and 184. The cold procedure cleared cached row-group offsets and evicted table pages. Device caches remained uncontrolled. The [build report](../results/pvldb6_scale/REPORT.md) explains an initial size assertion and the subsequent byte and session-set validation. We retained the 161-byte on-disk difference in the message table and kept both timings separate.

For typed B16 requests let a be the extra mean retrieval time for messages and b the mean search time saved. The estimated search share at equal serial cost is 100a/(a+b) percent. Times below are milliseconds, with typed requests first and messages second. Grouped rows average search times before evaluating the fraction.

| Test | Pages | String | Retrieval | Search | Estimated share |
|---|---|---|---:|---:|---:|
| Format comparison | warm | C1 | 20.08 → 27.59 | 632.56 → 136.56 | 1.49% |
| Format comparison | warm | C2 | 20.08 → 27.59 | 596.51 → 130.94 | 1.59% |
| Format comparison | warm | C3 | 20.08 → 27.59 | 653.43 → 128.48 | 1.41% |
| Format comparison | warm | C1–C3 mean | 20.08 → 27.59 | 627.50 → 132.00 | 1.49% |
| Cold/warm test | warm | C1 | 27.90 → 33.27 | 869.78 → 140.51 | 0.73% |
| Cold/warm test | warm | Medium | 27.90 → 33.27 | 650.80 → 132.39 | 1.03% |
| Cold/warm test | warm | Rare mean | 27.90 → 33.27 | 669.63 → 117.65 | 0.96% |
| Cold/warm test | cold | C1 | 31.45 → 39.58 | 1110.85 → 158.59 | 0.85% |
| Cold/warm test | cold | Medium | 31.45 → 39.58 | 804.43 → 153.86 | 1.23% |
| Cold/warm test | cold | Rare mean | 31.45 → 39.58 | 699.33 → 142.82 | 1.44% |

For C1 the pooled values in the format comparison and cold/warm test were 1.49% and 0.73%. The three warm rounds in the cold/warm test yielded 1.33%, 0.72% and 0.38% (S28). The timing drift and cache protocols confound a comparison of builds. The alternating-order test gave 1.41% over 24 rounds (S30). Across the three common strings in the format comparison the range is 1.41–1.59%. The format comparison mean also rounds to 1.49%. These are conditional serial estimates. They describe neither uncertainty across independent logs nor measured throughput crossings.

### Host, compression and concurrency controls

The [environment table](#measurement-environments) distinguishes the Mac, Linux VM, local guest and Runpod. The 30 GB Mac tests used a 13 GiB allocation limit. The historical Runpod 21-day comparison in S5 used JSON requests with a 32 GiB limit. Its typed comparison used OH and Apr 21. Latencies from different hosts are kept separate.

At Zstandard level 3, Default used 64 KiB–1 MiB compression blocks and a 2 MiB window with long-distance matching (LDM) disabled. B16 and B128 used the named size in MiB for both the compression block and window, with LDM enabled. B128/W2 retained the 2 MiB window and disabled LDM. The separate frame controls also tested a 2 MiB window with LDM and a 128 MiB window without it. Body-only B128 left nonpayload columns at Default. Peak merge memory refers to the largest individual successful merge allocation.

In S12 the Apr 21 Mac comparison used a scan or a 16 or 256 KiB Bloom filter per 64 rows. The three rounds used 9, 12 and 32 warm searches per condition at 1, 4 and 32 clients respectively, one thread per search and a processing target of 16 rows. Table 8 combines the S26 filter comparisons with the S13 and S25 mixtures. In S5 each of four clients waited for the previous reply before issuing the next call. Common-string mixes used 20–200 searches in 4,000 calls on the Mac and 30 in 300 on Runpod (S5). The two Runpod settings used the default processing limit and a 256-row limit. S13 uses the smaller filter, seven rare-string mixes of 160 calls at three client counts and three paired bursts per combination. S17 separately covers call-level search and SQL reconstruction on Apr 21. S19 measures short synchronized searches on the 30 GB input.

### VM retrieval and search

S4 gives the retrieval and common-string search results for the original VM comparison. The [observations](../results/eab/rev11/20261105_845d8da0/practical/observations.csv) below use one string per band and five warm calls per string. Each cell gives the mean and sample standard deviation in milliseconds. JSON denotes a complete request.

| Sample | Setting | Layout | Rare | Medium | Common |
|---|---|---|---:|---:|---:|
| OH | B16 | JSON | 213.7 ± 9.5 | 995.0 ± 64.5 | 1551.2 ± 109.1 |
| OH | B16 | Messages | 52.8 ± 0.7 | 56.3 ± 0.2 | 88.7 ± 6.3 |
| OH | B128 | JSON | 298.7 ± 22.9 | 1165.5 ± 118.1 | 1524.7 ± 87.0 |
| OH | B128 | Messages | 58.7 ± 0.2 | 60.8 ± 0.2 | 91.7 ± 1.1 |
| Apr 21 | B16 | JSON | 271.3 ± 4.5 | 1498.8 ± 61.5 | 2530.0 ± 267.3 |
| Apr 21 | B16 | Messages | 65.0 ± 1.1 | 95.2 ± 6.4 | 134.7 ± 13.7 |
| Apr 21 | B128 | JSON | 322.5 ± 3.1 | 1391.0 ± 62.7 | 2441.4 ± 254.6 |
| Apr 21 | B128 | Messages | 73.8 ± 0.2 | 103.0 ± 1.1 | 155.1 ± 16.8 |

### DuckDB retrieval

DuckDB 1.4.5 used six threads and an 8 GB limit on the Mac. Each of three runs timed five warm retrievals per target across 50 targets per log, including client reconstruction. Cells give the mean and sample standard deviation of the [three run means](data/pairs_evidence.json) in milliseconds. Parquet labels give the Zstandard level. The requested row-group size was 122,880 unless specified.

| Setting | OH JSON | OH messages | Apr 21 JSON | Apr 21 messages |
|---|---:|---:|---:|---:|
| Native | 6.202 ± 0.063 | 1.139 ± 0.007 | 0.127 ± 0.001 | 0.745 ± 0.002 |
| Native Zstd | 30.867 ± 0.023 | 3.349 ± 0.020 | 12.302 ± 0.065 | 1.935 ± 0.016 |
| Parquet 1 | 204.821 ± 1.250 | 22.489 ± 0.031 | 38.352 ± 0.337 | 23.136 ± 0.375 |
| Parquet 3 | 87.009 ± 0.248 | 19.085 ± 0.218 | 33.731 ± 0.166 | 21.487 ± 0.123 |
| Parquet 19 | 64.639 ± 0.082 | 15.271 ± 0.058 | 29.673 ± 0.216 | 17.794 ± 0.083 |
| Parquet 3 (1,024 rows) | 41.211 ± 0.047 | 3.702 ± 0.014 | 16.564 ± 0.049 | 2.500 ± 0.019 |

Messages were faster in 11 of 12 pairs. The OH and Apr 21 request tables each fit in one default row group. For native Apr 21, DuckDB left the request bodies uncompressed. A [40-session control](data/S11_dual_summary.csv) measured 0.115 ms for uncompressed requests, 1.743 ms for messages and 14.554 ms for Zstd requests. SQL execution includes planning and materialization, so these timings cannot isolate decompression. S11 records the failed attempts and the continuation.

## S25. Mixed queries and loading

The mixed workload used B16 on the Mac for the same 21 days as S19. The [build times](../results/pvldb9_scale/build/wall.csv) were 74.65 s for typed requests and 18.56 s for messages, in that order. Each includes table creation through final merging and verification. Staging was excluded. S28 compares the insertion and final merging times across all four builds.

Four clients shared a queue of 200 calls per round. Each round used C1 for all searches, a warm cache and no filters. We used a six-thread search limit. S19 used one thread for its dedicated concurrent searches. The [full protocol](../code/pvldb9_scale/README.md) explains client timing and answer verification. All 3,600 timed calls passed. Host paging was uncontrolled and available disk space fell to about 230 MiB. The [means and ranges](../results/pvldb9_scale/summary.csv) below are in calls per second across three paired rounds.

| Searches per 200 | Typed requests | Messages | Message wins |
|---|---|---|---|
| 1 | 113.93 (100.74–131.98) | 126.27 (121.07–132.62) | — |
| 2 | 63.19 (52.65–71.97) | 120.57 (119.69–121.56) | 3/3 |
| 4 | 37.48 (34.29–40.12) | 113.15 (108.07–120.25) | 3/3 |

The 1% mix therefore includes two searches per round and six per layout over three rounds. These short bursts cannot locate a concurrent break-even share. At 0.5%, the ranges overlap and individual rankings depend on the timing convention (S28), so we omit the win count. The [positions and timing diagnostic](../results/pvldb10_checks/queue.csv) show why the sparse mix is sensitive to an idle tail. At 0.5%, the search appeared at positions 191, 67 and 41 out of 200. In the first round, 26.5% of the four clients’ available time for typed requests lay outside the timed calls. This includes verification and scheduling. The builds and schedules also differ from the serial comparisons in S24.

## S26. Equal filter counts

The first two rows of Table 8 report rare-string searches on Apr 21. To compare the two filter counts within the message layout, divide mean throughput with 42 filters by mean throughput with 713 filters at each fixed frequency and client count. The [nine ratios](../results/pvldb9_filter/throughput.csv) range from 0.70 to 0.98. For a comparison across layouts at one filter setting, divide message throughput by typed request throughput.

In S12, choosing the higher mean throughput for each layout over the two sizes (16 and 256 KiB) favored messages for all nine frequency and client combinations in both orders. For both typed requests and messages, the [per-format measurements](../results/pvldb9_filter/best_filters.csv) favored 16 KiB over 256 KiB in all 18 comparisons (three frequencies, three client counts and two installation orders). The filter size was selected on these same observations.

On Apr 21 we compared two 16 KiB configurations with the [same query protocol within each pair](../code/pvldb9_filter/README.md). With one filter per 64 rows, typed requests used 125 filters and messages used 713. Their [total sizes](../results/pvldb9_filter/storage.csv) were 9.91 and 17.15 MB. With 42 filters on each layout the totals were 8.54 and 6.75 MB. This fixed the uncompressed filter budget at 688,128 bytes on each side. Row coverage was up to 192 rows per filter for typed requests and 1,088 for messages. Compressed index bytes and packing can differ.

At equal counts, messages served 1.38–2.25 times as many searches per second as typed requests across [nine conditions](../results/pvldb9_filter/throughput.csv). All 1,908 timed queries passed the answer checks. The [first attempt](../results/pvldb9_filter/attempts.json) stopped before timing when the checker encountered packed indexes. The package verifies burst summaries, while session-level answers require local staging.

## S27. Daily storage and session histories

The [prefix test](../results/pvldb9_daily/prefix.csv) counts sessions containing at least one transition where the earlier array ceased to be an exact prefix. Of 3,678 sessions, 1,544 (42.0%) met that condition. The denominator includes sessions with one call. Truncation and replacement can both break a prefix. The test cannot identify the editing operation. S23 instead counts individual aligned message pairs.

For the [daily storage control](../results/pvldb9_daily/storage.csv), we kept whole sessions together and loaded by session at B128. The 21 UTC dates partition the same pooled input. Fourteen dates lie outside the seven Exgentic dates selected for the original comparison. Relative to JSON, sharing saved space on 20 of 21 dates (median 24.2%, range −4.6% to 41.5%) and 13 of the 14 additional dates (median 24.8%). On Jan 20, 58 requests in three sessions used 33,320 bytes for JSON and 34,862 for messages. Compressed data shrank by 3,103 bytes while the remainder grew by 4,645. Daily percentages weight each day equally. A single merged table spanning those days has different frame boundaries.

On the seven original dates and OH, the same session-grouped builds saved 13.1–35.6% over typed requests (median 18.2%). Jan 25 and Apr 21 produced identical table sizes in three completed builds each. The other inputs have one build each. This is a storage control. See the [procedure](../code/pvldb9_daily/README.md) for part types, input checks and ordering. The [attempt ledger](../results/pvldb9_daily/attempts.json) records excluded pilot runs and the retry after a memory guard stopped one process.

## S28. Sensitivity and loading

[Reconstruction instructions](../code/pvldb10_checks/README.md) cover all four checks below.

- Removing the final recorded output before each prefix comparison reduced the [count](../results/pvldb10_checks/inputs.csv) from 1,544 to 593 of 3,678 sessions. The ranges across samples were 0–100% and 0–47.8%. All 300 OH sessions have cumulative histories by construction.
- In the format comparison, the warm serial C1 mean time at B16 is lowest for JSON below approximately 0.12% searches, typed requests between 0.12% and 1.49%, and messages above 1.49%. Use the [unrounded times](../results/pvldb8_queries/crossings.csv) near a boundary. The cold/warm test did not measure JSON. Its [round estimates](../results/pvldb10_checks/rounds.csv) for typed requests versus messages fall from 1.33% to 0.72% and 0.38%. All five strings give a decline. The pooled crossing of 0.73% cannot isolate the effect of rebuilding the tables.
- Dividing four by the mean call latency and averaging the three rounds gives 126.59 and 127.42 queries/s for typed requests and messages at 0.5%. Compared with elapsed time, this changes the ranking in individual rounds. The 0.5% mix leaves the throughput difference unresolved. Messages lead in all rounds at 1% and 2% under either convention. This calculation excludes all time outside calls. It does not simulate continuous load.
- [Insertion and final merging](../results/pvldb10_checks/loads.csv) exclude message identification and serialization during stage preparation. The first three typed-to-message time ratios are 4.00, 5.50 and 4.02. The fourth is 3.93. The 74.65 and 18.56 s wall times in S25 additionally cover table creation and checks. For live ingestion the [run 1 B128 records](data/S5_live_rewrite_cells.csv) give 595,520,416 bytes of compressed background merge output for requests and 578,871,932 for messages. Messages wrote more in three of eight paired samples. The two medians of output divided by final size cannot be used as per-sample multipliers.

## S29. Matching copy instructions

[Method and replication](../code/pvldb10_sequence/README.md) · [Eight samples](../results/pvldb10_sequence/summary.csv) · [Disjoint groups](../results/pvldb10_sequence/groups.csv)

We compared the joined level-3 request streams with a 512 MiB window before and after removing later occurrences of a message in each session. We paired 7,608,197 of 11,051,238 instructions by surviving output span and identical literal and copy lengths. This criterion permits a new copy source. Of the pairs, 3,672,346 required fewer distance extra bits, 180,646 required more and 3,755,205 were unchanged. The net reduction in these bits divided by eight times the drop in sequence-section bytes was 7.0–40.5% across samples. Restricting the numerator to pairs that also retained the same mapped source gives 5.3–32.0%. The restriction gives a subset, so these shares cannot be added.

For 252,925 instructions all output disappeared. Their extra length and distance bits account for 7.9–31.5% of the sequence-section decline. Average extra bits per such instruction exceeded those of the paired group before deletion in every sample. The remaining changes include partially deleted spans, reparsing and shared code costs. No unique per-instruction price follows from this comparison. S10 divides by the total saving in the repeat-removal step to obtain 70.6–88.5%. S33 divides the same sequence-section reduction by Δ₂ to obtain the copy share in Table 5a.

In a [post hoc check on four replays](../results/pvldb10_sequence/replay_comparison.csv), the sign of the decline in sequence bytes minus the measured B128 index cost agreed with the sign of the measured B128 saving. The calculation combines two compression regimes and does not predict storage in bytes.

## S30. Balanced orders and server assembly

[Protocol](../code/pvldb10_scale/README.md) · [Stopped attempts](../results/pvldb10_scale/attempts.json) · [Serial estimates](../results/pvldb10_scale/focused_summary.csv) · [Three-layout comparison](../results/pvldb10_scale/rounds.csv)

The alternating-order test used one set of B16 files for all tests. We alternated typed requests and messages over two series of 12 paired rounds with fresh server starts and two warm-ups per series. We checked file residency and waited for a quiet interval before timing. There were no system swap-outs during any of the 24 paired rounds. Eight had swap-ins. For C1 (8,194 of 9,078 sessions), the warm serial estimate without filters was 1.410% of queries from pooled means (1.06–1.80% across rounds on the same tables), or 1.435% for the 16 pairs with no swap activity. A round estimate is conditional on the shared files, targets and host.

Between the two segments of a separate three-layout test, we ran the paired series above. That three-layout test scheduled all six orders of JSON, typed requests and messages twice each. A swap limit stopped the process after nine rounds. We restarted and warmed up twice, then completed two more rounds. The limit interrupted the twelfth. All records are retained and only the eleven complete rounds enter the comparison. Mean client and SQL assembly times were 20.05 and 26.55 ms for typed requests and 27.98 and 35.16 ms for messages. Host paging limits causal interpretation.

For the 11 complete rounds, the client means for C1 search were 759.7 ms for typed requests and 140.4 ms for messages. Together with the retrieval times above, these yield a pooled crossing of 1.26% (0.80–1.84% across rounds). In the separate alternating series, the range was 1.06–1.80% over 24 rounds. The alternating test omits JSON scans and server reconstruction between measurements of the two formats.

[Laminar](https://laminar.sh/blog/laminar-20x-agent-trace-compression) reports little reconstruction overhead using dictionary lookups and views. Our SQL comparison uses a different implementation and workload. The observed times do not isolate the effect of moving assembly to the server.

## S31. Independent HTTP captures

[Input and protocol](../code/pvldb10_external/README.md) · [Verified storage](../results/pvldb10_external/receipt.json)

Of 344 requests, 52 returned HTTP 402, two lacked a reply and two fell outside the chat format. WildClaw contributed 288 successful chat pairs in 12 tasks. The message table plus request index used 365,917 bytes at Default and 319,831 at B128. B128 JSON used 356,317 bytes and typed requests used 348,941 bytes. Matching B128 reversed the comparison with JSON. These traces were measured separately from the eight main samples.


## S32. Log size

The [size experiment](../code/pvldb31_size/README.md) used the S30 targets, C1, B16, session order, warm serial calls, no search filters and a row limit of 256 on the same Mac. We kept the sessions containing all 30 targets and added randomly ordered whole sessions. The resulting inputs overlap. We tested 3, 10 and 30 GB in ascending and descending order. On each visit we warmed up twice and then alternated which layout ran first over six paired rounds. All 2,232 timed calls and 744 warm-up calls returned the expected results.

| Input GB | C1 matches / sessions | Retrieval ms, typed → messages | Search ms, typed → messages | Estimated share at equal mean time |
|---:|---:|---:|---:|---|
| 3 | 771 / 845 | 12.80 → 12.22 | 122.22 → 58.48 | Messages faster on both |
| 10 | 2,670 / 2,952 | 19.97 → 18.27 | 381.95 → 127.27 | Messages faster on both |
| 30 | 8,194 / 9,078 | 20.48 → 28.62 | 798.74 → 140.01 | 1.22% |

Each row uses the [pooled means](../results/pvldb31_size/summary.csv) of 12 paired rounds. The 30 GB estimates for the two [visits](../results/pvldb31_size/visits.csv) were 1.20% and 1.24%. The individual [rounds](../results/pvldb31_size/rounds.csv) ranged from 0.72% to 1.77%. No timed round recorded a system swap-out. Four of the 12 rounds at 30 GB had no swap activity in either direction. Restricting the calculation to those rounds gave 1.24%. The 24-round estimate in S30 comes from a separate build and schedule.

The [server counters](../results/pvldb31_size/latency.csv) show that from 3 to 30 GB, mean logical bytes read per typed search increased from 2.72 to 27.26 GB. For messages they rose from 0.120 to 1.125 GB. Retrieval costs also changed. These counts describe logical reads. Content, result cardinalities and part boundaries also vary, so this experiment does not isolate size as a cause or support a linear projection.

[S34](#s34-retrieval-costs-by-log-size) separates the two SQL statements used to reconstruct a request and measures decompressed bytes in a new retrieval-only run.

## S33. Interpreting the comparisons

### Storage and query cost

In the [storage sweep](data/S1_matched_paired_bytes.csv), the 21-day log occupied 1,393.38 MB as JSON and 210.88 MB as messages under Default. At B128 the respective totals were 180.32 MB and 133.90 MB. The difference between Default JSON and B128 messages was 1,259.48 MB. Within Default, sharing reduced storage by 1,182.50 MB (93.89% of that difference). Within B128, the reduction was 46.42 MB (25.7% of B128 JSON and about 0.15% of the input).

Across the two runs, JSON differed by 1,213.06 MB (96.3% of the total difference) and messages by 76.98 MB. The [Default run](../results/eab/linux/v2_all/inflation.csv) [paused merges during loading](../code/eab_arrival/layouts.py), whereas the [B128 run](../code/eab_rev10/e1_live.py) allowed background merges during ingestion at 20 MiB/s. Differences across runs therefore include the change in loading procedure and cannot isolate the effect of compression. The [Mac format comparison](data/S15_summary.csv) used separately loaded tables (180.29 MB for JSON and 133.90 MB for messages).

For the [B128 JSON and message comparison](../results/pvldb8_queries/crossings.csv), the estimates for C1, C2 and C3 are 0.29%, 0.29% and 0.42%. The 0.32% in S15 uses the mean search times. On the smaller Apr 21 sample with common strings and JSON at B16, the [round estimates](data/S4_mac_serial_replay_baseline.csv) are close to the tested 0.5% share. Agreement with the pooled estimate at this share alone gives little evidence of stability.

### Comparison with AgentFootprint

Section 4.2.3 compares the estimated compressed size of the original archive in [AgentFootprint, Appendix H, Table 10](https://arxiv.org/pdf/2607.11149v3#page=13) with the measured size after compressing the entire deduplicated store again (`CAS+zstd`). The authors treated AutoGen and Agno as within measurement noise. The original archive estimate was smaller in the other five frameworks. Our [S10 comparison](data/S10_SYMMETRIC.csv), with the [Jan 25 replacement](../results/pvldb8_wide/SYMMETRIC.csv), shares individual messages, uses a different workload and controls the compression window. The comparison between studies cannot isolate the effect of the unit of reuse.

### Copy instructions and net savings

**Copy share in Table 5a.** Both measurements use Zstandard level 3, one frame per file and a 512 MiB window. Use [S10](data/S10_SYMMETRIC.csv) for seven samples and the [S23 Wide row](../results/pvldb8_wide/SYMMETRIC.csv) for Jan 25. The numerator counts the net reduction in sequence-section bytes when repeated messages are removed from the request arrays, before the index charge. It excludes changes due to the subsequent switch to the message table. The denominator Δ₂ is the full saving at that same scope after charging for the index. Thus the copy share is 100 × `repeat_seq_B` / `wide_net_B`. The numerator is already part of Repeats and must not be added to the five signed components.

| Sample | Repeat instruction bytes saved | Net bytes saved at 512 MiB | Copy share |
|---|---:|---:|---:|
| v2d0224 | 326,440 | 1,204,761 | 27.1% |
| v2d0128 | 3,352,532 | 4,711,676 | 71.2% |
| v2d0503 | 338,026 | 555,995 | 60.8% |
| v2d0423 | 996,147 | 1,598,517 | 62.3% |
| v2r0125 | 79,059 | 111,067 | 71.2% |
| v2r0412 | 86,552 | 115,471 | 75.0% |
| v2r0421 | 602,661 | 999,689 | 60.3% |
| ohs21 | 1,032,060 | 1,411,993 | 73.1% |

Seven of eight shares exceed 50%. On Feb 24 the change in representation saved more space than removing repeats did. The two terms amounted to 10.6 and 5.9 percentage points of B128 request storage, respectively. Across all samples the sum of the frame and window terms spans 0.2–21.0 percentage points of B128 request storage. The remaining Δ₂ ranges from 14.2 to 20.0 points on that same denominator.

**Additional comparisons with broader numerators.** The two instruction ratios below also count instruction changes from the switch to the message table. They answer different questions from the repeat-only numerator in Table 5a.

For each sample we added the changes in sequence bytes when removing repeats and changing the representation. The first percentage divides this sum by the bytes saved in those steps before the index charge. The second divides by the observed net B128 saving, including frame and window effects and the index charge. This second share can exceed 100% when the index offsets other gains. The final column divides the sum of the frame and window terms by the net saving. The attribution depends on the order of the steps. [S10](data/S10_SYMMETRIC.csv) supplies seven rows and [S23](../results/pvldb8_wide/SYMMETRIC.csv) replaces Jan 25.

| Sample | Instructions before index | Instructions / net | Frame and window / net |
|---|---:|---:|---:|
| v2d0224 | 78.9% | 57.2% | 32.8% |
| v2d0128 | 82.9% | 65.2% | 26.6% |
| v2d0503 | 91.4% | 71.8% | 31.4% |
| v2d0423 | 89.4% | 74.9% | 23.8% |
| v2r0125 | 89.8% | 102.3% | 0.9% |
| v2r0412 | 80.4% | 43.1% | 54.1% |
| v2r0421 | 91.2% | 77.2% | 24.2% |
| ohs21 | 84.1% | 49.8% | 43.8% |

### Regenerating C1 through C3

The selection band for common strings applies to the Apr 21 sample. The [ranking code](../code/pvldb_tier2_query/patterns.py) counts sessions containing each eligible word of 6–14 ASCII letters. It selects candidates occurring in 70–95% of sessions and ranks them by distance from the midpoint of 82.5%, breaking ties lexicographically. The first candidate is C1. The procedure checks up to 300 candidates as literal substrings. From the remaining candidates, C2 and C3 are the two with substring session fractions in the band closest to the midpoint, using the same tie break. The [local selector](../scripts/exgentic/select_strings.py) also specifies fallbacks for samples with insufficient candidates. Frequencies on the combined 21-day log can lie outside the Apr 21 band.

Follow the [local data instructions](../data/exgentic/README.md) for the pinned source and stage the April 21 window. From the repository root use the same downloads directory DL and a new private directory NEW outside the checkout. The [selector](../scripts/exgentic/select_strings.py) implements the original [ranking procedure](../code/pvldb_tier2_query/patterns.py) and writes the three classes with three strings each. The historical single-probe selector in the staging guide serves a different test.

~~~sh
python3.11 -IB scripts/exgentic/check_exgentic.py --downloads DL --workdir NEW --windows v2r0421
python3.11 -IB scripts/exgentic/select_strings.py NEW/processed/eab/exgentic/v2r0421 NEW/private_patterns/patterns_v2r0421.json
~~~

The first, second and third entries of the common class are C1, C2 and C3. They match 8,194, 6,255 and 6,058 of 9,078 sessions on the pooled log. The output file is private and should stay on the reader's machine under the [source distribution policy](../DATA_LICENSES.md).

## S34. Retrieval costs by log size

S34 reports a separate retrieval-only replay of [S32](#s32-log-size). We rebuilt the same nine B16 tables on the Mac. All row counts and compressed and uncompressed sizes [matched the original tables](../results/pvldb32_reads/parts.csv). At each size we retrieved the same 30 requests in each layout for 12 timed rounds across two visits. We checked all 2,160 timed retrievals and 720 warm-ups against the expected answers. The [saved checks](../results/pvldb32_reads/checks.csv) also compare logical reads and result row counts with S32. This replay did not measure search or estimate a new break-even point.

The [means](../results/pvldb32_reads/summary.csv) exclude warm-ups. For messages, bytes and blocks sum both statements per retrieval. SQL times measure individual client round trips, excluding subsequent reconstruction. The [measurement guide](../code/pvldb32_reads/README.md) describes the counters and verification commands.

| Log GB | Typed MB decompressed | Messages MB decompressed | Typed blocks | Message blocks | Typed ms | Index ms | Body ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 92.68 | 37.14 | 17.17 | 23.93 | 12.01 | 2.37 | 9.21 |
| 10 | 162.21 | 74.06 | 17.27 | 24.30 | 18.30 | 3.44 | 13.39 |
| 30 | 195.02 | 140.67 | 17.33 | 24.33 | 19.37 | 4.40 | 22.66 |

At 10 GB the [body query saved 4.91 ms](../results/pvldb32_reads/contrast.csv) relative to the typed query, enough to cover the index lookup. At 30 GB the body query alone took 3.29 ms longer, and the index added 4.40 ms. The ranking held in [both visit orders](../results/pvldb32_reads/visits.csv).

Both body tables had [maximum blocks of 16 MiB](../results/pvldb32_reads/frames.csv) at each size. Only the 3 GB index used a Compact part. At 30 GB the two message statements together read 5.64 MB of compressed input versus 2.24 MB for typed requests, even though they decompressed fewer bytes. The counters locate the additional cost in the retrieval steps but cannot isolate the time spent decompressing.
