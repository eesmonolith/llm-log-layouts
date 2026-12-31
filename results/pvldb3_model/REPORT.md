# Estimating the cost of repeated messages and the request index

The unit is bytes per request unless stated otherwise. We computed all estimates retrospectively. Each of the eight coding samples contributed one observation per compression level. We omitted one sample at a time, fit on the seven others, and averaged absolute errors across the eight held-out observations. The separate history replays never entered training. Several samples share message content. The errors describe these cases and carry no claim of independent deployment-level replication.

## How well do reuse counts and lengths predict repeat costs?

For each session-local identifier, count appearances beyond the first and multiply that count by the length of its canonical JSON message. Exclude delimiters around the array elements. Divide the sums of counts and lengths by the number of requests. Write the resulting features as r in occurrences per request and k in KiB per request. We fit nonnegative least squares to costs per request, giving every training sample equal weight. No intercept is needed for repeat costs because retaining the first appearance preserves the stream when no message recurs.

At level 3, the fit to all eight samples is 1.62636 r + 0.21334 k. Each validation fold estimated both coefficients anew. The target is the reduction when repeated identifiers are omitted in the continuous request-body stream with a 512 MiB window. We separately fit the reduction in its sequence sections. The latter model uses 1.50429 r + 0.13998 k on all eight samples. These are empirical sample-level associations. No individual compressed instruction was attributed to a specific message.

| Level | Repeat MAE, mean baseline | Count alone | Repeated KiB alone | Both | Sequence MAE, mean baseline | Both |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 25.02 | 26.87 | 44.12 | 19.69 | 20.42 | 18.43 |
| 9 | 27.27 | 31.16 | 42.31 | 24.73 | 19.66 | 19.57 |
| 19 | 18.75 | 20.37 | 40.92 | 16.84 | 13.79 | 13.57 |

At level 3 the joint model beat the training mean on five of eight samples. The largest error was 43.96 B/request on Apr 23. Across the eight samples, the repeat and sequence models erred in the same direction each time. Their signed errors differed by 2.19 B/request on average in absolute value. Most of the error therefore tracks variation in the cost of the sequence sections. An exploratory nonnegative term for the fraction of requests that omit the preceding array as a prefix did not change the repeat estimates.

## Why the index needs more information

The original B128 request index includes metadata even in the absence of reuse. Predicting its size from new identifiers and sessions per request plus an intercept gave MAE 5.71, worse than 3.49 for the training mean. Applying the same r and k features as above with a nonnegative intercept in a follow-up analysis gave MAE 4.10. On the single-turn replay those features predicted 9.82, whereas the measured index cost 27.06.

An exploratory alternative compresses the ordered index fields alone. It groups 8,192 rows sorted by session and turn, encodes each column separately and uses 1 MiB chunks with a 25-byte envelope per chunk. Each uses Zstandard 1.5.7 level 3, LDM and a 128 MiB window. It adds the median difference in total bytes between measured and profiled indexes on the training samples, then divides by the number of requests. This residual includes file overhead and differences in stream boundaries or encodings. This approach accesses the uncompressed index fields, including timestamps and token counts, and requires compression work. It never accesses the request or message bodies.

The profile's MAE on the eight samples was 2.10 before calibration and 0.61 after calibration. The archived history replays include a sixth field for assigned replay time. The five-field transfer check alone had MAE 5.04 on these four cases. Accounting for the assigned time column with the same algorithm lowered MAE to 0.28, using the median offset of 9,084 B from the eight coding samples. On the single-turn replay, the profiled 27.46 and measured 27.06 each exceed the 21.77 saved by switching from the request table to the message table alone. Every identifier appeared once, so the additional gain from omitting repeats is exactly zero. The 21.77 concerns the different table representations.

We shuffled identifiers within each request once, using seed 20261227 and verifying multiset equality. The profiled size of just the identifier array grew by factors of 7.68 to 80.20 across the eight samples while r and k stayed fixed. This illustrates information about order that the two counts omit. The shuffled stream changes request semantics and serves only as a diagnostic.

## Files and verification

* [Main rows](comparison.csv) pair held-out estimates and observations for eight coding samples and the single-turn challenge. Repeat costs use the Wide intervention. The primary index columns use original B128. Separate Wide index fields are available for same-stage comparisons. Subtracting these estimates does not give total layout savings.
* [Features](features.csv) and the [input ledger](input_hashes.json) cover the staged message dictionaries, ordered request identifiers and earlier byte counts.
* [Fold estimates](folds.csv), [error summary](scores.csv), [full-data fits](all_fit.csv) and [level 3 rows](level3.csv) retain every initial model, including the weaker index regression. The original index regression in these files uses new identifiers and session counts. The direct reuse comparison is in [sensitivity](sensitivity.csv), with target index and include_edit False.
* [Index profile](profile_with_layout.csv) covers all twelve samples with the columns in their respective DDLs. The initial [five-field check](index_profile.csv) deliberately remains available for comparison.
* [Validation](VALIDATION.json), [profile checks](index_check.json), [six-column transfer checks](profile_with_layout.json) and [audit](AUDIT.json) record inputs, settings and outputs. Corrections to the replay column set were applied solely in profile_with_layout.py. No coding-sample estimate changed.
* The source evidence comes from the [symmetric controls](../pvldb_symmetric/20261227/SYMMETRIC.csv), [single-turn replay](../pvldb_symmetric/20261227/SINGLE_TURN.csv) and [history replays](../../supplement/SUPPLEMENT.md#s2-storage-controls-replays-and-interleaving). See the [analysis plan](../../code/pvldb3_model/plan.json) and [exploratory checks](../../code/pvldb3_model/secondary_plan.md). The analysis used known previous outcomes.

Run the offline check at the repository root. It checks the published input hashes, all nine S16 tables against their archived counterparts, both S10 input tables, regression optimality, sample splits and index calibration. Two redacted utilities have separate public digests. Missing staged data are counted and explicitly excluded from the offline check.

```sh
python3.11 -IB code/pvldb3_model/verify.py results/pvldb3_model --with-inputs
```

A full rebuild requires locally staged inputs at the paths in the input ledger, NumPy, SciPy, PyArrow and the project Zstandard binding. Once these are available, run `sh code/pvldb3_model/rebuild.sh results/pvldb3_model/reproduced` with a fresh output directory. The rebuild uses `--require-stages` to enforce the original stage hashes.
