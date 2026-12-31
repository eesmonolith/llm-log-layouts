# Symmetric compression controls on the eight B128 reconstructions

## Findings

Removing later message occurrences from continuous request bodies reduced compressed bytes in 24/24 sample–level cells. The sequence sections shrank in 24/24 cells and accounted for over half of the bytes saved in this step in 24/24 cells. The reduction exceeded the corresponding wide request index in 24/24 cells. These comparisons describe the repeated-message step only. Encoding and metadata differences remain separate contributors.

| Zstd level | Native cuts, net % | Joined 512, net % | Repeat B/request | Wide index B/request | Sequence share % | Positive native net | Positive wide net | Positive repeat | Positive sequence |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 3 | 10.7–38.8 | 14.8–23.3 | 60.4–145.6 | 8.2–19.2 | 70.6–88.5 | 8/8 | 8/8 | 8/8 | 8/8 |
| 9 | 7.9–39.4 | 14.9–27.3 | 55.0–162.7 | 7.3–18.4 | 66.1–81.5 | 8/8 | 8/8 | 8/8 | 8/8 |
| 19 | 4.7–37.9 | 13.1–23.7 | 50.4–115.3 | 6.6–17.3 | 58.4–75.1 | 8/8 | 8/8 | 8/8 | 8/8 |

Ranges span eight samples. The two net percentages divide by request layout storage in their respective conditions. All other percentages in the decomposition divide by the request layout at the same level with native cuts. Sequence share is the change in bytes of the request body's sequence sections divided by the change in its compressed bytes when later occurrences are omitted.

## Level 3 decomposition

| Sample | Frame pp | Window pp | Repeats pp | Other pp | Index pp | Net % | Repeat B/request | Wide index B/request |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Feb 24 | 6.5 | 1.0 | 5.9 | 10.6 | -1.2 | 22.8 | 60.4 | 12.4 |
| Jan 28 | 3.9 | 3.3 | 16.8 | 4.6 | -1.4 | 27.2 | 95.9 | 8.2 |
| May 3 | 6.2 | 1.0 | 11.1 | 6.9 | -2.3 | 22.9 | 80.1 | 16.5 |
| Apr 23 | 4.1 | 1.6 | 13.4 | 6.9 | -1.8 | 24.2 | 111.1 | 15.3 |
| Jan 25 | -6.6 | 0.0 | 13.9 | 5.9 | -2.6 | 10.7 | 60.9 | 11.3 |
| Apr 12 | 18.6 | 2.4 | 17.0 | 3.8 | -3.0 | 38.8 | 109.2 | 19.2 |
| Apr 21 | 2.8 | 1.7 | 9.7 | 6.2 | -1.7 | 18.7 | 85.3 | 14.6 |
| OH | 11.3 | 4.0 | 17.2 | 3.5 | -1.0 | 35.1 | 145.6 | 8.8 |

The index column charges the entire wide request index. The frame and window columns already include changes in index compression. Use reset_index_B_per_request in [SYMMETRIC.csv](SYMMETRIC.csv) for the original index. Row sums are exact before rounding.

Jan 25 has one request-body frame and the message table has one compact data file containing twelve frames. Joining frames saved 43,195 B in the message table, cost 995 B in the index and saved zero in the request table. The resulting frame term is −42,200 B. On Feb 24, remaining layout differences account for 837,496 B, including +699,563 B in sequence sections, +141,383 B in literal sections, −6 B in raw or run-length blocks, +556 B in headers and −4,000 B in fixed charges. These terms compare the shortened arrays plus retained request fields with the physical message columns. Their sum combines field selection and serialization.

For a separate single-turn replay, gross savings of 21.77 B/request fell below the original index charge of 27.06 B/request. The net was -5.29 B/request, from 14,263 requests. This is a historical level 3 B128 control. The eight-sample sweep excludes this replay. See [SINGLE_TURN.csv](SINGLE_TURN.csv).

## Request-body sequence diagnostics

| Level | Occurrences | Sequences/request | Mean matched bytes/sequence | Sequence section B/request |
|---|---|---:|---:|---:|
| 3 | all | 74.2–225.4 | 390.8–3234.7 | 303.4–738.9 |
| 3 | first | 68.2–222.2 | 23.2–791.3 | 251.4–663.4 |
| 9 | all | 57.0–175.1 | 503.0–4208.6 | 262.5–607.1 |
| 9 | first | 50.7–171.5 | 29.3–1063.3 | 216.7–546.4 |
| 19 | all | 66.6–180.9 | 487.1–3603.9 | 229.2–557.9 |
| 19 | first | 61.9–166.9 | 29.2–871.9 | 199.3–501.2 |

Each entry is a range across the samples. All counts use one continuous frame per request-body file with a 512 MiB window cap. The first-only rows retain the first occurrence of each ordinal in its session and preserve empty arrays for requests without new messages. The request count stays fixed. Mean match length is the total decoded matched bytes divided by the number of sequences. A sequence section includes count and coding tables as well as instructions. [SEQUENCES.csv](SEQUENCES.csv) gives all 48 rows.

## Protocol

We used only the [S9](../../pvldb_mechanism/20261227/native_eight/REPORT.md) reconstructions. Exgentic stages respect logged call-end times, and OpenHands uses action creation after the response. Date selection and assignment use UTC. These timestamps describe released events. The final parts are sorted by session after merging. Reconstruction is conditional on the archived totals, with intermediate merges inferred for Jan 28. The 24 rebuilt parts agree with historical stored and uncompressed size targets. No original part hashes survive.

We held each nonempty physical data file's decoded bytes and order fixed and applied the same two changes to the request table R, message table D and request index I. The initial state A re-encodes the original frame cuts at a 128 MiB window cap. J joins frames within each physical file with the same window cap. W raises the cap to 512 MiB. This never concatenates separate column files. In compact parts the data file may span multiple columns. All steps use one-shot libzstd 1.5.7 with long-distance matching enabled, one thread per encoder, and level 3, 9 or 19. Zstd may choose a smaller effective window for short inputs. The compression level can change parser behavior even when previous copies are reachable.

For each state define S = R − D − I. The frame and window contributions are S(A) − S(J) and S(J) − S(W). They measure the difference in how the layouts respond to greater compression scope. A negative frame term means the message layout benefits more from joining frames. Let F be R(W) after replacing only its request body by the first-only stream at the same setting. The identity in integer bytes is

    S(A) = [S(A) − S(J)] + [S(J) − S(W)] + [R(W) − F] + [F − D(W)] − I(W).

The last three terms measure later occurrences, remaining layout differences and the index charge. We retain the original ClickHouse block envelopes, marks, primary indexes and other metadata costs in all states. Level 3 at native cuts reproduces all 376 original reconstructed Zstd frames byte for byte. Levels 9 and 19, joined streams, widened streams and shortened arrays are offline controls. No query performance or deployable ClickHouse table sizes were measured for these variants. These contributions depend on intervention order. S9's six-order check pertains to the request-body intervention only. Its earlier frame, window, other and index terms use different controls.

## Reproduction and verification

The private S9 reconstruction files and pinned public-input stages remain in the workspace. No serialized source records appear here. The run requires Python 3.11 with PyArrow, the S9 scripts and the Homebrew libzstd installation on Apple Silicon. From the project root, choose a fresh output directory in results. The two lanes can run sequentially. Per-lane environment records list versions and code digests. We performed one deterministic byte-count sweep and repeated the Jan 25 control three times after the initial run at all levels. All nine repeat records matched their reference bytes and component counts exactly. Wall times in progress logs serve only to monitor the jobs. The eight samples are reused across levels and cannot be treated as 24 independent samples.

~~~sh
d=results/pvldb_symmetric/new_run
mkdir -p "$d"
python3.11 -I -B code/pvldb_symmetric/measure.py "$d/lane1" v2r0125 v2d0128 v2d0503 v2d0423
python3.11 -I -B code/pvldb_symmetric/measure.py "$d/lane2" v2r0412 v2r0421 v2d0224 ohs21
for i in 1 2 3; do
    python3.11 -I -B code/pvldb_symmetric/measure.py "$d/check$i" v2r0125
done
python3.11 -I -B code/pvldb_symmetric/summarize_grid.py "$d" --source "$d"
python3.11 -I -B code/pvldb_symmetric/check_l3.py --compare "$d/SYMMETRIC.csv"
python3.11 -I -B code/pvldb_symmetric/report.py --out "$d" --source "$d"
python3.11 -I -B code/pvldb_symmetric/validate.py --out "$d" --source "$d"
~~~

Each encoder output is decoded and compared with its input, including length. All decoded data-file SHA-256 values and the shortened body SHA-256 values match the corresponding S9 streams. S9 verified the reconstruction of 83,279 requests against their source digests. [STAGES.csv](STAGES.csv) records 72 sample–level–stage rows. [GRID_CHECK.json](GRID_CHECK.json) identifies the 24 cells and every aggregate CSV by digest. [SUMMARY.csv](SUMMARY.csv) records the ranges and sample medians.
