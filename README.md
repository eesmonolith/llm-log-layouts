# Storage Savings and Query Costs of Message Normalization in Compressed LLM Logs

This repository accompanies the PVLDB research manuscript by Eunsang Eom and Jong-Kook Kim. It contains aggregate measurements, analysis code, experimental harnesses and instructions to obtain the public inputs. All measurements in the paper use publicly obtainable evaluation data or the disclosed replays. No private service records, database parts or raw source logs are distributed.

## Verify the reported results

From the repository root, use CPython 3.11 with assertions enabled and GNU Make or BSD Make. The offline checks use only the standard library.

```sh
make verify PY=python3.11
```

The [verification targets](Makefile) check the package manifest and selected calculations from saved aggregates. They cover storage accounting, serial estimates, cache and concurrency controls, edit profiles and session maps. A failed assertion or nonzero exit signals a discrepancy. Hashes of the saved files must match exactly. The portable comparison for regenerated standard deviations allows two units in the last place for differences in square-root rounding between Python versions.

To check the day ranks, eligibility and retained counts independently, run `python3.11 -IB scripts/check_sampling.py`. To repeat the draw from the [daily aggregates](supplement/data/S1_screening_days.csv), install NumPy in a separate environment and run `python3.11 -IB scripts/check_sampling.py --redraw`. The latter command is optional. [S1](supplement/SUPPLEMENT.md#s1-paired-storage-and-byte-accounting) distinguishes preliminary screening by span start from staging by span end.

## Manuscript evidence

[Table 9b and the retrieval-only replay](supplement/SUPPLEMENT.md#s34-retrieval-costs-by-log-size) explain where the retrieval ranking changed across 3, 10 and 30 GB. Run the [three offline checks](code/pvldb32_reads/README.md#verify-table-9b) to compare the saved SQL timings and counters with both the paper and supplement. These checks also run under `make verify`.

For the sensitivity checks use [S28, response boundaries and serial estimates](code/pvldb10_checks/README.md), [S29, copy instruction matching](code/pvldb10_sequence/README.md), [S30, repeated queries and database assembly](code/pvldb10_scale/README.md) and [S31, HTTP traces](code/pvldb10_external/README.md). The S28 checker omits the warm-up and reconstructs all round estimates and queue positions. The S30 report distinguishes uninterrupted runs from resumed measurements.

The [supplement](supplement/SUPPLEMENT.md) groups the evidence by research question. For the current Jan 25 storage and edit results, use [S23](supplement/SUPPLEMENT.md#s23-jan-25-wide-parts-and-observed-differences). For serial break-even estimates, use [S24](supplement/SUPPLEMENT.md#s24-four-builds-and-query-protocols). The four tests use the same 21-day input. [S32](supplement/SUPPLEMENT.md#s32-log-size) measures three nested sizes. [S33](supplement/SUPPLEMENT.md#s33-interpreting-the-comparisons) gives denominators, controls and instructions for regenerating the strings locally. S25 covers the mixed workload and [S30](supplement/SUPPLEMENT.md#s30-balanced-orders-and-server-assembly) covers the order control. The sessions in this input overlap the daily samples.

The additional controls cover [30 GB mixed queries and loading](supplement/SUPPLEMENT.md#s25-mixed-queries-and-loading), [equal filter counts](supplement/SUPPLEMENT.md#s26-equal-filter-counts) and [daily storage and changes to session histories](supplement/SUPPLEMENT.md#s27-daily-storage-and-session-histories). Each section links to a protocol and aggregate results. The offline checks also reconstruct the [historical attribution](results/pvldb_mechanism/20261227/native_eight/REPORT.md) and [regressions](results/pvldb3_model/REPORT.md). Historical stage hashes document inputs that must be recreated locally for a full rebuild. The public package checks available inputs and explicitly reports unavailable stages.

| Manuscript item | Measurements and calculation |
|---|---|
| Tables 1–2, test and notation | [Experimental design and accounting](supplement/SUPPLEMENT.md#s1-paired-storage-and-byte-accounting) and [worked example](scripts/derive_worked_example.py) |
| Tables 3–4, samples and hosts | [Source pins](data/sources.json), [UTC days](supplement/data/S1_screening_days.csv), [environment](docs/ENVIRONMENT.md) and [host limits](supplement/SUPPLEMENT.md#measurement-environments) |
| Table 5, four query tests | [Protocols and reported targets](supplement/SUPPLEMENT.md#s24-four-builds-and-query-protocols), [mixed queries](code/pvldb9_scale/README.md) and [balanced runs](code/pvldb10_scale/README.md) |
| Table 6 and Figure 1, storage | [Original paired sizes](supplement/data/S1_matched_paired_bytes.csv) with [Jan 25 replacement builds](results/pvldb8_wide/builds.csv) for Default and B128 |
| Table 7, residual savings | [Original decomposition](supplement/data/S10_SYMMETRIC.csv), [Jan 25 replacement](results/pvldb8_wide/SYMMETRIC.csv), [sequence bytes](supplement/data/S10_SEQUENCES.csv) and [instruction counts and costs](results/pvldb6_sequence/DECOMPOSITION.csv) |
| Figure 2, content differences and edits | [Observed widths](results/pvldb8_spans/spans.csv), [Jan 25 Wide sweep](results/pvldb8_wide/sweep.csv) and [Apr 12 sweep](results/pvldb7_edits/sweep.csv) |
| Tables 8 and 9a, retrieval and search | [Format comparison](supplement/data/S15_summary.csv), [Order control](results/pvldb10_scale/focused_summary.csv), [serial crossings](results/pvldb8_queries/crossings.csv) and [Cache test sensitivity](supplement/SUPPLEMENT.md#s19-30-gb-cache-and-concurrent-searches) |
| Table 9b, retrieval steps | [Protocol](code/pvldb32_reads/README.md), [counters and times](results/pvldb32_reads/summary.csv), [SQL comparison](results/pvldb32_reads/contrast.csv), [table rows](paper_pvldb/tables/v32_retrieval.tex) |
| Table 10 and Figure 3, mixed calls | [Mac estimates](supplement/data/S4_mac_serial_replay_baseline.csv), [Mac runs](supplement/data/S5_mac_common_runs.csv), [Runpod trials](supplement/data/pairs_evidence.json), [serial estimates with filters](supplement/data/S13_serial.csv) and [paired bursts](supplement/data/S13_paired.csv) |
| Table 11, filters | [Storage](supplement/data/S12h_STORAGE.csv), [first pass](supplement/data/S12a_q2_summary.csv), [reversed filter order](supplement/data/S12g_q2_summary.csv), [tuning](results/pvldb9_filter/best_filters.csv) and [equal counts](results/pvldb9_filter/throughput.csv) |
| Table 12 and Figure 4, ordering | [Current sort-key rows](paper_pvldb/tables/v8_order.tex), [Jan 25 ordering control](results/pvldb8_wide/builds.csv), [Figure 4 data](results/pvldb5_displays/order.csv) and [both schedule comparisons](supplement/SUPPLEMENT.md#storage-ratios-for-simulated-schedules) |
| Log size and search share | [Design and verification](code/pvldb31_size/README.md), [timings](results/pvldb31_size/summary.csv) |
| Table 13, layout choices | [Single-call replay](supplement/data/S2_replay_storage.csv), [session order](supplement/SUPPLEMENT.md#s1-paired-storage-and-byte-accounting), [format comparison](supplement/data/S15_summary.csv), [order control](results/pvldb10_scale/focused_summary.csv) and [four-client observations](results/pvldb9_scale/summary.csv) |

Run these specific checks from the package root. The first two verify the storage and edit inputs. The storage display checks are part of `make verify`. The last command regenerates the serial estimates and the query tables in memory.

```sh
python3.11 -IB code/pvldb8_wide/check.py results/pvldb8_wide
python3.11 -IB code/pvldb8_spans/spans.py
python3.11 -IB paper_pvldb/scripts/pvldb8_storage.py --check
python3.11 -IB paper_pvldb/scripts/pvldb8_queries.py --check
```

To render Figures 1 and 2, install TeX Live with TikZ, standalone and Libertine and run the following command. It writes both PDFs to a fresh directory.

```sh
FIGURES=$(mktemp -d)
python3.11 -IB paper_pvldb/scripts/pvldb8_figures.py --out "$FIGURES"
```

The [historical pipeline](LEGACY.md) uses earlier display numbers and a separate build target, `make legacy-tables`. Some ledgers identify files from the original measurement environment by digest. The offline checks use packaged inputs. They do not compile the article or rerun the database experiments.

## Repeat measurements

Use an isolated machine, fresh work directories outside this checkout, and a single active ClickHouse experiment. Keep all stages, binary caches, logs and generated query words private. The [data guide](data/README.md) and [terms by input](DATA_LICENSES.md) describe access. Check the provider terms before downloading. Exgentic v2 is pinned to a revision without a license field. The following commands fetch the public inputs directly after that review. Set DOWNLOADS to an absolute path on a disk with space for the source files and private stages.

```sh
ENV_DIR=$(mktemp -d)
python3.11 -m venv "$ENV_DIR"
. "$ENV_DIR/bin/activate"
: "${DOWNLOADS:?Set DOWNLOADS to an absolute directory before fetching inputs}"
python -m pip install -r environment/requirements-measure.txt
python -IB data/download.py fetch --source openhands --dest "$DOWNLOADS"
python -IB data/download.py fetch --source exgentic_v2 --dest "$DOWNLOADS" --i-understand-no-licence
```

1. For a small public smoke test, see [the original OH recipe](LEGACY.md) and use `make smoke PY=python3.11 WORKDIR="$WORK"` with WORK set to a fresh absolute path without spaces. It exercises the historical storage path. Use ClickHouse 26.10.2.103.
2. For the eight-sample comparison, follow [S20](code/pvldb6_append/README.md). Use a new absolute WORK directory. Its preparation steps also produce the two Parquet tables required by S18. Allocate room for all eight staged samples and temporary sort files. The largest uncompressed sample is 3.31 GB. B128 uses a 21 GiB server allocation limit. [Earlier attempts](results/pvldb6_append/ATTEMPTS.json) include memory errors. The reported runs used a separate B128 insertion path.
3. For S23 use the private stages from step 2. Follow the [observed difference procedure](code/pvldb8_spans/README.md) and the [Jan 25 Wide protocol](code/pvldb8_wide/README.md). For the original S21 and S22 controls, use separate fresh work directories. Follow the [edit sweep](code/pvldb7_edits/README.md) and the [map check](code/pvldb7_map/README.md) in sequence. All tested layouts use the same pinned inputs. These controls are storage tests.
4. For S18 use the **independent route** in the [sequence guide](code/pvldb6_sequence/README.md), with the option `--data "$WORK/processed/eab"`. Build with a C++17 compiler and the Zstandard 1.5.7 static library. The source-only route reconstructs all 84 request frames. The other route requires retained database parts and is documented for provenance.
5. For the 30 GB control, start in a fresh shell with the macOS environment in [S19](code/pvldb6_scale/README.md). The original cache eviction and page-residency checks are specific to macOS. The command below creates a private working copy, verifies the pinned shards, regenerates April 21 terms, and stages the 21 days. Use a new absolute SCALE_WORK directory. Staging uses local Python serialization. Never accept cached stages from another party.

```sh
python -IB scripts/prepare_scale.py --downloads "$DOWNLOADS" --work "$SCALE_WORK"
cd "$SCALE_WORK"
python -Bu code/pvldb6_scale/replay.py
python -Bu code/pvldb6_scale/replay.py --check
```

The 30 GB tests cover JSON, typed requests and messages in the format comparison and order control. The cache test and mixed workload compare typed requests and messages at B16. The reported elapsed times depend on hardware, caches and software versions. Compare correctness and layout rankings within a run. Separate historical measurement scripts may expect the original private work tree and hardware. The joined preparation and measurement commands have not all been replayed on a clean external machine. The archive includes aggregate outputs and the local verification paths so that measurement scope is explicit.

See [citation metadata](CITATION.cff) and [the code license](LICENSE). The code license does not grant rights to third-party datasets.
