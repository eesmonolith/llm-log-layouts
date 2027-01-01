# Why Message Normalization Can Save Space in Compressed LLM Logs

This repository accompanies the PVLDB research manuscript by Eunsang Eom and Jong-Kook Kim. It contains aggregate measurements, analysis code, experimental harnesses and instructions to obtain the public inputs. All measurements in the paper use publicly obtainable evaluation data or the disclosed replays. No private service records, database parts or raw source logs are distributed.

## Verify the reported results

From the repository root, use CPython 3.11 with assertions enabled and GNU Make or BSD Make. The offline checks use only the standard library.

```sh
make verify PY=python3.11
```

The [verification targets](Makefile) check the package manifest and selected calculations from saved aggregates. They cover storage accounting, serial estimates, cache and concurrency controls, edit profiles and session maps. A failed assertion or nonzero exit signals a discrepancy. Hashes of the saved files must match exactly. The portable comparison for regenerated standard deviations allows two units in the last place for differences in square-root rounding between Python versions.

To check the day ranks, eligibility and retained counts independently, run `python3.11 -IB scripts/check_sampling.py`. To repeat the draw from the [daily aggregates](supplement/data/S1_screening_days.csv), install NumPy in a separate environment and run `python3.11 -IB scripts/check_sampling.py --redraw`. The latter command is optional. [S1](supplement/SUPPLEMENT.md#s1-paired-storage-and-byte-accounting) distinguishes preliminary screening by span start from staging by span end.

## Manuscript evidence

The paper compares layouts that recover the same requests and return the same sessions. [S1–S34](supplement/SUPPLEMENT.md) contain the supporting controls. The following map uses the current manuscript numbering. S numbers identify sections of the supplement.

| Manuscript item | Evidence |
|---|---|
| Table 1 · Recording a test rerun | An illustrative two-call example. The [correctness checks](supplement/SUPPLEMENT.md) compare the canonical arrays before and after message numbering. See [S14](supplement/SUPPLEMENT.md#s14-checks-before-normalization) for the loader rules. |
| Table 2 · Samples | [Source pins](data/sources.json), [screening](supplement/data/S1_screening_days.csv), [message overlap](supplement/data/S1_message_overlap.csv) and [hardware](docs/ENVIRONMENT.md) |
| Table 3 · Accounting for saved bytes | [Steps and signed contributions](supplement/data/S10_SYMMETRIC.csv) with [Jan 25 Wide replacement](results/pvldb8_wide/SYMMETRIC.csv) |
| Table 4 and Figure 1 · Matched storage and order | [Table 4 rows](paper_pvldb/tables/v8_storage_order.tex), [paired sizes](supplement/data/S1_matched_paired_bytes.csv), [sort order](supplement/data/S2b_ORDER.csv), [Jan 25 Wide](results/pvldb8_wide/builds.csv) and [30 GB by key](results/eab/rev10/e1b/e1_summary_slot0.csv) |
| Table 5 · Remaining savings | [Eight rows](paper_pvldb/tables/v8_attribution.tex), [calculation](paper_pvldb/scripts/pvldb8_storage.py), [S33](supplement/SUPPLEMENT.md#s33-interpreting-the-comparisons) |
| Figure 2 · Compression scope | Panel (a) illustrates the two calls in Table 1. Panel (b) uses the level 3 OH row in [S10](supplement/data/S10_SYMMETRIC.csv). |
| Table 6 · Replay controls | [Replay sizes](supplement/data/S2_replay_storage.csv), [single-call accounting](supplement/data/S2_single_turn_accounting.csv) and [WildClaw](results/pvldb10_external/receipt.json) |
| Figure 3 · Message edits | [Observed differences](results/pvldb8_spans/spans.csv), [Jan 25 Wide](results/pvldb8_wide/sweep.csv), [automatic selection and Apr 12](results/pvldb7_edits/sweep.csv) |
| Table 7 · Formats on 30 GB | [Retrieval and storage](supplement/data/S15_summary.csv), [individual searches](supplement/data/S15_by_probe.csv) and [separate alternating runs](results/pvldb10_scale/focused_summary.csv) |
| Table 8 · Filters and concurrency | [Equal counts](results/pvldb9_filter/throughput.csv), [storage](results/pvldb9_filter/storage.csv), [rare search mixes](supplement/data/S13_layouts.csv), [30 GB queue](results/pvldb9_scale/summary.csv) |

The [storage script](paper_pvldb/scripts/pvldb8_storage.py) checks all nine rows of Table 4. The last row uses the combined log, which includes the seven Exgentic days above it. At B128, sharing saved 25.7% of JSON bytes in session order and 42.2% in insertion order. See [S2](supplement/SUPPLEMENT.md#s2-storage-controls-replays-and-interleaving) for the two keys and merge retries. The [comparison across settings](supplement/SUPPLEMENT.md#s33-interpreting-the-comparisons) accounts for different merge schedules.

For the copy share in Table 5, use Zstandard level 3, one frame per file and a 512 MiB window for both terms. Divide the drop in sequence-section bytes from removing repeated messages alone (\`repeat_seq_B\`) by the net saving after index costs (\`wide_net_B\`). The share exceeds half on seven of eight samples. The 27.1% result on Feb 24 is the exception. The last column is a diagnostic ratio and does not enter the sum.

For the [retrieval-only replay](code/pvldb32_reads/README.md) see [S34](supplement/SUPPLEMENT.md#s34-retrieval-costs-by-log-size). It reports compressed and decompressed bytes on the same targets. The script name \`table9b.py\` is retained for compatibility. The [probe selector](scripts/exgentic/select_strings.py) implements the frequency bands and ranking used in [S33](supplement/SUPPLEMENT.md#s33-interpreting-the-comparisons).

Run these specific checks from the package root. The first two verify the storage and edit inputs. The storage display checks are part of `make verify`. The last command regenerates the serial estimates and the query tables in memory.

```sh
python3.11 -IB code/pvldb8_wide/check.py results/pvldb8_wide
python3.11 -IB code/pvldb8_spans/spans.py
python3.11 -IB paper_pvldb/scripts/pvldb8_storage.py --check
python3.11 -IB paper_pvldb/scripts/pvldb8_queries.py --check
```

To render Figure 1, install TeX Live with TikZ, standalone and Libertine. The next two scripts create [Figure 2](paper_pvldb/figures/copy_cost.pdf) and [Figure 3](paper_pvldb/figures/v8_edits.pdf) in the same directory, including the 42.1% and 50.5% markers. They use Matplotlib with Times New Roman or a system fallback and read only the saved aggregates. Install Matplotlib in the active Python 3.11 environment before running them.

```sh
FIGURES=$(mktemp -d)
python3.11 -IB paper_pvldb/scripts/pvldb8_figures.py --out "$FIGURES"
python3.11 -IB paper_pvldb/scripts/copy_scope.py "$FIGURES"
python3.11 -IB paper_pvldb/scripts/edit_rates.py "$FIGURES"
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

On the 30 GB log, [S15](supplement/SUPPLEMENT.md#s15-matched-scale-comparison) compares three formats. The [cold/warm test](supplement/SUPPLEMENT.md#s19-30-gb-cache-and-concurrent-searches) uses separate B16 builds of typed requests and messages. It verifies all 206,915 requests and times retrieval on 30 of them. The mixed workload also covers typed requests and messages at B16. The reported elapsed times depend on hardware, caches and software versions. Compare correctness and layout rankings within a run. Separate historical measurement scripts may expect the original private work tree and hardware. The joined preparation and measurement commands have not all been replayed on a clean external machine. The archive includes aggregate outputs and the local verification paths so that measurement scope is explicit.

See [citation metadata](CITATION.cff) and [the code license](LICENSE). The code license does not grant rights to third-party datasets.
