# Archive of the earlier experiment pipeline

The [current guide](README.md) maps manuscript displays to saved measurements. This page covers the historical generators, the OpenHands smoke test and their original receipts. Run commands from the repository root. Keep private downloads and virtual environments outside the checkout.

## Rebuild historical displays

Use CPython 3.11 in a separate environment. Figure comparisons use Times New Roman and Poppler’s `pdftoppm`. The [rebuild script](scripts/rebuild_tables.py) reads [saved measurements](results/), checks [intermediate tables](paper/tables/) and compares [historical display tables](paper_pvldb/tables/) and [historical figures](paper_pvldb/figures/). The [saved rebuild report](verification/REBUILD_REPORT.json) records results for the earlier version. Its display numbers belong to the earlier manuscript.

```sh
ENV_DIR=$(mktemp -d)
python3.11 -m venv "$ENV_DIR"
. "$ENV_DIR/bin/activate"
python -m pip install -r environment/requirements-tables.txt numpy pandas pillow
make legacy-tables PY=python3.11
```

For tables alone, run `python3.11 -IB scripts/rebuild_tables.py --no-figures`. Use a fresh build directory. The default output is `build/` in this checkout. The optional `--build` argument takes an alternative path. The earlier [m20 ledger](paper/tables/m20_sources.json) can differ in the last digits of standard deviations between Python versions. When figure bytes differ, the generator compares rendered pixels at 200 dpi if Poppler is available.

## Repeat the OpenHands smoke test

Use an isolated host with ClickHouse 26.10.2.103 on PATH, network access and space for the private stage. Review [source terms](DATA_LICENSES.md) first. Use paths without spaces. The smoke directory must not already exist. The default destination would be inside this checkout, so the command sets an external destination.

```sh
PRIVATE=$(mktemp -d)
python3.11 -m venv "$PRIVATE/env"
. "$PRIVATE/env/bin/activate"
python -m pip install -r environment/requirements-measure.txt
make smoke PY=python3.11 WORKDIR="$PRIVATE/smoke"
```

The [smoke receipt](verification/SMOKE_RESULT.json) covers one OpenHands window. The [earlier sweep](verification/E2_PARTIAL_RESULT.json) was partial. See the [estimator receipt](verification/CHE_OHS21_RESULT.json) for the separate compression estimates and [staging receipt](verification/EXGENTIC_CHECK.json) for the Exgentic checks. Timings depend on the host, cache and concurrency settings. See the [experiment guide](docs/EXPERIMENTS.md) and [environment record](docs/ENVIRONMENT.md) before attempting further measurements.

## Time and source semantics

The [source list](data/sources.json) gives the pinned revisions and hashes. The preliminary Exgentic screen groups sessions by first span start in UTC. Staging uses the first span end, and request order uses span end times. OpenHands uses the action timestamp after a response. The historical loader interprets timestamps without a zone as UTC and carries the preceding event time forward for untimed observations. The replay cohorts use synthetic schedules. The SWE schedules combine observed Copilot gaps with Poisson session starts. These times do not measure provider ingestion delay.

The [supplement](supplement/SUPPLEMENT.md) distinguishes measured cells from estimates and controls. The [code license](LICENSE) applies to the authors’ code. Source data retain their own terms.
