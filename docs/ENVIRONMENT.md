# Hardware and software

## Platforms of the original measurements (from the `env.json` receipts in `environment/original_runs/` and the paper's coverage table)

| Name in paper | Machine | OS / kernel | Software | Used for |
|---|---|---|---|---|
| Mac | Apple M4 Pro, 12 cores, 24 GiB RAM (`results/eab/rev9/env.json`) | macOS 26.5.1, arm64 | CPython 3.11.14, ClickHouse 26.10.2.103 (official build), pyarrow 23.0.1, numpy 2.4.2, zstandard 0.25.0 | stored-byte experiments of rev5/rev9, the CH-E estimator study (`results/pvldb_che/env.json`) |
| VM | Google Cloud n2-standard-32: Intel Xeon 2.80 GHz, 32 vCPUs, 125.9 GiB RAM visible to the OS (`rev10/env.json`, `rev11 practical/env.json`) | Ubuntu, Linux 7.0.0-1014-gcp x86_64, glibc 2.39 | CPython 3.11.14, ClickHouse 26.10.2.103, DuckDB 2.0.0, pyarrow 23.0.1, numpy 2.4.4, zstandard 0.25.0 | sweeps, live loads, 30 GB joined log, deployed keys, query tests (cold-cache needs root: `sudo -n sh -c 'echo 3 > /proc/sys/vm/drop_caches'`), key-scope run A |
| ARM guest | Lima Linux guest on the Mac: 6 CPUs, 16 GiB RAM, Python 3.11.18, ClickHouse 26.10.2.103 (from `results/eab/rev14/.../REPORT.md`) | Linux arm64 guest | merge pool 1, ratio 1, three free-entry thresholds 0 | replay datasets (rev14), portable public path |

The saved receipts do not record the VM disk type, the GCP image name or the exact region; they cannot be reconstructed from this package.

## Software versions needed by this package

The installation file pins PyArrow 26.0.1 to address [GHSA-9v8h-qqgm-4m35](https://github.com/advisories/GHSA-9v8h-qqgm-4m35). The archived receipts retain the versions used for measurement. We have not rerun every experiment with this dependency update.

* `make tables` / `make figures`: CPython 3.11 (3.9 also runs the generators; see README "Rebuild notes"), NumPy and pandas (stage 0 reuses `draft9_tables.py`), matplotlib 3.10.8 or 3.9.4 and a "Times New Roman" font (figures), `pdftoppm` (poppler) and Pillow for the raster comparison.  `environment/requirements-tables.txt`, `requirements-measure.txt`.
* measurement pipeline: CPython 3.11, `environment/requirements-measure.txt`, ClickHouse **26.10.2.103** on PATH (the official single binary; stored bytes of a later ClickHouse version may differ).
* Disk: smoke about 1 GB of downloads and staging plus ClickHouse data (the run used 345 MB in total); the full sweeps need several GB; the SWE-agent / SWE-rebench windows need more (the 3 GB windows stage to roughly 2 to 8 GB).

## Environment of the verification run of this package build (2026-12-05)

See `verification/ENV_VERIFICATION.json` (written by `scripts/capture_env.py`).
