# Entry points of the PVLDB reproducibility package.  Run `make help`.
PY       ?= python3.11
WORKDIR  ?= $(CURDIR)/work/smoke
DOWNLOADS ?= $(CURDIR)/work/downloads
.PHONY: help tables figures verify smoke scan hashes download-public download-exgentic exgentic-check measure-public che-ohs clean

help:
	@echo "make current           verify current tables and checks from saved measurements"
	@echo "make verify            tables + package scan (no restricted data) + hash check of data/sources.json structure"
	@echo "make smoke             measurement pipeline on one small public input (OpenHands run 1): download, stage, ClickHouse build, CH-E (about 3 min, 4 GB disk)"
	@echo "make download-public   pinned download + sha256 check of the public sources (OpenHands only; see data/download.py for others)"
	@echo "make download-exgentic pinned download of Exgentic v2 (no stated licence: read DATA_LICENSES.md first)"
	@echo "make exgentic-check    stage small Exgentic windows from the download and compare counts and Q2 selector digest"
	@echo "make measure-public    original harness on the public OpenHands window ohs21: E2 sweep (28 cells) -- long"
	@echo "make che-ohs           CH-E estimates for the ohs21 cells (needs make smoke's staged window or make measure-public)"
	@echo "make scan              scan the package for restricted content"

legacy-tables:
	$(PY) -I -B scripts/rebuild_tables.py

verify: current scan
	$(PY) -I -B data/download.py list > /dev/null

scan:
	$(PY) -I -B scripts/scan_package.py --manifest MANIFEST.sha256

hashes:
	$(PY) -I -B scripts/make_manifest.py

smoke:
	$(PY) scripts/smoke_measure.py --workdir $(WORKDIR)

download-public:
	$(PY) -I -B data/download.py fetch --dest $(DOWNLOADS) --source openhands

download-exgentic:
	$(PY) -I -B data/download.py fetch --dest $(DOWNLOADS) --source exgentic_v2 --i-understand-no-licence

exgentic-check:
	$(PY) scripts/exgentic/check_exgentic.py --downloads $(DOWNLOADS) --workdir $(CURDIR)/work/exgentic_check --q2

measure-public:
	$(PY) scripts/run_measurements.py --group e2-ohs21 --workdir $(CURDIR)/work/measure

che-ohs:
	$(PY) scripts/run_measurements.py --group che-ohs21 --workdir $(CURDIR)/work/che

clean:
	$(PY) -c "import shutil;shutil.rmtree('build',ignore_errors=True)"

.PHONY: current legacy-tables
tables figures current:
	$(PY) -IB supplement/check_claims.py
	$(PY) -IB code/pvldb6_sequence/check_tables.py
	$(PY) -IB scripts/check_scale.py
	$(PY) -IB code/pvldb6_append/trie.py
	$(PY) -IB code/pvldb6_append/report.py
	$(PY) -IB paper_pvldb/scripts/pvldb6_tables.py --check
	$(PY) -IB code/pvldb7_edits/profile.py
	$(PY) -IB code/pvldb7_edits/report.py
	$(PY) -IB code/pvldb7_map/check.py
	$(PY) -IB scripts/check_sampling.py
	$(PY) -IB code/pvldb8_wide/check.py results/pvldb8_wide
	$(PY) -IB code/pvldb8_spans/spans.py
	$(PY) -IB paper_pvldb/scripts/pvldb8_storage.py --check
	$(PY) -IB paper_pvldb/scripts/pvldb8_queries.py --check
	$(PY) -IB code/pvldb3_model/verify.py results/pvldb3_model --with-inputs
	$(PY) -IB paper_pvldb/scripts/pvldb4_attribution.py --check
	$(PY) -IB scripts/check_native.py
	$(PY) -IB code/pvldb9_scale/check.py
	$(PY) -IB code/pvldb9_filter/check.py
	$(PY) -IB code/pvldb9_daily/check.py
	$(PY) -IB scripts/check_revision.py
	$(PY) -IB code/pvldb10_checks/check.py
	$(PY) -IB code/pvldb10_sequence/check.py
	$(PY) -IB code/pvldb10_scale/check.py
	$(PY) -IB code/pvldb10_scale/focus_report.py
	$(PY) -IB code/pvldb10_external/check.py
	$(PY) -IB code/pvldb31_size/verify_size.py
	$(PY) -IB code/pvldb32_reads/check_reads.py
	$(PY) -IB code/pvldb32_reads/contrast.py
	$(PY) -IB code/pvldb32_reads/table9b.py
	$(PY) -IB scripts/validate_release.py
