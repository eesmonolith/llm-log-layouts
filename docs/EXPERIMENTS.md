# Experiments: scripts, original settings, platforms, and what was re-run

Legend for the last column: **R** = re-executed during the verification of this package (see `verification/`); **S** = saved numeric results only (the harness code is included, the run was not repeated);
**X** = cannot be repeated from this package alone (named input missing).  Environment variables are those of the original launchers (`code/eab_rev10/launch_*.sh`, `vmrun.sh`, `code/eab_rev11/practical_run.sh`);
`vmrun.sh` pins the job to cores with `taskset` (Linux only) and stops the private server afterwards.  `EAB_ROOT` is the work tree that holds `processed/eab/<workload>/<tag>` (staged windows) and receives results;
`EAB10_OUT` / `EAB11_OUT` select the output directory (the harness refuses to overwrite).

| Result directory (package path) | Harness (code/) | Original run | Windows | Platform | Status |
|---|---|---|---|---|---|
| `results/eab/rev9/i1_tuned/` (tuned cells, headline ratios) | `eab_rev9/i1_tuned.py <tag,...>`, `i1_table.py` | bytes only, merges stopped during load | 8 independent windows (ohs21 public, 7 Exgentic v2) | Mac | S (ohs21 cell B128 sess req/msg: **R**, equal to the saved bytes) |
| `results/eab/rev10/e2/` (140-cell sweep) | `eab_rev10/e2_sweep.py <tags>` (summaries `summarize_e2.py`) | `EAB10_POOL=4 EAB10_POOL_ZERO=1 EAB10_MEMGB=30`, 3 lanes pinned to cores 0-9/10-19/20-29 | ohs21, v2d0224, v2d0423, v2r0421, v2r0125 | VM | S; cells of ohs21: **R** for the settings listed in `verification/` |
| `results/eab/rev10/e1/` (live merges, 136 cells) | `eab_rev10/e1_live.py <tag> --mibps 20 ...` via `launch_e1.sh` | `EAB10_POOL=16 EAB10_MEMGB=30`, paced 20 MiB/s | ohs21 + 7 Exgentic | VM | S |
| `results/eab/rev10/e1b/` (30 GB joined log) | `eab_rev10/e1_live.py v2all ... --out e1b` via `launch_e1b_sync.sh` | `EAB10_MEMGB=40 EAB10_POOL=16`, 1 core set 0-31, about 25 min ingest per request cell; the `tunedpart` cell failed (memory limit, reported in the README of that directory) | v2all (Exgentic only) | VM | S |
| `results/eab/linux/v2_all/` | `eab_rev7/run_matrix.py v2all --groups zstd,parquet,ch,model` | staging with `exgentic_loader.py <dir> v2all all v2`, harness peak RSS 94.6 GB, 2:17 h | v2all | VM | S |
| `results/eab/rev10/e4/` (deployed sort keys, 64 cells) | `eab_rev10/e4_deployed.py <tags>` | `EAB10_POOL=4 EAB10_POOL_ZERO=1` | ohs21 + 3 Exgentic | VM | S |
| `results/eab/rev10/e7/`, `rev12/.../e7_resume/` (interleaving) | `eab_rev10/e7_crossover.py <workload:tag> <orders>`; seeds and 10 GB extension: scripts under `eab_rev11/`, `eab_rev12/` (see the README of the result directory) | semi-synthetic schedules; needs the GitHub Copilot gap trace (pinned as `ghcp_release`; `scripts/prepare_ghcp.py`; schedule counts re-derived, see `verification/E7_SCHEDULE_CHECK.json`) | SWE-agent 3 GB, SWE-rebench 3/10 GB | VM | S, **X** for re-measurement |
| `results/eab/rev11/20261105_845d8da0/practical/` (Q1, Q2, concurrency, build states) | `eab_rev11/practical.py --run-id ID --tags ohs21,v2r0421 --configs ...`, launcher `practical_run.sh`, summary `practical_summary.py` | warm 1 + 5 reps, 50 probes, cold = cache drop per observation (needs `sudo -n` drop_caches), 3 fresh-server concurrency episodes | ohs21, v2r0421 | VM, 16 cores | S; the portable variant (`representative_portable_q2_merge1` profile of the earlier artifact) was run on the ARM guest |
| `results/eab/rev13/20261106_night_722424/A/` (time-range, key scope) | `eab_rev13/keyscope.py --out DIR --run-id ID` (+ `night_runner.py`) | 12 cells, 60 GiB server, `--max-seconds 9720` | ohs21, v2r0421 | VM | S |
| `results/eab/rev12/20261105_night_abeb28/{codec,timestamp,reach,model_check}` | `eab_rev12/codec_control.py`, `timestamp_control.py`, `reach_decompose.py`; the chunk-model check is computed from saved cells (`eab_rev11/model_e7.py`, see the README of the directory) (the exact producer of model_check is unconfirmed) | external zstd frames, input-order controls, copy-reach model | ohs21, SWE-agent, SWE-rebench | VM | S |
| `results/eab/rev14/20261109_generalization_v1/` (4 replay cohorts) | `eab_rev14/{acquire,stage_cohorts,matrix,queries}.py` | `matrix.py` per cohort in an ARM Linux guest (6 CPU, 16 GiB) | dialogue, tool trajectories, single-turn, public OH replay (sources: `used_for` in `data/sources.json`) | ARM guest | S (staging and matrix code included; the launchers of the guest were left out because they contain machine paths) |
| `results/eab/rev6/a0/`, `rev5/`, `linux/rep{1,2,3}/` | `eab_rev6/a0_violation.py <workload/tag>`, `a0_assemble.py`; `eab_rev5/sorted_tuned.py` (3 Linux repetitions) | history-mutation rates; repeatability | ohs21 + Exgentic; SWE-rebench 3 GB | Mac / VM | S |
| `results/pvldb_che/` (CH-E estimator, 188 cells + 28 ratios) | `pvldb_che/build_cells.py` -> `gen_orders.py` -> `run_est.py <family> [tag]` / `run_e3.py` -> `aggregate.py` -> `report.py`; calibration `calibrate_oh_anchor.py`, `diag_w2.py` | `clickhouse local`, `max_memory_usage=14e9`, `query_plan_remove_redundant_sorting=0`, 3 repetitions after 1 warm-up for timing | public cells only | Mac | S; the `ohs21` e2 family: **R** (`run_measurements.py --group che-ohs21`); the single cell ohs21 B128 sess: **R** (smoke step 5); SWE schedules **X** (Copilot gap trace) |

## Run recipe (public window, any machine with ClickHouse 26.10.2.103)

```
make smoke                       # 2 cells + CH-E, about 3 minutes
make measure-public              # the 28 cells of the ohs21 sweep, compared with results/eab/rev10/e2/e2_final.csv (the saved VM run)
make che-ohs                     # CH-E for the same 28 cells, compared with results/pvldb_che/raw/est_columns.csv
```

## Expected runtimes (from the saved receipts, and from the verification run)

* `make tables`: 2.5 s on the Mac.  `make scan`: about 1 s.
* `make smoke` (Mac, M4 Pro): download 14 s, staging 12 s, worked example 1 s, two ClickHouse cells 159 s (including server start), CH-E 2 s.
* E2 sweep, ohs21, 28 cells: the VM log records 27.2 min of ingest and 3.9 min of settling + final merge in total (three lanes in parallel, so wall time was shorter).  The Mac run time is in `verification/`.
* E1b (30 GB joined log): about 25 min of paced ingest per request cell plus settling; the README of `results/eab/rev10/e1b/` reports 3 to 4 VM hours per cell group.
* Staging of the 3 GB SWE windows: minutes; Exgentic day windows: seconds to minutes (`v2all`: hours and about 95 GB RAM).
