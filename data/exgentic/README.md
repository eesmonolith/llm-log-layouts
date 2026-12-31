# Exgentic v2: rebuild path without redistribution

No Exgentic record is stored here.  `windows.json` has the per-window loader command and the session/request counts recorded when the windows were staged.

1. `python3 data/download.py fetch --dest DL --source exgentic_v2 --i-understand-no-licence` (12 files, 232 MB, hashes pinned).
2. `python3.11 scripts/exgentic/check_exgentic.py --downloads DL --workdir NEW --windows v2r0125 v2r0412 v2d0503 --q2`
   stages the windows with the original loader and checks counts and the Q2-selector digest of `v2r0421`.
3. Stage the remaining windows with the `loader_command` of `windows.json` (`v2all` needs about 95 GB of RAM in the original run).
4. Re-run the measurement scripts on the staged windows with the harness settings of `docs/EXPERIMENTS.md` (sweeps, live loads, deployed keys, query tests, key-scope run, 30 GB log).
5. Regenerate the tables from the new result files: `python3.11 scripts/rebuild_tables.py --results NEWRESULTS --build build_fresh` (the results tree must have the same
   relative paths as `results/` and contain every file listed in `tools/RESULT_INPUTS.txt`, so copy `results/` and overwrite the files you re-measured; table cells that depend on timings will differ from the paper, stored-byte cells are expected to agree to within the cross-platform range reported in the paper).

Status of this path in this package: steps 1 and 2 were executed (see `verification/EXGENTIC_CHECK.json`); steps 3 to 5 are provided but were **not re-run** for any Exgentic window,
because they need the original VM for timings and several hours per window.
