# Data access

`sources.json` pins every upstream dataset to one Hugging Face commit and lists, per file, size, sha256 and git blob sha1
(`tools/build_sources_manifest.py` regenerates it from the hub API).  `download.py` downloads and verifies; nothing is fetched from a branch head.

```
python3 data/download.py list
python3 data/download.py fetch  --dest DL                      # default: openhands (154 MB + 128 MB)
python3 data/download.py fetch  --dest DL --source swe_agent swe_rebench wildchat oasst1 toolbench_mirror
python3 data/download.py fetch  --dest DL --source exgentic_v2 --i-understand-no-licence     # read ../DATA_LICENSES.md first
python3 data/download.py verify --dest DL --source openhands                                 # no network
```

| source | files | bytes | used for |
|---|---|---|---|
| openhands | 5 | 0.28 GB | OH run 1 (ohs21) and run 2 (ohs22), public OH replay cohort |
| swe_agent | 14 | 1.11 GB | SWE-agent 3 GB window, interleaving schedules |
| swe_rebench | 6 | 2.08 GB | SWE-rebench 3 GB and 10 GB windows |
| wildchat | 2 | 0.23 GB | general-chat replay cohort (shard 0) |
| oasst1 | 4 | 0.04 GB | single-turn / general-chat replay cohorts |
| toolbench_mirror | 3 | 2.01 GB | tool-trajectory replay cohort (community mirror, byte identity to upstream not verified) |
| exgentic_v2 | 12 | 0.23 GB | seven of the eight headline samples, query log B, the 30 GB joined log, four of five sweep logs, three of four audit logs |

Cross-check of the pins (2026-12-05): the sha256 of every file of `openhands`, `exgentic_v2`, `swe_agent`, `swe_rebench` and `wildchat` equals that of the local copy
used for the experiments, and the acquisition receipts of the rev14 download (`oasst1`, `toolbench_mirror`, `wildchat`) list the same sha256.

Not covered by `sources.json` (not needed to rebuild any table or figure of the manuscript, listed for honesty):

* The GitHub Copilot agent-session trace (CC-BY-4.0, release `ghcp-coding-agent-2026` of Azure/AzurePublicDataset; Liu et al., arXiv:2608.00101) whose inter-request gaps
  parameterize the semi-synthetic schedules of RQ3 (N_a = 25/100/400) **is pinned** as source `ghcp_release` (asset `date.2026-06-01.tar.gz`, 594 MB, sha256 equal to the digest
  published by the release and to the copy used in the original runs; only this day is read by the code).  `scripts/prepare_ghcp.py` rebuilds `ghcp_0601.npz` from it
  (arrays identical to the original file).  Regenerating the swe_agent `full3g_r4` schedules from the pinned downloads gave n_inserts 723/722/722/723 for bulk/na25/na100/na400 and
  mean active sessions 25.0/100.0/400.0, identical to the saved `orders_check` file and to the logged e7 cells (`verification/E7_SCHEDULE_CHECK.json`).
  The e7 re-measurement itself (ClickHouse runs on the VM) was not repeated.  The trace has no text; its timestamps are inferred call end times (second resolution).
* Exgentic v1 (windows `d0128`, `d0224`) appears only in saved CSV rows that no manuscript table selects.
* The staging of the 3 GB and 10 GB SWE windows (hash-priority selection with a size cap, `code/eab_rev4/stage_public_3g.py`) is included as code; the exact command line of the
  10 GB window is not recorded in the files that were packaged.
