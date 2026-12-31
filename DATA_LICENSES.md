# Data sources and licence status

Status as checked on 2026-12-05 against the Hugging Face API and the dataset cards at the pinned revisions (`data/sources.json`, fields
`hub_license_field`, `hub_license_tags`, `license_statement`).  "Stated" means the dataset card or hub metadata says it; this file does not give
legal advice and does not replace the upstream terms.  The package **contains no upstream record from any source below**.  It contains code, URLs,
hashes and aggregate numbers (byte counts, timings, ratios) computed from the sources.

| Source (name in `data/sources.json`) | Pinned revision | Licence stated upstream | What the package contains | Redistributed? |
|---|---|---|---|---|
| OpenHands evaluation outputs (`openhands`) | `OpenHands/openhands-evaluation-outputs` @ `aa8977805b4c` | MIT (hub licence field `mit`; the 24-byte card contains only that header) | download script, hashes, aggregate results, selector digests and worked-example byte counts | no rows |
| SWE-agent trajectories (`swe_agent`) | `nebius/SWE-agent-trajectories` @ `68195a145086` | CC-BY-4.0 (hub licence field `cc-by-4.0`) | download script, hashes, aggregates | no rows |
| SWE-rebench OpenHands trajectories (`swe_rebench`) | `nebius/SWE-rebench-openhands-trajectories` @ `35455389ab51` | CC-BY-4.0 (hub licence field `cc-by-4.0`; a `LICENSE` file is in the repository) | download script, hashes, aggregates | no rows |
| WildChat-1M, shard 0 (`wildchat`) | `allenai/WildChat-1M` @ `7d6490e46228` | ODC-By (hub licence field `odc-by`; `LICENSE.md` in the repository is the ODC-By text; the card adds usage notes that you must read) | download script, hashes, aggregates, 3 short Q2 substrings of the replay cohort | no rows |
| OpenAssistant oasst1 (`oasst1`) | `OpenAssistant/oasst1` @ `fdf72ae0827c` | Apache-2.0 (hub licence field `apache-2.0`, `LICENSE` in the repository) | download script, hashes, aggregates | no rows |
| ToolBench-derived trajectories, community mirror (`toolbench_mirror`) | `Yhyu13/ToolBench_toolllama_G123_dfs` @ `d85025b41bba` | Apache-2.0 as stated by the mirror's card.  The content was generated with commercial LLM APIs and RapidAPI tools; the upstream project (OpenBMB/ToolBench, pinned at `d56fdd89faf8` in the research notes) and those services have their own terms.  **Byte identity of the mirror to the upstream release was not verified.** | download script, hashes, aggregates | no rows |
| GitHub Copilot coding-agent traces 2026 (`ghcp_release`) | `Azure/AzurePublicDataset` release `ghcp-coding-agent-2026`, asset `date.2026-06-01.tar.gz`, sha256 `cacad69f...14e68e9` | CC-BY-4.0 (release documentation and `LICENSE` of the download; paper arXiv:2608.00101) | download script, hash, aggregates | no rows |
| Exgentic agent-llm-traces-v2 (`exgentic_v2`) | `Exgentic/agent-llm-traces-v2` @ `ccd4c607cb70` | **No licence is stated.**  The hub licence field and licence tags are empty and the card has no licence, permission or copyright text (checked 2026-12-05; dataset public, not gated, last modified 2026-10-29).  Absence of a licence means no redistribution right is granted. | see below | **no** |

## Exgentic v2 (no stated licence)

* The package contains **no Exgentic rows and no row-level derived data**: no staged parquet, no sessions, messages or request bodies, no per-request
  timestamps or identifiers, no Exgentic-derived Q2 search literals.
* `python3.11 -IB data/download.py fetch --dest "$DOWNLOADS" --source exgentic_v2 --i-understand-no-licence` downloads the 12 files (232 MB) of the pinned commit from the public hub URL
  and checks size and sha256 of each file against `data/sources.json`.  The data stay on the reader's disk; do not redistribute them.
  The pinned files were additionally compared (2026-12-05, `sha256sum`) with the local copy used for the original experiments: all 12 matched.
* The [staging scripts](scripts/exgentic/) and [window list](data/exgentic/windows.json) support the historical checks in the [staging guide](data/exgentic/README.md). The [saved verification receipt](verification/EXGENTIC_CHECK.json) covers the download hashes, counts for the tested windows and a query-selector digest. It provides no evidence of a complete rerun of the paper.
* The [screening file](supplement/data/S1_screening_days.csv) contains daily session and span counts, rounded size estimates, preliminary concurrency peaks, ranks and the four initial day labels. The [sample checker](scripts/check_sampling.py) reads only aggregates.
* Aggregate numeric results derived from Exgentic that **are** included, because the paper's tables need them: stored bytes (premerge/merged/final), part
  counts, merge peaks, RSS, ingest/settle/optimize seconds, query latencies and throughputs per configuration, ratios, per-window request/session
  counts, mutation-rate counts, and set-level SHA-256 digests (`canonical_payload_sha256`, `range_sha256`) in the [table summaries](results/eab/rev13/20261106_night_722424/A/tables.csv) and [query summaries](results/eab/rev13/20261106_night_722424/A/queries.csv).
  The digests are one value per whole table or per range-query result set, so a reader who rebuilds the data can check identity; they do not reveal records.
  Exgentic-tagged rows have tags `v2d*`, `v2r*`, `v2all` (and `d0*` for Exgentic v1).
* The [retrieval replay](code/pvldb32_reads/README.md) includes measurement counters, timing, verification flags and positions in a shuffled test schedule. The public records omit response byte lengths, message content, SQL text and source identifiers.
* **Risk the authors cannot remove:** whether publishing aggregates and a pinned-download script satisfies the PVLDB EA&B rule ("make available all
  experimental data") for a source without a licence is an interpretation, not a stated rule.  The data owner could also delete or change the dataset
  (the commit remains addressable on the hub unless the repository is removed).  The dataset was released publicly by its authors (arXiv:2611.25905); no separate
  permission was requested, and this package does not claim a licence or redistribution permission.

## Exgentic v1 (windows `d0128`, `d0224`)

Some saved CSVs in the [tuned](results/eab/rev9/i1_tuned/), [earlier system](results/eab/rev10/) and [initial](results/eab/rev6/a0/) measurements also contain rows for two windows of Exgentic v1
(`Exgentic/agent-llm-traces`, CDLA-Permissive-2.0 per its card at the time of acquisition).  No table or figure of the PVLDB manuscript selects those rows
(see the historical [r19](paper/tables/r19_sources.json) and [m20](paper/tables/m20_sources.json) ledgers), and v1 is not part of `data/sources.json`.

## Restricted data (never included)

The service datasets excluded from this study are unavailable in this package. The documented experiments use public evaluation inputs. The [distribution note](code/PUBLIC_BUILD.txt) describes excluded legacy drivers. A package scan can flag known patterns but cannot establish data provenance by itself.

## Gated sources named only in code

StudyChat and ShareChat appear as loader names and comments in the sanitized research code (earlier experiments). No table or figure of the PVLDB manuscript uses them, the package contains no record of them, and `data/sources.json` does not list them.

## Code licence

Authors' code and aggregates: MIT (`LICENSE`).  The licence of the code does not extend to any dataset above.

## WildClaw HTTP traces (S31)

The [WildClaw dataset card](https://huggingface.co/datasets/sammshen/wildclaw-opus-traces) identifies MIT as its license. S31 uses revision a8f1321c92433992d5e20b2e38537002084c19ec. The [separate downloader](code/pvldb10_external/fetch.py) obtains only the combined train file. The package includes code, source digests and aggregate measurements. It contains no captures. Treat the file as untrusted data and keep it outside public directories.
