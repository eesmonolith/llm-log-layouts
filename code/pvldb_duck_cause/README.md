# DuckDB point retrieval controls

Use the existing public staged OH and Apr 21 sources only. Paths, input digests, execution order and timings are recorded without user content or request identifiers. All materializations are temporary. A loopback endpoint accepts only a fixed operation and a probe position during the experiment.

## Protocol

The original W7 runner supplies table creation, query session settings and message serialization. Each configuration uses the first 50 Q1 probes of the staged parameters. Every full call must match the original canonical bytes from the source Parquet file. A query that retrieves only the turn is a separate diagnostic and must return the target turn. This projection does not answer Q1.

We create one table set per log and configuration. We time one call per probe after a warm-up pass over all 50 probes, with three fresh connections and a seeded order of layout and route blocks. Each connection uses six DuckDB threads with an 8 GB limit. A block consists of one warm-up and one timed pass with the same order of probes. All validation runs after each call's measured interval. The W7 manuscript means average five timed calls per target and run. This follow-up keeps all targets but takes one timed call per target and run.

The direct response time includes SQL execute, Python fetchall, reconstruction and the residual. SQL execute includes planning and materialization as exposed by DuckDB's Python API. Request reconstruction is UTF-8 encoding. Message reconstruction includes making a dictionary, restoring the requested order and serializing canonical bytes. The residual covers client coordination, such as computing a sorted distinct ordinal set and calling measurement wrappers. Index execution and fetching are also recorded separately within the message SQL and fetch times. The term execute does not identify the decoder's CPU time.

For Parquet, compare the actual row group counts in physical.csv while holding Zstandard level 3 fixed. The nominal 1,024-row argument may produce a different physical group size. Comparing the native default build with the W7 native Zstandard build also changes the native file version. The request projection probe returns just the turn using the same key. The difference from Q1 includes accessing and returning body values and any resulting plan changes.

Two native settings and the smaller Parquet groups also compare direct access, a compact JSON wire codec in-process, and that codec over persistent loopback HTTP/1.1. A request call fetches a UTF-8 body once. A message call fetches ordinals, then the matching rows in a second exchange, before client reconstruction. Both control routes use the same serializers. The HTTP route uses an in-process Python HTTP server thread. HTTP minus the in-process codec measures a change of path including service dispatch, transport, thread scheduling and any shifts in SQL time. No remote network, ClickHouse-specific transport, or production load is simulated. The response byte counts cover payloads only.

A space-constrained optional mode native_ram creates the same three logical tables with identical ordering in an in-memory database, served by fresh cursors. Native in-memory storage has no checkpoint. Results for this mode must be separated from the file-backed W7 comparisons.

## Rebuild

Use Python 3.9 with DuckDB 1.4.5 and PyArrow 21.0.0. In a virtual environment that already has PyArrow, DUCKDB_SITE may point to an existing local site-packages directory containing DuckDB 1.4.5. Run from the workspace root with a fresh name. Use --tags and --configs for subsets of the matrix. Ensure disk space for the current single configuration and OS operations.

    python -I -B code/pvldb_duck_cause/run.py --name full
    python -I -B code/pvldb_duck_cause/summarize.py report full

The runner retains aggregates and timings under results/pvldb_duck_cause and clears only its newly created temporary table directory in processed/pvldb_duck_cause. Do not run timing tests concurrently with other benchmarks.

## Executed subset and paired-column follow-up

The saved run used a subset of the full W7 matrix. The OH native Zstandard build exhausted disk space in its transaction log before timing. The OH Parquet level-19 guard stopped before materialization and the OH default native cell was deferred. Do not rerun those cells without additional free disk space.

For an existing workspace, the two aggregation steps below write a fresh output directory and verify the saved observations. Their CSVs include all warm timed repetitions. Fresh recomputation requires the staged files listed in each environment.json. Keep their content and the materializations private.

    python -I -B code/pvldb_duck_cause/summarize.py recheck april_formats april_native oh_pq_z3_rg1k oh_pq_z3 oh_pq_z1 --omit OH/native_zstd --omit OH/native --omit OH/pq_z19
    python -I -B code/pvldb_duck_cause/verify_dual.py dual_v1 recheck

These commands reproduce the input sets for the two summaries above. Each name must be unused. Use fresh names when a run already exists. The script refuses to overwrite its output.

    python -I -B code/pvldb_duck_cause/run.py --tags v2r0421 --configs native_zstd,pq_z3_rg1k,pq_z3,pq_z1,pq_z19 --name april_formats
    python -I -B code/pvldb_duck_cause/run.py --tags v2r0421 --configs native --name april_native
    python -I -B code/pvldb_duck_cause/run.py --tags ohs21 --configs pq_z3_rg1k --name oh_pq_z3_rg1k
    python -I -B code/pvldb_duck_cause/run.py --tags ohs21 --configs pq_z3 --name oh_pq_z3
    python -I -B code/pvldb_duck_cause/run.py --tags ohs21 --configs pq_z1 --name oh_pq_z1
    python -I -B code/pvldb_duck_cause/dual.py dual_v1

The dual experiment keeps all sessions containing any original Apr 21 target. The same native table contains two byte-identical payload columns, one in an uncompressed segment and another in a Zstandard segment. The two retrieval statements change only the projected column. A fixed message table and request index serve as the common comparator. Each route and run gets its own column comparisons. This diagnostic tests the effect of the physical column choice including segment placement. It cannot time only the decoder or explain other engines. The file sizes after successive checkpoints include the shared table, metadata and allocation slack.
