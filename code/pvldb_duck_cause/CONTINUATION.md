# Completing the OH cells

This supplements README.md. All prior files and failures remain available. The query protocol, timings, executable versions and staged input digests match the other nine cells. Each timed mean covers 50 targets once on each of three fresh connections, with one warm-up pass on each. The historical W7 mean used five timed passes per connection.

Use fresh names and a volume with enough free space. Each guard checks for an unused path, monitors space and supervises one isolated scratch directory. Sampled disk extrema are diagnostics and may miss short spikes.

    python -I -B code/pvldb_duck_cause/guard.py pq_z19 oh_pq19_new w7
    python -I -B code/pvldb_duck_cause/guard.py native_zstd oh_zstd_new checkpoint
    python -I -B code/pvldb_duck_cause/guard_native.py native oh_native_reqcp request_checkpoint

The native builders set checkpoint_threshold to 1 B to make the bulk transaction eligible for [automatic checkpointing in DuckDB 1.4.5](https://github.com/duckdb/duckdb/blob/v1.4.5/src/transaction/duck_transaction_manager.cpp#L251-L275). The forced Zstd builder applies this setting to every build connection. The default native builder applies it only to the request table. The first default native attempt with all build connections set to 1 B failed the message file size check before timing. Both successful builders require the three file sizes to agree with W7 before opening normal query connections. Matching sizes do not establish identical file contents.

To recheck the saved run, use the following commands with an unused report name. The last command checks the saved run names and its error history as well as the current protocol.

    python -I -B code/pvldb_duck_cause/summarize.py report_final_recheck april_formats april_native oh_pq_z3_rg1k oh_pq_z3 oh_pq_z1 oh_native_reqcp oh_zstd_new oh_pq19_new
    python -I -B code/pvldb_duck_cause/verify_dual.py dual_v1 report_final_recheck
    python -I -B code/pvldb_duck_cause/audit_continuation.py report_final_recheck
