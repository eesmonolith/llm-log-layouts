# Native B128 reconstruction

These local logs use public benchmark inputs already staged in the project. The temporary database and copied parts contain serialized data and stay private. The experiment measures storage only, with one materialization of each reported table and separate recovery attempts. It does not measure timings.

The reconstruction used ClickHouse 26.10.2.103 on the original Mac and the original Python 3.11 and Arrow versions. It used the staged-input hashes checked by the serialization experiment, the rev9 timestamp permutation, the first occurrence order of messages, the original 1,000-request or 4 MiB batches, the session and turn or ordinal sort keys, ZSTD(3, 27) on all columns, 128 MiB minimum and maximum blocks, and one active part per table. The client posts Arrow files over loopback HTTP. The rev9 loader built each Arrow batch through the ClickHouse Python driver. Storage measurements use the engine's bytes_on_disk field.

## Rebuild from the project root

Allocate a private scratch directory, use a new destination and run one sample at a time. Python 3.11, NumPy, pyarrow and the ClickHouse executable are required. The loader checks for a local-only server on free ports 18547, 19547 and 19548. Keep several GiB free for database operations and swap.

```sh
work=$(mktemp -d)
dest="$work/receipts"
touch "$work/keep-merge-inputs"
script=code/pvldb_mechanism/rebuild_eight.py
for t in v2r0125 v2r0412 v2r0421 v2d0503 v2d0423 v2d0224 ohs21 v2d0128
do
    python3.11 -I "$script" "$t" --scratch "$work" --dest "$dest" --server-gib 12
done
```

The initial reconstruction used an 8 GiB server cap. The commands above allow 12 GiB for headroom. The original premerge total and the final size are separate checks. Merges run in the background after insertion and a final OPTIMIZE forces one active part per table. The initial small samples used a 0.5 s stability interval and later samples used the original 2 s interval. Wall-clock scheduling can alter the sequence of merges even with identical input parts. The initial receipts remain available, including any size differences.

## Force specific merge schedules

The replay reads saved private premerge parts, or regenerates them when absent. Each step attaches only the specified adjacent inputs to a fresh table. Both automatic merge size limits are set to 1 byte to suppress background coalescing. OPTIMIZE FINAL runs on those operands. The harness inspects the table, keeps the resulting part privately and uses it as a later operand. It records the actual merge fan-in, read bytes and output sizes. The table UUID identifies successful merge events in the historical logs. The original run's failed events stay in the source logs. The schedule omits failed operations because they did not produce a new active part.

```sh
for t in v2d0128 v2r0421 v2d0423 ohs21
do
    python3.11 -I "$script" "$t" --scratch "$work" --dest "$dest" --replay arr_api
done
for t in v2d0128 ohs21
do
    python3.11 -I "$script" "$t" --scratch "$work" --dest "$dest" --replay arr_req
done
for t in v2d0224 ohs21 v2d0128
do
    python3.11 -I "$script" "$t" --scratch "$work" --dest "$dest" --replay arr_msg \
        --server-gib 12 --fresh-steps --restart-inspect
done
python3.11 -I "$script" --audit-schedules "$dest"
```

Each replay receipt under `replay/` covers one named table. For the tables listed above use the replay, for the other tables use the first full sample receipt. The source retains the explicitly inferred, inclusive part ranges in REPLAY. The audit compares the tuple of fan-in, read bytes, output bytes and uncompressed output bytes against distinct archived successful events. It checks missing Jan 28 intermediate records against separate historical runs, UUID prefixes c9a23296 for the index and a7a49d71 for messages. Matching those other records supports an inferred schedule. It cannot recover missing historical events, prove a unique schedule or establish historical bitstream identity.

## Recovery notes

The initial Apr 21 attempt combined eight adjacent batches and failed with error 241. The original batch size succeeded. Jan 28 hit error 241 when polling for background merges after saving premerge inputs. The partial receipt reports only the measured request result and the captured input counts and sizes. The replay used the retained 809 premerge parts per table, with the original inputs checked separately. Some replay attempts encountered unavailable or delayed part-log entries and error 241 during metadata reads. The message-table recovery used a dedicated server for each step and restarted that server for inspection after the merge. The first runs and failure logs are preserved separately. The final code selects metadata with one thread and checks events by table UUID. The software does not fill missing reads from the historical log.
