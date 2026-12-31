# Matched append-only comparison

The primary receipts are in round_b16 and round_b128. Each setting includes eight public samples and three storage layouts. The files give ClickHouse active part sizes, complete request counts and counts for each session-search probe. Session and message contents are deliberately omitted. The records named message and append each include both physical tables. The json control includes the full request in one column and metadata in the remaining columns. The percentage change of append relative to message uses the full ordered-index representation as the denominator, with negative values indicating lower storage. Query verification reads back records in bulk and checks complete session sets. These results do not estimate query times.

Run `python3.11 -IB code/pvldb6_append/report.py` from the package root to verify the saved receipts and the aggregate outputs. The code directory describes the fresh staging and build procedure.

## Earlier attempts

The Jan 25 B16 smoke run completed and was excluded. The first mixed attempt stopped during Apr 12 B128 verification. Subsequent B128 probes of that sample stopped during insertion. All failures reported ClickHouse memory code 241. The successful B16 run reads narrow projections when reconstructing messages. B128 additionally combines input chunks before inserting each Arrow batch and raises the server memory limit. Each successful condition uses fresh tables on a new server. Counts in ATTEMPTS.json distinguish probes from the two final runs. Private console logs and incomplete receipts remain in the originating workspace. Neither the probes nor earlier saved experiments are pooled into this comparison.

## Input and query checks

The source-loader receipts establish hashes for all three staged input files and the length-prefixed canonical request stream for each sample. The experiment verifies those hashes before using the data and compares each reconstructed request digest to the corresponding canonical digest. On OH and Apr 21, the first nine session counts are for three rare, three medium and three common existing search strings in this order. The other samples use only the two controls. In all samples, the last two values give the session counts for the literal Error and a negative control. The SQL result set must exactly match the reference set before a receipt is saved.
