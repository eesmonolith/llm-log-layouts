# S31. WildClaw storage check

Use CPython 3.11 with assertions enabled from the package root. The offline check validates the eight table records, including part types, DDL, cross-setting stream digests, row counts and on-disk byte sums.

```sh
python3.11 -IB code/pvldb10_external/check.py
```

## Repeat with the public input

Read the [data terms](../../DATA_LICENSES.md). The [fetcher](fetch.py) pins one combined file and checks its size and SHA-256. Keep the private work directory outside the checkout. The program treats all captured text as data and never replays requests to a model. Use the S27 environment with ClickHouse 26.10.2.103, PyArrow 23.0.1 and libzstd. Make the ClickHouse executable available on PATH.

```sh
WORK=$(mktemp -d)
python3.11 -IB code/pvldb10_external/fetch.py "$WORK/train.jsonl"
python3.11 -IB code/pvldb10_external/measure.py "$WORK/train.jsonl" "$WORK/report.json"
python3.11 -IB code/pvldb10_external/check.py "$WORK/report.json"
```

We read the combined file once and grouped by request identifier. We kept the 288 HTTP 200 chat pairs from 12 of 60 task names. Among 344 requests, 52 returned HTTP 402, two lacked a response and two were outside the chat format. Each retained task had multiple calls. A task name defines a session and capture time in UTC determines order. We prepended tool definitions and appended the recorded assistant output. Each message retains its role and the remaining fields serialized as sorted compact JSON. If a position retains identical role and content, it keeps its metadata. The input has 37,770,166 canonical bytes. Other HTTP fields are outside the comparison.

We used the S27 storage code with session ordering. For each codec setting the JSON, typed and message tables finished as one Wide part each and the request index as one Compact part. We included index bytes in the message total. Complete sorted readback was verified against the insertion stream for each table. The [receipt](../../results/pvldb10_external/receipt.json) includes DDL, row counts, digests and byte counts. An initial setup stopped before measurement because the client lacked a default setting. After correction, running the packaged code on the same source produced an identical receipt. This is a storage comparison on one benchmark with successful chat pairs. It does not measure service traffic or latency.
