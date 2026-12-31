#!/usr/bin/env python3
"""Measure repeated objects in the same per-object encoding as the dictionary."""

import argparse
import json
import time
from pathlib import Path

import pyarrow as pa

from measure_serializations import (
    TAGS, compress_stream, digest_file, frame_item, load_dictionary, load_indices, uleb128,
)


def measure(stage, binary):
    messages = load_dictionary(stage / "messages.parquet")
    requests = load_indices(stage / "requests.parquet")
    assert set(messages) == set(requests)
    sids = sorted(requests)

    def repeated_objects():
        for sid in sids:
            rows = messages[sid]
            for request in requests[sid]:
                for ordinal in request:
                    yield frame_item(rows[ordinal])

    def request_lengths():
        for sid in sids:
            yield uleb128(len(requests[sid]))
            for request in requests[sid]:
                yield uleb128(len(request))

    return {
        "repeated_objects": compress_stream(binary, repeated_objects()),
        "request_lengths": compress_stream(binary, request_lengths()),
        "reconstructed_request_count": sum(map(len, requests.values())),
        "staged_inputs_sha256": {
            name: digest_file(stage / name) for name in ("messages.parquet", "requests.parquet")
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sample", action="append", choices=TAGS)
    args = parser.parse_args()
    pa.set_cpu_count(2)
    args.output.mkdir(parents=True, exist_ok=True)
    for tag in args.sample or TAGS:
        output = args.output / f"{tag}.json"
        if output.exists():
            raise FileExistsError(output)
        corpus = "openhands" if tag == "ohs21" else "exgentic"
        start = time.monotonic()
        result = measure(args.project / "processed/eab" / corpus / tag, args.binary)
        result["sample"] = tag
        result["compressor_binary_sha256"] = digest_file(args.binary)
        result["script_sha256"] = digest_file(Path(__file__))
        result["wall_seconds"] = time.monotonic() - start
        temporary = output.with_suffix(".partial")
        temporary.write_text(json.dumps(result, indent=2) + "\n")
        temporary.replace(output)
        print(f"{tag}: same-object control, {result['wall_seconds']:.1f} seconds", flush=True)


if __name__ == "__main__":
    main()
