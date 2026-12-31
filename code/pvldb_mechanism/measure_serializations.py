#!/usr/bin/env python3
"""Compare Zstd frame resets and windows on byte-verified public log layouts."""

import argparse
import csv
import hashlib
import io
import json
import platform
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from eab.common import join_msg, mjson

MIB = 2**20
TAGS = ("v2r0125", "v2r0412", "v2r0421", "v2d0503", "v2d0423",
        "v2d0224", "ohs21", "v2d0128")
FRAME = 128 * MIB


def uleb128(value):
    assert value >= 0
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return bytes(result)


def frame_item(value):
    return uleb128(len(value)) + value


def digest_file(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def compress_stream(executable, byte_arrays):
    with subprocess.Popen([str(executable)], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as compressor:
        total = 0
        try:
            for chunk in byte_arrays:
                compressor.stdin.write(chunk)
                total += len(chunk)
            compressor.stdin.close()
            output = compressor.stdout.read().decode("ascii")
            if compressor.wait():
                raise RuntimeError("Zstandard stream measurement failed")
        except BaseException:
            if compressor.poll() is None:
                compressor.kill()
            raise
    results = {}
    for row in csv.DictReader(io.StringIO(output)):
        name = row.pop("profile")
        results[name] = {key: int(value) for key, value in row.items()}
        assert results[name]["input_B"] == total
    expected = {
        "split128_w128": ((total + FRAME - 1) // FRAME, 27),
        "split128_offset64_w128": (1 + (max(0, total - FRAME // 2) + FRAME - 1) // FRAME, 27),
        "continuous_w128": (1, 27),
        "continuous_w512": (1, 29),
    }
    assert set(results) == set(expected)
    for name, (frames, window_log) in expected.items():
        assert results[name]["frames"] == frames
        assert results[name]["window_log"] == window_log
    return results


def load_dictionary(path):
    columns = ["sid", "ord", "role", "content", "tool_name", "tokens", "ts", "user", "extra"]
    per_session = defaultdict(dict)
    for batch in pq.ParquetFile(path).iter_batches(batch_size=512, columns=columns):
        for sid, ordinal, *fields in zip(*(column.to_pylist() for column in batch.columns)):
            assert ordinal not in per_session[sid]
            per_session[sid][ordinal] = mjson(join_msg(*fields)).encode("utf-8")
    dictionary = {}
    for sid, messages in per_session.items():
        dictionary[sid] = tuple(messages[i] for i in range(len(messages)))
    return dictionary


def load_indices(path):
    per_session = defaultdict(dict)
    for batch in pq.ParquetFile(path).iter_batches(columns=["sid", "turn", "ords"]):
        for sid, turn, ordinals in zip(*(column.to_pylist() for column in batch.columns)):
            assert turn not in per_session[sid]
            per_session[sid][turn] = tuple(ordinals)
    return {sid: tuple(rows[i] for i in range(len(rows))) for sid, rows in per_session.items()}


def original_digests(path):
    signatures = {}
    body_bytes = 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=32, columns=["sid", "turn", "body"]):
        for sid, turn, body in zip(*(column.to_pylist() for column in batch.columns)):
            key = (sid, turn)
            assert key not in signatures
            encoded = body.encode("utf-8")
            signatures[key] = hashlib.sha256(encoded).digest()
            body_bytes += len(encoded)
    return signatures, body_bytes


def statistics_for_repeats(requests, dictionary, signatures, sids, repeat_bytes):
    position = 0
    for sid in sids:
        previous_by_ordinal = {}
        session = requests[sid]
        messages = dictionary[sid]
        prefix = uleb128(len(session))
        position += len(prefix)
        yield prefix
        for turn, ordinals in enumerate(session):
            elements = [messages[ordinal] for ordinal in ordinals]
            body = b"[" + b",".join(elements) + b"]"
            if signatures.pop((sid, turn)) != hashlib.sha256(body).digest():
                raise ValueError("request reconstruction digest mismatch")
            framed = frame_item(body)
            # Absolute start of each object in the request stream, including framing.
            start = position + len(framed) - len(body) + 1
            for ordinal, message in zip(ordinals, elements):
                previous = previous_by_ordinal.get(ordinal)
                length = len(message)
                if previous is not None:
                    within_window = start - previous <= FRAME
                    within_frame = previous // FRAME == (start + length - 1) // FRAME
                    if not within_window:
                        kind = "nearest_copy_outside_128MiB_window_B"
                    elif not within_frame:
                        kind = "whole_object_crosses_128MiB_frame_B"
                    else:
                        kind = "whole_object_within_window_and_frame_B"
                    repeat_bytes[kind] += length
                previous_by_ordinal[ordinal] = start
                start += length + 1
            position += len(framed)
            yield framed
    assert not signatures


def measure_sample(stage, binary, tag):
    messages = load_dictionary(stage / "messages.parquet")
    requests = load_indices(stage / "requests.parquet")
    assert set(messages) == set(requests)
    sids = sorted(requests)

    def dictionaries():
        for sid in sids:
            yield uleb128(len(messages[sid]))
            for message in messages[sid]:
                yield frame_item(message)

    def reconstruct_indices():
        for sid in sids:
            yield uleb128(len(requests[sid]))
            for request in requests[sid]:
                yield uleb128(len(request))
                yield b"".join(map(uleb128, request))

    normalized_payload = compress_stream(binary, dictionaries())
    index = compress_stream(binary, reconstruct_indices())
    signatures, body_bytes = original_digests(stage / "api.parquet")
    with (stage / "api_meta.json").open() as metadata:
        expected = json.load(metadata)
    n_requests = sum(map(len, requests.values()))
    assert len(signatures) == n_requests == expected["rows"]
    assert body_bytes == expected["body_bytes"]
    repeat_opportunities = defaultdict(int, {
        "nearest_copy_outside_128MiB_window_B": 0,
        "whole_object_crosses_128MiB_frame_B": 0,
        "whole_object_within_window_and_frame_B": 0,
    })
    complete_payload = compress_stream(
        binary, statistics_for_repeats(requests, messages, signatures, sids, repeat_opportunities)
    )
    return {
        "sample": tag,
        "sessions": len(sids),
        "canonical_requests_verified": n_requests,
        "body_B_without_framing": body_bytes,
        "staged_inputs_sha256": {
            name: digest_file(stage / name)
            for name in ("api.parquet", "messages.parquet", "requests.parquet", "api_meta.json")
        },
        "whole_object_opportunities": dict(repeat_opportunities),
        "complete_requests": complete_payload,
        "message_dictionary": normalized_payload,
        "reconstruction_index": index,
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
    script_path = Path(__file__).resolve()
    for tag in args.sample or TAGS:
        output = args.output / f"{tag}.json"
        if output.exists():
            raise FileExistsError(output)
        corpus = "openhands" if tag == "ohs21" else "exgentic"
        stage = args.project / "processed/eab" / corpus / tag
        start = time.monotonic()
        result = measure_sample(stage, args.binary, tag)
        result["wall_seconds"] = time.monotonic() - start
        result["environment"] = {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "pyarrow": pa.__version__,
            "script_sha256": digest_file(script_path),
            "compressor_source_sha256": digest_file(script_path.with_name("stream_sizes.cpp")),
            "compressor_binary_sha256": digest_file(args.binary),
        }
        temporary = output.with_suffix(".partial")
        temporary.write_text(json.dumps(result, indent=2) + "\n")
        temporary.replace(output)
        print(f"{tag}: {result['canonical_requests_verified']} requests verified, "
              f"{result['wall_seconds']:.1f} seconds", flush=True)


if __name__ == "__main__":
    main()
