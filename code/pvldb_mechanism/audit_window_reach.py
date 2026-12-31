#!/usr/bin/env python3
"""Audit nearest same-ordinal offsets without exposing any source record."""
import argparse
import json
from pathlib import Path

import pyarrow as pa

from measure_serializations import TAGS, digest_file, load_dictionary, load_indices, uleb128


def nearest_offsets(requests, messages):
    max_array_distance = 0
    max_object_distance = 0
    repeats = 0
    repeated_bytes = 0
    beyond_wide_array = 0
    beyond_wide_object = 0
    max_session_request_span = 0
    window = 512 * 2**20
    for sid, turns in requests.items():
        lengths = [len(message) for message in messages[sid]]
        framed_lengths = [size + len(uleb128(size)) for size in lengths]
        previous = {}
        array_position = len(uleb128(len(turns)))
        object_position = 0
        for ordinals in turns:
            array_size = 2 + max(0, len(ordinals) - 1) + sum(lengths[i] for i in ordinals)
            array_position += len(uleb128(array_size)) + 1
            for ordinal in ordinals:
                start_object = object_position + framed_lengths[ordinal] - lengths[ordinal]
                if ordinal in previous:
                    previous_array, previous_object = previous[ordinal]
                    array_distance = array_position - previous_array
                    object_distance = start_object - previous_object
                    max_array_distance = max(max_array_distance, array_distance)
                    max_object_distance = max(max_object_distance, object_distance)
                    repeats += 1
                    repeated_bytes += lengths[ordinal]
                    beyond_wide_array += (array_distance > window) * lengths[ordinal]
                    beyond_wide_object += (object_distance > window) * lengths[ordinal]
                previous[ordinal] = (array_position, start_object)
                array_position += lengths[ordinal] + 1
                object_position += framed_lengths[ordinal]
            if not ordinals:
                array_position += 1  # The closing bracket of an empty array.
        max_session_request_span = max(max_session_request_span, array_position)
    return dict(nearest_repeat_max_array_B=max_array_distance, nearest_repeat_max_objects_B=max_object_distance,
                repeated_occurrences=repeats, repeated_object_bytes=repeated_bytes,
                beyond_512MiB_array_repeat_bytes=beyond_wide_array, beyond_512MiB_object_repeat_bytes=beyond_wide_object,
                max_session_request_stream_B=max_session_request_span)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    pa.set_cpu_count(2)
    results = {}
    for tag in TAGS:
        kind = "openhands" if tag == "ohs21" else "exgentic"
        stage = args.project / "processed/eab" / kind / tag
        requests = load_indices(stage / "requests.parquet")
        messages = load_dictionary(stage / "messages.parquet")
        assert set(requests) == set(messages)
        results[tag] = nearest_offsets(requests, messages)
        results[tag]["staged_input_sha256"] = {
            name: digest_file(stage / name) for name in ("requests.parquet", "messages.parquet")
        }
    args.output.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
