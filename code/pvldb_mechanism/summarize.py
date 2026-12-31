#!/usr/bin/env python3
"""Join independent storage experiments and render the manuscript evidence table."""

import argparse
import csv
import json
from pathlib import Path
from statistics import median

ORDER = {
    "v2d0224": "Feb 24", "v2d0128": "Jan 28", "v2d0503": "May 3",
    "v2d0423": "Apr 23", "v2r0125": "Jan 25", "v2r0412": "Apr 12",
    "v2r0421": "Apr 21", "ohs21": "OH",
}
PROFILES = ("split128_w128", "split128_offset64_w128", "continuous_w128", "continuous_w512")


def read(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def native_sizes(project):
    raw = read(project / "results/eab/rev9/i1_tuned/tuned_cells.csv")
    cells = {(r["tag"], r["view"]): r for r in raw
             if r["tag"] in ORDER and (r["order"], r["key"], r["codec"], r["state"],
                                       r["block_MiB"], r["partition"]) ==
             ("real", "sess", "ZSTD(3, 27)", "final", "128", "none")}
    assert len(cells) == 16
    for sample in ORDER:
        complete = cells[sample, "req"]
        normalized = cells[sample, "msg"]
        assert (complete["requests"], complete["n_sessions"]) == (normalized["requests"], normalized["n_sessions"])
        assert normalized["parts"] == "2" and normalized["big_table_parts"] == "1"
        one_message_part = int(normalized["big_table_mean_part_B"])
        combined = int(normalized["bytes"])
        reconstruction_index = combined - one_message_part
        assert reconstruction_index == int(normalized["min_part_B"])
        assert one_message_part == int(normalized["max_part_B"])
        yield {
            "sample": sample,
            "native_requests_B": int(complete["bytes"]),
            "native_normalized_B": combined,
            "native_message_table_B": one_message_part,
            "native_request_index_B": reconstruction_index,
            "sessions": int(normalized["n_sessions"]),
            "requests": int(normalized["requests"]),
        }


def bridge_rows(project):
    rows = []
    data = read(project / "results/pvldb_runpod/20261219/raw/pvldb_runpod/ab/build_cells.csv")
    for sample in ("ohs21", "v2r0421"):
        d = {r["layout"]: int(r["bytes"]) for r in data if
             (r["tag"], r["setting"], r["state"], r["key"]) == (sample, "B128", "final", "sess")}
        selected = [r for r in data if
                    (r["tag"], r["setting"], r["state"], r["key"]) == (sample, "B128", "final", "sess")]
        assert len(selected) == 3 and all(r["failed_all"] == "0" for r in selected)
        assert set(d) == {"req", "typ", "msg"}
        rows.append(dict(sample=sample, source="Runpod encoding control", json_B=d["req"],
                         typed_B=d["typ"], typed_prefix_B=None, normalized_B=d["msg"],
                         background_merge_failures="0 for all three layouts"))
    mac = {r["layout"]: r for r in read(project / "results/pvldb_final_exp/w10_bytes.csv")
           if (r["log"], r["setting"]) == ("B", "B128")}
    assert set(mac) == {"req", "typ", "dlt", "msg"}
    assert all(int(r["parts"]) == (2 if layout == "msg" else 1) for layout, r in mac.items())
    rows.append(dict(sample="v2r0421", source="Mac prefix control", json_B=int(mac["req"]["bytes"]),
                     typed_B=int(mac["typ"]["bytes"]), typed_prefix_B=int(mac["dlt"]["bytes"]), normalized_B=int(mac["msg"]["bytes"]),
                     background_merge_failures="; ".join(f"{name}={mac[name]['failed_merges']}"
                                                         for name in ("req", "typ", "dlt", "msg"))))
    for r in rows:
        a, b, c = r["json_B"], r["typed_B"], r["normalized_B"]
        assert a > b > c
        r["typed_saving_of_json_normalization_gap_pct"] = 100 * (a-b) / (a-c)
        r["normalization_saving_vs_typed_pct"] = 100 * (b-c) / b
    return rows


def gap_rows(project, results):
    for native in native_sizes(project):
        tag = native["sample"]
        body = json.loads((results / "serializations" / f"{tag}.json").read_text())
        object_sizes = json.loads((results / "same_objects" / f"{tag}.json").read_text())
        assert body["sample"] == object_sizes["sample"] == tag
        assert body["canonical_requests_verified"] == object_sizes["reconstructed_request_count"] == native["requests"]
        assert body["sessions"] == native["sessions"]
        assert body["environment"]["compressor_binary_sha256"] == object_sizes["compressor_binary_sha256"]
        for source, digest in object_sizes["staged_inputs_sha256"].items():
            assert body["staged_inputs_sha256"][source] == digest
        row = dict(native)
        r, m, i = (native[k] for k in ["native_requests_B", "native_normalized_B", "native_request_index_B"])
        row["native_saving_pct"] = 100 * (r-m) / r
        row["native_index_share_of_normalized_pct"] = 100 * i / m
        row["native_index_offset_of_gross_saving_pct"] = 100 * i / (r-(m-i))
        for profile in PROFILES:
            req = body["complete_requests"][profile]["compressed_B"]
            payload = body["message_dictionary"][profile]["compressed_B"]
            idx = body["reconstruction_index"][profile]["compressed_B"]
            repeated = object_sizes["repeated_objects"][profile]["compressed_B"]
            lengths = object_sizes["request_lengths"][profile]["compressed_B"]
            row[f"{profile}_request_array_B"] = req
            row[f"{profile}_message_dictionary_B"] = payload
            row[f"{profile}_index_B"] = idx
            row[f"{profile}_repeated_objects_B"] = repeated
            row[f"{profile}_request_lengths_B"] = lengths
            row[f"{profile}_array_gap_B"] = req - (payload + idx)
            row[f"{profile}_same_object_gap_B"] = repeated + lengths - (payload + idx)
        g1, g2, g3 = (row[f"{p}_array_gap_B"] for p in (
            "split128_w128", "continuous_w128", "continuous_w512"))
        row["array_frame_reset_effect_B"] = g1 - g2
        row["array_window_increase_effect_B"] = g2 - g3
        row["array_frame_reset_effect_pct_of_split_gap"] = 100 * (g1-g2) / g1
        row["array_window_increase_effect_pct_of_split_gap"] = 100 * (g2-g3) / g1
        row["array_wide_gap_pct_of_split_gap"] = 100 * g3 / g1
        p = "continuous_w512"
        same_object_req = row[f"{p}_repeated_objects_B"] + row[f"{p}_request_lengths_B"]
        row["wide_same_object_saving_pct"] = 100 * row[f"{p}_same_object_gap_B"] / same_object_req
        row["wide_array_saving_pct"] = 100 * g3 / row[f"{p}_request_array_B"]
        yield row


def write_csv(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def readout(rows, name):
    values = [r[name] for r in rows]
    return {"min": min(values), "max": max(values), "median": median(values)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--tex", type=Path)
    args = parser.parse_args()
    rows = list(gap_rows(args.project, args.results))
    bridge = bridge_rows(args.project)
    write_csv(args.results / "MECHANISM.csv", rows)
    write_csv(args.results / "NATIVE_ENCODINGS.csv", bridge)
    summary = {key: readout(rows, key) for key in (
        "native_saving_pct", "native_index_share_of_normalized_pct",
        "array_frame_reset_effect_pct_of_split_gap",
        "array_window_increase_effect_pct_of_split_gap", "array_wide_gap_pct_of_split_gap",
        "wide_array_saving_pct", "wide_same_object_saving_pct",
    )}
    summary["samples"] = len(rows)
    summary["canonical_requests_verified"] = sum(r["requests"] for r in rows)
    summary["positive_wide_array_controls"] = sum(r["wide_array_saving_pct"] > 0 for r in rows)
    summary["positive_wide_same_object_controls"] = sum(r["wide_same_object_saving_pct"] > 0 for r in rows)
    (args.results / "SUMMARY.json").write_text(json.dumps(summary, indent=2) + "\n")
    if args.tex:
        tex_rows = ["% Generated from MECHANISM.csv by code/pvldb_mechanism/summarize.py."]
        keys = ["split128_w128_array_gap_B", "array_frame_reset_effect_B",
                "array_window_increase_effect_B", "continuous_w512_array_gap_B"]
        for r in rows:
            values = [ORDER[r["sample"]], f"{r['native_saving_pct']:.1f}"]
            values.extend(f"{r[key]/1e6:.3f}" for key in keys)
            tex_rows.append(" & ".join(values) + " " + chr(92) * 2)
        args.tex.write_text("\n".join(tex_rows) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
