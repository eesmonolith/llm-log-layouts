#!/usr/bin/env python3
"""Render matched native and serialized-stream counterfactual aggregates."""
import argparse
import csv
import json
from pathlib import Path
from statistics import median

parser = argparse.ArgumentParser()
parser.add_argument("root", type=Path, default=Path.cwd(), nargs="?")
args = parser.parse_args()
roots = [
    ("Jan25", "v2r0125-t4ue8gyk", "aggregates.json", [27], 643140, 574570),
    ("Apr12", "v2r0412-gqv7rdad", "paired_aggregates.json", [27, 29], 649174, 397500),
]
rows = []
for sample, directory, receipt, windows, original_r, original_m in roots:
    run = args.root / directory
    physical = json.loads((run / receipt).read_text())
    tables = physical["layout"]
    observed_r, observed_msg, observed_idx = [
        int(tables[key]["part"]["bytes_on_disk"]) for key in ("api", "msg_local", "req_idx")
    ]
    observed_m = observed_msg + observed_idx
    body = max(tables["api"]["files"], key=lambda row: row["raw_bytes"])
    for window in windows:
        experiment = json.loads((run / f"regroup_w{window}.json").read_text())
        assert experiment["roundtrip_sha256_verified"]
        layouts = experiment["result"]
        for key in ("api", "msg_local", "req_idx"):
            summaries = layouts[key]["streams"]
            assert sum(row["input_bytes"] for row in summaries) == int(
                tables[key]["part"]["data_uncompressed_bytes"]
            )
        # Separate repeat-held controls and count only actual Zstandard frames.
        rs = layouts["api"]["reset_matched_zstd_bytes"]
        ms = sum(layouts[key]["reset_matched_zstd_bytes"] for key in ("msg_local", "req_idx"))
        rg = layouts["api"]["regrouped_zstd_bytes"]
        mg = sum(layouts[key]["regrouped_zstd_bytes"] for key in ("msg_local", "req_idx"))
        body_scope = next(r for r in layouts["api"]["streams"] if r["file"] == body["file"])
        rows.append(dict(
            sample=sample, window_log=window,
            original_r_bytes=original_r, original_m_bytes=original_m,
            original_saving_pct=100*(original_r-original_m)/original_r,
            local_r_bytes=observed_r, local_msg_bytes=observed_msg,
            local_index_bytes=observed_idx, local_m_bytes=observed_m,
            local_saving_bytes=observed_r-observed_m,
            local_saving_pct=100*(observed_r-observed_m)/observed_r,
            local_request_body_raw_bytes=body["raw_bytes"],
            local_request_body_raw_frames=len(body["blocks"]),
            local_request_body_max_native_window_bytes=max(body_scope["original_frame_windows"]),
            reset_r_bytes=rs, reset_m_bytes=ms, reset_saving_bytes=rs-ms,
            continuous_r_bytes=rg, continuous_m_bytes=mg, continuous_saving_bytes=rg-mg,
            reset_saving_effect_bytes=(rs-ms)-(rg-mg),
            reset_saving_effect_pct=100*((rs-ms)-(rg-mg))/(rs-ms),
            actual_native_payload_r_bytes=layouts["api"]["native_zstd_bytes"],
            actual_native_payload_m_bytes=sum(
                layouts[key]["native_zstd_bytes"] for key in ("msg_local", "req_idx")
            ),
            local_message_part_type=tables["msg_local"]["part"]["part_type"],
            local_index_part_type=tables["req_idx"]["part"]["part_type"],
            roundtrip_verified=True,
        ))
assert len(rows)==3
for row in rows:
    assert row["local_saving_bytes"]>0 and row["continuous_saving_bytes"]>0
assert rows[0]["local_request_body_raw_frames"]==1
assert rows[0]["local_request_body_raw_bytes"]==rows[0]["local_request_body_max_native_window_bytes"]
with (args.root / "native_mechanism_summary.csv").open("w") as out:
    writer = csv.DictWriter(out, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
print(json.dumps(rows, indent=2))
