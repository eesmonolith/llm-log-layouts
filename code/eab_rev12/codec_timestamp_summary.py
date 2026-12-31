"""Validate complete codec/timestamp controls and emit aggregate-only JSON to stdout."""
from __future__ import annotations
import argparse
import csv
import json
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent))
import codec_timestamp_support as S


def read(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def codec_summary(folder,allow_smoke=False):
    manifest=json.loads((folder/"manifest.json").read_text())
    success=json.loads((folder/"SUCCESS.json").read_text())
    S.require(manifest["paper_eligible"] or allow_smoke,"codec smoke output cannot be treated as full data")
    configs={f"W{w}_ldm{ldm}" for w in (21,27) for ldm in (0,1)}
    expected={(tag,c) for tag in manifest["contents"] for c in configs}
    cells=read(folder/"cells.csv")
    frames=read(folder/"frames.csv")
    key=lambda r:(r["tag"],r["config"])
    S.require(len(cells)==len(expected) and {key(r) for r in cells}==expected,"incomplete/duplicate codec cell grid")
    S.require(success["completed_cells"]==len(expected),"codec success marker count differs")
    result={}
    for tag in manifest["contents"]:
        rows={r["config"]:r for r in cells if r["tag"]==tag}
        S.require(len({r["input_sha256"] for r in rows.values()})==1,"codec configurations used different input streams")
        for name,row in rows.items():
            S.require(row["verified"]=="1" and row["decode_sha256"]==row["input_sha256"],"codec cell failed decode oracle")
            params=json.loads(row["actual_params"])
            expected_window=int(name.split("_")[0][1:])
            expected_ldm=int(name[-1])
            S.require(params["window_log"]==expected_window and int(bool(params["enable_ldm"]))==expected_ldm,"codec parameter label differs from actual configuration")
            selected=[r for r in frames if r["tag"]==tag and r["config"]==name]
            S.require(len(selected)==int(row["frames"]),"codec frame count differs")
            S.require({int(r["frame"]) for r in selected}==set(range(len(selected))),"duplicate/missing frame indexes")
            S.require(all(r["verified"]=="1" and r["decode_sha256"]==r["input_sha256"] for r in selected),"codec frame failed decode oracle")
            S.require(sum(int(r["compressed_bytes"]) for r in selected)==int(row["compressed_bytes"]),"codec byte sum differs")
            S.require(sum(int(r["input_bytes"]) for r in selected)==int(row["raw_bytes"]),"codec input byte sum differs")
            S.require(all(int(r["input_bytes"])==manifest["frame_bytes"] for r in selected[:-1]),"codec frame boundaries changed")
            S.require(0<int(selected[-1]["input_bytes"])<=manifest["frame_bytes"],"codec tail frame has invalid length")
        byte_counts={name:int(row["compressed_bytes"]) for name,row in rows.items()}
        result[tag]=dict(compressed_bytes=byte_counts,frames=int(next(iter(rows.values()))["frames"]),
                         window_gain_ldm_off=byte_counts["W21_ldm0"]/byte_counts["W27_ldm0"],
                         window_gain_ldm_on=byte_counts["W21_ldm1"]/byte_counts["W27_ldm1"],
                         ldm_gain_W21=byte_counts["W21_ldm0"]/byte_counts["W21_ldm1"],
                         ldm_gain_W27=byte_counts["W27_ldm0"]/byte_counts["W27_ldm1"])
    return dict(validated_cells=len(cells),paper_eligible=manifest["paper_eligible"],by_content=result,
                limitation="fixed independent-frame JSONL proxy; no latency or exact ClickHouse codec equivalence")


def timestamp_summary(folder,allow_smoke=False):
    manifest=json.loads((folder/"manifest.json").read_text())
    success=json.loads((folder/"SUCCESS.json").read_text())
    S.require(manifest["paper_eligible"] or allow_smoke,"timestamp smoke output cannot be treated as full data")
    expected={(key,order) for key in manifest["keys"] for order in manifest["orders"]}
    cells=read(folder/"cells.csv")
    S.require(len(cells)==len(expected) and {(r["key"],r["order"]) for r in cells}==expected,"incomplete/duplicate timestamp grid")
    S.require(success["completed_cells"]==len(expected),"timestamp success marker differs")
    S.require(all(r["verified"]=="1" and r["payload_order_sha256"]==r["expected_order_sha256"] for r in cells),"timestamp ordered payload oracle failed")
    by_key={}
    for key in manifest["keys"]:
        selected={r["order"]:r for r in cells if r["key"]==key}
        by_key[key]=dict(body_compressed_bytes={order:int(r["body_compressed_bytes"]) for order,r in selected.items()},
                         total_table_bytes={order:int(r["table_bytes"]) for order,r in selected.items()},
                         body_order_hash_equal_across_loads=len({r["payload_order_sha256"] for r in selected.values()})==1)
        if {"bulk","real"}<=set(selected):
            by_key[key]["real_over_bulk_body_bytes"]=int(selected["real"]["body_compressed_bytes"])/int(selected["bulk"]["body_compressed_bytes"])
        if key=="true_ts":
            S.require(by_key[key]["body_order_hash_equal_across_loads"],"immutable true-time sort changed payload order")
    return dict(validated_cells=len(cells),paper_eligible=manifest["paper_eligible"],by_key=by_key,
                limitation="byte-only; seq metadata is mutable; not a true-time-key latency test")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--codec",type=Path)
    ap.add_argument("--timestamp",type=Path)
    ap.add_argument("--allow-smoke",action="store_true")
    a=ap.parse_args()
    S.require(a.codec is not None or a.timestamp is not None,"select a codec or timestamp result directory")
    result={}
    if a.codec:
        result["codec"]=codec_summary(a.codec,a.allow_smoke)
    if a.timestamp:
        result["timestamp"]=timestamp_summary(a.timestamp,a.allow_smoke)
    print(json.dumps(result,indent=2))


if __name__=="__main__":
    S.safe_main(main)
