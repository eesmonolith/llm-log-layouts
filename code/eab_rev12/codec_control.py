"""Bounded W21/W27 x LDM off/on control, exact independent 128MiB frames.

Only aggregate counts, parameters and hashes are exported. No raw/compressed
content is written anywhere. All compressed frames are immediately decoded.
OH uses real timestamps; SWE-agent uses frozen GHCP Na100/seed1 timing.
"""
from __future__ import annotations
import argparse
import hashlib
import json
from pathlib import Path
import time
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent))
import codec_timestamp_support as S

PARAM_FIELDS=("window_log","chain_log","hash_log","search_log","min_match","target_length","strategy",
              "enable_ldm","ldm_hash_log","ldm_min_match","ldm_bucket_size_log","ldm_hash_rate_log")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--run-id",required=True)
    ap.add_argument("--out",required=True,type=Path)
    ap.add_argument("--contents",default="ohs21,full3g_r4")
    ap.add_argument("--ghcp",type=Path,default=S.ROOT/"processed/eab_rev5/ghcp_0601.npz")
    ap.add_argument("--max-runtime-seconds",type=int,default=1800)
    ap.add_argument("--validate-only",action="store_true")
    ap.add_argument("--smoke",action="store_true")
    ap.add_argument("--smoke-requests",type=int,default=32)
    ap.add_argument("--smoke-frame-mib",type=int,default=1)
    a=ap.parse_args()
    S.valid_run_id(a.run_id)
    contents=a.contents.split(",")
    choices={"ohs21":"openhands","full3g_r4":"swe_agent"}
    S.require(set(contents)<=set(choices) and len(set(contents))==len(contents),"invalid/duplicate codec contents")
    for tag in contents:
        S.check_stage(choices[tag],tag,calls=tag=="ohs21")
    if "full3g_r4" in contents:
        S.require(a.ghcp.is_file(),"missing frozen GHCP gaps")
    if a.validate_only:
        print(json.dumps(dict(validated=True,contents=contents,cells=4*len(contents),paper_eligible=not a.smoke)))
        return
    S.require(not a.out.exists(),"codec output exists; choose a new output")
    a.out.mkdir(parents=True)
    import numpy as np
    import pyarrow.parquet as pq
    import zstandard as zstd
    import e7_orders as O
    from eab_arrival import core as C
    from eab_rev4 import realorder as RO
    begin=time.monotonic()
    frame_bytes=(a.smoke_frame_mib if a.smoke else 128)*(1<<20)
    S.require(frame_bytes>0,"invalid frame size")
    manifest=dict(run_id=a.run_id,contents=contents,frame_bytes=frame_bytes,frame_policy="exact byte slices; independent compression frame each slice",
                  level=3,windows=[21,27],ldm=[False,True],paper_eligible=not a.smoke,
                  serializer_source_sha256=S.sha256_file(S.CODE/"eab_arrival/layouts.py"),
                  codec_control_sha256=S.sha256_file(__file__),support_sha256=S.sha256_file(S.__file__),
                  python_zstandard=zstd.__version__,libzstd=list(zstd.ZSTD_VERSION),
                  parameter_capture="compression parameter object values; zero-valued LDM fields mean library auto, not resolved internal table sizes",
                  scope="request JSONL proxy; no ClickHouse framing/codec equivalence claimed; times informational")
    (a.out/"manifest.json").write_text(json.dumps(manifest,indent=2))
    completed=0
    for tag in contents:
        w=choices[tag]
        folder=S.check_stage(w,tag,calls=tag=="ohs21")
        ws=C.WS(w,tag)
        if tag=="ohs21":
            ts=np.asarray(pq.read_table(folder/"calls.parquet",columns=["ts"])["ts"].to_numpy(),dtype=float)
            perm,_,active=RO.real_order(ws,ts)
            info=dict(order="real",timing_label="recorded OpenHands event timestamps",seed=0,target_Na="",mean_active=float(active.mean()))
        else:
            perm,info=O.build_order(ws,100,1,a.ghcp)
        info.update(permutation_sha256=hashlib.sha256(np.asarray(perm,dtype="<i8").tobytes()).hexdigest(),requests_full=len(perm))
        if a.smoke:
            perm=perm[:a.smoke_requests]
        info["used_permutation_sha256"]=hashlib.sha256(np.asarray(perm,dtype="<i8").tobytes()).hexdigest()
        info["requests_used"]=len(perm)
        info["staged_inputs"]=S.stage_fingerprints(folder)
        if tag=="full3g_r4":
            info["ghcp_sha256"]=S.sha256_file(a.ghcp)
            info["replay_source_sha256"]=S.sha256_file(S.CODE/"eab_rev5/replay_ts.py")
        (a.out/f"input_{tag}.json").write_text(json.dumps(info,indent=2))
        configs={}
        for window in (21,27):
            for ldm in (False,True):
                name=f"W{window}_ldm{int(ldm)}"
                params=zstd.ZstdCompressionParameters.from_level(3,window_log=window,enable_ldm=ldm)
                effective={k:getattr(params,k) for k in PARAM_FIELDS}
                S.require(effective["window_log"]==window and bool(effective["enable_ldm"])==ldm,"codec parameters not honored")
                configs[name]=dict(params=params,effective=effective,stored=0,decoded=hashlib.sha256(),decode_bytes=0,seconds=0.0,window_min=None,window_max=0)
        input_hash=hashlib.sha256()
        nframes=0
        raw_bytes=0
        for frame in S.exact_frames(S.serialize_api(ws,perm),frame_bytes):
            S.require(time.monotonic()-begin<a.max_runtime_seconds,"codec runtime cap reached")
            input_hash.update(frame)
            raw_bytes+=len(frame)
            frame_hash=hashlib.sha256(frame).hexdigest()
            for name,state in configs.items():
                tick=time.perf_counter()
                packed=zstd.ZstdCompressor(compression_params=state["params"]).compress(frame)
                elapsed=time.perf_counter()-tick
                decoded=zstd.ZstdDecompressor().decompress(packed)
                S.require(decoded==frame,"codec decoded frame differs from input")
                header=zstd.get_frame_parameters(packed)
                state["stored"]+=len(packed)
                state["decoded"].update(decoded)
                state["decode_bytes"]+=len(decoded)
                state["seconds"]+=elapsed
                state["window_min"]=header.window_size if state["window_min"] is None else min(state["window_min"],header.window_size)
                state["window_max"]=max(state["window_max"],header.window_size)
                S.write_csv(a.out/"frames.csv",dict(tag=tag,config=name,frame=nframes,input_bytes=len(frame),compressed_bytes=len(packed),
                            input_sha256=frame_hash,decode_sha256=hashlib.sha256(decoded).hexdigest(),actual_frame_window_bytes=header.window_size,
                            frame_content_bytes=header.content_size,verified=1,compression_seconds=round(elapsed,5)))
            nframes+=1
        S.require(nframes>0,"empty codec stream")
        for name,state in configs.items():
            S.require(state["decoded"].hexdigest()==input_hash.hexdigest() and state["decode_bytes"]==raw_bytes,"codec stream decode mismatch")
            S.write_csv(a.out/"cells.csv",dict(tag=tag,workload=w,order=info["order"],timing_label=info["timing_label"],config=name,level=3,
                        frame_bytes=frame_bytes,frames=nframes,raw_bytes=raw_bytes,compressed_bytes=state["stored"],input_sha256=input_hash.hexdigest(),
                        decode_sha256=state["decoded"].hexdigest(),verified=1,actual_params=json.dumps(state["effective"],sort_keys=True),
                        actual_frame_window_min_B=state["window_min"],actual_frame_window_max_B=state["window_max"],
                        compression_seconds=round(state["seconds"],4),paper_eligible=int(not a.smoke)))
            completed+=1
        print(json.dumps(dict(completed_tag=tag,cells=4,frames=nframes,raw_bytes=raw_bytes)),flush=True)
    (a.out/"SUCCESS.json").write_text(json.dumps(dict(completed_cells=completed,expected_cells=4*len(contents),elapsed_s=round(time.monotonic()-begin,3),paper_eligible=not a.smoke)))


if __name__=="__main__":
    S.safe_main(main)
