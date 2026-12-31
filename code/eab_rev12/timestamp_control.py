"""OH request-only rank/time key x bulk/real control: bytes and full ordered payload hash.

Byte-only, not a latency measurement. Mutable seq metadata prevents an assertion
of whole-table byte identity. Under true time keys, immutable body order is checked.
"""
from __future__ import annotations
import argparse
import hashlib
import json
from pathlib import Path
import os
import signal
import sys
import time
sys.path.insert(0,str(Path(__file__).resolve().parent))
import codec_timestamp_support as S


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--run-id",required=True)
    ap.add_argument("--out",required=True,type=Path)
    ap.add_argument("--keys",default="rank,true_ts")
    ap.add_argument("--orders",default="bulk,real")
    ap.add_argument("--http",type=int,default=59643)
    ap.add_argument("--tcp",type=int,default=60543)
    ap.add_argument("--memory-gib",type=float,default=30)
    ap.add_argument("--max-runtime-seconds",type=int,default=1800)
    ap.add_argument("--validate-only",action="store_true")
    ap.add_argument("--smoke",action="store_true",help="marks all output as preflight; full OH payload remains intact")
    a=ap.parse_args()
    S.valid_run_id(a.run_id)
    keys=a.keys.split(",")
    orders=a.orders.split(",")
    S.require(set(keys)<={"rank","true_ts"} and len(set(keys))==len(keys),"invalid timestamp keys")
    S.require(set(orders)<={"bulk","real"} and len(set(orders))==len(orders),"invalid timestamp orders")
    folder=S.check_stage("openhands","ohs21",calls=True)
    import numpy as np
    import pyarrow.parquet as pq
    api_ts=np.asarray(pq.read_table(folder/"api.parquet",columns=["ts"])["ts"].to_numpy(),dtype=float)
    calls_ts=np.asarray(pq.read_table(folder/"calls.parquet",columns=["ts"])["ts"].to_numpy(),dtype=float)
    S.require(len(api_ts)==8475 and np.array_equal(api_ts,calls_ts),"OH timestamp equality/row-count precondition failed")
    S.require(np.isfinite(api_ts).all() and len(np.unique(api_ts))==len(api_ts),"OH timestamps contain ties/nonfinite values")
    if a.validate_only:
        print(json.dumps(dict(validated=True,tag="ohs21",requests=len(api_ts),timestamp_mismatches=0,ties=0,cells=len(keys)*len(orders))))
        return
    import common10 as H
    scratch=S.ROOT/"processed/eab"/("rev12_ts_"+a.run_id)
    S.require(not a.out.exists() and not scratch.exists(),"timestamp output/scratch exists; choose a new run-id")
    H.RES,H.R10=str(a.out),str(scratch)
    H.CH_DATA,H.TMP=str(scratch/"ch_data"),str(scratch/"tmp")
    H.HTTP,H.TCP,H.DB=a.http,a.tcp,"eab12timestamp"
    H.MEMGB,H.POOL,H.POOL_ZERO=a.memory_gib,4,True
    S.require(not H.ch_up(),"timestamp port already has a server")
    a.out.mkdir(parents=True)
    W=H.Win("ohs21",orders=orders)
    ws=W.ws
    true_order=np.argsort(api_ts,kind="stable") # ts is unique, so sid/turn tie-breaks never act.
    expected={"true_ts":S.expected_body_hash(ws,true_order)}
    begin=time.monotonic()
    manifest=dict(run_id=a.run_id,tag="ohs21",requests=len(api_ts),keys=keys,orders=orders,codec="ZSTD(3, 27)",block_MiB=128,
                  semantics="body-column compressed bytes and ordered RowBinary String payload SHA256; not total-table identity",
                  true_order_by="(ts,sid,turn)",rank_order_by="(seq)",timestamp_mismatches=0,timestamp_ties=0,
                  http=a.http,tcp=a.tcp,memory_gib=a.memory_gib,paper_eligible=not a.smoke,
                  staged_inputs=S.stage_fingerprints(folder),source_sha256=S.sha256_file(__file__),support_sha256=S.sha256_file(S.__file__),
                  inherited_common10_sha256=S.sha256_file(H.__file__))
    (a.out/"manifest.json").write_text(json.dumps(manifest,indent=2))
    from eab_arrival import layouts as LY
    LY.SCRATCH,LY.ch_client,LY.DB=H.TMP,H.chc,H.DB
    def terminated(signum,frame):
        raise S.ControlFailure("timestamp terminated by runtime controller")
    signal.signal(signal.SIGTERM,terminated)
    results=[]
    try:
        H.start()
        check=H.chc()
        try:
            disk=str(check.command("select path from system.disks limit 1"))
            S.require(str(scratch) in disk,"connected timestamp server is outside owned scratch")
            actual={name:check.command("select value from system.server_settings where name={n:String}",parameters={"n":name})
                    for name in ("max_server_memory_usage","background_pool_size")}
            (a.out/"actual_server_settings.json").write_text(json.dumps(dict(disk_path=disk,**actual),indent=2))
        finally:
            check.close()
        H.env_json(str(a.out/"env.json"))
        for order in orders:
            perm=W.orders[order][0]
            rank_expected=S.expected_body_hash(ws,perm)
            for key in keys:
                S.require(time.monotonic()-begin<a.max_runtime_seconds,"timestamp runtime cap reached")
                ob="(seq)" if key=="rank" else "(ts,sid,turn)"
                cfg=dict(name=key,codec="ZSTD(3, 27)",block_MiB=128,order_by=ob)
                # Explicit DBN avoids common10's definition-time eab10 default.
                built=H.run_cell(LY,W,order,"req","time",cfg,str(a.out/"build_cells.csv"),{},DBN=H.DB,keep=True)[-1]
                S.require(built["failed_all"]==0,"timestamp control had failed merges")
                c=H.chc()
                try:
                    count=int(c.command(f"select count() from {H.DB}.arr_api"))
                    S.require(count==len(api_ts),"timestamp row-count oracle failed")
                    body=c.query("select sum(column_data_compressed_bytes),sum(column_data_uncompressed_bytes) "
                                 "from system.parts_columns where active and database={d:String} and table='arr_api' and column='body'",
                                 parameters={"d":H.DB}).result_rows[0]
                    got=S.hash_raw_body_stream(c,f"select body from {H.DB}.arr_api order by {ob}")
                    want=rank_expected if key=="rank" else expected["true_ts"]
                    S.require(got==want,"ordered full-body oracle failed")
                    ddl=c.command(f"show create table {H.DB}.arr_api")
                    S.write_csv(a.out/"ddl.csv",dict(key=key,order=order,ddl=ddl))
                    row=dict(tag="ohs21",key=key,order=order,order_by=ob,codec="ZSTD(3, 27)",block_MiB=128,
                             requests=count,table_bytes=built["bytes"],body_compressed_bytes=int(body[0]),body_uncompressed_bytes=int(body[1]),
                             payload_order_sha256=got[0],expected_order_sha256=want[0],rowbinary_bytes=got[1],verified=1,
                             permutation_sha256=hashlib.sha256(np.asarray(perm,dtype="<i8").tobytes()).hexdigest(),
                             seq_note="write-rank values differ across load orders; table byte equality is not required",paper_eligible=int(not a.smoke))
                    S.write_csv(a.out/"cells.csv",row)
                    results.append(row)
                    c.command(f"drop table {H.DB}.arr_api sync")
                finally:
                    c.close()
                print(json.dumps(dict(completed_key=key,order=order,verified=True)),flush=True)
        true_rows=[r for r in results if r["key"]=="true_ts"]
        if len(true_rows)>1:
            S.require(len({r["payload_order_sha256"] for r in true_rows})==1,"true-ts sorted body order differs across loads")
        (a.out/"SUCCESS.json").write_text(json.dumps(dict(completed_cells=len(results),expected_cells=len(keys)*len(orders),
                                 true_time_payload_order_equal=(len({r['payload_order_sha256'] for r in true_rows})==1) if true_rows else None,
                                 elapsed_s=round(time.monotonic()-begin,3),paper_eligible=not a.smoke)))
    finally:
        S.owned_stop(H,a.out)


if __name__=="__main__":
    S.safe_main(main)
