"""Private codec/timestamp control helpers; no previous harness files are modified."""
from __future__ import annotations
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time
import traceback

HERE=Path(__file__).resolve().parent
CODE=HERE.parent
REPO=CODE.parent
ROOT=Path(os.environ.get("EAB_ROOT",str(REPO)))
os.environ.setdefault("EAB_ROOT",str(ROOT))
for directory in (CODE,CODE/"eab_rev10",CODE/"eab_rev11"):
    sys.path.insert(0,str(directory))


class ControlFailure(RuntimeError):
    pass


def require(ok,message):
    if not ok:
        raise ControlFailure(message)


def safe_main(function):
    try:
        function()
    except Exception as exc:
        # Driver exceptions can contain data/SQL parameters. Never render them.
        message=str(exc) if isinstance(exc,ControlFailure) else type(exc).__name__
        print("CONTROL FAILED: "+message,file=sys.stderr,flush=True)
        for frame in traceback.extract_tb(exc.__traceback__):
            print(f"CONTROL FRAME {Path(frame.filename).name}:{frame.lineno} {frame.name}",file=sys.stderr)
        sys.exit(1)


def sha256_file(path):
    h=hashlib.sha256()
    with open(path,"rb") as f:
        for block in iter(lambda:f.read(4<<20),b""):
            h.update(block)
    return h.hexdigest()


def valid_run_id(value):
    require(bool(re.fullmatch(r"[A-Za-z0-9_-]{1,72}",value)),"invalid run-id")


def check_stage(workload,tag,calls=False):
    folder=ROOT/"processed/eab"/workload/tag
    names=["sessions","messages","requests","api"]+(["calls"] if calls else [])
    for name in names:
        require((folder/f"{name}.parquet").is_file(),f"missing staged {tag}/{name}.parquet; no automatic staging")
    return folder


def stage_fingerprints(folder):
    return {p.name:dict(bytes=p.stat().st_size,sha256=sha256_file(p))
            for p in sorted(folder.glob("*.parquet"))}


def write_csv(path,row):
    new=not Path(path).exists()
    with open(path,"a",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=list(row))
        if new:
            writer.writeheader()
        writer.writerow(row)


def exact_frames(chunks,size):
    """Exact byte-boundary frames, independent of input chunk/request boundaries."""
    require(size>0,"invalid frame size")
    buf=bytearray()
    for chunk in chunks:
        cursor=0
        while cursor<len(chunk):
            n=min(size-len(buf),len(chunk)-cursor)
            buf.extend(chunk[cursor:cursor+n])
            cursor+=n
            if len(buf)==size:
                yield bytes(buf)
                buf.clear()
    if buf:
        yield bytes(buf)


def serialize_api(ws,perm,batch_rows=64):
    """Identical canonical request JSONL lines to eab_arrival.layouts.zstd_api."""
    import pyarrow as pa
    for start in range(0,len(perm),batch_rows):
        ids=perm[start:start+batch_rows]
        idx=pa.array(ids)
        sids=ws.api.column("sid").take(idx).to_pylist()
        turns=ws.req_turn[ids].tolist()
        bodies=ws.api.column("body").take(idx).to_pylist()
        yield "".join('{"sid":%s,"t":%d,"messages":%s}\n' %
                      (json.dumps(s,ensure_ascii=False),t,b) for s,t,b in zip(sids,turns,bodies)).encode("utf-8")


def varint(n):
    require(n>=0,"negative string length")
    result=bytearray()
    while n>=128:
        result.append((n&127)|128)
        n>>=7
    result.append(n)
    return bytes(result)


def expected_body_hash(ws,order):
    """ClickHouse RowBinary String sequence: varint byte length followed by UTF-8."""
    h=hashlib.sha256()
    total=0
    for i in order:
        value=ws.api.column("body")[int(i)].as_py().encode("utf-8")
        prefix=varint(len(value))
        h.update(prefix)
        h.update(value)
        total+=len(prefix)+len(value)
    return h.hexdigest(),total


def hash_raw_body_stream(client,query):
    h=hashlib.sha256()
    total=0
    with client.raw_stream(query,fmt="RowBinary",settings={"max_execution_time":600}) as stream:
        chunks=iter(lambda:stream.read(4<<20),b"") if hasattr(stream,"read") else iter(stream)
        for chunk in chunks:
            h.update(chunk)
            total+=len(chunk)
    return h.hexdigest(),total


def owned_stop(H,out):
    """Stop only exact owned path/port and descendants; await data lock release."""
    import fcntl
    import psutil
    begin=time.monotonic()
    path_arg=f"--path={H.CH_DATA}/"
    port_arg=f"--http_port={H.HTTP}"
    owned={}
    for proc in psutil.process_iter(["pid","cmdline"]):
        try:
            cmd=proc.info["cmdline"] or []
            if path_arg in cmd and port_arg in cmd:
                owned[proc.pid]=proc
        except (psutil.NoSuchProcess,psutil.AccessDenied):
            pass
    for proc in list(owned.values()):
        try:
            owned.update({p.pid:p for p in proc.children(recursive=True)})
        except psutil.NoSuchProcess:
            pass
    for proc in owned.values():
        try:
            if proc.status()!=psutil.STATUS_ZOMBIE:
                proc.terminate()
        except psutil.NoSuchProcess:
            pass
    stop=time.monotonic()+120
    while True:
        active=[]
        for proc in owned.values():
            try:
                if proc.is_running() and proc.status()!=psutil.STATUS_ZOMBIE:
                    active.append(proc.pid)
            except psutil.NoSuchProcess:
                pass
        free=True
        status=Path(H.CH_DATA)/"status"
        if status.exists():
            try:
                with status.open("r") as f:
                    fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
                    fcntl.flock(f,fcntl.LOCK_UN)
            except BlockingIOError:
                free=False
        if not active and free and not H.ch_up():
            write_csv(Path(out)/"lifecycle.csv",dict(event="owned_stop",seconds=round(time.monotonic()-begin,4),owned_processes=len(owned)))
            return
        require(time.monotonic()<stop,"owned timestamp server did not release data lock")
        time.sleep(0.25)
