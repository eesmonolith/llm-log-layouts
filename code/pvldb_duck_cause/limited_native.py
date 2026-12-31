"""Restrict extra disk use when recreating the two W7 native cells.

Activate DuckDB's built-in auto-checkpoint for the individual bulk table
transactions. Restore ordinary connection defaults before query timing.
"""
from pathlib import Path
import csv
import json
import time


def configure(r,mode):
    assert mode=='request_checkpoint'
    old_build=r.build
    def build(tag,cfg,path,out):
        assert cfg in ('native','native_zstd') and tag=='ohs21'
        connect=r.duckdb.connect
        checkpoints=[]
        def open_build(*a,**kw):
            c=connect(*a,**kw)
            if len(checkpoints)==1:
                c.execute("SET checkpoint_threshold='1B'")
            value=c.execute("SELECT current_setting('checkpoint_threshold')").fetchone()[0]
            assert (value=="1 byte")== (len(checkpoints)==1)
            checkpoints.append(value)
            return c
        r.duckdb.connect=open_build
        try:
            old_build(tag,cfg,path,out)
        finally:
            r.duckdb.connect=connect
        assert len(checkpoints)==4
        history=r.ROOT/'results/pvldb_final_exp/raw/w7_bytes.csv'
        with history.open() as f:
            old=next(row for row in csv.DictReader(f) if row['log']=='A' and row['config']==cfg)
        with (out/'w7_bytes.csv').open() as f:
            new=next(csv.DictReader(f))
        keys=('request_B','message_B','index_B','request_rows','message_rows')
        matched={k:old[k]==new[k] for k in keys}
        (out/'build_check.json').write_text(json.dumps(dict(mode=mode,checkpoint_thresholds=checkpoints,
              history_sha256=r.digest(history),matched=matched,
              code={p.name:r.digest(p) for p in (Path(__file__),Path(__file__).parent/'guard_native.py')}),indent=2)+'\n')
        assert all(matched.values()),matched
    r.build=build
