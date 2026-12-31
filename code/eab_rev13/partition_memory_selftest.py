"""Focused configuration, hash-oracle, lifecycle and outcome self-tests."""
import hashlib
import importlib.util
from pathlib import Path
import struct
import socket
import tempfile
import xml.etree.ElementTree as ET

path=Path(__file__).with_name('partition_memory.py')
spec=importlib.util.spec_from_file_location('partition_memory',path)
M=importlib.util.module_from_spec(spec);spec.loader.exec_module(M)


def check():
    cap=M.CELLS[2];stock=M.CELLS[1]
    x=ET.fromstring(M.config_xml(cap))
    assert int(x.find('max_server_memory_usage').text)==40*M.GIB
    assert x.find('background_pool_size').text=='1'
    assert x.find('background_merges_mutations_concurrency_ratio').text=='1'
    assert all(e.text=='0' for e in x.find('merge_tree'))
    xs=ET.fromstring(M.config_xml(stock))
    assert xs.find('background_pool_size').text=='16'
    assert xs.find('background_merges_mutations_concurrency_ratio') is None
    assert xs.find('merge_tree') is None
    assert 'PARTITION BY' not in M.ddl(M.CELLS[0])
    assert 'PARTITION BY toDate(toDateTime(ts))' in M.ddl(cap)
    assert 'max_compress_block_size=16777216' in M.ddl(M.CELLS[4])
    assert 'CODEC(ZSTD(3, 24))' in M.ddl(M.CELLS[4])
    assert 'body String CODEC(ZSTD(3, 27)) SETTINGS' in M.ddl(M.CELLS[3])
    assert 'sid String CODEC(ZSTD(3))' in M.ddl(M.CELLS[3])
    def row(body):
        return dict(sid='fixture',turn=3,ts=1.5,tokens=7,body_sha256=hashlib.sha256(body).digest())
    # Equal-length wrong bodies must fail canonical validation.
    assert M.canonical_sha([row(b'ab')])!=M.canonical_sha([row(b'cd')])
    r=row(b'ab');expected=M.varint(7)+b'fixture'+struct.pack('<idq',3,1.5,7)+hashlib.sha256(b'ab').digest()
    assert M.canonical_record('fixture',3,1.5,7,hashlib.sha256(b'ab').digest())==expected
    class OOM(Exception):pass
    e=OOM('Code: 241. sensitive INSERT literal omitted')
    assert M.classify(e)=='oom'
    assert M.classify(M.Invalid('oracle_canonical_payload_mismatch'))=='invalid'
    assert M.classify(M.CellDeadline())=='timeout'
    assert M.interval_peak([(0,1),(1,2),(2,3)])==1
    assert M.interval_peak([(0,2),(1,3)])==2
    assert M.interval_peak([])==0
    # Configuration failure and measurement validity are independent axes.
    base=dict(outcome='oom',valid=True,exception_code=241,failure_phase='ingest',samples=2,sample_errors=0,aggregate_logs_collected=True)
    assert M.validate_instrumentation(dict(base),stock)['valid']
    bad=M.validate_instrumentation(dict(base,sample_errors=1),stock)
    assert not bad['valid'] and bad['outcome']=='oom' and bad['exception_code']==241
    assert bad['failure_phase']=='ingest' and 'sampling_errors' in bad['instrumentation_error_reasons']
    bad=M.validate_instrumentation(dict(base,aggregate_logs_collected=False,log_collection_error_type='ReadTimeout'),stock)
    assert not bad['valid'] and bad['outcome']=='oom'
    bad=M.validate_instrumentation(dict(base,outcome='timeout'),cap)
    assert not bad['valid'] and bad['outcome']=='timeout'
    assert 'one_merge_cap_evidence_incomplete' in bad['instrumentation_error_reasons']
    good=M.validate_instrumentation(dict(base,cap_evidence_complete=True,cap_verified=True),cap)
    assert good['valid']
    assert not M.validate_instrumentation(dict(base,outcome='passed',sample_errors=1),stock)['valid']
    # A live listener must be rejected; a closed reusable listener whose recent
    # accepted connection is in TIME_WAIT must not be mistaken for a live one.
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        listener.bind(('127.0.0.1',0));port=listener.getsockname()[1];listener.listen(1)
        assert not M.port_free(port)
        with socket.create_connection(('127.0.0.1',port)) as client:
            peer,_=listener.accept()
            peer.sendall(b'x');peer.shutdown(socket.SHUT_WR);peer.close()
            assert client.recv(1)==b'x'
            assert client.recv(1)==b''
    assert M.port_free(port)
    rows=[dict(body_len=3) for _ in range(1002)]
    assert list(map(len,M.batches(rows)))==[1000,2]
    # Pure synthetic preflight input creation stays private and its oracle is stable.
    with tempfile.TemporaryDirectory() as td:
        root=Path(td)/'private'
        fp=M.prepare_synthetic(root)
        rr=M.load_catalog(root)
        assert fp['requests']==32 and fp['tokens']==528
        assert M.canonical_sha(rr)==fp['canonical_payload_sha256']
        assert (root/'bodies.bin').stat().st_size==fp['logical_body_bytes']
    print('PASS: 5-cell config, effective cap declarations, same-length body oracle, outcome separation, overlap sweep, bounded private fixture')


if __name__=='__main__':check()
