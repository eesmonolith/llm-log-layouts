"""Bounded codec/frame/serializer/hash checks; no private data or server needed."""
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
sys.path.insert(0,str(Path(__file__).resolve().parent))
import codec_timestamp_support as S


def main():
    assert list(S.exact_frames([b"abc",b"defgh",b"ij"],4))==[b"abcd",b"efgh",b"ij"]
    assert list(S.exact_frames([],4))==[]
    assert S.varint(0)==b"\0" and S.varint(127)==b"\x7f" and S.varint(128)==b"\x80\1"
    import numpy as np
    import pyarrow as pa
    import zstandard as zstd
    from types import SimpleNamespace
    ws=SimpleNamespace(api=pa.table({"sid":["s1","s2"],"body":["[]",'["é"]']}),req_turn=np.array([1,2]))
    raw=b"".join(S.serialize_api(ws,np.array([1,0]),batch_rows=1))
    assert raw=='{"sid":"s2","t":2,"messages":["é"]}\n{"sid":"s1","t":1,"messages":[]}\n'.encode()
    digest,n=S.expected_body_hash(ws,[1,0])
    binary=S.varint(len('["é"]'.encode()))+'["é"]'.encode()+b"\2[]"
    assert digest==hashlib.sha256(binary).hexdigest() and n==len(binary)
    class RawClient:
        def raw_stream(self,*args,**kwargs):
            return io.BytesIO(binary)
    assert S.hash_raw_body_stream(RawClient(),"dummy")== (digest,n)
    data=(b"abcdef"*10000)+bytes(range(256))*64
    import codec_timestamp_summary as summary
    with tempfile.TemporaryDirectory(prefix="codec_control_test_") as tmp:
        folder=Path(tmp)
        (folder/"manifest.json").write_text(json.dumps(dict(paper_eligible=False,contents=["fixture"],frame_bytes=32768)))
        (folder/"SUCCESS.json").write_text(json.dumps(dict(completed_cells=4)))
        for window in (21,27):
            for ldm in (False,True):
                name=f"W{window}_ldm{int(ldm)}"
                p=zstd.ZstdCompressionParameters.from_level(3,window_log=window,enable_ldm=ldm)
                frames=list(S.exact_frames([data],32768))
                blobs=[zstd.ZstdCompressor(compression_params=p).compress(f) for f in frames]
                for i,(frame,blob) in enumerate(zip(frames,blobs)):
                    h=hashlib.sha256(frame).hexdigest()
                    S.write_csv(folder/"frames.csv",dict(tag="fixture",config=name,frame=i,input_bytes=len(frame),compressed_bytes=len(blob),input_sha256=h,decode_sha256=h,verified=1))
                h=hashlib.sha256(data).hexdigest()
                S.write_csv(folder/"cells.csv",dict(tag="fixture",config=name,frames=len(frames),raw_bytes=len(data),compressed_bytes=sum(map(len,blobs)),input_sha256=h,decode_sha256=h,verified=1,
                            actual_params=json.dumps(dict(window_log=window,enable_ldm=int(ldm)))))
        assert summary.codec_summary(folder,allow_smoke=True)["validated_cells"]==4
        try:
            summary.codec_summary(folder)
        except S.ControlFailure:
            pass
        else:
            raise AssertionError("smoke must not count as paper-quality data")
        cells=(folder/"cells.csv").read_text()
        (folder/"cells.csv").write_text(cells.replace(h,"bad-hash",1))
        try:
            summary.codec_summary(folder,allow_smoke=True)
        except S.ControlFailure:
            pass
        else:
            raise AssertionError("tampered codec input hashes must fail")
    for window in (21,27):
        for ldm in (False,True):
            p=zstd.ZstdCompressionParameters.from_level(3,window_log=window,enable_ldm=ldm)
            assert p.window_log==window and bool(p.enable_ldm)==ldm
            blobs=[zstd.ZstdCompressor(compression_params=p).compress(f) for f in S.exact_frames([data],32768)]
            decoded=b"".join(zstd.ZstdDecompressor().decompress(b) for b in blobs)
            assert decoded==data and len(blobs)==3
    print("PASS exact frame boundaries, canonical UTF-8 serializer, RowBinary ordered hash, and all4 codec configurations")


if __name__=="__main__":
    main()
