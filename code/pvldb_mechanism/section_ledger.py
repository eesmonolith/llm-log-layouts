"""RFC 8878 accounting and one-shot re-encoding of rebuilt ClickHouse data files.

Only sizes, counts, identifiers and digests are written. Run with python3.11 -I.
"""
from collections import Counter
from pathlib import Path
import argparse, ctypes as C, hashlib, json, mmap, struct, sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
import native_regroup as z
from summarize import ORDER

HOME = Path(__file__).resolve().parents[2]
ROOT = HOME/'results/pvldb_mechanism/20261227/native_eight'
bound = z.signature('ZSTD_compressBound', z.S, z.S)
encode = z.signature('ZSTD_compress2', z.S, z.P, z.P, z.S, z.P, z.S)
COMPONENTS = ('literal_section_B','sequence_section_B','raw_block_B','rle_block_B',
              'frame_header_B','block_header_B','checksum_B')
def sections(data):
    """Partition an entire Zstd frame. Section headers belong to their sections."""
    h = z.FrameHeader()
    assert z.checked(z.get_header(C.byref(h),data,len(data))) == 0
    assert z.checked(z.find_frame(data,len(data))) == len(data)
    assert not h.dictID and not h.frameType
    p = h.headerSize
    c = Counter(frame_header_B=p, checksum_B=h.checksumFlag*4, frames=1)
    while True:
        block = int.from_bytes(data[p:p+3], 'little')
        last, kind, n = block & 1, (block >> 1) & 3, block >> 3
        assert kind != 3 and n <= h.blockSizeMax
        p += 3
        c['block_header_B'] += 3
        size = 1 if kind == 1 else n
        if kind < 2:
            c[('raw_block_B','rle_block_B')[kind]] += size
            c['decoded_raw_rle_B'] += n
        else:
            a = int.from_bytes(data[p:p+5],'little')
            t, fmt = a & 3, (a >> 2) & 3
            if t < 2:
                k = (1,2,1,3)[fmt]
                lit = (a & ((1 << (8*k))-1)) >> (3 if k == 1 else 4)
                length = k + (1 if t else lit)
            else:
                bits = (10,10,14,18)[fmt]
                mask = (1 << bits)-1
                lit = (a >> 4) & mask
                length = (4+2*bits)//8 + ((a >> (4+bits)) & mask)
            assert length < n and lit <= h.blockSizeMax
            c['literal_section_B'] += length
            c['decoded_literals_B'] += lit
            c['sequence_section_B'] += n-length
            q = p+length
            b = data[q]
            extra = 0 if b < 128 else 1 if b < 255 else 2
            seq = b if not extra else ((b-128)*256+data[q+1] if b<255 else
                                        0x7f00+int.from_bytes(data[q+1:q+3],'little'))
            if not seq:
                assert length + 1 == n
            else:
                assert length + 2 + extra < n and data[q+1+extra] & 3 == 0
            c['sequences'] += seq
            c['compressed_blocks'] += 1
        p += size
        if last:
            break
    assert p+c['checksum_B'] == len(data) == sum(c[k] for k in COMPONENTS)
    c['zstd_B'] = len(data)
    c['decoded_matches_B'] = h.frameContentSize-c['decoded_raw_rle_B']-c['decoded_literals_B']
    assert c['decoded_matches_B'] >= 3*c['sequences']
    return c

def reencode(addr, n, w):
    """Follow CompressionCodecZSTD::doCompressData in v26.10.2.103."""
    ctx = z.create()
    assert ctx
    cap = bound(n)
    try:
        for key, value in [(100,3),(160,1),(101,w)]:
            z.checked(z.configure(ctx,key,value))
        with mmap.mmap(-1,cap) as mem:
            dest = C.addressof(C.c_char.from_buffer(mem))
            length = z.checked(encode(ctx,dest,cap,addr,n))
            data = mem[:length]
    finally:
        z.checked(z.free(ctx))
    # Verify byte-for-byte using bounded decoder output and the exact input buffer.
    dec = z.create_dec()
    assert dec
    try:
        z.checked(z.decoder_cap(dec, 1<<w))
        inp = z.Input(C.cast(data,z.P),len(data),0)
        out = C.create_string_buffer(1<<20)
        done = 0
        while True:
            dst = z.Output(C.cast(out,z.P),len(out),0)
            more = z.checked(z.decompress_chunk(dec,C.byref(dst),C.byref(inp)))
            assert done+dst.pos <= n
            assert out[:dst.pos] == C.string_at(addr+done,dst.pos)
            done += dst.pos
            if more == 0:
                break
            assert dst.pos
        assert inp.pos == len(data) and done == n
    finally:
        z.checked(z.free_dec(dec))
    return data

def stream(path, f):
    counts, reset = Counter(), Counter()
    n, pos, different = int(f['raw_bytes']), 0, 0
    packed = hashlib.sha256()
    if n==0:
        assert path.stat().st_size==0 and not f['blocks']
        return dict(file=path.name,raw_B=0,packed_sha256=packed.hexdigest(),raw_sha256=packed.hexdigest(),
                    nonidentical_reset_frames=0,native={},reset={},joined={},wide={})
    with mmap.mmap(-1,n) as buf, path.open('rb') as src:
        addr = C.addressof(C.c_char.from_buffer(buf))
        for j,expected in enumerate(f['blocks']):
            hdr = src.read(25)
            method, comp, raw = struct.unpack_from('<BII',hdr,16)
            assert method==0x90 and raw==expected and comp==f['compressed'][j] and pos+raw<=n
            data = src.read(comp-9)
            packed.update(hdr)
            packed.update(data)
            counts.update(sections(data))
            assert z.checked(z.decompress(addr+pos,raw,data,len(data))) == raw
            control = reencode(addr+pos,raw,27)
            different += int(control != data)
            reset.update(sections(control))
            pos += raw
        assert pos==n and not src.read(1)
        assert counts['zstd_B']+25*counts['frames']==path.stat().st_size==f['stored_bytes']
        joined = sections(reencode(addr,n,27)) if counts['frames']>1 else reset
        wide = sections(reencode(addr,n,29))
        digest = hashlib.sha256(buf).hexdigest()
    return dict(file=path.name,raw_B=n,packed_sha256=packed.hexdigest(),raw_sha256=digest,
                nonidentical_reset_frames=different,native=counts,reset=reset,joined=joined,wide=wide)

def extra_files(layout):
    p = Path(layout['part_path'])
    marks = index = raw = 0
    for name, n in layout['ancillary_files'].items():
        if '.cmrk' in name or name.endswith('.cidx'):
            if '.cmrk' in name:
                marks += n
            else:
                index += n
            with (p/name).open('rb') as fd:
                while hdr:=fd.read(25):
                    _,comp,unc = struct.unpack_from('<BII',hdr,16)
                    assert comp >= 9
                    raw += unc
                    fd.seek(comp-9,1)
                assert fd.tell()==n
    other = sum(layout['ancillary_files'].get(k,0) for k in ['count.txt','serialization.json','statistics.packed'])
    assert marks + index + other + int(layout['part']['data_compressed_bytes'])==int(layout['part']['bytes_on_disk'])
    return dict(marks_B=marks,primary_B=index,other_B=other,mark_and_index_raw_B=raw)

def verify_bodies(tag,layout):
    import pyarrow.parquet as pq
    from measure_serializations import original_digests
    parts = HOME/'processed/eab'/('openhands' if tag=='ohs21' else 'exgentic')/tag
    sig, n = original_digests(parts/'api.parquet')
    sizes = {}
    for batch in pq.ParquetFile(parts/'api.parquet').iter_batches(batch_size=64,columns=['sid','turn','body']):
        import pyarrow.compute as pc
        for sid,turn,length in zip(batch[0].to_pylist(),batch[1].to_pylist(),pc.binary_length(batch[2]).to_pylist()):
            sizes[sid,turn]=length
    f, = [i for i in layout['files'] if i['raw_bytes']==n]
    todo = iter(sorted(sig))
    pending = bytearray()
    pos = 0
    key=next(todo)
    for buf,_,_ in z.compressed_frames(Path(layout['part_path'])/f['file']):
        pending.extend(buf)
        offset = 0
        while pos<len(sizes):
            end=offset+sizes[key]
            if end>len(pending):
                break
            assert hashlib.sha256(memoryview(pending)[offset:end]).digest()==sig[key]
            offset=end
            pos+=1
            key=next(todo,None)
        del pending[:offset]
    assert pos==len(sig)==int(layout['part']['rows']) and not pending
    return dict(file=f['file'],bodies=pos,raw_B=n)

def run(receipt, out):
    src = json.loads(receipt.read_text())
    tag = src['tag']
    result = dict(sample=tag, zstd=z.version().decode(), clickhouse=src['clickhouse'],
                  receipt_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),layout={})
    for name, layout in src['layout'].items():
        files = [stream(Path(layout['part_path'])/f['file'], f) for f in layout['files']]
        part = layout['part']
        assert sum(f['raw_B'] for f in files)==int(part['data_uncompressed_bytes'])
        assert sum(f['native'].get('zstd_B',0)+25*f['native'].get('frames',0) for f in files)==int(part['data_compressed_bytes'])
        result['layout'][name] = dict(part=part,files=files,extras=extra_files(layout))
        print(tag,name,part['bytes_on_disk'],sum(f['nonidentical_reset_frames'] for f in files),flush=True)
    assert set(result['layout']) == {'api','msg_local','req_idx'}
    result['body_check']=verify_bodies(tag,src['layout']['api'])
    out.mkdir(exist_ok=True,parents=True)
    (out/(tag+'.json')).write_text(json.dumps(result,indent=2)+'\n')

if __name__=='__main__':
    if not __debug__:
        raise RuntimeError('Assertions required')
    ap = argparse.ArgumentParser()
    ap.add_argument('--root',type=Path,default=ROOT)
    ap.add_argument('samples',nargs='*')
    args = ap.parse_args()
    for tag in args.samples or ORDER:
        run(args.root/'receipts'/(tag+'.json'),args.root/'sections')
