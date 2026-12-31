"""Change only LDM and the compressor window. Never concatenate native frames."""
from collections import Counter
from pathlib import Path
import sys, platform, hashlib, struct, time, re, mmap, ctypes as C
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code/pvldb_symmetric'))
from measure import z, BASE, NATIVE, read, dump, sha, ORDER, sections, encode, bound
HEADER=Path('/opt/homebrew/include/zstd.h')
LIB=Path('/opt/homebrew/lib/libzstd.dylib')
get=z.signature('ZSTD_CCtx_getParameter',z.S,z.P,z.I,C.POINTER(z.I))
GRID={'W128_on':(27,1),'W128_off':(27,2),'W2_on':(21,1),'W2_off':(21,2)}

# Adapted from code/pvldb_symmetric/measure.py. Read settings back for each frame.
def reencode(addr,n,w,switch):
    ctx=z.create()
    assert ctx
    cap=bound(n)
    try:
        settings=((100,3),(160,switch),(101,w))
        for k,v in settings:
            z.checked(z.configure(ctx,k,v))
        for k,v in settings:
            actual=z.I()
            z.checked(get(ctx,k,C.byref(actual)))
            assert actual.value==v
        with mmap.mmap(-1,cap) as mem:
            dest=C.addressof(C.c_char.from_buffer(mem))
            length=z.checked(encode(ctx,dest,cap,addr,n))
            data=mem[:length]
    finally:
        z.checked(z.free(ctx))
    dec=z.create_dec()
    assert dec
    try:
        z.checked(z.decoder_cap(dec,1<<w))
        inp=z.Input(C.cast(data,z.P),len(data),0)
        out=C.create_string_buffer(1<<20)
        done=0
        while True:
            dst=z.Output(C.cast(out,z.P),len(out),0)
            more=z.checked(z.decompress_chunk(dec,C.byref(dst),C.byref(inp)))
            assert done+dst.pos<=n and out[:dst.pos]==C.string_at(addr+done,dst.pos)
            done+=dst.pos
            if more==0:
                break
            assert dst.pos
        assert inp.pos==len(data) and done==n
    finally:
        z.checked(z.free_dec(dec))
    return data

def process_file(path,info):
    packed,raw=hashlib.sha256(),hashlib.sha256()
    counts={k:Counter() for k in GRID}
    n=max_frame=0
    with path.open('rb') as f:
        while True:
            header=f.read(25)
            if not header:
                break
            kind,csize,size=struct.unpack_from('<BII',header,16)
            assert kind==0x90 and csize>9 and size>0
            frame=f.read(csize-9)
            assert len(frame)==csize-9
            packed.update(header)
            packed.update(frame)
            n+=size
            max_frame=max(size,max_frame)
            with mmap.mmap(-1,size) as mem:
                addr=C.addressof(C.c_char.from_buffer(mem))
                assert z.checked(z.decompress(addr,size,frame,len(frame)))==size
                raw.update(mem)
                for label,(w,switch) in GRID.items():
                    data=reencode(addr,size,w,switch)
                    if label=='W128_on':
                        assert frame==data
                    counts[label].update(sections(data))
                    del data
    assert n==info['raw_B']
    assert raw.hexdigest()==info['raw_sha256'] and packed.hexdigest()==info['packed_sha256']
    assert dict(counts['W128_on'])==info['native']
    assert all(c['frames']==counts['W128_on']['frames'] for c in counts.values())
    return counts,n,max_frame

def sample(tag):
    paths={k:BASE/k/(tag+'.json') for k in ('sections','receipts')}
    d,r=(read(p) for p in paths.values())
    source_sha={k:sha(p.read_bytes()) for k,p in paths.items()}
    assert d['receipt_sha256']==source_sha['receipts'] and d['sample']==r['tag']==tag
    assert d['zstd']==z.version().decode()=='1.5.7'
    assert (r['codec'],r['block_mib'],r['order'],r['key'],r['state'])==('ZSTD(3, 27)',128,'real','sess','final')
    assert set(d['layout'])=={'api','msg_local','req_idx'}
    result=dict(sample=tag,requests=d['body_check']['bodies'],source_sha256=source_sha,layout={})
    for layout,meta in d['layout'].items():
        totals={k:Counter() for k in GRID}
        n=max_frame=0
        for info in meta['files']:
            counts,size,m=process_file(NATIVE/tag/layout/info['file'],info)
            n+=size
            max_frame=max(max_frame,m)
            for k,c in counts.items():
                totals[k].update(c)
        part=int(meta['part']['bytes_on_disk'])
        fixed=part-totals['W128_on']['zstd_B']
        assert fixed==25*totals['W128_on']['frames']+sum(meta['extras'][k] for k in ('marks_B','primary_B','other_B'))
        result['layout'][layout]=dict(raw_B=n,native_part_B=part,fixed_B=fixed,max_frame_B=max_frame,
                                     files=len(meta['files']),grid=totals)
        print('PASS',tag,layout,n,totals['W128_on']['frames'],flush=True)
    return result

def main(out):
    if not __debug__:raise RuntimeError()
    assert z.version()==b'1.5.7'
    defs={'ZSTD_ps_disable':2,'ZSTD_ps_enable':1,'ZSTD_c_enableLongDistanceMatching':160,
          'ZSTD_c_compressionLevel':100,'ZSTD_c_windowLog':101}
    for k,v in defs.items():
        assert re.search(r'\b'+k+r'\s*=\s*'+str(v)+r'\b',HEADER.read_text())
    code=[HEADER,LIB,Path(__file__),ROOT/'code/pvldb_symmetric/measure.py']+[
        ROOT/'code/pvldb_mechanism'/f for f in ('section_ledger.py','native_regroup.py','summarize.py')]
    out.mkdir(parents=True)
    dump(out/'env.json',dict(host=platform.platform(),python=sys.version,zstd=z.version().decode(),
          code_sha256={p.name:sha(p.read_bytes()) for p in code},definitions=defs,grid=GRID,level=3,threads=1,
          start=time.strftime('%Y-%m-%d %H:%M:%S %z'),seed=None,tags=list(ORDER)))
    for tag in ORDER:
        dump(out/(tag+'.json'),sample(tag))
    print('END',flush=True)

if __name__=='__main__':
    main(ROOT/'results/pvldb_ldm_check'/sys.argv[1])
