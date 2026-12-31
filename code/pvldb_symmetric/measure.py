"""One-shot Zstd grid on saved sorted ClickHouse parts. No source records written."""
import argparse, hashlib, json, sys, time, platform, subprocess, struct, mmap, os
import ctypes as C
from pathlib import Path
from collections import Counter
ROOT=Path(__file__).resolve().parents[2]
OLD=ROOT/'code/pvldb_mechanism'
sys.path.insert(0,str(OLD))
from section_ledger import sections, encode, bound, z, ORDER
BASE=ROOT/'results/pvldb_mechanism/20261227/native_eight/matched'
NATIVE=ROOT/'processed/pvldb_mechanism/20261227/private_native_eight'
LEVELS=(3,9,19)
def read(p): return json.loads(p.read_text())
def sha(b): return hashlib.sha256(b).hexdigest()
def dump(p,d):
    with p.open("x") as f:
        json.dump(d,f,indent=2,sort_keys=True)
        f.write('\n')

# Adapted from section_ledger.reencode. Same dimensions except the requested level.
def reencode(addr, n, w, level):
    """Follow CompressionCodecZSTD::doCompressData in v26.10.2.103."""
    ctx = z.create()
    assert ctx
    cap = bound(n)
    try:
        for key, value in [(100,level),(160,1),(101,w)]:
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

def evaluate(addr, n, window_log, level, reference=None):
    data=reencode(addr,n,window_log,level)
    if reference is not None: assert reference==data
    return sections(data)

def measure_file(path,info,level):
    n=info['raw_B']
    src=path.read_bytes()
    assert sha(src)==info['packed_sha256']
    if not n:
        assert not src and info['native']=={}
        return {key:{} for key in ('reset','joined','wide')}
    reset=Counter()
    with mmap.mmap(-1,n) as mem:
        addr=C.addressof(C.c_char.from_buffer(mem))
        p=offset=0
        while p<len(src):
            kind,csize,size=struct.unpack_from('<BII',src,p+16)
            frame=src[p+25:p+16+csize]
            assert kind==0x90 and size>0 and offset+size<=n and len(frame)==csize-9
            assert z.checked(z.decompress(addr+offset,size,frame,len(frame)))==size
            reset.update(evaluate(addr+offset,size,27,level,frame if level==3 else None))
            offset+=size
            p+=16+csize
        assert p==len(src) and offset==n and sha(mem)==info['raw_sha256']
        assert reset['frames']==info['native']['frames']
        joined=evaluate(addr,n,27,level) if reset['frames']>1 else reset
        wide=evaluate(addr,n,29,level)
        result=dict(reset=reset,joined=joined,wide=wide)
        if level==3:
            for key,value in result.items():assert dict(value)==info[key],(path.name,key)
    return result

def first_only(tag,e,level):
    from measure_serializations import load_indices, load_dictionary, digest_file
    import pyarrow
    pyarrow.set_cpu_count(1)
    pyarrow.set_io_thread_count(1)
    stage=ROOT/'processed/eab'/('openhands' if tag=='ohs21' else 'exgentic')/tag
    frozen=read(BASE.parent.parent/'serializations'/(tag+'.json'))
    for f,key in frozen['staged_inputs_sha256'].items():
        assert digest_file(stage/f)==key
    turns=load_indices(stage/'requests.parquet')
    msgs=load_dictionary(stage/'messages.parquet')
    # Match the SHA of the exact bytes independently decoded and checked in S9.
    reduced=bytearray()
    for sid in sorted(turns):
        known=set()
        for ords in turns[sid]:
            new=[msgs[sid][i] for i in dict.fromkeys(ords) if i not in known]
            known.update(ords)
            reduced.extend(b'[')
            reduced.extend(b','.join(new))
            reduced.extend(b']')
    assert len(reduced)==e['elided_body_B'] and sha(reduced)==e['elided_sha256']
    v=evaluate(C.addressof(C.c_char.from_buffer(reduced)),len(reduced),29,level)
    if level==3: assert dict(v)==e['first512']
    return v

def measure(tag,level,out):
    t=time.monotonic()
    source={k:BASE/k/(tag+'.json') for k in ('sections','projected','receipts')}
    d,e,r=(read(p) for p in source.values())
    digest={k:sha(p.read_bytes()) for k,p in source.items()}
    assert d['receipt_sha256']==digest['receipts']
    assert d['sample']==r['tag']==e['sample']==tag
    assert e['requests']==d['body_check']['bodies']
    assert d['zstd']==z.version().decode()=='1.5.7'
    assert (r['codec'],r['block_mib'],r['order'],r['key'],r['state'])==('ZSTD(3, 27)',128,'real','sess','final')
    result=dict(sample=tag,level=level,source_sha256=digest,requests=e['requests'],layout={})
    for layout,meta in d['layout'].items():
        counts={k:Counter() for k in ('reset','joined','wide')}
        for info in meta['files']:
            f=NATIVE/tag/layout/info['file']
            cur=measure_file(f,info,level)
            if layout=='api' and info['file']==d['body_check']['file']:
                assert info['raw_sha256']==e['body_sha256']
                result['body']=cur
            for key,val in cur.items():counts[key].update(val)
        fixed=int(meta['part']['bytes_on_disk'])-sum(x['native'].get('zstd_B',0) for x in meta['files'])
        assert fixed==25*counts['reset']['frames']+sum(meta['extras'][k] for k in ('marks_B','primary_B','other_B'))
        result['layout'][layout]=dict(fixed_B=fixed,**counts)
        print(tag,level,layout,round(time.monotonic()-t,2),flush=True)
    result['first512']=first_only(tag,e,level)
    dump(out/(tag+'_'+str(level)+'.json'),result)
    print('END',tag,level,round(time.monotonic()-t,2),flush=True)

def main():
    if not __debug__:raise RuntimeError('Assertions required')
    ap=argparse.ArgumentParser()
    ap.add_argument('out',type=Path)
    ap.add_argument('tags',nargs='+',choices=ORDER)
    ap.add_argument('--levels',type=int,nargs='+',default=LEVELS,choices=LEVELS)
    a=ap.parse_args()
    a.out.mkdir(parents=True)
    env=dict(host=platform.platform(),chip=subprocess.check_output(['sysctl','-n','machdep.cpu.brand_string'],text=True).strip(),
             memory=int(subprocess.check_output(['sysctl','-n','hw.memsize'])),python=sys.version,zstd=z.version().decode(),
             level=a.levels,windowlog=[27,29],long_distance_matching=True,threads_per_frame=1,
             tags=a.tags,run='deterministic byte counts; elapsed time is a progress indicator only',
             sampleseed=None,source_clickhouse='26.10.2.103',started=time.strftime('%Y-%m-%d %H:%M:%S %z'),
             code_sha256={p.name:sha(p.read_bytes()) for p in [Path(__file__),OLD/'section_ledger.py',OLD/'measure_serializations.py',OLD/'native_regroup.py']})
    dump(a.out/'env.json',env)
    for tag in a.tags:
        for level in a.levels:
            measure(tag,level,a.out)

if __name__=='__main__':main()
