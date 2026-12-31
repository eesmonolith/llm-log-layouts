"""Independently replay the sequence controls from public-source Parquet stages."""
import argparse
import csv
import ctypes as C
import hashlib
import json
import mmap
from pathlib import Path
import pyarrow.parquet as pq

NAMES = dict(zip(('v2d0224','v2d0128','v2d0503','v2d0423','v2r0125','v2r0412','v2r0421','ohs21'),
                 ('Feb 24','Jan 28','May 3','Apr 23','Jan 25','Apr 12','Apr 21','OH')))
KEYS = ['sequences','matched_B','sequence_B','metadata_bits','offset_bits','match_length_bits',
        'literal_length_bits','state_bits','padding_bits','decoded_B','compressed_blocks']


def message(row):
    result=dict(role=row['role'],content=row['content'])
    if row['tool_name'] is not None:
        result['tool_name']=row['tool_name']
    result.update(tokens=int(row['tokens']),ts=float(row['ts']),user=row['user'])
    if row['extra']:
        result.update(json.loads(row['extra']))
    return json.dumps(result,ensure_ascii=False,separators=(',',':')).encode('utf-8')


def restore(folder, full, reduced):
    sessions={}
    for batch in pq.ParquetFile(folder/'messages.parquet').iter_batches(batch_size=512):
        for row in batch.to_pylist():
            table=sessions.setdefault(row['sid'],{})
            assert row['ord'] not in table
            table[row['ord']]=message(row)
    turns={}
    for batch in pq.ParquetFile(folder/'requests.parquet').iter_batches(batch_size=512):
        for row in batch.to_pylist():
            key=(row['sid'],row['turn'])
            assert key not in turns
            turns[key]=row['ords']
    prev=None
    for sid,t in sorted(turns):
        if prev!=sid:
            prev=sid
            seen=set()
        ids=turns[sid,t]
        for out,order in ((full,ids),(reduced,[i for i in dict.fromkeys(ids) if i not in seen])):
            out.write(b'[')
            for j,num in enumerate(order):
                if j:
                    out.write(b',')
                out.write(sessions[sid][num])
            out.write(b']')
        seen.update(ids)
    return len(turns)


def evaluate(lib,mem,lengths,window,reference,df,bins):
    histogram=(C.c_uint64*131073)()
    counters=(C.c_uint64*len(KEYS))()
    offset=0
    encoded=0
    digest=hashlib.sha256()
    base=C.addressof(C.c_char.from_buffer(mem))
    for length in lengths:
        # Allow 1% plus 1 MiB of destination overhead. Only returned bytes are accessed.
        with mmap.mmap(-1,length+length//100+(1<<20)) as target:
            addr=C.addressof(C.c_char.from_buffer(target))
            n=lib.encode_frame(base+offset,length,window,addr,len(target))
            assert 0<n<=len(target)
            digest.update(memoryview(target)[:n])
            err=lib.scan(addr,n,base+offset,length,histogram,counters)
            if err:
                raise ValueError(f'copy validation failed at line {err}')
            encoded+=n
        offset+=length
    assert offset==len(mem)
    if reference:
        assert digest.hexdigest()==reference
    assert encoded==int(df['zstd_B']) and len(lengths)==int(df['frames'])
    for k,v in zip(KEYS,counters):
        assert v==int(df[k]),k
    total=0
    cuts={}
    for length,n in enumerate(histogram):
        total+=n
        for pct in (25,50,75,90,95,99,100):
            if pct not in cuts and total*100>=pct*counters[0]:
                cuts[pct]=length
    assert all(v==int(df[f'p{p}_B']) for p,v in cuts.items())
    rows = [r for r in bins if r['sample']==df['sample'] and r['stage']==df['stage']]
    assert len(rows)==8
    for r in rows:
        i,j=int(r['min_B']),int(r['max_B'])+1
        assert sum(histogram[i:j])==int(r['sequences'])
        assert sum(t*histogram[t] for t in range(i,j))==int(r['matched_B'])
    return digest.hexdigest()


def main():
    if not __debug__: raise RuntimeError('Assertions required')
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('samples',nargs='+',choices=NAMES)
    p.add_argument('--data',type=Path,default=Path('processed/eab'))
    p.add_argument('--reference',type=Path,default=Path('results/pvldb6_sequence'))
    p.add_argument('--lib',type=Path,default=Path('processed/pvldb6_sequence/scan.so'))
    args=p.parse_args()
    lib=C.CDLL(str(args.lib.resolve()))
    ptr=C.c_void_p
    size=C.c_size_t
    lib.scan.argtypes=[ptr,size,ptr,size,ptr,ptr]
    lib.encode_frame.argtypes=[ptr,size,C.c_int,ptr,size]
    lib.encode_frame.restype=size
    controls=json.loads((args.reference/'REFERENCE.json').read_text())
    rows=list(csv.DictReader((args.reference/'SUMMARY.csv').read_text().splitlines()))
    bins=list(csv.DictReader((args.reference/'BINS.csv').read_text().splitlines()))
    for tag in args.samples:
        info=controls[tag]
        expected={r['stage']:r for r in rows if r['sample']==NAMES[tag]}
        lengths=info['frame_lengths']
        folder=args.data/('openhands' if tag=='ohs21' else 'exgentic')/tag
        with mmap.mmap(-1,sum(lengths)) as full, mmap.mmap(-1,info['first_bytes']) as reduced:
            n=restore(folder,full,reduced)
            assert n==info['requests']
            for buf,key in [(full,'stream_sha256'),(reduced,'first_sha256')]:
                assert buf.tell()==len(buf) and hashlib.sha256(buf).hexdigest()==info[key]
            result=dict(sample=NAMES[tag],requests=n)
            result['B128']=evaluate(lib,full,lengths,27,info['frame_stream_sha256'],expected['B128'],bins)
            result['Wide']=evaluate(lib,full,[len(full)],29,None,expected['Wide'],bins)
            result['First']=evaluate(lib,reduced,[len(reduced)],29,None,expected['First'],bins)
            print(json.dumps(result),flush=True)


if __name__=='__main__':
    main()
