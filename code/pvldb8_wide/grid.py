"""S10 frame decomposition using new private Wide-part bytes from original.py."""
from pathlib import Path
import sys,struct,json,hashlib
from collections import Counter
import ctypes as C
HERE=Path(__file__).resolve().parent
sys.path[:0]=[str(HERE),str(HERE.parent/'pvldb_symmetric')]
from check import read,digest,emit,ROOT
import measure as m
import summarize_grid as grid
TAG='v2r0125'
def file_grid(p,level,e):
    data=p.read_bytes(); offset=0
    expanded=bytearray()
    reset=Counter()
    while offset<len(data):
        kind,sz,n=struct.unpack_from('<BII',data,offset+16)
        frame=data[offset+25:offset+16+sz]
        assert kind==0x90 and len(frame)==sz-9 and n
        raw=bytearray(n)
        addr=C.addressof(C.c_char.from_buffer(raw))
        assert m.z.checked(m.z.decompress(addr,n,frame,len(frame)))==n
        reset.update(m.evaluate(addr,n,27,level,frame if level==3 else None))
        expanded.extend(raw)
        offset+=sz+16
    assert offset==len(data)
    if not expanded:return None,False
    addr=C.addressof(C.c_char.from_buffer(expanded))
    joined=m.evaluate(addr,len(expanded),27,level) if reset['frames']>1 else reset
    wide=m.evaluate(addr,len(expanded),29,level)
    return dict(reset=reset,joined=joined,wide=wide),hashlib.sha256(expanded).hexdigest()==e['body_sha256']
def main(work):
    assert __debug__ and m.z.version().decode()=='1.5.7'
    out=work/'results/pvldb8_wide'
    src=work/'processed/pvldb8_wide/private'
    base=out/'builds/B128_sess_Compact_pair_1.json'
    parts=read(base)['parts']
    old=read(m.BASE/'projected'/f'{TAG}.json')
    # first_only uses the staged data and the packaged serialization digests.
    m.ROOT=work
    rows=[];series=[];seq=[]
    for level in (3,9,19):
        dest=out/f'grid_{level}.json'
        result=dict(sample=TAG,level=level,source_sha256={},build_sha256=digest(base),requests=1472,layout={})
        for k,part in parts.items():
            cnt={s:Counter() for s in grid.STATES}
            overhead=part['bytes_on_disk']-part['data_compressed_bytes']
            for i,x in enumerate(part['streams']):
                f=src/k/f'{i}.bin'
                assert x['sha256']==digest(f)
                v,body=file_grid(f,level,old)
                if not v:continue
                for s in cnt:cnt[s].update(v[s])
                overhead+=25*v['reset']['frames']
                if body:
                    assert k=='api' and 'body' not in result
                    result['body']=v
            result['layout'][k]=dict(fixed_B=overhead,**cnt)
            if level==3:assert overhead+cnt['reset']['zstd_B']==part['bytes_on_disk']
        result['first512']=m.first_only(TAG,old,level)
        if not dest.exists():m.dump(dest,result)
        assert read(dest)==result
        row,st,sq=validate(result,parts)
        print(level,row['net_pp'],row['net_B'],row['frame_B'],row['other_B'],flush=True)
        rows.append(row);series.extend(st);seq.extend(sq)
    emit(out/'SYMMETRIC.csv',rows)
    emit(out/'STAGES.csv',series)
    emit(out/'SEQUENCES.csv',seq)
def validate(result,parts):
    r,d,i=(parts[k]['bytes_on_disk'] for k in grid.TABLES)
    before=next(x for x in grid.csvrows(grid.DEFAULT/'SYMMETRIC.csv') if x['sample']==TAG and x['level']==str(result['level']))
    baseline=dict(requests=1472,native_requests_B=r,native_normalized_B=d+i)
    row,st,sq=grid.compare(result,dict(before,request_B=r,message_B=d,request_index_B=i,net_B=r-d-i),baseline)
    for k in ('repeats_B','repeat_seq_B','repeat_lit_B'):
        assert row[k]==int(before[k])
    return row,st,sq
if __name__=='__main__':main(Path(sys.argv[1]).resolve() if len(sys.argv)>1 else ROOT)
