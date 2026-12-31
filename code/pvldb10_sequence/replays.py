"""Compare a body-stream diagnostic with the measured B128 replay storage rankings."""
import argparse
import ctypes as C
import hashlib
import json
import mmap
from pathlib import Path
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parent))
from recount import ROOT, KEYS, decoder, pq, restore, sha

GROUPS = ('general_chat','tool_trajectories','oh_anchor','one_turn_negative')

def measure(lib,raw):
    addr = C.addressof(C.c_char.from_buffer(raw))
    c = (C.c_uint64*len(KEYS))()
    hist = (C.c_uint64*131073)()
    with mmap.mmap(-1,len(raw)+len(raw)//100+2**20) as tmp:
        dest = C.addressof(C.c_char.from_buffer(tmp))
        n = lib.encode_frame(addr,len(raw),29,dest,len(tmp))
        assert 0<n<=len(tmp)
        rc = lib.scan(dest,n,addr,len(raw),hist,c,None,0)
        assert rc==0,rc
        return dict(**dict(zip(KEYS,c)),zstd_B=n,stream_sha256=hashlib.sha256(raw).hexdigest(),
                    frame_sha256=hashlib.sha256(memoryview(tmp)[:n]).hexdigest())

def verify(folder,raw,n):
    # Check every body by key in the staged API table, regardless of its file order.
    order = []
    digest = hashlib.sha256()
    for batch in pq.ParquetFile(folder/'api.parquet').iter_batches(batch_size=512,use_threads=False):
        for row in batch.to_pylist():
            key = (row['sid'],row['turn'])
            data = row['body'].encode()
            order.append((key,len(data),hashlib.sha256(data).digest()))
            digest.update(json.dumps(key,separators=(',',':')).encode()+b'\0'+data+b'\n')
    assert len({key for key,_,_ in order})==len(order)==n
    pos = 0
    for _,size,expected in sorted(order):
        assert hashlib.sha256(memoryview(raw)[pos:pos+size]).digest()==expected
        pos += size
    assert pos==len(raw)
    return digest.hexdigest()

def main():
    if not __debug__:
        raise RuntimeError('Assertions required')
    p = argparse.ArgumentParser()
    p.add_argument('--data',type=Path,default=ROOT/'processed/eab/rev14/staged/main_v3')
    p.add_argument('--out',type=Path,required=True)
    a = p.parse_args()
    rows = {}
    with tempfile.TemporaryDirectory() as tmp:
        lib = decoder(Path(tmp))
        for name in GROUPS:
            folder = a.data/name
            ref = json.loads((folder/'STAGE.json').read_text())
            for f in ('messages.parquet','requests.parquet','api.parquet'):
                assert sha(folder/f)==ref['files'][f]['sha256']
            first_bytes = ref['normalized_message_json_bytes']+ref['messages']+ref['requests']
            with mmap.mmap(-1,ref['logical_request_bytes']) as orig, mmap.mmap(-1,first_bytes) as kept:
                runs,n = restore(folder,orig,kept)
                assert n==ref['requests']
                digest = verify(folder,orig,n)
                assert digest==ref['canonical_api_stream_sha256']
                rows[name] = dict(requests=n,sessions=ref['sessions'],messages=ref['messages'],
                                  staged_body_sha256=digest,Wide=measure(lib,orig),First=measure(lib,kept))
                print(name,n,'verified',flush=True)
    with (a.out/'replays.json').open('x') as f:
        json.dump(rows,f,indent=2)
        f.write('\n')

if __name__=='__main__':
    main()
