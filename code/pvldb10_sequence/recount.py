"""Compare exact output spans across two one-frame encodings in the S18 replay."""
import argparse
import csv
import ctypes as C
import hashlib
import json
import mmap
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile

import numpy as np
import pyarrow
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
S18 = ROOT / 'results/pvldb6_sequence'
sys.path.insert(0, str(ROOT / 'code/pvldb6_sequence'))
from replay import KEYS, NAMES, message

def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def decoder(tmp):
    """Instrument the fixed S18 decoder without changing its validation path."""
    source = ROOT / 'code/pvldb6_sequence/scan.cpp'
    assert sha(source) == '9782d940f413435de3445ee2a45431a2e6e5d327c6972ad51a4330dea156a955'
    text = source.read_text()
    changes = {
        'U *hist,U *out)': 'U *hist,U *out,uint32_t *events,U capacity)',
        'unsigned ml=len(': 'U oldML=out[5], oldLL=out[6]; unsigned ml=len(',
        'hist[ml]++;': '''
                if (events) {
                REQUIRE(out[0]<capacity && pos<=UINT32_MAX);
                uint32_t *row_out=events+7*out[0];
                row_out[0]=pos;
                row_out[1]=ll;
                row_out[2]=ml;
                row_out[3]=offset;
                row_out[4]=code;
                row_out[5]=out[5]-oldML;
                row_out[6]=out[6]-oldLL;
                }
                hist[ml]++;'''}
    for key, val in changes.items():
        assert text.count(key) == 1
        text = text.replace(key,val)
    src = tmp/'events.cpp'
    src.write_text(text)
    prefix = os.getenv('ZSTD_PREFIX') or subprocess.check_output(['brew','--prefix','zstd'],text=True).strip()
    dest = tmp/'events.so'
    env = os.environ.copy()
    if sys.platform == 'darwin':
        env['MACOSX_DEPLOYMENT_TARGET'] = platform.mac_ver()[0]
    subprocess.run(['c++','-std=c++17','-O2','-fPIC','-shared',str(src),'-I'+prefix+'/include',
                    prefix+'/lib/libzstd.a','-o',str(dest)],check=True,env=env)
    lib = C.CDLL(str(dest))
    ptr, size = C.c_void_p, C.c_size_t
    lib.scan.argtypes = [ptr,size,ptr,size,ptr,ptr,ptr,C.c_uint64]
    lib.encode_frame.argtypes = [ptr,size,C.c_int,ptr,size]
    lib.encode_frame.restype = size
    return lib

def restore(folder, orig, kept):
    sessions, turns = {}, {}
    for batch in pq.ParquetFile(folder/'messages.parquet').iter_batches(batch_size=512,use_threads=False):
        for r in batch.to_pylist():
            tbl = sessions.setdefault(r['sid'],{})
            assert r['ord'] not in tbl
            tbl[r['ord']] = message(r)
    for batch in pq.ParquetFile(folder/'requests.parquet').iter_batches(batch_size=512,use_threads=False):
        for r in batch.to_pylist():
            key = r['sid'],r['turn']
            assert key not in turns
            turns[key] = r['ords']
    runs = []
    def emit(data, preserve):
        a = orig.tell()
        orig.write(data)
        if preserve:
            if runs and runs[-1][1] == a:
                runs[-1][1] += len(data)
            else:
                runs.append([a,a+len(data),kept.tell()])
            kept.write(data)
    prev = None
    for sid,t in sorted(turns):
        if sid != prev:
            prev,seen = sid,set()
        emit(b'[',True)
        any_kept = False
        for j,i in enumerate(turns[sid,t]):
            first = i not in seen
            if j:
                emit(b',',first and any_kept)
            emit(sessions[sid][i],first)
            any_kept |= first
            seen.add(i)
        emit(b']',True)
    assert len(orig)==orig.tell() and len(kept)==kept.tell()
    return np.array(runs,dtype=np.int64),len(turns)

def decode(lib, raw, reference, expected_sha):
    assert hashlib.sha256(raw).hexdigest()==expected_sha
    assert len(raw)<2**32 and int(reference['frames'])==1
    counters = (C.c_uint64*len(KEYS))()
    hist = (C.c_uint64*131073)()
    events = np.empty((int(reference['sequences']),7),dtype=np.uint32)
    addr = C.addressof(C.c_char.from_buffer(raw))
    with mmap.mmap(-1,len(raw)+len(raw)//100+2**20) as tmp:
        dest = C.addressof(C.c_char.from_buffer(tmp))
        n = lib.encode_frame(addr,len(raw),29,dest,len(tmp))
        assert n==int(reference['zstd_B']) and 0<n<=len(tmp)
        rc = lib.scan(dest,n,addr,len(raw),hist,counters,events.ctypes.data,len(events))
        assert rc==0,rc
        digest = hashlib.sha256(memoryview(tmp)[:n]).hexdigest()
    for k,v in zip(KEYS,counters):
        assert int(reference[k])==v,k
    assert events[:,2].sum()==int(reference['matched_B'])
    assert (events[1:,0]-events[1:,1]>=events[:-1,0]+events[:-1,2]).all()
    return events,digest

def map_spans(runs, starts, stops):
    """Return the new start or -1 (all omitted) or -2 (mixed)."""
    # Last byte of the original stream is a retained closing bracket.
    j = np.searchsorted(runs[:,1],starts,side='right')
    a,b,c = (runs[j,k] for k in range(3))
    return np.where(stops<=a,-1,np.where((starts>=a)&(stops<=b),starts-a+c,-2))

def pair(x,y,runs):
    # Event fields: start of copied bytes, literal length, match length,
    # offset and the three extra-bit lengths. The output span includes literals.
    flags = {}
    old = map_spans(runs,x[:,0]-x[:,1],x[:,0]+x[:,2])
    flags['omitted'] = old==-1
    flags['mixed'] = old==-2
    i = np.flatnonzero(old>=0)
    dest = old[i]
    j = np.searchsorted(y[:,0]-y[:,1],dest)
    cond = j<len(y)
    i,j,dest = i[cond],j[cond],dest[cond]
    cond = (y[j,0]-y[j,1]==dest)&(x[i,1]==y[j,1])&(x[i,2]==y[j,2])
    i,j = i[cond],j[cond]
    assert (j[1:]>j[:-1]).all()
    flags['other_before'] = old>=0
    flags['other_before'][i] = False
    flags['other_after'] = np.ones(len(y),dtype=bool)
    flags['other_after'][j] = False
    # The destination can be unchanged even if a different earlier source was used.
    src = x[i,0]-x[i,3]
    same = map_spans(runs,src,src+x[i,2]) == (y[j,0]-y[j,3]).astype(np.int64)
    for name, mask in [('same_source',same), ('other_source',~same)]:
        flags[name+'_before'] = i[mask]
        flags[name+'_after'] = j[mask]
    assert (x[i,5:]==y[j,5:]).all()
    return flags

def test_map():
    runs = np.array([[0,3,0],[5,7,3],[8,20,5]])
    pos = {k:k-a+c for a,b,c in runs for k in range(a,b)}
    for i in range(20):
        for j in range(i+1,21):
            inside = sum(k in pos for k in range(i,j))
            expect = -1 if not inside else -2 if inside<j-i else pos[i]
            assert map_spans(runs,np.array([i]),np.array([j]))[0]==expect

    # On two streams of identical bytes, emitting the same text need not mean
    # the same sequence. Test omitted, mixed, paired and boundary-shifted spans.
    runs = np.array([[0,8,0],[14,40,8]])
    x = np.array([[3,0,3,3], [6,0,4,3], [10,0,4,4],
                  [15,1,3,12], [18,0,3,7], [21,0,3,3], [24,0,4,3]],dtype=np.uint32)
    y = np.array([[3,0,3,3], [9,1,3,6], [12,0,3,6], [15,0,4,3]],dtype=np.uint32)
    masks = pair(x,y,runs)
    for k,expected in [('omitted',[2]),('mixed',[1]),('other_before',[5,6]),('other_after',[3])]:
        assert np.flatnonzero(masks[k]).tolist()==expected
    assert masks['same_source_before'].tolist()==[0,3]
    assert masks['other_source_before'].tolist()==[4]
    assert masks['same_source_after'].tolist()==[0,1]
    assert masks['other_source_after'].tolist()==[2]

def summarize(tag,old,new,flags):
    for key,mask in flags.items():
        rows = (new if key.endswith('_after') else old)[mask,:]
        paired = {}
        if key.endswith('_before') and key!='other_before':
            diff = rows[:,4].astype(np.int64)-new[flags[key[:-7]+'_after'],4]
            paired = dict(fewer=int((diff>0).sum()),same=int((diff==0).sum()),more=int((diff<0).sum()),
                          bits_removed=int(diff[diff>0].sum()),bits_added=int(-diff[diff<0].sum()))
        yield dict(sample=NAMES[tag],group=key,sequences=len(rows),
                   matched_B=int(rows[:,2].sum()),
                   offset_bits=int(rows[:,4].sum()),match_length_bits=int(rows[:,5].sum()),
                   literal_length_bits=int(rows[:,6].sum()),**paired)

def main():
    if not __debug__:
        raise RuntimeError('Assertions required')
    p = argparse.ArgumentParser()
    p.add_argument('--data',type=Path,default=ROOT/'processed/eab')
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--scratch',type=Path,default=ROOT/'processed/pvldb10_sequence')
    a = p.parse_args()
    a.scratch.mkdir(parents=True,exist_ok=True)
    a.out.mkdir(parents=True,exist_ok=True)
    test_map()
    controls = json.loads((S18/'REFERENCE.json').read_text())
    with (S18/'SUMMARY.csv').open() as f:
        rows = {(r['sample'],r['stage']):r for r in csv.DictReader(f)}
    meta = dict(arch=platform.machine(),os=platform.system(),version=platform.mac_ver()[0],
                compiler=subprocess.check_output(['c++','--version'],text=True).splitlines()[0],
                pyarrow=pyarrow.__version__,numpy=np.__version__,python=platform.python_version(),
                zstd='1.5.7',level=3,window_log=29,ldm=True,threads=1,hashes={})
    with tempfile.TemporaryDirectory(dir=a.scratch) as tmp:
        lib = decoder(Path(tmp))
        for tag in sorted(NAMES,key=lambda k:sum(controls[k]['frame_lengths'])):
            path = a.scratch/(tag+'.json')
            if path.exists():
                entry = json.loads(path.read_text())
                assert entry['program']==sha(Path(__file__))
            else:
                ref = controls[tag]
                folder = a.data/('openhands' if tag=='ohs21' else 'exgentic')/tag
                with mmap.mmap(-1,sum(ref['frame_lengths'])) as old,mmap.mmap(-1,ref['first_bytes']) as new:
                    runs,n = restore(folder,old,new)
                    assert n==ref['requests']
                    y,hnew = decode(lib,new,rows[NAMES[tag],'First'],ref['first_sha256'])
                    x,hold = decode(lib,old,rows[NAMES[tag],'Wide'],ref['stream_sha256'])
                flags = pair(x,y,runs)
                entry = dict(program=sha(Path(__file__)), hashes=dict(Wide=hold,First=hnew),
                             groups=list(summarize(tag,x,y,flags)))
                del x,y,runs,flags
                path.write_text(json.dumps(entry,indent=2)+'\n')
            print(tag,'checked',flush=True)
            meta['hashes'][tag] = entry['hashes']
    meta['program'] = sha(Path(__file__))
    groups = [r for tag in NAMES for r in json.loads((a.scratch/(tag+'.json')).read_text())['groups']]
    with (a.out/'groups.csv').open('x',newline='') as f:
        writer = csv.DictWriter(f,list(dict.fromkeys(k for row in groups for k in row)),lineterminator='\n')
        writer.writeheader()
        writer.writerows(groups)
    (a.out/'environment.json').write_text(json.dumps(meta,indent=2)+'\n')

if __name__=='__main__':
    main()
