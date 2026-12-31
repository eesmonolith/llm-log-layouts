"""Read the reconstructed S9 request frames and reproduce the S10 level-3 interventions."""
import argparse
import ctypes as C
import hashlib
import json
import mmap
import struct
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORK = ROOT/'processed/pvldb6_sequence'
S9 = ROOT/'results/pvldb_mechanism/20261227/native_eight/matched'
S10 = ROOT/'results/pvldb_symmetric/20261227'
NATIVE = ROOT/'processed/pvldb_mechanism/20261227/private_native_eight'
sys.path.insert(0,str(ROOT/'code/pvldb_mechanism'))
from section_ledger import z, sections, reencode
from measure_serializations import load_dictionary, load_indices, digest_file

SCAN = C.CDLL(str(WORK/'scan.so')).scan
SCAN.argtypes = [z.P,z.S,z.P,z.S,z.P,z.P]
FIELDS = ['sequences','matched_B','sequence_B','metadata_bits','offset_bits',
          'match_length_bits','literal_length_bits','state_bits','padding_bits','decoded_B','compressed_blocks']
LIMITS = [3,16,64,256,1024,4096,16384,65536,131073]
TAGS = ['v2d0224','v2d0128','v2d0503','v2d0423','v2r0125','v2r0412','v2r0421','ohs21']


def read(p):
    return json.loads(p.read_text())


class Ledger:
    def __init__(self):
        self.hist = (C.c_uint64 * 131073)()
        self.stats = (C.c_uint64 * len(FIELDS))()
        self.sums = Counter()

    def observe(self, compressed, raw_ptr, n):
        error = SCAN(compressed,len(compressed),raw_ptr,n,self.hist,self.stats)
        if error:
            raise ValueError(f"sequence verification failed at scan.cpp line {error}")
        self.sums.update(sections(compressed))

    def finish(self, recorded):
        assert dict(self.sums) == recorded
        counts = dict(zip(FIELDS,self.stats))
        assert counts['sequences'] == recorded['sequences'] == sum(self.hist)
        assert counts['matched_B'] == recorded['decoded_matches_B']
        assert counts['sequence_B'] == recorded['sequence_section_B']
        assert counts['compressed_blocks'] == recorded['compressed_blocks']
        assert sum(counts[k] for k in FIELDS if k.endswith('_bits')) == 8*counts['sequence_B']
        histogram = self.hist[:]
        cuts, total = {}, 0
        for value,n in enumerate(histogram):
            total += n
            for pct in (25,50,75,90,95,99,100):
                key = f'p{pct}_B'
                if key not in cuts and total*100>=counts['sequences']*pct:
                    cuts[key] = value
        bins = []
        for a,b in zip(LIMITS,LIMITS[1:]):
            n = sum(histogram[a:b])
            matched = sum(i*histogram[i] for i in range(a,b))
            bins.append(dict(min_B=a,max_B=b-1,sequences=n,matched_B=matched))
        assert sum(r['matched_B'] for r in bins) == counts['matched_B']
        return dict(**counts,**cuts,frames=recorded['frames'],zstd_B=recorded['zstd_B'],bins=bins)


def wide(ptr,n,expected):
    frame = reencode(ptr,n,29)
    counter = Ledger()
    counter.observe(frame,ptr,n)
    return counter.finish(expected)


def scan_bodies(tag,f):
    path = NATIVE/tag/'api'/f['file']
    assert digest_file(path) == f['packed_sha256']
    counter = Ledger()
    # Unpack one saved frame at a time. Retain only one sample's decoded stream
    # in anonymous memory, required by the archived single-shot compressor.
    with path.open('rb') as src, mmap.mmap(-1,f['raw_B']) as mem:
        base = C.addressof(C.c_char.from_buffer(mem))
        offset = 0
        while hdr := src.read(25):
            method,size,n = struct.unpack_from('<BII',hdr,16)
            assert method==0x90 and size>9 and 0<n<=128<<20 and offset+n<=len(mem)
            frame = src.read(size-9)
            assert len(frame)==size-9
            assert z.checked(z.decompress(base+offset,n,frame,len(frame)))==n
            counter.observe(frame,base+offset,n)
            offset += n
        assert offset==len(mem) and hashlib.sha256(mem).hexdigest()==f['raw_sha256']
        actual = counter.finish(f['native'])
        return actual,wide(base,offset,f['wide'])


def scan_first(tag,e):
    src = ROOT/'processed/eab'/('openhands' if tag=='ohs21' else 'exgentic')/tag
    frozen = read(S9.parent.parent/'serializations'/(tag+'.json'))['staged_inputs_sha256']
    for name in ('requests.parquet','messages.parquet'):
        assert digest_file(src/name)==frozen[name]
    turns = load_indices(src/'requests.parquet')
    messages = load_dictionary(src/'messages.parquet')
    data = bytearray()
    for session in sorted(turns):
        seen = set()
        for ids in turns[session]:
            data.extend(b'[')
            data.extend(b','.join(messages[session][i] for i in dict.fromkeys(ids) if i not in seen))
            data.extend(b']')
            seen.update(ids)
    del turns,messages
    assert len(data)==e['elided_body_B'] and hashlib.sha256(data).hexdigest()==e['elided_sha256']
    return wide(C.addressof(C.c_char.from_buffer(data)),len(data),e['first512'])


def analyze(tag):
    assert z.version()==b'1.5.7'
    d = read(S9/'sections'/(tag+'.json'))
    e = read(S9/'projected'/(tag+'.json'))
    r = read(S9/'receipts'/(tag+'.json'))
    assert d['sample']==e['sample']==r['tag']==tag
    assert (r['codec'],r['block_mib'],r['order'],r['key'],r['state'])==('ZSTD(3, 27)',128,'real','sess','final')
    assert e['requests']==d['body_check']['bodies']
    f, = [x for x in d['layout']['api']['files'] if x['file']==d['body_check']['file']]
    assert f['raw_sha256']==e['body_sha256']
    path, = S10.glob('lane*/'+tag+'_3.json')
    old = read(path)
    assert old['body']['reset']==f['native'] and old['body']['wide']==f['wide']
    assert old['first512']==e['first512']
    original,all_wide = scan_bodies(tag,f)
    first = scan_first(tag,e)
    return dict(sample=tag,requests=e['requests'],B128=original,Wide=all_wide,First=first)


if __name__=='__main__':
    if not __debug__: raise RuntimeError('Assertions required')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('samples',nargs='+',choices=TAGS)
    parser.add_argument('--check',action='store_true')
    args=parser.parse_args()
    for sample in args.samples:
        record = analyze(sample)
        path = WORK/(sample+'.json')
        if args.check:
            assert read(path)==record
        else:
            with path.open('x') as fp:
                json.dump(record,fp,sort_keys=True,indent=2)
                fp.write('\n')
        print(sample,record['requests'],record['B128']['sequences'],flush=True)
