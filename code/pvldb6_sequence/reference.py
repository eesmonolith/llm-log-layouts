"""Export aggregate request-stream sizes and file digests from the retained S9 parts."""
import hashlib, json, struct
from pathlib import Path

def collect(root):
    out = {}
    folder = root/'results/pvldb_mechanism/20261227/native_eight/matched'
    for path in sorted((folder/'sections').glob('*.json')):
        tag = path.stem
        d = json.loads(path.read_text())
        f, = [x for x in d['layout']['api']['files'] if x['file']==d['body_check']['file']]
        e = json.loads((folder/'projected'/path.name).read_text())
        sizes, packed = [], hashlib.sha256()
        src = root/'processed/pvldb_mechanism/20261227/private_native_eight'/tag/'api'/f['file']
        with src.open('rb') as fp:
            while env:=fp.read(25):
                kind,compressed,n=struct.unpack_from('<BII',env,16)
                assert kind==0x90 and compressed>9
                sizes.append(n)
                packed.update(fp.read(compressed-9))
        assert sum(sizes)==f['raw_B'] and f['raw_sha256']==e['body_sha256']
        assert all(n==128<<20 for n in sizes[:-1])
        out[tag] = dict(frame_lengths=sizes, frame_stream_sha256=packed.hexdigest(),
                        stream_sha256=e['body_sha256'], first_sha256=e['elided_sha256'],
                        first_bytes=e['elided_body_B'],requests=e['requests'])
    assert len(out)==8
    return out

if __name__=='__main__':
    if not __debug__: raise RuntimeError('Assertions required')
    root=Path(__file__).resolve().parents[2]
    dst=root/'results/pvldb6_sequence/REFERENCE.json'
    dst.write_text(json.dumps(collect(root),indent=2,sort_keys=True)+'\n')
