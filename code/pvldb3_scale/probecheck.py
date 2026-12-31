"""Re-read the 30 all-days targets from source, before assigning ordinals."""
from stage import *
import pyarrow.parquet as pq,pyarrow as pa,pyarrow.compute as pc
import types
def check():
    source=sorted((SRC/'data/train').glob('*.parquet'))
    ref=json.loads((O/'stage.json').read_text())
    assert [sha(f) for f in source]==ref['source_sha256'] and sha(S/'index.json')==ref['index']
    index=json.loads((S/'index.json').read_text())
    probes=dict(index['probes']); assert len(probes)==30
    target=pa.array(list(probes))
    mapping={r[0]:r for r in index['data'] if r[0] in probes}
    ctor=pq.ParquetFile
    class Selected:
        def __init__(self,f):
            self.reader=ctor(f)
            self.indices=[]
            for n in range(self.reader.num_row_groups):
                vals=self.reader.read_row_group(n,columns=['session_id']).column(0)
                mask=pc.is_in(vals,value_set=target)
                if pc.any(mask).as_py():self.indices.append((n,mask))
            self.metadata=types.SimpleNamespace(num_row_groups=len(self.indices))
        def read_row_group(self,i,columns):
            n,mask=self.indices[i]
            return self.reader.read_row_group(n,columns=columns).filter(mask)
    pq.ParquetFile=Selected
    seen=set()
    total=0
    for s in EX.load_exgentic(str(SRC),'all','v2'):
        sid=s['sid'];assert sid not in seen
        j=probes[sid]
        before=canonical_request_bytes(s['requests'][j])
        mj,_,_,meta=load(mapping[sid])
        assert before==b'['+b','.join(mj[k] for k in meta[j][2])+b']'
        seen.add(sid);total+=len(before)
    assert seen==set(probes)
    dump(O/'probecheck.json',dict(verified=len(seen),bytes_checked=total,probe_hash=ref['probes'],stage=sha(O/'stage.json'),script=sha(P(__file__))))
    print('Source target verification',len(seen),total)
if __name__=='__main__':check()
