"""Extract predictors on the public cohorts independently of fitted outcomes."""
import argparse
from collections import Counter
import csv, hashlib, json, os, sys
from pathlib import Path
import pyarrow as pa
pa.set_cpu_count(1)
pa.set_io_thread_count(1)
root=Path(__file__).resolve().parents[2]
os.environ['EAB_ROOT']=str(root)
sys.path.insert(0,str(root/'code'))
from pvldb_mechanism.measure_serializations import load_indices, load_dictionary

names=['v2d0224','v2d0128','v2d0503','v2d0423','v2r0125','v2r0412','v2r0421','ohs21','single_turn_replay']
def stage(name):
    base=root/'processed/eab'
    if name=='single_turn_replay':
        return base/'rev14/staged/main_v3/one_turn_negative'
    return base/('openhands' if name=='ohs21' else 'exgentic')/name
def extract(n,hashes):
    def evidence(path):
        with path.open('rb') as f:
            hashes[str(path.relative_to(root))]=hashlib.file_digest(f,'sha256').hexdigest()
        return path
    p=stage(n)
    D=load_dictionary(evidence(p/'messages.parquet'))
    Q=load_indices(evidence(p/'requests.parquet'))
    assert D.keys()==Q.keys()
    requests=sum(map(len,Q.values()))
    new=sum(map(len,D.values()))
    reused=refs=first_B=reused_B=total_B=elided_B=0
    for sid, turns in Q.items():
        lens=[len(m) for m in D[sid]]
        counts=Counter(o for row in turns for o in row)
        assert set(counts)==set(range(len(lens)))
        refs+=sum(counts.values())
        reused+=sum(c-1 for c in counts.values())
        first_B+=sum(lens)
        reused_B+=sum((c-1)*lens[o] for o,c in counts.items())
        seen=set()
        for row in turns:
            total_B+=2+sum(lens[o] for o in row)+max(0,len(row)-1)
            first=set(row)-seen
            elided_B+=2+sum(lens[o] for o in first)+max(0,len(first)-1)
            seen.update(first)
    assert refs==new+reused
    if n=='single_turn_replay':
        src=json.loads(evidence(p/'STAGE.json').read_text())
        assert requests==len(Q)==src['requests']==src['sessions']
        assert refs==new==src['messages'] and reused_B==reused==0
        assert total_B==elided_B==src['logical_request_bytes']
    else:
        src=json.loads(evidence(root/'results/pvldb_mechanism/20261227/native_eight/matched/projected'/f'{n}.json').read_text())
        assert [total_B,elided_B,new,reused,requests]==[src[k] for k in ('body_B','elided_body_B','first','repeats','requests')]
    return dict(sample=n,requests=requests,sessions=len(Q),new=new,reuse=reused,reused_B=reused_B,
                first_B=first_B,canonical_B=total_B,elided_B=elided_B)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('output',type=Path)
    dest=parser.parse_args().output
    dest.mkdir(parents=True,exist_ok=True)
    hashes={}
    data=[extract(n,hashes) for n in names]
    with (dest/'features.csv').open('x') as f:
        writer=csv.DictWriter(f,fieldnames=list(data[0]))
        writer.writeheader()
        writer.writerows(data)
    (dest/'input_hashes.json').write_text(json.dumps(hashes,indent=2)+'\n')
    print('Checked',len(names),'samples, counts and lengths')
