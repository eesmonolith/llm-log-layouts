"""Check the audit trail and produce aggregate tables without request or session identifiers."""
import sys, csv, json, hashlib
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(Path(__file__).resolve().parent))
from audit import TAGS, PAIRED, PINS, BASE, digest, dump

def read(p):
    return json.loads(p.read_text())

def write(p,rows):
    with p.open('x') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

def main(data,out):
    if not __debug__:raise RuntimeError()
    summary=read(data/'complete.json')
    assert len(summary['files_sha256'])==9
    for name,value in summary['files_sha256'].items():
        assert digest(data/name)==value
    assert digest(Path(__file__).with_name('audit.py'))==read(data/'env.json')['code_sha256']['audit.py']
    pins=read(PINS)['sources']
    rows,sets=[],[]
    for tag,count in TAGS.items():
        a=read(data/(tag+'.json'))
        assert a['sample']==tag and a['requests']==count
        assert a['mismatched_bytes']==a['mismatched_keys']==0
        assert a['source_stable'] and digest(PINS)==a['pin_manifest_sha256']
        oh=tag=='ohs21'
        refs=pins['openhands' if oh else 'exgentic_v2']['files']
        files=a['source_files_sha256']
        assert len(files)==(2 if oh else 9)
        assert set(files)<={x['sha256'] for x in refs}
        ledger=BASE/'serializations'/(tag+'.json')
        assert digest(ledger)==a['serialization_ledger_sha256']
        assert all(read(ledger)['staged_inputs_sha256'][k]==v for k,v in a['staged_sha256'].items())
        assert a['canonical_B']==read(ledger)['body_B_without_framing']
        rows.append({k:a[k] for k in ('sample','sessions','requests','canonical_B','renamed','mismatched_keys','mismatched_bytes')})
        if tag in PAIRED:
            assert len(a['q2'])==9
            assert tuple(x['source_hits'] for x in a['q2'] if x['vm'])==PAIRED[tag]
            for q in a['q2']:
                assert q['symmetric_difference']==0
                assert q['manifest_hits']==q['staged_message_hits']==q['source_hits']
                assert q['sessions']==a['sessions']
                sets.append(dict(sample=tag,**q))
    assert sum(a['requests'] for a in rows)==83279==summary['requests']
    assert sum(a['canonical_B'] for a in rows)==summary['canonical_B']
    assert len(sets)==summary['q2_sets']==18
    out.mkdir()
    write(out/'samples.csv',rows)
    write(out/'q2.csv',sets)
    validation=dict(source_files=11,samples=8,sessions=sum(a['sessions'] for a in rows),requests=83279,
        canonical_B=summary['canonical_B'],q2_sets=18,vm_subset=6,mismatched_keys=0,mismatched_bytes=0,
        source_q2_symmetric_difference=0,complete_sha256=digest(data/'complete.json'),verification_sha256=digest(Path(__file__)))
    dump(out/'VALIDATION.json',validation)
    print('PASS',validation['sessions'],validation['requests'],validation['canonical_B'])

if __name__=='__main__':
    path=ROOT/'results/pvldb_source_oracle'/sys.argv[1]
    main(path,path/sys.argv[2])
