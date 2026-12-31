"""Verify the post-space-recovery measurements and their previous failure record."""
import csv, hashlib, json
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/'results/pvldb_duck_cause'
OUT=BASE/sys.argv[1]
W7=ROOT/'results/pvldb_final_exp/raw/w7_bytes.csv'
NEW=('oh_pq19_new','oh_zstd_new','oh_native_reqcp')
def read(path):
    return json.loads(path.read_text())
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
assert not sys.flags.optimize
reference=read(BASE/'oh_pq_z3/environment.json')
gates=[]
for name in NEW:
    d=BASE/name
    status=read(BASE/(name+'.guard.json'))
    assert not status['guarded'] and status['exit']==0
    assert status['min_available_B']>=1<<30 and status['max_disk_B']<2.42*(1<<30)
    status.pop('samples')
    assert 'cells' in read(d/'complete.json')
    env=read(d/'environment.json')
    for key in ('code_sha256','input_sha256','query_threads','query_memory','targets',
                'timed_rounds','warm_rounds','runs','seed','python','duckdb','pyarrow','os'):
        assert env[key]==reference[key],key
    if name!='oh_pq19_new':
        checks=read(d/'build_check.json')
        assert all(checks['matched'].values())
        assert checks['history_sha256']==digest(W7)
        assert checks['checkpoint_thresholds']==(['1 byte']*4 if name=='oh_zstd_new' else ['16.0 MiB','1 byte','16.0 MiB','16.0 MiB'])
        for f,h in checks['code'].items():
            assert digest(Path(__file__).parent/f)==h
    gates.append(status)
current=read(OUT/'checks.json')
assert current['omissions']==[] and current['matched_conditions']==12 and current['matched_http_conditions']==6
assert current['physical_tables']==36 and current['same_byte_counts']==36
assert current['verified_retrievals']==7200 and current['turn_controls']==1800
assert read(OUT/'dual_checks.json')['oracle_timed']==1350
historical={'oh_native_new.log':'AssertionError', 'oh_pq_z19.log':'Insufficient free scratch space','oh_native_zstd.log':'No space left on device'}
assert all(reason in (BASE/f).read_text() for f,reason in historical.items())
details={'monitor':gates,'excluded_attempts_sha256':{f:digest(BASE/f) for f in historical},
         'previous_nine':digest(BASE/'report/checks.json'),'audit_sha256':digest(Path(__file__)),
         'complete':True}
(OUT/'continuation.json').write_text(json.dumps(details,indent=2)+'\n')
print('All conditions and retries verified')
