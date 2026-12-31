"""Small oracle regressions; no database, private inputs or cloud operations."""
from pathlib import Path
import io
import json
import sys
import tempfile
sys.path.insert(0,str(Path(__file__).resolve().parent))
import keyscope as K


class Stream:
    def __init__(self,value): self.value=io.BytesIO(value)
    def __enter__(self): return self.value
    def __exit__(self,*args): self.value.close()


class Client:
    def __init__(self,value): self.value=value
    def raw_stream(self,*args,**kwargs): return Stream(self.value)


def main():
    rows=[("public_a",1,"hello"),("public_b",2,"world")]
    expected=K.oracle_digest(rows)
    data=b"".join(K.encoded_row(*r) for r in rows)
    assert K.hash_stream(Client(data),"query",{},{} )==expected[:2]
    # Corrupt body, unchanged byte length: the old length-only oracle would pass.
    changed=[("public_a",1,"HELLO"),("public_b",2,"world")]
    bad=b"".join(K.encoded_row(*r) for r in changed)
    assert len(bad)==len(data)
    assert K.hash_stream(Client(bad),"query",{},{} )[0]!=expected[0]
    # Same bodies/count/size, wrong identities must also fail.
    wrong_ids=[("public_b",1,"hello"),("public_a",2,"world")]
    assert K.oracle_digest(wrong_ids)[1:]==expected[1:]
    assert K.oracle_digest(wrong_ids)[0]!=expected[0]
    assert K.oracle_digest(list(reversed(rows)))[0]!=expected[0]
    assert K.consume_stream(Client(data),"query",{},{} )==len(data)
    assert K.oracle_digest([])[1:]==(0,0)
    assert K.hash_stream(Client(b""),"query",{},{} )==K.oracle_digest([])[:2]
    # Ties are retained by a timestamp predicate and cannot create empty ranges.
    ts=[0.,0.,0.,2.,2.,3.,4.,4.]
    ranges=K.make_ranges(ts)
    assert len(ranges)==9
    for r in ranges:
        assert r['lo']<r['hi']
        assert any(r['lo']<=v<r['hi'] for v in ts)
        assert all((r['lo']<=a<r['hi'])==(r['lo']<=b<r['hi']) for a in ts for b in ts if a==b)
    assert all(r['lo']<=7.<r['hi'] for r in K.make_ranges([7.]*16))
    for invalid in ([],[float('nan')],[float('inf')]):
        try: K.make_ranges(invalid)
        except K.S.ControlFailure: pass
        else: raise AssertionError("invalid timestamp population accepted")
    assert K.query_hash({'a':1,'b':2})==K.query_hash({'b':2,'a':1})
    assert K.query_hash({'probe':[1,2]})!=K.query_hash({'probe':[2,1]})
    assert K.CONFIGS['B16_W24']['block_MiB']==16
    assert K.CONFIGS['B128_W27']['block_MiB']==128
    assert K.KEYS['true_ts']=='(ts, sid, turn)'
    assert 'seq' not in K.KEYS['true_ts']
    a=K.parser().parse_args(['--out','/tmp/unused','--run-id','selftest','--synthetic-preflight'])
    assert a.http_port==62623 and a.tcp_port==63523 and a.max_seconds==9720 and a.synthetic_preflight
    with tempfile.TemporaryDirectory() as d:
        p=Path(d)/'completed.csv'
        K.atomic_csv(p,[dict(cell=1,verified=1)])
        K.atomic_csv(p,[dict(cell=1,verified=1),dict(cell=2,verified=1)])
        assert len(p.read_text().splitlines())==3
        assert not p.with_name(p.name+'.tmp').exists()
    fixture=K.synthetic_window()
    assert fixture.ws.api.num_rows==512
    assert len(set(fixture.ws.api.column('ts').to_pylist()))<512
    print(json.dumps(dict(status='passed',tests=['equal-length body corruption','same-body wrong identity',
        'canonical row order','empty stream','timestamp ties/nonempty ranges','nonfinite/empty timestamp rejection',
        'deterministic query hash','immutable-key scope isolation','CLI caps/preflight','atomic checkpoint','public synthetic fixture'])))


if __name__=='__main__': main()
