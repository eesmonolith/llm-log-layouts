"""Test bounded partition streaming/canonical equality without a database."""
import hashlib
import importlib.util
from pathlib import Path

spec=importlib.util.spec_from_file_location('revalidate_partition',Path(__file__).with_name('revalidate_partition.py'))
R=importlib.util.module_from_spec(spec);spec.loader.exec_module(R)


def main():
    rows=[('b',0,1.0,2,hashlib.sha256(b'ab').hexdigest()),('a',2,3.0,7,hashlib.sha256(b'cd').hexdigest())]
    expected=[dict(sid=s,turn=t,ts=ts,tokens=n,body_sha256=bytes.fromhex(d)) for s,t,ts,n,d in rows]
    got=R.digest_records(rows)
    assert got['canonical_payload_sha256']==R.P.canonical_sha(expected)
    assert got['tokens']==9 and got['requests']==2 and got['sessions']==2
    wrong=list(rows);wrong[0]=('b',0,1.0,2,hashlib.sha256(b'xy').hexdigest())
    assert R.digest_records(wrong)['canonical_payload_sha256']!=got['canonical_payload_sha256']
    wrong=list(rows);wrong[0]=('b',0,2.0,2,rows[0][-1])
    assert R.digest_records(wrong)['canonical_payload_sha256']!=got['canonical_payload_sha256']
    try:R.digest_records(rows+rows[:1])
    except R.P.Invalid:pass
    else:raise AssertionError('duplicate identity not rejected')
    class Stream:
        def __enter__(self):return iter([rows])
        def __exit__(self,*_):pass
    class Client:
        def query_row_block_stream(self,query,parameters,settings):
            assert 'ORDER BY' not in query.upper() and 'hex(SHA256(body))' in query
            assert 'SELECT sid,turn,ts,tokens,hex' in query
            assert parameters=={'partition':'fixture'}
            assert settings['max_threads']==1 and settings['max_block_size']==64
            assert settings['max_memory_usage']==24_000_000_000
            return Stream()
    assert list(R.read_partition(Client(),'fixture','test'))==rows
    print('PASS: original canonical equality, same-length body/timestamp changes, duplicate identities, partition-only/no-sort/single-thread metadata stream')


if __name__=='__main__':main()
