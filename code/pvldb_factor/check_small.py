"""16 KiB ngram Bloom sensitivity. Retain the original 256 KiB index on disk, disable it in EXPLAIN."""
from common import *
def main(name,label):
    p,base=init(name)
    assert (base/label/'querylog.csv').exists() and (base/'ready.json').exists()
    H.HTTP,H.TCP=19278,19279
    check()
    out=base/'small'
    out.mkdir()
    H.RES=str(out)
    H.env_json(str(out/'env.json'),dict(driver_sha256=sha(__file__),ix='ngrambf_v1(4,16384,3,0)'))
    patterns=oracle()
    with server() as spec:
        c=H.chc()
        for v in VIEWS:
            db='fact_'+v;t,col=COLS[v]
            total=lambda: c.command(f"SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database='{db}'")
            before=total()
            c.command(f'ALTER TABLE {db}.{t} ADD INDEX small_ix {col} TYPE ngrambf_v1(4,16384,3,0) GRANULARITY 1')
            c.command(f'ALTER TABLE {db}.{t} MATERIALIZE INDEX small_ix',settings={'mutations_sync':2})
            after=total()
            b,marks=c.query(f"SELECT data_compressed_bytes, marks_bytes FROM system.data_skipping_indices WHERE database='{db}' AND name='small_ix'").result_rows[0]
            assert b and after>before
            emit(out/'sizes.csv',layout=v,large_only_B=before,both_B=after,increment_B=after-before,index_B=b,mark_B=marks)
            for (k,i),(s,truth) in patterns.items():
                st=dict(cfg(1),ignore_data_skipping_indices='ix',force_data_skipping_indices='small_ix',use_skip_indexes_on_data_read=0)
                plan='\n'.join(r[0] for r in c.query('EXPLAIN indexes=1 '+sql(v),parameters={'p':s},settings=st).result_rows)
                assert 'Name: small_ix' in plan and 'Name: ix' not in plan
                kept,num=re.findall(r'Granules: ([0-9]+)/([0-9]+)',plan)[-1]
                emit(out/'plans.csv',layout=v,klass=k,lit=i,kept=kept,total=num,oracle_sessions=len(truth))
        c.close()
if __name__=='__main__':main(*sys.argv[1:])
