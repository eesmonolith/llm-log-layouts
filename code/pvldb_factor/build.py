"""One build per representation and materialization of the matched skip indexes."""
from common import *
def build(view,W,out):
    db='fact_'+view
    rows=H.run_cell(None,W,'real',view,'sess',CFG,str(out/'build.csv'),dict(layout=view,setting='B16'),DBN=db,keep=True)
    end=rows[-1]; assert end['n_sessions']==287 and end['parts']==(2 if view=='msg' else 1)
    c=H.chc()
    t,expr=COLS[view]
    begin=time.perf_counter()
    c.command(f"ALTER TABLE {db}.{t} ADD INDEX ix {expr} TYPE {IX} GRANULARITY 1")
    c.command(f"ALTER TABLE {db}.{t} MATERIALIZE INDEX ix",settings={'mutations_sync':2})
    elapsed=time.perf_counter()-begin
    b,marks=c.query(f"SELECT data_compressed_bytes,marks_bytes FROM system.data_skipping_indices WHERE database='{db}' AND name='ix'").result_rows[0]
    total,parts=c.query(f"SELECT sum(bytes_on_disk), count() FROM system.parts WHERE active AND database='{db}'").result_rows[0]
    assert b and parts==end['parts']
    emit(out/'sizes.csv',layout=view,merged_B=end['bytes'],with_index_B=total,index_B=b,mark_B=marks,parts=parts,materialization_s=elapsed)
    print('materialized',view,total,flush=True)
    c.close()
def main(name):
    p,out=init(name); check()
    assert not p.exists() and not out.exists()
    p.mkdir(mode=0o700); out.mkdir()
    H.env_json(str(out/'env.json'),dict(versions={x:metadata.version(x) for x in ['clickhouse-connect','pyarrow','numpy','psutil']},inputs=hashes(),sql={v:sql(v) for v in VIEWS},ix=IX,granule=64,settings=BASE))
    with server() as spec:
        save(out/'build_server.json',spec)
        W=H.Win(TAG,orders=('real',))
        assert W.ws.api.num_rows==7984
        for v in VIEWS:build(v,W,out)
        c=H.chc()
        for (k,i),(s,truth) in oracle().items():
            for v in VIEWS:
                for idx in [0,1]:
                    valid,(kept,total)=plans(c,v,idx,s)
                    emit(out/'plans.csv',layout=v,klass=k,lit=i,idx=idx,used=valid,kept=kept,total=total,oracle_sessions=len(truth))
        c.close()
    save(out/'ready.json',dict(rows=7984,sessions=287,inputs=hashes()))
if __name__=='__main__':main(sys.argv[1])
