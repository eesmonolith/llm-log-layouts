"""Require exact logical byte parity before timing. Preserve differing physical sizes."""
from base import *
def validate(label,port):
    data=check()['data']
    out=O/label;out.mkdir()
    summary={}
    with server(port,out,1<<30) as c:
        for layout,prev in [('msg16','G'),('typ16','H')]:
            reported=O/'build'/layout
            a,b=[rows(f/'sizes.csv') for f in [reported,R.O/prev/layout]]
            for field in ('rows','table','parts'):
                assert [r[field] for r in a]==[r[field] for r in b]
            assert read(reported/'build.json')['errors']==0
            for r,old in zip(a,b):
                tbl=r['table']
                db='scale'+layout
                order='sid,ord' if tbl=='arr_msg' else 'sid,turn'
                qq=f'SELECT * FROM {db}.{tbl} ORDER BY {order}'
                props=c.query(f"SELECT rows,bytes_on_disk,data_uncompressed_bytes FROM system.parts WHERE active AND database='{db}' AND table='{tbl}'").result_rows
                assert len(props)==1 and list(props[0])==[int(r[k]) for k in ('rows','bytes','uncompressed')]
                cnt=[0,0];n=0
                R.stamp('stream',tbl)
                with c.raw_stream(qq,fmt='RowBinary',settings={'max_threads':1,'max_block_size':128,'optimize_read_in_order':1,'use_query_cache':0}) as stream:
                    for part in R.payload(data,tbl,cnt):
                        got=stream.read(len(part))
                        while len(got)<len(part):
                            extra=stream.read(len(part)-len(got))
                            assert extra
                            got+=extra
                        assert got==part,(tbl,n,len(got),len(part))
                        n+=len(part)
                    assert not stream.read(1)
                assert cnt[0]==int(r['rows'])
                summary[tbl]=dict(rows=cnt[0],RowBinary_B=n,bytes=int(r['bytes']),former_B=int(old['bytes']),uncompressed=int(r['uncompressed']),former_uncompressed=int(old['uncompressed']),exact=True)
                R.stamp('matched',tbl,cnt[0],n)
                save(out/(tbl+'.json'),summary[tbl])
    save(out/'complete.json',dict(script=sha(Path(__file__)),tables=summary))
if __name__=='__main__':validate(sys.argv[1],int(sys.argv[2]))
