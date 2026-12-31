"""Read a stopped build's query_log from a private clone. No SQL, keys or content in outputs."""
from pathlib import Path
import tempfile,subprocess,shutil,sys,hashlib,json,statistics,csv,os
D=Path(__file__).resolve().parents[2]
S=D/'processed/pvldb3_scale'
O=D/'results/pvldb3_scale'
FIELDS=['query_duration_ms','read_rows','read_bytes','result_rows','result_bytes','memory_usage']
EVENTS=['ReadCompressedBytes','CompressedReadBufferBytes','CompressedReadBufferBlocks','SelectedMarks','UserTimeMicroseconds','SystemTimeMicroseconds']
def extract(label,name):
    x=(S/label/'data')
    src=x/'data/system/query_log'
    log=src.resolve()
    assert log.is_relative_to(x)
    ddl=(x/'metadata/system/query_log.sql').read_text()
    assert ddl.startswith('ATTACH TABLE _')
    ddl=ddl.replace('ATTACH TABLE _','ATTACH TABLE default.tbl',1)
    fields=','.join(FIELDS+[f"ProfileEvents['{k}']" for k in EVENTS])
    sql=f"""{ddl};
        SELECT {fields} FROM default.tbl WHERE type='QueryFinish' AND query_kind='Select'
        AND log_comment IN ('scale','scale_typ') AND positionCaseInsensitive(query,'scale{name}.')>0
        ORDER BY query_start_time_microseconds FORMAT TabSeparated"""
    with tempfile.TemporaryDirectory(dir=S) as d:
        shutil.copytree(log, Path(d)/log.relative_to(x))
        p=subprocess.run(['clickhouse','local','--path',d,'--multiquery'],input=sql,text=True,capture_output=True)
        assert p.returncode==0,p.stderr[:120]
    lines=[list(map(int,line.split('\t'))) for line in p.stdout.strip().splitlines()]
    width=2 if name.startswith('msg') else 1
    assert len(lines)==width*120,(name,len(lines))
    totals=[]
    obs=list(csv.DictReader((O/label/name/'obs.csv').open()))
    for k in range(120):
        subset=lines[width*k:width*(k+1)]
        assert subset[0][3]==1 and obs[k]['operation']=='q1'
        dt=sum(y[0] for y in subset)
        assert dt<=float(obs[k]['ms'])+5,(dt,float(obs[k]['ms']))
        rows={f:(max(a) if f=='memory_usage' else sum(a)) for f,a in zip(FIELDS+EVENTS,zip(*subset))}
        totals.append(dict(cell=name,rep=obs[k]['rep'],probe=obs[k]['probe'],ms=obs[k]['ms'],**rows))
    target=O/label/name/'q1_diagnostics.csv'
    with target.open('x',newline='') as f:
        w=csv.DictWriter(f,totals[0]);w.writeheader();w.writerows(totals)
    print(name,{f:round(statistics.fmean(float(r[f]) for r in totals[30:]),1) for f in totals[0] if f not in ['cell','probe','rep']})
if __name__=='__main__':
    os.umask(0o077)
    for item in sys.argv[1:]:
        extract(*item.split('/'))
