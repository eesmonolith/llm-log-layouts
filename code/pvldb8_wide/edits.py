"""Jan 25 forced-Wide edit comparison. Reuse S21 payloads and S20 correctness checks."""
from pathlib import Path
import sys,argparse,time,struct,json,platform,tempfile
from contextlib import closing
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(HERE.parent/'pvldb7_edits'))
import sweep
from sweep import run,Contiguous,ch,pa
ch.HTTP,ch.TCP=18947,19947
WIDE='min_bytes_for_wide_part=0,min_rows_for_wide_part=0'
TAG='v2r0125'
class WideClient(Contiguous):
    full=False
    def execute(self,sql,payload=b''):
        if sql.startswith('CREATE TABLE '):
            if self.full or sql.split()[2] not in ['req_idx','tips']:
                sql+=','+WIDE
            self.last=sql
        return super().execute(sql,payload)

def frames(p):
    original=[];stored=[]
    with p.open('rb') as f:
        while h:=f.read(25):
            codec,total,n=struct.unpack_from('<BII',h,16)
            assert total>=9 and n>0 and codec==0x90
            original.append(n);stored.append(total+16)
            f.seek(total-9,1)
        assert f.tell()==sum(stored)==p.stat().st_size
    return {'original_B':original,'stored_B':stored,'sha256':run.sha(p)}

def receipt(c,table,part):
    part.update(ddl=c.last)
    q,=c.rows("SELECT path FROM system.parts WHERE active AND database=currentDatabase() AND table='"+table+"'")
    base=Path(q['path']).resolve()
    assert base.is_relative_to(ch.SCRATCH)
    for k in ['api','msg_local','nodes']:
        if table==k:
            part['payload']=frames(max(base.glob('*.bin'),key=lambda p:p.stat().st_size))
    assert part['part_type']==('Compact' if table in ['req_idx','tips'] and not c.full else 'Wide')
    return part

def load(c,table,mb,stream):
    return receipt(c,table,original(c,table,mb,stream))
original=run.load
run.load=load

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--work',type=Path,default=ROOT)
    p.add_argument('--rates',type=float,nargs='+',default=[0,4,5,6,7,8,9,10,.1,1,2,3,25,50,75,100])
    a=p.parse_args()
    assert __debug__
    pa.set_cpu_count(1)
    root=a.work/'results/pvldb8_wide'
    out=root/'cells';out.mkdir(exist_ok=True,parents=True)
    scratch=a.work/'processed/pvldb8_wide'
    scratch.mkdir(exist_ok=True,parents=True)
    data=sweep.stage_data(a.work,TAG)
    assert (len(data[4]),data[5])==(40630,42649)
    for rate in a.rates:
        for seed in (sweep.SEEDS if rate else sweep.SEEDS[:1]):
            for width in ([1,32] if rate else [0]):
                target=out/f'{TAG}_{seed}_{rate:03g}_{width}.json'
                if target.exists():
                    assert json.loads(target.read_text())['runner']==run.sha(Path(__file__))
                    continue
                with tempfile.TemporaryDirectory(dir=scratch) as d:
                    ch.SCRATCH=Path(d).resolve()
                    with run.Server(ch.SCRATCH,ch.SCRATCH,1,64),closing(WideClient()) as c:
                        ver=c.rows('SELECT version() AS v')[0]['v']
                        assert ver=='26.10.2.103'
                        t=time.time()
                        x=sweep.cell(c,data,seed,width,rate)
                        x.update(version=ver,tag=TAG,python=platform.python_version(),arrow=pa.__version__,
                            platform=platform.system()+'-'+platform.machine(),runner=run.sha(Path(__file__)),
                            source=run.sha(Path(sweep.__file__)),started=time.strftime('%FT%TZ',time.gmtime(t)))
                        run.logjson(target,x)
                        print(rate,width,seed,x['request_B'],x['message_B'],round(x['saved_pct'],3),flush=True)
                        run.release()
if __name__=='__main__':main()
