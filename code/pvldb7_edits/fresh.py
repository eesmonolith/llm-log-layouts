"""Run each paired storage measurement in a new local server. Resume verified cells."""
import sys,time,tempfile,platform,argparse
from pathlib import Path
from contextlib import closing
sys.path.insert(0,str(Path(__file__).resolve().parent))
from sweep import ch,run,Contiguous,pa,stage_data,cell,TAGS,ROOT,SEEDS
import sweep,json

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--work',type=Path,default=ROOT)
    parser.add_argument('--tags',nargs='+',choices=TAGS,default=TAGS)
    parser.add_argument('--rates',nargs='+',type=int,required=True)
    parser.add_argument('--seeds',nargs='+',type=int,choices=SEEDS,default=SEEDS[:1])
    args=parser.parse_args()
    if not __debug__:raise RuntimeError('Enable assertions')
    assert all(0<=n<=100 for n in args.rates)
    out=args.work/'results/pvldb7_edits/cells'
    out.mkdir(parents=True,exist_ok=True)
    scratch=args.work/'processed/pvldb7_edits'
    scratch.mkdir(exist_ok=True,parents=True)
    pa.set_cpu_count(1)
    for tag in args.tags:
        data=stage_data(args.work,tag)
        for seed in args.seeds:
            for rate in args.rates:
                for width in ([1,32] if rate else [0]):
                    if rate==0 and seed!=SEEDS[0]: continue
                    dst=out/f'{tag}_{seed}_{rate:03}_{width}.json'
                    if dst.exists():
                        assert json.loads(dst.read_text())['runner']==run.sha(Path(sweep.__file__))
                        continue
                    start=time.time()
                    print(tag,seed,rate,width,flush=True)
                    with tempfile.TemporaryDirectory(dir=scratch) as d:
                        ch.SCRATCH=Path(d).resolve()
                        with run.Server(ch.SCRATCH,ch.SCRATCH,1,64),closing(Contiguous()) as c:
                            ver=c.rows('SELECT version() AS v')[0]['v']
                            assert ver=='26.10.2.103'
                            row=cell(c,data,seed,width,rate)
                    row.update(tag=tag,version=ver,python=platform.python_version(),arrow=pa.__version__,
                        platform=platform.system()+'-'+platform.machine(),runner=run.sha(Path(sweep.__file__)),
                        wrapper=run.sha(Path(__file__)),started=time.strftime('%FT%TZ',time.gmtime(start)))
                    run.logjson(dst,row)
                    print('verified',row['message_rows'],round(row['saved_pct'],3),round(time.time()-start,2),flush=True)
                    run.release()
if __name__=='__main__':main()
