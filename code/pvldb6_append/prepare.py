"""Fill omitted API tables and regenerate the two private literal sets after staging."""
import argparse,hashlib,json,os,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
sys.path[:0]=[str(HERE),str(HERE.parent),str(HERE.parent/'pvldb_review2_storage')]
from run import ROOT,TAGS,sha
def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--work',type=Path,required=True)
    parser.add_argument('--samples',nargs='+',choices=TAGS,default=TAGS)
    args=parser.parse_args()
    if not __debug__:raise ValueError('Assertions must be enabled')
    work=args.work.resolve()
    os.environ['EAB_ROOT']=str(work)
    os.environ['EAB_DATA']=str(work/'data')
    from eab.stage import materialize_api
    from literals import select,DIRS
    for tag in args.samples:
        ref=json.loads((ROOT/'results/pvldb_source_oracle/20261227'/(tag+'.json')).read_text())
        d=work/'processed/eab'/('openhands' if tag=='ohs21' else 'exgentic')/tag
        if not (d/'requests.parquet').is_file(): raise FileNotFoundError(tag)
        materialize_api(str(d))
        if 'patterns' in ref:
            p=work/'processed/pvldb_review2_storage'/('patterns_'+tag+'.json')
            p.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
            if not p.exists():
                DIRS[tag]=str(d)
                data=json.dumps(select(tag),indent=1).encode()
                assert hashlib.sha256(data).hexdigest()==ref['patterns']['mac_file_sha256']
                with os.fdopen(os.open(p,os.O_CREAT|os.O_WRONLY|os.O_EXCL,0o600),'wb') as f:f.write(data)
            assert sha(p)==ref['patterns']['mac_file_sha256']
        print(tag,'stage ready')
if __name__=='__main__':main()
