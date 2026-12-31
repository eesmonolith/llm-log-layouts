"""Large-block storage build with one contiguous Arrow record batch per insert."""
from pathlib import Path
import sys
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import run

class Contiguous(run.Client):
    def insert(self,name,t):
        super().insert(name,t.combine_chunks())

if __name__=='__main__':
    if '--blocks' in sys.argv:raise ValueError('This runner uses B128 only')
    run.Server.config=run.Server.config.replace('17179869184',str(21<<30))
    run.Client=Contiguous
    sys.argv+=['--blocks','128']
    run.main()
    run.logjson(run.WORK/'results/pvldb6_append'/sys.argv[1]/'b128.json',
                dict(server_cap_B=21<<30,merge_input='contiguous',wrapper_sha256=run.sha(Path(__file__))))
