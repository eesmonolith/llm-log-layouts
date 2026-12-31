"""Prepare a fresh, private copy for 21-day measurements. Never read untrusted stages."""
from pathlib import Path
import argparse,os,json,hashlib,shutil,sys,subprocess
root=Path(__file__).resolve().parents[1]
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('--work',required=True,type=Path)
parser.add_argument('--downloads',required=True,type=Path)
a=parser.parse_args()
target=a.work.resolve()
if target==root or root in target.parents:raise ValueError("Use a new directory outside the package")
if not __debug__:raise RuntimeError("Checks cannot be disabled")
os.umask(0o077)
target.mkdir(parents=True,exist_ok=False)
absolute_downloads=a.downloads.resolve()
os.chdir(target)
def call(*args):subprocess.run([sys.executable,'-IB',*map(str,args)],check=True)
# Resolve downloads relative to the caller before changing the directory.
downloads=absolute_downloads
call(root/'scripts/exgentic/check_exgentic.py','--downloads',downloads,'--workdir',target/'stage','--windows','v2r0421')
(target/'stage/processed').rename(target/'processed')
for d in ['code','artifact_pvldb/data','results/pvldb_source_oracle','results/pvldb_runpod','results/pvldb3_scale/G','results/pvldb3_scale/H']:
    shutil.copytree(root/d,target/d)
call('code/pvldb6_append/prepare.py','--work',target,'--samples','v2r0421')
pat=Path('processed/pvldb_final_exp/patterns_v2r0421.json')
pat.parent.mkdir(parents=True,exist_ok=True)
shutil.copy2('processed/pvldb_review2_storage/patterns_v2r0421.json',pat)
assert hashlib.sha256(pat.read_bytes()).hexdigest()==json.loads((root/'results/pvldb3_scale/stage.json').read_text())['patterns_sha256']
Path('processed/pvldb3_scale').mkdir()
call('code/pvldb3_scale/stage.py')
print('Staged. From your private workspace run python3 -Bu code/pvldb6_scale/replay.py')
