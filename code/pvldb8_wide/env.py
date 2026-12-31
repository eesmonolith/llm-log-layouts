"""Write aggregate environment and interrupted-attempt counts from private logs."""
from pathlib import Path
import sys, subprocess,platform,json
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from check import ROOT,digest
import numpy,pyarrow
def output(*a):return subprocess.check_output(a,text=True).strip()
logs=ROOT/'processed/pvldb8_wide'
out=ROOT/'results/pvldb8_wide'
assert len(list((out/'builds').glob('*.json')))==28
def count(files):
    return sum(p.read_text().count("RuntimeError: ClickHouse HTTP 500 code 241") for p in files)
env=dict(host=platform.system(),machine=platform.machine(),macOS=platform.mac_ver()[0],cpu=output('sysctl','-n','machdep.cpu.brand_string'),
    memory_B=int(output('sysctl','-n','hw.memsize')),cores=int(output('sysctl','-n','hw.ncpu')),
    python=platform.python_version(),arrow=pyarrow.__version__,numpy=numpy.__version__,zstd='1.5.7',clickhouse='26.10.2.103',
    server_memory_limit_B=21<<30,edits_code241=count([logs/'second.log',*logs.glob('retry*.log')]),
    builds_code241=count(logs.glob('main*.log')),recovery='Fresh server, same script and inputs. Interrupted attempts excluded. All cells subsequently verified.',
    preliminary_instrumentation_failures=1,preliminary_cause='Payload path lookup failed before recording a cell. Wide filenames need not match column names.',
    scripts={p.name:digest(p) for p in HERE.glob('*.py')})
with (out/'env.json').open('x') as f:json.dump(env,f,indent=2,sort_keys=True);f.write('\n')
