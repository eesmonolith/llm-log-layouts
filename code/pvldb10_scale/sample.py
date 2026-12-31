"""Record the ClickHouse watchdog and server RSS separately during the paired run."""
from build import P,O,B
import time, csv, argparse

parser=argparse.ArgumentParser()
parser.add_argument('--attach', action='store_true')
parser.add_argument('--continue-run',action='store_true')
args=parser.parse_args()
name='continuation' if args.continue_run else 'paired'
if not args.attach:
    assert not (O/name).exists()
    while not (O/name/'runtime.json').exists():
        time.sleep(0.5)
main=B.psutil.Process(int((P/'server/server.pid').read_text()))
assert main.name()=='clickhouse'
with (O/('rss_continuation.csv' if args.continue_run else 'rss.csv')).open('x') as out:
    w=csv.writer(out,lineterminator='\n')
    w.writerow(['clock_ns','watchdog_B','server_B'])
    while main.is_running():
        try:
            children=[x for x in main.children() if x.name()=='clickhouse']
            if not children:break
            assert len(children)==1
            rss=children[0].memory_info().rss
            w.writerow([time.perf_counter_ns(),main.memory_info().rss,rss])
            out.flush()
            time.sleep(0.5)
        except B.psutil.NoSuchProcess:break
