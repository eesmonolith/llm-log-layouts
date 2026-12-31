"""Build independent B16 tables for each nested subset of the S15 stage."""
from pathlib import Path
import sys, random, os, time, platform, subprocess, shutil
if not __debug__: raise RuntimeError('Assertions required')
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'code/pvldb10_scale'))
import paired as A
from paired import B,R,T,GIB
P = ROOT/'processed/pvldb31_size'
O = ROOT/'results/pvldb31_size'
SEED = 20261231
LEVELS = (3,10,30)
ORDER = (3,10,30,30,10,3)

def inputs():
    stage = B.check()
    probes = stage['probes']
    pinned = {sid for sid,_ in probes}
    assert len(pinned)==len(probes)==30
    pool = [r for r in stage['data'] if r[0] not in pinned]
    chosen = [r for r in stage['data'] if r[0] in pinned]
    random.Random(SEED).shuffle(pool)
    total = sum(r[7] for r in chosen)
    levels = {}
    for n in LEVELS:
        while pool and total < n*10**9:
            cell = pool.pop()
            chosen.append(cell)
            total += cell[7]
        levels[n] = sorted(chosen)
    assert levels[30]==stage['data']
    return levels, probes

def stats(n, data):
    return dict(target_GB=n, sessions=len(data), requests=sum(x[6] for x in data),
                canonical_B=sum(x[7] for x in data), messages=sum(x[5] for x in data),
                C1_sessions=sum(x[8][0] for x in data))

def slot(n):
    B.P = A.P = T.P = P/str(n)

# Same DDL, RowBinary streams and merge schedule as S15, with subset-specific counts.
def load(c,n,rows,key,out):
    view,cf=R.cfg(key)
    db='scale'+key
    c.command('CREATE DATABASE '+db)
    tables=B.H.make_tables(c,view,'sess',cf,DBN=db)
    for table in tables:
        assert shutil.disk_usage(P).free>5*GIB
        R.stamp(n,table,'loading')
        c.command(f'ALTER TABLE {db}.{table} MODIFY SETTING min_bytes_for_wide_part=2147483648, parts_to_delay_insert=2000, parts_to_throw_insert=3000')
        c.command(f'SYSTEM STOP MERGES {db}.{table}')
        counts=[0,0]
        c.raw_insert(db+'.'+table,insert_block=R.payload(rows,table,counts),settings=R.INS,fmt='RowBinary')
        assert counts[0]==sum(r[5 if table=='arr_msg' else 6] for r in rows)
        c.command(f'ALTER TABLE {db}.{table} RESET SETTING min_bytes_for_wide_part,parts_to_delay_insert,parts_to_throw_insert')
        c.command(f'SYSTEM START MERGES {db}.{table}')
        for _ in range(5):
            c.command(f'OPTIMIZE TABLE {db}.{table} FINAL',settings={'mutations_sync':2})
            parts=c.query(f"SELECT count(),sum(rows),sum(bytes_on_disk),sum(data_uncompressed_bytes) FROM system.parts WHERE database='{db}' AND table='{table}' AND active").result_rows[0]
            if parts[0]==1: break
            time.sleep(2)
        assert list(parts[:2])==[1, counts[0]]
        assert c.command(f'SELECT uniqExact(sid) FROM {db}.{table}')==len(rows)
        R.record(out/'parts.csv',dict(target_GB=n,table=table,rows=parts[1],active_parts=parts[0],disk_B=parts[2],uncompressed_B=parts[3]))
    c.command('SYSTEM FLUSH LOGS')
    assert c.command(f"SELECT count() FROM system.part_log WHERE database='{db}' AND error!=0")==0

if __name__=='__main__':
    P.mkdir(parents=True,exist_ok=True)
    O.mkdir(parents=True,exist_ok=True)
    assert not list(O.iterdir()) and not any((P/str(n)).exists() for n in LEVELS)
    data,_ = inputs()
    B.save(O/'design.json',dict(
        stage_sha256=B.sha(R.O/'stage.json'), script_sha256=B.sha(Path(__file__)),
        levels=list(LEVELS), sessions_seed=SEED, target_shuffle_seed=A.SEED,
        subset_rule='pin 30 probe sessions, shuffle the rest then pop until reaching target bytes or exhaustion, sort by session',
        scope=R.SETTINGS[16], insert=R.INS, query=R.QUERY, cache=T.CFG,
        timing_order=list(ORDER), paired_warmups_per_visit=2, paired_rounds_per_visit=6, layout_orders=['tm','mt']*4,
        search='C1', retrieval_probes=30, server_GiB=13, merge_threads=1,
        clickhouse='26.10.2.103', python=platform.python_version(),
        host=platform.platform(), memory_B=B.psutil.virtual_memory().total, logical_cpus=os.cpu_count(),
        cpu=subprocess.check_output(['sysctl','-n','machdep.cpu.brand_string'],text=True).strip(),
        versions={k:R.metadata.version(k) for k in ['clickhouse-connect','zstandard','psutil','pyarrow']}))
    for i,n in enumerate(LEVELS):
        slot(n)
        R.record(O/'input.csv',stats(n,data[n]))
        with B.server(19950+2*i,B.P/'build',5*GIB) as c:
            for key in ['typ16','msg16']:
                load(c,n,data[n],key,O)
        R.stamp('merged',n)
    B.save(O/'built.json',{k:B.sha(O/k) for k in ['input.csv','parts.csv','design.json']})
