"""Rebuild both B16 layouts and require complete logical parity before benchmarking."""
import argparse
import os
import platform
import shutil
import sys

if not __debug__:
    raise SystemExit("Replay requires Python assertions. Remove -O and PYTHONOPTIMIZE.")
import base as b
sys.path.insert(0,str(b.D))
import oracle
import report
import source
import stream
for module in (oracle,report,source,stream):
    assert b.Path(module.__file__).resolve().parent==b.D

REFERENCE = {'typ16': ('H', [('arr_typ', 206915)]),
             'msg16': ('G', [('arr_msg', 914671), ('arr_req', 206915)])}


def inputs():
    obj = b.check()
    stage = b.read(b.R.O/'stage.json')
    assert stage['source_revision']=='ccd4c607cb708b4bb9e043bdc63a9013df35a9bc'
    assert stage['days']==21 and stage['messages']==914671
    assert len(stage['stage_sha256'])==9
    assert b.R.digest(stage['source_sha256'])=='80093c1b1f9ea5f3533a802a05b8070e429efaa86402947e7755fa9f70436834'
    assert [b.sha(p) for p in sorted((b.R.SRC/'data/train').glob('*.parquet'))]==stage['source_sha256']
    assert b.R.digest(obj['probes'])==stage['probes']=='7df707c8608ad02037bc675e01718de8945cb4cb01f3e0faf8393b59e8b97273'
    assert len(obj['data'])==9078 and len(obj['probes'])==30
    assert [sum(x[k] for x in obj['data']) for k in (5,6,7)]==[914671,206915,29996366328]
    for name,(letter,expected) in REFERENCE.items():
        ref = b.rows(b.R.O/letter/name/'sizes.csv')
        assert [(r['table'],int(r['rows'])) for r in ref]==expected
        assert all(r['parts']=='1' and r['cell']==name for r in ref)
    return obj['data']


def compare(folder):
    sizes = {}
    for name,(letter,expected) in REFERENCE.items():
        assert b.read(folder/name/'build.json')['errors']==0
        current = b.rows(folder/name/'sizes.csv')
        former = b.rows(b.R.O/letter/name/'sizes.csv')
        assert [(r['table'],int(r['rows'])) for r in current]==expected
        assert all(r['parts']=='1' and r['cell']==name for r in current)
        for row,old in zip(current,former):
            sizes[row['table']] = {k:int(row[k])-int(old[k]) for k in ('bytes','uncompressed')}
    return sizes


def rebuild(data):
    folder = b.O/'build'
    folder.mkdir()
    paths = [b.D/f for f in ('base.py','replay.py','stream.py','source.py','oracle.py','timing.py')]
    paths += [b.SRC/'run.py',b.SRC/'stage.py',b.ROOT/'code/eab_rev10/common10.py',
              b.ROOT/'code/pvldb_final_exp/typed.py',b.R.O/'stage.json']
    paths += [b.R.O/letter/name/'sizes.csv' for name,(letter,_) in REFERENCE.items()]
    versions = {k:b.R.metadata.version(k) for k in ('clickhouse-connect','zstandard','pyarrow','psutil')}
    b.save(folder/'protocol.json',dict(input_order='session',sort='session',scope=b.R.SETTINGS[16],
        host=platform.platform(),cpus=os.cpu_count(),memory=b.psutil.virtual_memory().total,
        python=sys.version,versions=versions,sha256={str(k.relative_to(b.ROOT)):b.sha(k) for k in paths},
        insert=b.R.INS))
    with b.server(19682,folder,3<<30) as client:
        for name in REFERENCE:
            assert shutil.disk_usage(b.ROOT).free>int(2.3*2**30)
            out = folder/name
            out.mkdir()
            b.R.build(client,name,data,out)
    b.save(folder/'physical_deltas.json',compare(folder))


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument('--check',action='store_true',help='Audit a completed run without starting ClickHouse')
    verify = args.parse_args().check
    if verify:
        inputs()
        print("Physical byte differences by table",compare(b.O/'build'))
        report.main(check=True)
        return
    if sys.platform!='darwin' or not shutil.which('clickhouse'):
        raise SystemExit('The part-page fixture requires macOS and clickhouse on PATH.')
    if b.P.exists() or b.O.exists():
        raise SystemExit('Use a clean workspace. Preserve any existing processed/ and results/ run.')
    import timing
    for port in (19682,19684,19686):
        b.guards(port,3<<30)
    data = inputs()
    b.P.mkdir(parents=True)
    b.O.mkdir(parents=True)
    rebuild(data)
    oracle.main()
    stream.validate('stream',19684)
    source.main()
    timing.main('timed',19686)
    report.main()
    report.main(check=True)


if __name__=='__main__':
    main()
