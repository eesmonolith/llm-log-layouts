"""Collection-only recovery fixtures; no server, download or benchmark.

Exercises the real frozen summary/observation scripts on a synthetic complete
grid, then verifies that prior-phase and numerical-corruption failures cannot
become a recovery PASS. Fixture values are not experimental results.
"""
import csv
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace

sys.dont_write_bytecode=True
spec=importlib.util.spec_from_file_location('collector',Path(__file__).with_name('public_reproduction.py'))
C=importlib.util.module_from_spec(spec);spec.loader.exec_module(C)


def write(path,records):
    with path.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(records[0]));w.writeheader();w.writerows(records)


def jsonwrite(path,value):path.write_text(json.dumps(value))


def run(argv,log,deadline,checkpoint,env=None):
    if Path(argv[3]).name not in ('practical_summary.py','audit_representative_run.py'):
        raise AssertionError('Collection-only path attempted another executable')
    with log.open('w') as f:subprocess.run(argv,stdout=f,stderr=subprocess.STDOUT,check=True)


C.command=run  # Portable subprocess wait only; both actual derivation scripts execute.
with tempfile.TemporaryDirectory() as temporary:
    root=Path(temporary);package=root/'package';package.mkdir()
    for rel in ('scripts/representative_public.py','code/eab_rev13/public_reproduction.py'):
        p=package/rel;p.parent.mkdir(parents=True,exist_ok=True);p.write_text('# fixture identity\n')
    for src,rel in ((Path(__file__).parent.parent/'eab_rev11/practical_summary.py','code/eab_rev11/practical_summary.py'),
                    (Path(__file__).with_name('audit_representative_run.py'),'code/eab_rev13/audit_representative_run.py')):
        p=package/rel;p.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(src,p)
    entries=[dict(file=p.relative_to(package).as_posix(),sha256=C.sha(p)) for p in package.rglob('*') if p.is_file()]
    jsonwrite(package/'PACKAGE_MANIFEST.json',entries)
    jsonwrite(package/'BUILD_AUDIT.json',dict(status='passed',forbidden_result_provenance=0))
    fingerprint=C.sha(package/'PACKAGE_MANIFEST.json')
    profile='representative_portable_q2';preset=dict(max_block_size=32,preferred_block_size_bytes=1048576,max_threads=1,log_query_settings=1)
    work=root/'work';practical=work/'results/representative/practical';practical.mkdir(parents=True)
    cells=[dict(tag='ohs21',view=v,scope=s,verified=1) for v in ('req','msg') for s in ('default','B16_W24','tableB128_W27')]
    args=dict(run_id='fixture',tags='ohs21',views='req,msg',configs='default,B16_W24,tableB128_W27',probes=50,cold_probes=20,reps=5,threads='1,32',episodes=3,episode_seconds=15,q2_profile=profile)
    inner_manifest=dict(root=str(work),arguments=args,q2_profile=profile,q2_query_settings=preset)
    jsonwrite(practical/'manifest.json',inner_manifest)
    jsonwrite(practical/'SUCCESS.json',dict(completed_cells=6));jsonwrite(practical/'env.json',dict(fixture=True))
    queries=[];observations=[];episodes=[];episode_observations=[];controls=[];cache=[]
    for cell in cells:
        for q in ('q1','q2_rare','q2_medium','q2_common'):
            for mode in ('warm','cold'):
                probes=50 if q=='q1' and mode=='warm' else 20 if q=='q1' else 1
                queries.append(dict(**cell,query=q,mode=mode,n=probes*5,p50_ms=1,p95_ms=1))
                observations.extend(dict(**cell,query=q,mode=mode,probe_index=p,repetition=r,wall_ms=1) for p in range(probes) for r in range(5))
                if mode=='cold':cache.extend(dict(**cell,trial=f'{q}_cold_{p}_{r}',os_dropped=1,ch_dropped='MARK|UNCOMPRESSED|PRIMARY INDEX') for p in range(probes) for r in range(5))
                if q.startswith('q2_'):
                    calls=7 if mode=='warm' else 6
                    controls.append(dict(**cell,query=q,mode=mode,q2_profile=profile,**preset,
                        expected_sql_calls=calls,actual_sql_calls=calls,matching_settings_calls=calls))
        for threads in (1,32):
            for episode in range(3):
                episodes.append(dict(**cell,threads=threads,episode=episode,errors=0,hwm_reset_verified=1,server_pid=10000+len(episodes),ops=1,
                    ops_per_s=1,p50_ms=1,p95_ms=1,sampled_peak_rss_B=1,kernel_hwm_B=1,idle_rss_B=1,query_mem_max_B=1))
                episode_observations.append(dict(**cell,threads=threads,episode=episode,observation=0,wall_ms=1))
    for name,records in [('tables',cells),('completed',cells),('queries',queries),('observations',observations),
                         ('concurrent',episodes),('concurrent_observations',episode_observations),
                         ('cache_control',cache),('q2_settings_control',controls),
                         ('actual_q2_settings',[dict(**c,q2_profile=profile,**preset) for c in cells])]:write(practical/(name+'.csv'),records)
    jsonwrite(work/'SOURCE.json',dict(fixture=True))
    (work/'results/representative/table.csv').write_text('fixture\n')
    jsonwrite(work/'SUCCESS.json',dict(status='passed',profile=profile,verified_cells=6,staged_sessions=300,staged_requests=8475,
        clean_pinned_download=True,package_manifest_sha256=fingerprint,runner_sha256=C.sha(package/'scripts/representative_public.py'),
        performance_claims_allowed=False,original_frozen_profile_reproduced=False))
    prior=root/'failed_outer.json'
    failed=dict(state='failed',stage='collect_aggregates',error_type='FileNotFoundError',run_id='fixture',profile=profile,
                package_manifest_sha256=fingerprint,outer_wrapper_sha256=C.sha(package/'code/eab_rev13/public_reproduction.py'))
    jsonwrite(prior,failed)
    a=SimpleNamespace(package=package,workdir=work,out=root/'recovered',python_env=Path(sys.executable).parent.parent,
                      prior_outcome=prior,profile=profile,run_id='fixture')
    before={str(p):C.sha(p) for p in work.rglob('*') if p.is_file()}
    C.finalize_existing(a)
    assert all(C.sha(Path(p))==h for p,h in before.items())
    assert json.loads((a.out/'SUCCESS.json').read_text())['collection_repaired_separately']
    assert len(list(csv.DictReader((a.out/'concurrent_summary.csv').open())))==12
    assert json.loads((a.out/'OBSERVATION_AUDIT.json').read_text())['serial_quantiles_recomputed']==96
    args['run_id']='another_run';jsonwrite(practical/'manifest.json',inner_manifest);a.out=root/'wrong_inner_run'
    try:C.finalize_existing(a)
    except ValueError:pass
    else:raise AssertionError('Another completed inner run was accepted')
    args['run_id']='fixture';jsonwrite(practical/'manifest.json',inner_manifest)
    existing=root/'preexisting';existing.mkdir();sentinel=existing/'status.json';sentinel.write_text('preserve this existing status\n')
    old_argv,old_platform=sys.argv,sys.platform
    try:
        sys.platform='linux'  # This rejection path performs no Linux or DB operation.
        sys.argv=['collector','--out',str(existing),'--package',str(package),'--workdir',str(work),
            '--python-env',str(a.python_env),'--run-id','fixture','--profile',profile,
            '--finalize-existing-work','--prior-outcome',str(prior)]
        try:C.main()
        except ValueError:pass
        else:raise AssertionError('Pre-existing output directory accepted')
    finally:sys.argv,sys.platform=old_argv,old_platform
    assert sentinel.read_text()=='preserve this existing status\n'
    assert {p.name for p in existing.iterdir()}=={'status.json'}
    failed['stage']='representative';jsonwrite(prior,failed);a.out=root/'wrong_phase'
    try:C.finalize_existing(a)
    except ValueError:pass
    else:raise AssertionError('Incomplete measurement phase was accepted')
    failed['stage']='collect_aggregates';jsonwrite(prior,failed)
    queries[0]['p50_ms']=2;write(practical/'queries.csv',queries);a.out=root/'corrupt_quantile'
    try:C.finalize_existing(a)
    except subprocess.CalledProcessError:pass
    else:raise AssertionError('Numerical corruption was accepted')
    assert not (a.out/'SUCCESS.json').exists()
print('PASS fixture-only collection recovery, source immutability,12 rows,run/phase/quantile rejection,existing-dir sentinel untouched; no DB/download')
