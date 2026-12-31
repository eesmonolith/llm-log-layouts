"""Bounded clean representative public reproduction; never promotes or publishes.

All collected outputs are an explicit aggregate allowlist. Downloads, staged
records, patterns and process logs remain under the separate private work path.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import time


def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda:f.read(4<<20),b''): h.update(block)
    return h.hexdigest()


def verify_package(package):
    manifest=package/'PACKAGE_MANIFEST.json'
    for row in json.loads(manifest.read_text()):
        rel=Path(row['file'])
        if rel.is_absolute() or '..' in rel.parts: raise ValueError('Invalid manifest path')
        if not (package/rel).is_file() or sha(package/rel)!=row['sha256']:
            raise ValueError('Frozen package content drift: '+str(rel))
    audit=json.loads((package/'BUILD_AUDIT.json').read_text())
    if audit.get('status')!='passed' or audit.get('forbidden_result_provenance')!=0:
        raise ValueError('Package source audit is not passed')
    return sha(manifest)


def validate_outputs(work, fingerprint, profile='representative'):
    if profile not in ('representative','representative_portable_q2','representative_portable_q2_merge1'):
        raise ValueError('Unknown full-profile proof')
    proof=json.loads((work/'SUCCESS.json').read_text())
    expected=dict(status='passed',profile=profile,verified_cells=6,
                  staged_sessions=300,staged_requests=8475,clean_pinned_download=True,
                  package_manifest_sha256=fingerprint,performance_claims_allowed=profile=='representative')
    if any(proof.get(k)!=v for k,v in expected.items()):
        raise ValueError('Representative proof does not match required protocol')
    practical=work/'results/representative/practical'
    manifest=json.loads((practical/'manifest.json').read_text())
    args=manifest['arguments']
    required=dict(tags='ohs21',views='req,msg',configs='default,B16_W24,tableB128_W27',
                  probes=50,cold_probes=20,reps=5,threads='1,32',episodes=3,episode_seconds=15)
    if any(args.get(k)!=v for k,v in required.items()):
        raise ValueError('Representative protocol differs from frozen measurement settings')
    def rows(name):
        with (practical/name).open() as f: return list(csv.DictReader(f))
    key=lambda r:(r['tag'],r['view'],r['scope'])
    expected_cells={('ohs21',v,c) for v in ('req','msg') for c in ('default','B16_W24','tableB128_W27')}
    done,queries,concurrent=rows('completed.csv'),rows('queries.csv'),rows('concurrent.csv')
    if len(done)!=6 or {key(r) for r in done}!=expected_cells: raise ValueError('Incomplete cells')
    if any(r['verified']!='1' for r in done+queries+concurrent): raise ValueError('Unverified result')
    expected_episodes={(cell,t,e) for cell in expected_cells for t in (1,32) for e in range(3)}
    episodes={(key(r),int(r['threads']),int(r['episode'])) for r in concurrent}
    if len(concurrent)!=36 or episodes!=expected_episodes: raise ValueError('Incomplete independent episodes')
    if len(queries)!=48 or len({(key(r),r['query'],r['mode']) for r in queries})!=48:
        raise ValueError('Incomplete serial query grid')
    if any(int(r['errors']) or r['hwm_reset_verified']!='1' for r in concurrent):
        raise ValueError('Query error or invalid HWM control')
    if json.loads((practical/'SUCCESS.json').read_text()).get('completed_cells')!=6:
        raise ValueError('Harness completion record differs')
    validation=dict(verified_cells=6,serial_summaries=48,concurrent_episodes=36,
                    threads=[1,32],independent_episodes_per_thread=3)
    if profile in ('representative_portable_q2','representative_portable_q2_merge1'):
        preset=dict(max_block_size=32,preferred_block_size_bytes=1048576,max_threads=1,log_query_settings=1)
        if (proof.get('original_frozen_profile_reproduced') is not False or
                args.get('q2_profile')!=profile or manifest.get('q2_profile')!=profile or
                manifest.get('q2_query_settings')!=preset):
            raise ValueError('Explicit portable Q2 profile or fixed controls are missing')
        controls,actual,cache=rows('q2_settings_control.csv'),rows('actual_q2_settings.csv'),rows('cache_control.csv')
        identities={(key(r),r['query'],r['mode']) for r in controls}
        wanted={(c,q,m) for c in expected_cells for q in ('q2_rare','q2_medium','q2_common') for m in ('warm','cold')}
        if len(controls)!=36 or identities!=wanted:
            raise ValueError('Portable query-log settings controls incomplete')
        for r in controls:
            count=7 if r['mode']=='warm' else 6
            if (r['verified']!='1' or r['q2_profile']!=profile or
                    any(int(r[k])!=v for k,v in preset.items()) or
                    any(int(r[k])!=count for k in ('expected_sql_calls','actual_sql_calls','matching_settings_calls'))):
                raise ValueError('Portable query-log control mismatch')
        if len(actual)!=6 or {key(r) for r in actual}!=expected_cells:
            raise ValueError('Portable actual settings cells incomplete')
        if any(r['verified']!='1' or r['q2_profile']!=profile or any(int(r[k])!=v for k,v in preset.items() if k!='log_query_settings') for r in actual):
            raise ValueError('Portable actual query settings differ')
        trials={f'q1_cold_{i}_{rep}' for i in range(20) for rep in range(5)}|{
            f'q2_{word}_cold_0_{rep}' for word in ('rare','medium','common') for rep in range(5)}
        if (len(cache)!=690 or {(key(r),r['trial']) for r in cache}!={(c,t) for c in expected_cells for t in trials}
                or any(r['os_dropped']!='1' or not {'MARK','UNCOMPRESSED','PRIMARY INDEX'}<=set(r['ch_dropped'].split('|')) for r in cache)):
            raise ValueError('Portable cold-cache grid incomplete')
        if len({r['server_pid'] for r in concurrent})!=36:
            raise ValueError('Portable concurrency servers were reused')
        validation.update(q2_settings_control_rows=36,q2_calls_settings_verified=234,
                          actual_q2_setting_cells=6,verified_cache_drops=690,
                          original_frozen_profile_reproduced=False)
        if profile=='representative_portable_q2_merge1':
            budget=dict(background_pool_size=1,background_merges_mutations_concurrency_ratio=1,
                number_of_free_entries_in_pool_to_execute_mutation=0,
                number_of_free_entries_in_pool_to_lower_max_size_of_merge=0,
                number_of_free_entries_in_pool_to_execute_optimize_entire_partition=0)
            if manifest.get('merge_budget_profile')!=budget:
                raise ValueError('Declared fixed merge-budget profile missing')
            server=rows('actual_server_settings.csv')
            phases={'before_build','serial'}|{f'concurrent_{t}_{e}' for t in (1,32) for e in range(3)}
            if len(server)!=48 or {(key(r),r['phase']) for r in server}!={(c,p) for c in expected_cells for p in phases}:
                raise ValueError('Incomplete per-server merge-control grid')
            if any(any(float(r[k])!=v for k,v in budget.items()) or int(r['max_server_memory_usage'])<=0 for r in server):
                raise ValueError('Actual coupled merge settings differ')
            final=[r for r in rows('build_cells.csv') if r['state']=='final']
            if (len(final)!=6 or {(r['tag'],r['view'],r['cfg_name']) for r in final}!=expected_cells
                    or any(int(r['failed_all'])!=0 for r in final)):
                raise ValueError('Capped full-profile table builds incomplete or failed')
            validation.update(merge_budget_control_rows=48,zero_failed_merge_builds=6)
    return proof,validation


def collect_partial(work,out):
    """Preserve unfinished numerical observations without generating a PASS."""
    source=work/'results/representative/practical'
    selected=[source/name for name in ('tables.csv','queries.csv','concurrent.csv',
               'concurrent_summary.csv','completed.csv') if (source/name).is_file()]
    if selected:
        target=out/'partial';target.mkdir(exist_ok=False)
        for path in selected: shutil.copy2(path,target/path.name)
    return len(selected)


def proc_snapshot():
    out={}
    for p in Path('/proc').iterdir():
        if not p.name.isdigit(): continue
        try:
            fields=(p/'stat').read_text().rsplit(')',1)[1].split()
            out[int(p.name)]=(int(fields[1]),fields[19])
        except (OSError,ValueError,IndexError): pass
    return out


def command(argv,log,deadline,checkpoint,env=None):
    owned={}
    with log.open('w') as f:
        proc=subprocess.Popen(argv,stdout=f,stderr=subprocess.STDOUT,start_new_session=True,env=env)
        try:
            while proc.poll() is None:
                snapshot=proc_snapshot()
                frontier={proc.pid}
                while frontier:
                    found={pid for pid,(parent,birth) in snapshot.items() if parent in frontier and pid not in owned}
                    for pid in found: owned[pid]=snapshot[pid][1]
                    frontier=found
                if time.monotonic()>=deadline: raise TimeoutError('C stage deadline exceeded')
                checkpoint(child_pid=proc.pid,owned_descendants=len(owned))
                time.sleep(1)
            if proc.returncode: raise RuntimeError('C child exited with status '+str(proc.returncode))
        finally:
            if proc.poll() is None:
                try: os.killpg(proc.pid,signal.SIGTERM)
                except ProcessLookupError: pass
            # Detached servers can leave the process group; retain PID birth
            # identities observed as descendants, and never touch other runs.
            snapshot=proc_snapshot()
            for pid,birth in owned.items():
                if pid in snapshot and snapshot[pid][1]==birth:
                    try: os.kill(pid,signal.SIGTERM)
                    except ProcessLookupError: pass
            try: proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                try: os.killpg(proc.pid,signal.SIGKILL)
                except ProcessLookupError: pass
                proc.wait(timeout=10)
            snapshot=proc_snapshot()
            for pid,birth in owned.items():
                if pid in snapshot and snapshot[pid][1]==birth:
                    try: os.kill(pid,signal.SIGKILL)
                    except ProcessLookupError: pass


def derive_summary(package,work,control,python,deadline,checkpoint):
    """Pure derivation on aggregate copies; never changes measured work files."""
    source=work/'results/representative/practical'
    inputs=control/'summary_inputs';inputs.mkdir(exist_ok=False)
    names=('manifest.json','completed.csv','queries.csv','concurrent.csv')
    fingerprints={name:sha(source/name) for name in names}
    for name in names:shutil.copy2(source/name,inputs/name)
    script=package/'code/eab_rev11/practical_summary.py'
    command([str(python),'-I','-B',str(script),str(inputs)],control/'summary.log',deadline,checkpoint)
    if any(sha(source/name)!=fingerprint for name,fingerprint in fingerprints.items()):
        raise ValueError('Measured aggregate changed during summary derivation')
    return inputs/'concurrent_summary.csv',dict(script_sha256=sha(script),
        input_sha256=fingerprints,output_sha256=sha(inputs/'concurrent_summary.csv'),
        measured_work_modified=False,measurements_performed=False)


def finalize_existing(a):
    """Validate a completed inner run and repair collection only, without a DB."""
    if a.out.exists():raise ValueError('Use a fresh finalization output directory')
    if not a.prior_outcome:raise ValueError('Collection-only mode requires --prior-outcome')
    fingerprint=verify_package(a.package)
    prior=json.loads(a.prior_outcome.read_text())
    if (prior.get('state')!='failed' or prior.get('stage')!='collect_aggregates'
            or prior.get('error_type')!='FileNotFoundError'
            or prior.get('run_id')!=a.run_id or prior.get('profile')!=a.profile
            or prior.get('package_manifest_sha256')!=fingerprint):
        raise ValueError('Expected the preserved missing-summary collection failure')
    manifest={r['file']:r['sha256'] for r in json.loads((a.package/'PACKAGE_MANIFEST.json').read_text())}
    if prior.get('outer_wrapper_sha256')!=manifest.get('code/eab_rev13/public_reproduction.py'):
        raise ValueError('Failed measurement wrapper is not bound to the frozen package')
    inner_manifest_path=a.workdir/'results/representative/practical/manifest.json'
    inner_manifest=json.loads(inner_manifest_path.read_text())
    if (inner_manifest.get('arguments',{}).get('run_id')!=a.run_id
            or Path(inner_manifest.get('root','')).resolve()!=a.workdir.resolve()):
        raise ValueError('Completed inner run/work identity differs from the failed collector')
    proof,validation=validate_outputs(a.workdir,fingerprint,a.profile)
    if proof['runner_sha256']!=sha(a.package/'scripts/representative_public.py'):
        raise ValueError('Completed inner runner fingerprint mismatch')
    a.out.mkdir(parents=True)
    a._finalization_out_created=True
    control=a.out.parent/(a.out.name+'_control');control.mkdir(exist_ok=False,mode=0o700)
    began=time.monotonic();deadline=began+600
    def checkpoint(**kwargs):
        state=dict(state='finalizing_existing_work',profile=a.profile,
                   elapsed_seconds=round(time.monotonic()-began,2),**kwargs)
        (a.out/'status.json').write_text(json.dumps(state,indent=2)+'\n')
    checkpoint(stage='validated_complete_inner_work')
    python=a.python_env/'bin/python'
    summary,derivation=derive_summary(a.package,a.workdir,control,python,deadline,checkpoint)
    audit=a.package/'code/eab_rev13/audit_representative_run.py'
    command([str(python),'-I','-B',str(audit),'--work',str(a.workdir),
             '--out',str(control/'observation_audit')],control/'observation_audit.log',deadline,checkpoint)
    observation_proof=json.loads((control/'observation_audit/VALIDATED.json').read_text())
    if observation_proof.get('status')!='passed':raise ValueError('Observation audit failed')
    source=a.workdir/'results/representative/practical'
    names=['tables.csv','queries.csv','concurrent.csv','completed.csv','observations.csv',
           'concurrent_observations.csv','cache_control.csv','q2_settings_control.csv','actual_q2_settings.csv']
    for name in names:
        if (source/name).is_file():shutil.copy2(source/name,a.out/name)
    shutil.copy2(summary,a.out/'concurrent_summary.csv')
    shutil.copy2(a.workdir/'results/representative/table.csv',a.out/'representative_table.csv')
    shutil.copy2(a.workdir/'SOURCE.json',a.out/'SOURCE.json')
    shutil.copy2(source/'env.json',a.out/'measurement_environment.json')
    shutil.copy2(control/'observation_audit/VALIDATED.json',a.out/'OBSERVATION_AUDIT.json')
    receipt=dict(status='passed_collection_only_finalization',profile=a.profile,
        tested_package_manifest_sha256=fingerprint,inner_success_sha256=sha(a.workdir/'SUCCESS.json'),
        inner_manifest_sha256=sha(inner_manifest_path),inner_run_id=inner_manifest['arguments']['run_id'],
        source_workdir_basename=a.workdir.name,
        source_workdir_identity_sha256=hashlib.sha256(str(a.workdir.resolve()).encode()).hexdigest(),
        prior_outer_outcome_sha256=sha(a.prior_outcome),
        original_outer_wrapper_sha256=prior['outer_wrapper_sha256'],finalizer_sha256=sha(Path(__file__)),
        summary_derivation=derivation,observation_audit_script_sha256=sha(audit),
        observation_audit_sha256=sha(a.out/'OBSERVATION_AUDIT.json'),
        raw_output_sha256={name:sha(source/name) for name in names if (source/name).is_file()},
        no_download_server_ingest_or_measurement=True,original_failure_preserved=True,
        measured_work_modified=False,original_frozen_profile_reproduced=False,
        full_manuscript_reproduction=False,public_release=False)
    if verify_package(a.package)!=fingerprint:raise ValueError('Tested package changed during finalization')
    (a.out/'VALIDATED.json').write_text(json.dumps(validation,indent=2)+'\n')
    (a.out/'FINALIZATION.json').write_text(json.dumps(receipt,indent=2)+'\n')
    proof.update(validation=validation,outer_wrapper_sha256=prior['outer_wrapper_sha256'],
        finalizer_sha256=sha(Path(__file__)),collection_repaired_separately=True,
        finalization_sha256=sha(a.out/'FINALIZATION.json'),
        full_manuscript_reproduction=False,public_release=False)
    (a.out/'SUCCESS.json').write_text(json.dumps(proof,indent=2)+'\n')
    (a.out/'status.json').write_text(json.dumps(dict(state='complete',profile=a.profile,
        mode='collection_only_finalization',original_outer_state='failed_collection',
        no_download_server_ingest_or_measurement=True),indent=2)+'\n')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('out','package','workdir','python-env'): p.add_argument('--'+name,required=True,type=Path)
    p.add_argument('--run-id',required=True)
    p.add_argument('--profile',choices=['representative','representative_portable_q2','representative_portable_q2_merge1'],default='representative')
    p.add_argument('--http-port',type=int,default=62823)
    p.add_argument('--tcp-port',type=int,default=63723)
    p.add_argument('--max-runtime-seconds',type=int,default=7200)
    p.add_argument('--finalize-existing-work',action='store_true',help='collection/derivation only; no download, server or benchmark')
    p.add_argument('--prior-outcome',type=Path,help='preserved failed outer status.json required for collection-only mode')
    a=p.parse_args()
    if sys.platform!='linux': raise RuntimeError('C execution requires Linux')
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',a.run_id): raise ValueError('Invalid run ID')
    a.out,a.package,a.workdir,a.python_env=[x.resolve() for x in (a.out,a.package,a.workdir,a.python_env)]
    for first,second in ((a.out,a.workdir),(a.out,a.python_env),(a.package,a.workdir),(a.package,a.out),(a.package,a.python_env)):
        if first==second or first in second.parents or second in first.parents:
            raise ValueError('Package, aggregate output, work and environment paths must be separate')
    if a.finalize_existing_work:
        a._finalization_out_created=False
        try:finalize_existing(a)
        except BaseException as exc:
            if a._finalization_out_created and a.out.is_dir() and not (a.out/'SUCCESS.json').exists():
                (a.out/'status.json').write_text(json.dumps(dict(state='failed',
                    mode='collection_only_finalization',error_type=type(exc).__name__,
                    no_download_server_ingest_or_measurement=True),indent=2)+'\n')
            raise
        return
    for path in (a.out,a.workdir,a.python_env):
        if path.exists(): raise RuntimeError('A new output, workdir and environment are required')
    if a.http_port==a.tcp_port or not all(1024<n<65536 for n in (a.http_port,a.tcp_port)):
        raise ValueError('Invalid ports')
    for port in (a.http_port,a.tcp_port):
        with socket.socket() as sock: sock.bind(('127.0.0.1',port))
    fingerprint=verify_package(a.package)
    a.out.mkdir(parents=True)
    private=a.workdir.parent/(a.workdir.name+'_control')
    private.mkdir(parents=True,exist_ok=False,mode=0o700)
    began=time.monotonic();deadline=began+a.max_runtime_seconds
    state=dict(state='running',run_id=a.run_id,profile=a.profile,
               package_manifest_sha256=fingerprint,full_manuscript_reproduction=False,
               outer_wrapper_sha256=sha(Path(__file__)),
               public_release=False,stage='preflight')
    def checkpoint(**kw):
        state.update(kw,elapsed_seconds=round(time.monotonic()-began,2))
        target=a.out/'status.json';temp=a.out/'status.tmp'
        temp.write_text(json.dumps(state,indent=2)+'\n');temp.replace(target)
    def stop(signum,frame): raise InterruptedError('C stage interrupted')
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGINT,stop)
    checkpoint()
    try:
        version=subprocess.run(['clickhouse','--version'],check=True,capture_output=True,text=True).stdout.strip()
        if not re.search(r'\b26\.10\.2\.103\b',version): raise RuntimeError('Pinned ClickHouse binary is required')
        subprocess.run(['sudo','-n','true'],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        python=shutil.which('python3.11')
        if not python: raise RuntimeError('CPython 3.11 is required')
        checkpoint(stage='fresh_environment')
        command([python,'-m','venv',str(a.python_env)],private/'venv.log',deadline,checkpoint)
        executable=a.python_env/'bin/python'
        command([str(executable),'-m','pip','install','--disable-pip-version-check','-r',str(a.package/'requirements-representative.txt')],private/'install.log',deadline,checkpoint)
        checkpoint(stage='representative')
        clean_env=os.environ.copy()
        for key in ('HF_TOKEN','HUGGING_FACE_HUB_TOKEN','HF_HUB_OFFLINE','TRANSFORMERS_OFFLINE'):
            clean_env.pop(key,None)
        clean_env.update(HF_HOME=str(private/'huggingface_cache'),HF_HUB_DISABLE_IMPLICIT_TOKEN='1',
                         HF_HUB_OFFLINE='0')
        command([str(executable),'-I',str(a.package/'scripts/representative_public.py'),
                 '--workdir',str(a.workdir),'--profile',a.profile,'--run-id',a.run_id,
                 '--http-port',str(a.http_port),'--tcp-port',str(a.tcp_port)],private/'representative.log',deadline,checkpoint,clean_env)
        proof,validation=validate_outputs(a.workdir,fingerprint,a.profile)
        if proof['runner_sha256']!=sha(a.package/'scripts/representative_public.py'):
            raise ValueError('Runner fingerprint mismatch')
        if verify_package(a.package)!=fingerprint: raise ValueError('Frozen package changed during run')
        checkpoint(stage='collect_aggregates')
        summary,derivation=derive_summary(a.package,a.workdir,private,executable,deadline,checkpoint)
        for name in ('tables.csv','queries.csv','concurrent.csv','completed.csv'):
            shutil.copy2(a.workdir/'results/representative/practical'/name,a.out/name)
        shutil.copy2(summary,a.out/'concurrent_summary.csv')
        (a.out/'SUMMARY_DERIVATION.json').write_text(json.dumps(derivation,indent=2)+'\n')
        if a.profile.startswith('representative_portable_q2'):
            for name in ('q2_settings_control.csv','actual_q2_settings.csv','cache_control.csv'):
                shutil.copy2(a.workdir/'results/representative/practical'/name,a.out/name)
        if a.profile=='representative_portable_q2_merge1':
            for name in ('actual_server_settings.csv','build_cells.csv'):
                shutil.copy2(a.workdir/'results/representative/practical'/name,a.out/name)
        shutil.copy2(a.workdir/'results/representative/table.csv',a.out/'representative_table.csv')
        shutil.copy2(a.workdir/'SOURCE.json',a.out/'SOURCE.json')
        installed=subprocess.run([str(executable),'-m','pip','freeze','--all'],check=True,capture_output=True,text=True).stdout.splitlines()
        (a.out/'environment.json').write_text(json.dumps(dict(clickhouse=version,
            requirements_sha256=sha(a.package/'requirements-representative.txt'),packages=installed,
            fresh_venv=True,fresh_hf_cache=True,anonymous_public_download=True,
            cpu_affinity=sorted(os.sched_getaffinity(0))),indent=2)+'\n')
        (a.out/'VALIDATED.json').write_text(json.dumps(validation,indent=2)+'\n')
        # SUCCESS is written last, only after proof, exact grid, package and copy validation.
        proof.update(full_manuscript_reproduction=False,public_release=False,
                     stage='C_public',validation=validation,outer_wrapper_sha256=sha(Path(__file__)))
        (a.out/'SUCCESS.json').write_text(json.dumps(proof,indent=2)+'\n')
        checkpoint(state='complete',stage='complete')
    except BaseException as exc:
        try: partial_files=collect_partial(a.workdir,a.out)
        except OSError: partial_files=-1
        checkpoint(state='timeout' if isinstance(exc,TimeoutError) else 'failed',
                   error_type=type(exc).__name__,partial_aggregate_files=partial_files)
        raise


if __name__=='__main__':
    try: main()
    except BaseException as exc:
        print('C PUBLIC FAILED: '+type(exc).__name__+'; inspect private logs',file=sys.stderr)
        sys.exit(1)
