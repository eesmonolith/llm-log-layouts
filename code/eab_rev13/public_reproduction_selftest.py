"""Dependency-free fixture validation: complete proof required, false PASS rejected."""
import csv
import importlib.util
import json
from pathlib import Path
import tempfile

spec=importlib.util.spec_from_file_location('C',Path(__file__).with_name('public_reproduction.py'))
C=importlib.util.module_from_spec(spec);spec.loader.exec_module(C)


def dump_rows(path,rows):
    with path.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)


def rejected(fn):
    try: fn()
    except ValueError: return
    raise AssertionError('Invalid fixture was accepted')


with tempfile.TemporaryDirectory() as temporary:
    root=Path(temporary);work=root/'work';practical=work/'results/representative/practical'
    practical.mkdir(parents=True)
    proof=dict(status='passed',profile='representative',verified_cells=6,staged_sessions=300,
               staged_requests=8475,clean_pinned_download=True,package_manifest_sha256='fixture',
               performance_claims_allowed=True)
    (work/'SUCCESS.json').write_text(json.dumps(proof))
    args=dict(tags='ohs21',views='req,msg',configs='default,B16_W24,tableB128_W27',
              probes=50,cold_probes=20,reps=5,threads='1,32',episodes=3,episode_seconds=15)
    (practical/'manifest.json').write_text(json.dumps(dict(arguments=args)))
    (practical/'SUCCESS.json').write_text(json.dumps(dict(completed_cells=6)))
    cells=[dict(tag='ohs21',view=v,scope=s,verified='1') for v in ('req','msg')
           for s in ('default','B16_W24','tableB128_W27')]
    queries=[dict(**c,query=q,mode=m) for c in cells
             for q in ('q1','q2_rare','q2_medium','q2_common') for m in ('warm','cold')]
    episodes=[dict(**c,threads=t,episode=e,errors=0,hwm_reset_verified=1)
              for c in cells for t in (1,32) for e in range(3)]
    dump_rows(practical/'completed.csv',cells);dump_rows(practical/'queries.csv',queries)
    dump_rows(practical/'concurrent.csv',episodes)
    assert C.validate_outputs(work,'fixture')[1]['concurrent_episodes']==36
    rejected(lambda:C.validate_outputs(work,'wrong_manifest'))
    # A portable proof is a different named measurement configuration. Require
    # its actual per-query settings, complete cache identities and no perf claim.
    portable='representative_portable_q2'
    preset=dict(max_block_size=32,preferred_block_size_bytes=1048576,max_threads=1,log_query_settings=1)
    proof.update(profile=portable,performance_claims_allowed=False,original_frozen_profile_reproduced=False)
    (work/'SUCCESS.json').write_text(json.dumps(proof))
    args['q2_profile']=portable
    (practical/'manifest.json').write_text(json.dumps(dict(arguments=args,q2_profile=portable,q2_query_settings=preset)))
    controls=[dict(**c,query=q,mode=m,q2_profile=portable,expected_sql_calls=7 if m=='warm' else 6,
              actual_sql_calls=7 if m=='warm' else 6,matching_settings_calls=7 if m=='warm' else 6,
              **preset) for c in cells for q in ('q2_rare','q2_medium','q2_common') for m in ('warm','cold')]
    actual=[dict(**c,q2_profile=portable,**preset) for c in cells]
    trials=[f'q1_cold_{i}_{r}' for i in range(20) for r in range(5)]+[
        f'q2_{w}_cold_0_{r}' for w in ('rare','medium','common') for r in range(5)]
    cache=[dict(**c,trial=t,os_dropped=1,ch_dropped='MARK|UNCOMPRESSED|PRIMARY INDEX') for c in cells for t in trials]
    for i,r in enumerate(episodes):r['server_pid']=40000+i
    dump_rows(practical/'concurrent.csv',episodes)
    dump_rows(practical/'q2_settings_control.csv',controls);dump_rows(practical/'actual_q2_settings.csv',actual)
    dump_rows(practical/'cache_control.csv',cache)
    assert C.validate_outputs(work,'fixture',portable)[1]['q2_calls_settings_verified']==234
    capped='representative_portable_q2_merge1'
    budget=dict(background_pool_size=1,background_merges_mutations_concurrency_ratio=1,
        number_of_free_entries_in_pool_to_execute_mutation=0,
        number_of_free_entries_in_pool_to_lower_max_size_of_merge=0,
        number_of_free_entries_in_pool_to_execute_optimize_entire_partition=0)
    proof['profile']=capped;(work/'SUCCESS.json').write_text(json.dumps(proof));args['q2_profile']=capped
    (practical/'manifest.json').write_text(json.dumps(dict(arguments=args,q2_profile=capped,q2_query_settings=preset,merge_budget_profile=budget)))
    for r in controls+actual:r['q2_profile']=capped
    dump_rows(practical/'q2_settings_control.csv',controls);dump_rows(practical/'actual_q2_settings.csv',actual)
    phases=['before_build','serial']+[f'concurrent_{t}_{e}' for t in (1,32) for e in range(3)]
    server=[dict(**c,phase=p,max_server_memory_usage=14_000_000_000,**budget) for c in cells for p in phases]
    final=[dict(tag=c['tag'],view=c['view'],cfg_name=c['scope'],state='final',failed_all=0) for c in cells]
    dump_rows(practical/'actual_server_settings.csv',server);dump_rows(practical/'build_cells.csv',final)
    assert C.validate_outputs(work,'fixture',capped)[1]['merge_budget_control_rows']==48
    server[0]['background_pool_size']=2;dump_rows(practical/'actual_server_settings.csv',server)
    rejected(lambda:C.validate_outputs(work,'fixture',capped))
    server[0]['background_pool_size']=1;dump_rows(practical/'actual_server_settings.csv',server)
    final[-1]['failed_all']=1;dump_rows(practical/'build_cells.csv',final)
    rejected(lambda:C.validate_outputs(work,'fixture',capped))
    proof['profile']=portable;(work/'SUCCESS.json').write_text(json.dumps(proof));args['q2_profile']=portable
    (practical/'manifest.json').write_text(json.dumps(dict(arguments=args,q2_profile=portable,q2_query_settings=preset)))
    for r in controls+actual:r['q2_profile']=portable
    dump_rows(practical/'q2_settings_control.csv',controls);dump_rows(practical/'actual_q2_settings.csv',actual)
    proof['performance_claims_allowed']=True;(work/'SUCCESS.json').write_text(json.dumps(proof))
    rejected(lambda:C.validate_outputs(work,'fixture',portable))
    proof['performance_claims_allowed']=False;(work/'SUCCESS.json').write_text(json.dumps(proof))
    controls[0]['max_threads']=2;dump_rows(practical/'q2_settings_control.csv',controls)
    rejected(lambda:C.validate_outputs(work,'fixture',portable))
    controls[0]['max_threads']=1;dump_rows(practical/'q2_settings_control.csv',controls)
    cache[-1]=dict(cache[0]);dump_rows(practical/'cache_control.csv',cache)
    rejected(lambda:C.validate_outputs(work,'fixture',portable))
    proof.update(profile='representative',performance_claims_allowed=True)
    (work/'SUCCESS.json').write_text(json.dumps(proof))
    episodes[-1]=dict(episodes[0]);dump_rows(practical/'concurrent.csv',episodes)
    rejected(lambda:C.validate_outputs(work,'fixture'))
    proof['profile']='smoke';(work/'SUCCESS.json').write_text(json.dumps(proof))
    rejected(lambda:C.validate_outputs(work,'fixture'))
    partial=root/'failed_output';partial.mkdir()
    (practical/'private_patterns.json').write_text('{"private":"not for collection"}')
    assert C.collect_partial(work,partial)==3
    assert not (partial/'SUCCESS.json').exists()
    assert not (partial/'partial/private_patterns.json').exists()
    package=root/'package';package.mkdir();(package/'one.txt').write_text('fixed')
    (package/'BUILD_AUDIT.json').write_text(json.dumps(dict(status='passed',forbidden_result_provenance=0)))
    (package/'PACKAGE_MANIFEST.json').write_text(json.dumps([dict(file='one.txt',sha256=C.sha(package/'one.txt'))]))
    C.verify_package(package)
    (package/'one.txt').write_text('changed');rejected(lambda:C.verify_package(package))
print('PASS: original/Q2/merge1 full-profile guards; Q2/48 merge controls, failed builds,690 caches,scope/source/episodes')
