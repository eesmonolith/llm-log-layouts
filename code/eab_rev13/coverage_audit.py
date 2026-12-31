"""Map current manuscript tables to generator inputs and filtered package coverage.

This is a source/coverage audit. It executes neither experiments nor manuscript
generators, and never certifies full-table or full-manuscript reproduction.
"""
from __future__ import annotations
import argparse
import ast
import csv
import hashlib
import json
from pathlib import Path
import re

V2=re.compile(r'exgentic[_/:\- ]?v2|\bv2[dr]\d{4}\b|\bv2[_-]?all\b|agent-llm-traces-v2',re.I)
# Use the same restricted-source policy as the package check.
import runpy
RESTRICTED = runpy.run_path(str(Path(__file__).resolve().parents[2] / "scripts" / "scan_package.py"))["SENSITIVE"]
PUBLIC=re.compile(r'ohs2[12]|full3g_r4|full3g_v2|full10g_v2|swe[_-]?(agent|rebench)|openhands',re.I)
R11='rev11/20261105_845d8da0'
R12='rev12/20261105_night_abeb28'
FUNCTIONS={'d9_windows.tex':'t_windows','d9_twobytwo.tex':'t_twobytwo',
           'd9_viewratio.tex':'t_viewratio','d9_costs.tex':'t_costs',
           'd9_range.tex':'t_range','d9_cross.tex':'t_cross',
           'd9_parquet.tex':'t_parquet','d9_audit.tex':'t_audit',
           'd9_practical.tex':'t_practical','d9_e7_robustness.tex':'t_night_controls',
           'd9_keyscope_rev13.tex':'t_rev13'}


def sha(path): return hashlib.sha256(path.read_bytes()).hexdigest()


def source_paths(function,repo):
    """Static read dependency enumeration, including reads for text headlines.

    Literal rd inputs are discovered from AST; dynamic paths are expanded from
    the current frozen generator's explicit small loops. No generator is run.
    """
    paths=set()
    for node in ast.walk(function):
        if isinstance(node,ast.Call) and isinstance(node.func,ast.Name) and node.func.id=='rd':
            value=node.args[0]
            if isinstance(value,ast.Constant) and isinstance(value.value,str): paths.add(value.value)
    if function.name=='t_windows':
        paths.add('linux/v2_all/run_meta.json')
        with (repo/'results/eab/rev6/real_agent/summary_windows.csv').open() as f:
            available={r['tag'] for r in csv.DictReader(f)}
        paths.update('rev7/matrix/'+t+'/mechanism/scope_direct.csv' for t in
                     ('v2d0224','v2d0128','v2d0503','v2d0423','v2r0125','v2r0412','v2r0421','ohs21') if t not in available)
    if function.name=='t_costs':
        paths.update('rev10/'+d+'/e1_verdict.csv' for d in ('e1','e1_rep2','e1_rep3'))
    if function.name=='t_practical':
        paths.update(R11+'/practical/'+n for n in ('tables.csv','queries.csv','completed.csv','concurrent_summary.csv'))
    if function.name=='t_night_controls':
        paths.update(R12+'/'+n for n in ('VALIDATED.json','e7_resume/e7_cells_slot7.csv',
                     'model_check/model_e7_seed_summary.csv','model_check/model_e7_relative.csv',
                     'codec/cells.csv','timestamp/cells.csv',
                     'reach/reach_decomposition_full3g_r4.csv','reach/reach_decomposition_full10g_v2.csv'))
    if function.name=='t_rev13':
        # The current generator verifies these original hashes before deriving
        # any A ratios or B operating metrics. Include code and post-hoc proof
        # dependencies conservatively, not just its six CSV reads.
        proof=json.loads((repo/'paper/tables/d9_rev13_source_audit.json').read_text())
        if proof.get('status')!='passed': raise ValueError('Current rev13 source audit is required')
        for rel,fingerprint in proof['source_sha256'].items():
            if sha(repo/rel)!=fingerprint: raise ValueError('Rev13 source drift: '+rel)
            paths.add(rel)
    return sorted(paths)


def build(repo,package,out,numeric_rebuild=None,representative_outcome=None,portable_proof=None,portable_outcome=None):
    if out.exists(): raise ValueError('Coverage output must be fresh')
    out.mkdir(parents=True)
    main=repo/'paper/main.tex';generator=repo/'paper/scripts/draft9_tables.py'
    functions={n.name:n for n in ast.parse(generator.read_text()).body if isinstance(n,ast.FunctionDef)}
    with (package/'results/eab/MANIFEST.csv').open() as f:
        manifest={r['file']:r for r in csv.DictReader(f)}
    package_rows=json.loads((package/'PACKAGE_MANIFEST.json').read_text())
    package_manifest={r['file']:r for r in package_rows}
    with (package/'code/SOURCE_MANIFEST.csv').open() as f:
        code_manifest={r['file']:r for r in csv.DictReader(f)}
    latest=package/'paper_scripts/latest/draft9_tables.py'
    if sha(latest)!=sha(generator): raise ValueError('Generator source changed after package freeze')
    snapshot=json.loads((package/'paper_scripts/SOURCE_SNAPSHOT.json').read_text())
    recorded_main=next(r['sha256'] for r in snapshot if r['file']=='paper/main.tex')
    if recorded_main!=sha(main): raise ValueError('Manuscript changed after package freeze')
    numeric=None
    if numeric_rebuild:
        numeric=json.loads(numeric_rebuild.read_text())
        if (numeric.get('status')!='passed' or numeric.get('generator_sha256')!=sha(generator)
                or numeric.get('tables')!=len(FUNCTIONS) or not numeric.get('checked_against_current_tables')):
            raise ValueError('A current complete checked numerical rebuild is required')
        for row in numeric['outputs']:
            if not row.get('matches_current_reference') or sha(repo/'paper/tables'/row['file'])!=row['sha256']:
                raise ValueError('Numerical reference output changed after rebuild')
        for rel,fingerprint in numeric['source_input_sha256'].items():
            if sha(repo/rel)!=fingerprint: raise ValueError('Numerical source changed after rebuild')
    rows=[];table_count=0
    text=main.read_text()
    for block in re.finditer(r'\\begin\{table\*?\}.*?\\end\{table\*?\}',text,re.S):
        label=re.search(r'\\label\{([^}]+)\}',block.group())
        for included in re.finditer(r'\\inputrows\{tables/([^}]+)\}',block.group()):
            name=included.group(1)
            if name not in FUNCTIONS: raise ValueError('Unmapped manuscript table: '+name)
            table_count+=1
            function=FUNCTIONS[name]
            for source in source_paths(functions[function],repo):
                rel=source if source.startswith(('code/','results/','paper/')) else 'results/eab/'+source
                src=repo/rel
                if not src.is_file(): raise ValueError('Missing source dependency: '+source)
                raw=src.read_text();entry=manifest.get(rel.removeprefix('results/eab/')) if rel.startswith('results/eab/') else None
                groups=[]
                if V2.search(source+' '+raw): groups.append('unlicensed_v2')
                if RESTRICTED.search(source+' '+raw): groups.append('restricted_or_gate_unverified')
                if PUBLIC.search(source+' '+raw): groups.append('public_oh_or_swe')
                if not groups: groups=['not_explicit_in_source_labels; may_be_mixed_summary']
                if rel.startswith('code/'):
                    groups=['author_code_snapshot; configuration labels are not numerical-result provenance']
                if rel.startswith('code/') and rel in package_manifest:
                    code_entry=code_manifest[rel.removeprefix('code/')]
                    if sha(src)!=code_entry['source_sha256'] or sha(package/rel)!=code_entry['public_sha256']:
                        raise ValueError('Source/public code binding mismatch: '+rel)
                    inclusion='included_code_snapshot'
                    counts=dict(source_rows_or_lines='',package_rows_or_lines='')
                elif entry:
                    destination=package/rel
                    if sha(destination)!=entry['sha256'] or sha(src)!=entry['source_sha256']:
                        raise ValueError('Source/package manifest mismatch: '+source)
                    if V2.search(destination.read_text()) or RESTRICTED.search(destination.read_text()):
                        raise ValueError('Forbidden released numerical provenance')
                    before,after=int(entry['source_rows_or_lines']),int(entry['kept_rows_or_lines'])
                    inclusion='included_complete' if before==after else 'included_filtered_subset'
                    counts=dict(source_rows_or_lines=before,package_rows_or_lines=after)
                else:
                    inclusion='withheld'
                    counts=dict(source_rows_or_lines='',package_rows_or_lines=0)
                if inclusion!='withheld' and rel not in package_manifest:
                    raise ValueError('Released source missing package manifest')
                rows.append(dict(table=label.group(1) if label else name,
                    manuscript_input='paper/tables/'+name,manuscript_line=text[:block.start()].count('\n')+1,
                    source=rel,source_sha256=sha(src),
                    generator='paper/scripts/draft9_tables.py',generator_function=function,
                    generator_sha256=sha(generator),package_generator='paper_scripts/latest/draft9_tables.py',
                    inclusion=inclusion,**counts,provenance_groups=';'.join(groups),
                    dependency_scope='conservative generator-function reads; includes associated text headlines',
                    numeric_rebuild_command='python3.11 -I code/eab_rev13/rebuild_manuscript_tables.py --root . --table '+name+' --out /tmp/llm-log-layouts-'+name.removesuffix('.tex'),
                    download_rebuild_verified='not_executed_for_this_table',
                    external_dependency='source-specific download/staging required; V2 redistribution not granted' if 'unlicensed_v2' in groups else 'licensed source download/staging required',
                    full_table_reproduction='not_verified',
                    numeric_derivation_check='exact_current_table_bytes_verified' if numeric else 'not_executed_by_this_audit',
                    public_representative='separate OH six-cell representative proof only; not this full table'))
    if table_count!=len(FUNCTIONS): raise ValueError('Expected every current manuscript table exactly once')
    with (out/'table_source_coverage.csv').open('x',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    summary=dict(status='source_coverage_audit_passed',manuscript_sha256=sha(main),
                 generator_sha256=sha(generator),package_manifest_sha256=sha(package/'PACKAGE_MANIFEST.json'),
                 manuscript_tables=table_count,dependency_rows=len(rows),
                 inclusion_counts={s:sum(r['inclusion']==s for r in rows) for s in ('included_complete','included_filtered_subset','included_code_snapshot','withheld')},
                 full_manuscript_reproduction=False,full_table_rebuilds_verified=0,
                 numerical_table_rebuilds_verified=len(FUNCTIONS) if numeric else 0,
                 fresh_measurement_table_reruns_verified=0,
                 representative_status='pending_new_run; previous smoke does not certify current full tables',
                 excluded='Unlicensed V2 including v2r; restricted and gate-unverified rows; mixed fitted constants')
    if numeric:
        actual=[]
        for rel,fingerprint in numeric['source_input_sha256'].items():
            entry=manifest.get(rel.removeprefix('results/eab/')) if rel.startswith('results/eab/') else None
            if entry and (fingerprint!=entry['source_sha256'] or sha(package/rel)!=entry['sha256']):
                raise ValueError('Executed-input source/package binding mismatch: '+rel)
            inclusion=('included_complete' if int(entry['source_rows_or_lines'])==int(entry['kept_rows_or_lines']) else 'included_filtered_subset') if entry else 'included_code_snapshot' if rel.startswith('code/') and rel in package_manifest else 'withheld'
            actual.append(dict(source=rel,source_sha256=fingerprint,inclusion=inclusion,
                generator_functions=';'.join(name for name,paths in numeric['executed_function_inputs'].items() if rel in paths),
                numerical_rebuild='verified_actual_read',measurement_rerun=False))
        with (out/'executed_numeric_input_coverage.csv').open('x',newline='') as f:
            w=csv.DictWriter(f,fieldnames=list(actual[0]));w.writeheader();w.writerows(actual)
        summary.update(executed_numeric_input_files=len(actual),numeric_rebuild_proof_sha256=sha(numeric_rebuild),
                       numeric_input_inclusion_counts={s:sum(r['inclusion']==s for r in actual) for s in
                           ('included_complete','included_filtered_subset','included_code_snapshot','withheld')})
    if representative_outcome:
        outcome=json.loads(representative_outcome.read_text())
        if outcome.get('status')!='failed' or outcome.get('clickhouse_code')!=241 or outcome.get('full_representative_profile_completed'):
            raise ValueError('Expected the explicit preserved local-capacity failure receipt')
        summary.update(representative_status='failed_local_capacity; no full-profile PASS',
                       representative_outcome_sha256=sha(representative_outcome),
                       representative_partial_completed_cells=outcome['completed_cells'],
                       representative_partial_serial_summaries=outcome['serial_summaries'],
                       representative_partial_concurrent_episodes=outcome['concurrent_episodes'])
    if portable_proof:
        portable=json.loads(portable_proof.read_text())
        profile=portable.get('profile')
        validation=portable.get('validation',{})
        required=dict(verified_cells=6,serial_summaries=48,concurrent_episodes=36,
                      q2_settings_control_rows=36,q2_calls_settings_verified=234,
                      actual_q2_setting_cells=6,verified_cache_drops=690)
        if profile=='representative_portable_q2_merge1':
            required.update(merge_budget_control_rows=48,zero_failed_merge_builds=6)
        if (portable.get('status')!='passed' or profile not in ('representative_portable_q2','representative_portable_q2_merge1')
                or portable.get('performance_claims_allowed') is not False
                or portable.get('original_frozen_profile_reproduced') is not False
                or any(validation.get(k)!=v for k,v in required.items())):
            raise ValueError('Complete explicitly scoped portable profile proof required')
        summary.update(portable_representative_status='passed_declared_'+profile,portable_profile=profile,
                       portable_proof_sha256=sha(portable_proof),
                       portable_tested_package_manifest_sha256=portable['package_manifest_sha256'],
                       this_package_manifest_matches_portable_run=sha(package/'PACKAGE_MANIFEST.json')==portable['package_manifest_sha256'],
                       portable_runtime_binding='Use separate strict package/runtime binding receipt when manifests differ',
                       portable_validates_original_GCP_timings=False,
                       original_frozen_C_reproduction=False)
    if portable_outcome:
        outcome=json.loads(portable_outcome.read_text())
        if (outcome.get('status')!='failed' or outcome.get('profile')!='representative_portable_q2'
                or outcome.get('clickhouse_code')!=241 or outcome.get('inner_success_exists') is not False):
            raise ValueError('Preserved Q2-only portable failure receipt required')
        summary.update(q2_only_portable_status='failed_message_B128_merge',
                       q2_only_portable_outcome_sha256=sha(portable_outcome),
                       q2_only_portable_completed_cells=outcome['completed_cells'],
                       q2_only_portable_serial_summaries=outcome['serial_summaries'],
                       q2_only_portable_concurrent_episodes=outcome['concurrent_episodes'])
    (out/'SUMMARY.json').write_text(json.dumps(summary,indent=2)+'\n')
    (out/'README.md').write_text('This audit maps every current manuscript table to its generator-function input dependencies and the frozen filtered bundle. Reads used by associated text headlines are included conservatively. Included result CSVs are prior measurements, not proof of new measurements. When a checked numerical-rebuild receipt is supplied, exact current table-byte derivation and all executed function input hashes are bound separately. Fresh measurement reruns for every complete table and full-manuscript reproduction remain unverified; filtered and withheld dependencies prevent claiming otherwise. Fresh public OH representative reproduction requires a separate complete six-cell protocol proof; consult the explicit latest attempt status. No data downloads or experiments were executed by this coverage audit.\n')
    return summary


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('repo','package','out'): p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--numeric-rebuild',type=Path,help='checked NUMERIC_REBUILD.json to bind exact numerical derivation and actual reads')
    p.add_argument('--representative-outcome',type=Path,help='preserved local code-241 failure diagnosis; never turns partial results into a PASS')
    p.add_argument('--portable-proof',type=Path,help='separate completed representative_portable_q2 SUCCESS; never certifies original frozen C or paper timings')
    p.add_argument('--portable-outcome',type=Path,help='preserved failed Q2-only portable merge outcome, kept separate from any later capped profile')
    a=p.parse_args();print(json.dumps(build(a.repo.resolve(),a.package.resolve(),a.out.resolve(),a.numeric_rebuild.resolve() if a.numeric_rebuild else None,a.representative_outcome.resolve() if a.representative_outcome else None,a.portable_proof.resolve() if a.portable_proof else None,a.portable_outcome.resolve() if a.portable_outcome else None)))
