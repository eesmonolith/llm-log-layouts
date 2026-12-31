"""Rebuild existing measured tables into a new directory, without running a DB.

This interface checks the existing measured tables, including retained
secondary outputs, the compact live-rewrite table and saved control/model rows.
The rev14 table and existing-data worked example have separate
derivers/checks; notation and experiment-map floats are authored in LaTeX.
This validates numerical derivation, not new measurements or data-download
reproduction. The research checkout has inputs deliberately withheld from the
public package. Missing inputs cause failure; no replacement rows are invented.
"""
from __future__ import annotations
import argparse
import builtins
import csv
import hashlib
import importlib.util
import json
from pathlib import Path
import sys

sys.dont_write_bytecode=True

STRUCTURE_TABLES = {
    'd9_control_codec_rows.tex': 't_control_codec',
    'd9_control_key_rows.tex': 't_control_key',
    'd9_cross_reach_rows.tex': 't_cross_reach',
}

ESCAPE_TABLES = {'d11_merge_status_rows.tex': 't_merge_status'}

TABLES = {
    'd9_windows.tex': 't_windows', 'd9_twobytwo.tex': 't_twobytwo',
    'd9_viewratio.tex': 't_viewratio', 'd9_costs.tex': 't_costs',
    'd9_range.tex': 't_range', 'd9_cross.tex': 't_cross',
    'd9_parquet.tex': 't_parquet', 'd9_audit.tex': 't_audit',
    'd9_practical.tex': 't_practical',
    'd9_live_rewrite.tex': 't_live_rewrite',
    'd9_keyscope_rev13.tex': 't_rev13',
    **STRUCTURE_TABLES,
    **ESCAPE_TABLES,
}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', type=Path, required=True)
    p.add_argument('--out', type=Path, required=True)
    p.add_argument('--table', choices=['all', *TABLES], default='all')
    p.add_argument('--check', action='store_true', help='compare with checkout paper/tables; unavailable in filtered public package')
    a = p.parse_args()
    root, out = a.root.resolve(), a.out.resolve()
    if out.exists():
        raise ValueError('Use a new output directory')
    if out == root or root in out.parents and out.parts[:len((root/'results').parts)] == (root/'results').parts:
        raise ValueError('Do not write into measured results')
    generator = root/'paper/scripts/draft9_tables.py'
    if not generator.is_file():
        generator = root/'paper_scripts/latest/draft9_tables.py'
    spec = importlib.util.spec_from_file_location('measured_tables', generator)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    structure_generator = root/'paper/scripts/structure9_tables.py'
    if not structure_generator.is_file():
        structure_generator = root/'paper_scripts/latest/structure9_tables.py'
    structure_spec = importlib.util.spec_from_file_location('structure_tables', structure_generator)
    structure = importlib.util.module_from_spec(structure_spec)
    structure_spec.loader.exec_module(structure)
    escape_generator = root/'paper/scripts/escape_controls_tables.py'
    if not escape_generator.is_file():
        escape_generator = root/'paper_scripts/latest/escape_controls_tables.py'
    escape_spec = importlib.util.spec_from_file_location('escape_controls_tables', escape_generator)
    escape = importlib.util.module_from_spec(escape_spec)
    escape_spec.loader.exec_module(escape)
    out.mkdir(parents=True)
    module.ROOT, module.R, module.TAB = str(root), str(root/'results/eab'), str(out)
    structure.ROOT, structure.R, structure.TAB = root, root/'results/eab', out
    escape.ROOT, escape.TAB = root, out
    names = list(TABLES) if a.table == 'all' else [a.table]
    original_open=builtins.open
    source_hashes={}
    function_inputs={}
    active_function=['']
    def traced_open(file,mode='r',*args,**kwargs):
        if isinstance(file,(str,Path)) and not any(flag in mode for flag in ('w','a','+','x')):
            path=Path(file).resolve()
            if root in path.parents:
                relative=path.relative_to(root).as_posix()
                if relative.startswith(('results/eab/','code/')) and path.is_file():
                    if relative not in source_hashes: source_hashes[relative]=sha(path)
                    function_inputs.setdefault(active_function[0],set()).add(relative)
        return original_open(file,mode,*args,**kwargs)
    def call(name, owner=module):
        active_function[0]=name
        getattr(owner,name)()
    builtins.open=traced_open
    try:
        for name in names:
            owner = escape if name in ESCAPE_TABLES else structure if name in STRUCTURE_TABLES else module
            call(TABLES[name], owner)
            if a.table == 'all' and name == 'd9_viewratio.tex': call('reversal')
            # Retain validation/headline derivation for the merged interleaving control.
            # Its historical standalone rows are auxiliary, not a separate current float.
            if a.table == 'all' and name == 'd9_practical.tex': call('t_night_controls')
            if a.table == 'all' and name == 'd9_audit.tex': call('misc')
        if a.table == 'all' or a.table == 'd9_practical.tex':
            call('audit_practical_body', structure)
    finally:
        builtins.open=original_open
    for relative,fingerprint in source_hashes.items():
        if sha(root/relative)!=fingerprint: raise ValueError('Input changed during rebuild: '+relative)
    if a.table == 'all':
        with (out/'d9_headline_numbers.csv').open('w', newline='') as f:
            w = csv.DictWriter(f, fieldnames=['number', 'value', 'csv', 'how'])
            w.writeheader(); w.writerows(module.HL)
    if structure.AUDIT:
        structure.write_audit()
    comparisons = []
    additional = ['d9_headline_numbers.csv', 'd9_rev13_source_audit.json',
                  'd9_sample_reach_source_audit.json'] if a.table == 'all' else []
    if a.table in ('all', 'd9_practical.tex'):
        additional += ['d13_practical_comparison_rows.tex', 'd13_practical_serving_rows.tex']
    if a.table == 'all' and structure.AUDIT:
        additional.append('d9_structure_source_audit.json')
    if any(name in ESCAPE_TABLES for name in names):
        additional.append('d11_merge_status_source_audit.json')
    for name in names + additional:
        generated = out/name
        row = dict(file=name, sha256=sha(generated))
        if a.check:
            reference = root/'paper/tables'/name
            row['matches_current_reference'] = generated.read_bytes() == reference.read_bytes()
            if not row['matches_current_reference']:
                raise ValueError('Numerical output differs from current reference: '+name)
        comparisons.append(row)
    proof = dict(status='passed', generator_sha256=sha(generator), tables=len(names),
                 structure_generator_sha256=sha(structure_generator),
                 escape_generator_sha256=sha(escape_generator),
                 outputs=comparisons, checked_against_current_tables=a.check,
                 source_input_sha256=dict(sorted(source_hashes.items())),
                 executed_function_inputs={name:sorted(paths) for name,paths in function_inputs.items()},
                 measurement_rerun=False, fresh_data_reproduction=False,
                 full_manuscript_reproduction=False, public_release=False)
    (out/'NUMERIC_REBUILD.json').write_text(json.dumps(proof, indent=2)+'\n')
    print(json.dumps({k:v for k,v in proof.items() if k not in {'outputs','source_input_sha256','executed_function_inputs'}}))


if __name__ == '__main__':
    main()
