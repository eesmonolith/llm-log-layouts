"""Fixtures for provenance filtering, including v2r and unlabelled mixed fits."""
import ast
import csv
import io
from pathlib import Path
import re

root=Path(__file__).resolve().parents[2]
source=root/'artifact/scripts/build_results_bundle.py'
if not source.is_file(): source=root/'scripts/build_results_bundle.py'
tree=ast.parse(source.read_text())
names={'is_modern','public_origin','drop_row','process_csv'}
nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
ns=dict(csv=csv,io=io,re=re,R12_RUN='rev12/20261105_night_abeb28/')
for node in tree.body:
    if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id in
        {'RESTR','V2','GATED','PUBLIC_TAG','PUBLIC_WORKLOAD','META_FIELDS'} for t in node.targets):
        exec(compile(ast.Module(body=[node],type_ignores=[]),str(source),'exec'),ns)
exec(compile(ast.Module(body=nodes,type_ignores=[]),str(source),'exec'),ns)
text='tag,view,value\nohs21,req,1\nv2r0421,req,2\nv2d0224,req,3\nstudychat,req,4\nfull10g_v2,req,5\n'
filtered,before,after=ns['process_csv'](text,'rev11/run/practical/tables.csv')
assert before==5 and after==2
assert {r['tag'] for r in csv.DictReader(io.StringIO(filtered))}=={'ohs21','full10g_v2'}
assert ns['process_csv']('model,theta\nall,1.2\n','rev10/model/summary.csv')[2]==0
assert not ns['public_origin'](['tag1','tag2'],['ohs21','v2r0421'],'rev8/pair.csv')
assert ns['public_origin'](['key','order'],['rank','bulk'],ns['R12_RUN']+'timestamp/ddl.csv')
final='tag,state,value\n'+''.join('full3g_r4,final,1\n' for _ in range(24))+'full3g_r4,premerge,2\n'
filtered,before,after=ns['process_csv'](final,ns['R12_RUN']+'e7_resume/e7_cells_slot7.csv')
assert before==25 and after==24 and 'premerge' not in filtered
# Policy must exclude the entire legacy cross-workload fit file, rather than
# retaining unlabelled all/layout coefficients after deleting named rows.
assert "if rel=='rev3/mechanism/h1_fit.csv': continue" in source.read_text()
print('PASS: OH/SWE retained; v2r/v2d/gated/mixed provenance excluded; only 24 FINAL E7 rows retained')
