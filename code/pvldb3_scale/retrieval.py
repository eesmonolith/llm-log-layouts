"""Independent B128 builds, messages then typed requests. Q1 only."""
import run,ast,runpy,sys
from pathlib import Path
assert sys.argv[2] in ['typ128','msg128']
code=Path(run.__file__).read_text()
tree=ast.parse(code)
node,=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='measure']
split=next(j for j,n in enumerate(node.body) if isinstance(n,ast.For))
assert isinstance(node.body[split+2],ast.For)
node.body=node.body[:split+2]+ast.parse("c.command('SYSTEM FLUSH LOGS')").body
tree.body=[node]
exec(compile(tree,str(run.__file__),'exec'),run.__dict__)
runpy.run_path(str(Path(__file__).with_name('fresh.py')),run_name='__main__')
