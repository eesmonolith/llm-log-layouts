"""Read verified S15 stages, preserving their exact RowBinary encodings."""
from pathlib import Path
import array, ast, hashlib, ctypes as C, ctypes.util, datetime, io, json, pickle, struct, sys
from collections import defaultdict
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path[:0]=[str(HERE),str(HERE.parent/'pvldb6_append')]
from prefix import sha,ref,group,SAMPLES
import run

def use_functions(path,names):
    tree=ast.parse(path.read_text())
    tree.body=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
    assert len(tree.body)==len(names)
    exec(compile(tree,str(path),'exec'),globals())

use_functions(HERE.parent/'pvldb3_scale/stage.py', ['var','st','ns','typed'])
use_functions(HERE.parent/'pvldb3_scale/run.py', ['payload'])
Z=C.CDLL(ctypes.util.find_library('zstd'))
size=Z.ZSTD_getFrameContentSize
size.argtypes=[C.c_char_p,C.c_size_t]
size.restype=C.c_ulonglong
decompress=Z.ZSTD_decompress
decompress.argtypes=[C.c_char_p,C.c_size_t,C.c_char_p,C.c_size_t]
decompress.restype=C.c_size_t
class Unpickler(pickle.Unpickler):
    def find_class(self,module,name):
        raise pickle.UnpicklingError('Only builtins allowed')
def decode(b):
    n=size(b,len(b))
    if not 0<n<512<<20:raise ValueError('Frame length')
    out=C.create_string_buffer(n)
    if decompress(out,n,b,len(b))!=n:raise ValueError('Frame data')
    return Unpickler(io.BytesIO(out.raw)).load()
def load(row):
    if isinstance(row[-1],tuple):return row[-1]
    base=row[-1]
    with (base/(row[2]+'.stage')).open('rb') as f:
        f.seek(row[3]); raw=decode(f.read(row[4]))
    mj,mt,par,meta=raw
    assert len(mj)==len(mt)==len(par)==row[5] and len(meta)==row[6]
    assert sum(2+max(0,len(ids)-1)+sum(len(mj[o]) for o in ids) for _,_,ids in meta)==row[7]
    return raw

def index(work):
    base=work/'processed/pvldb3_scale'
    stage=json.loads((ROOT/'results/pvldb3_scale/stage.json').read_text())
    assert stage['index']==sha(base/'index.json')
    assert len(stage['stage_sha256'])==9
    for name,s in stage['stage_sha256'].items():
        assert sha(base/name)==s
    data=json.loads((base/'index.json').read_text())['data']
    assert [len(data),sum(r[6] for r in data),sum(r[7] for r in data)]==stage['counts']
    assert len(set(r[0] for r in data))==len(data)
    result=defaultdict(list)
    for row in data:
        day=datetime.date(1970,1,1)+datetime.timedelta(days=min(row[9]))
        result[day.isoformat()].append(row)
    assert len(result)==21
    for day,rows in result.items():
        if day in SAMPLES:
            receipt=ref(SAMPLES[day])
            assert sum(r[6] for r in rows)==receipt['requests']
            assert sum(r[7] for r in rows)==receipt['canonical_B']
    return result

def oh(work):
    stage=work/'processed/eab/openhands/ohs21'
    receipt=ref('ohs21')
    msgs=group(stage,'messages',['sid','ord','parent','role','content','tool_name','tokens','ts','user','extra'],receipt)
    reqs=group(stage,'requests',['sid','turn','ts','tokens','ords'],receipt)
    identity=group(stage,'api',['sid','turn','tenant'],receipt)
    result=[]
    whole=hashlib.sha256()
    for (s,ms),(t,rs),(u,us) in zip(msgs,reqs,identity,strict=True):
        assert s==t==u
        mj=[];mt=[];par=[]
        for m in ms:
            assert m['ord']==len(mj) and m['extra'] is None
            m['usr']=m['user']
            mj.append(run.canonical(m));mt.append(typed(m));par.append(m['parent'])
        meta=[];total=0;tenants=set()
        for j,(r,a) in enumerate(zip(rs,us,strict=True)):
            assert j==r['turn']==a['turn']
            tenants.add(a['tenant'])
            ids=r['ords']
            body=b'['+b','.join(map(mj.__getitem__,ids))+b']'
            total+=len(body)
            whole.update(struct.pack('<Q',len(body)));whole.update(body)
            meta.append((r['ts'],r['tokens'],ids))
        tenant,=tenants
        result.append([s,tenant,None,None,None,len(mj),len(meta),total,(mj,mt,par,meta)])
    assert whole.hexdigest()==receipt['stream_sha256']
    return sorted(result,key=lambda r:r[0])

def daily(work,groups,day):
    if day=='ohs21':return oh(work)
    base=work/'processed/pvldb3_scale'
    rows=[r+[base] for r in groups[day]]
    if day in SAMPLES:
        # Revisit sessions in original shard + source order to compare to S14.
        whole=hashlib.sha256()
        for r in sorted(rows,key=lambda r:(r[2],r[3])):
            mj,mt,par,meta=load(r)
            for _,_,oo in meta:
                body=b'['+b','.join(map(mj.__getitem__,oo))+b']'
                whole.update(struct.pack('<Q',len(body)));whole.update(body)
        assert whole.hexdigest()==ref(SAMPLES[day])['stream_sha256']
    return rows
