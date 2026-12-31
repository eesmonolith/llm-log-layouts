"""macOS only. Scope every operation to the newly built database's active part files."""
import os, ctypes as ct, mmap, sys
from pathlib import Path
assert sys.platform=='darwin'
lib=ct.CDLL(None,use_errno=True)
lib.mmap.restype=ct.c_void_p
class Region:
    def __init__(self,f):
        self.n=f.stat().st_size
        with f.open('rb') as fh:
            self.a=ct.c_void_p(lib.mmap(None,ct.c_size_t(self.n),mmap.PROT_READ,mmap.MAP_SHARED,fh.fileno(),ct.c_longlong(0)))
        assert self.a.value!=ct.c_void_p(-1).value
        self.npages=(self.n+mmap.PAGESIZE-1)//mmap.PAGESIZE
        self.vec=(ct.c_ubyte*self.npages)()
    def evict(self):
        # MS_SYNC | MS_INVALIDATE
        assert lib.msync(self.a,self.n,0x10|2)==0,ct.get_errno()
    def touch(self):
        # One byte of each page is sufficient. Mapping stays read-only.
        for i in range(0,self.n,mmap.PAGESIZE):ct.c_ubyte.from_address(self.a.value+i).value
    def nres(self):
        assert lib.mincore(self.a,self.n,self.vec)==0,ct.get_errno()
        return sum(x&1 for x in self.vec)
    def close(self):
        assert lib.munmap(self.a,self.n)==0
class Fixture:
    def __init__(self,c,root):
        self.files={k:[] for k in ('req','msg','typ')}
        parts=c.query("select database,path from system.parts where active AND database IN ('fact_req','fact_typ','fact_msg')").result_rows
        assert len(parts)==4
        for db,folder in parts:
            p=Path(folder).resolve()
            assert root.resolve() in p.parents
            for f in p.rglob('*'):
                if f.is_file() and f.stat().st_size>0:
                    assert not f.is_symlink() and p in f.resolve().parents
                    self.files[db[5:]].append(Region(f))
        self.pages={k:sum(r.npages for r in a) for k,a in self.files.items()}
    def set(self,c,v,mode):
        if mode=='cold':c.command('SYSTEM DROP MARK CACHE')
        for r in self.files[v]:
            if mode=='cold':r.evict()
            else:r.touch()
        n=self.count(v)
        assert n==(0 if mode=='cold' else self.pages[v]),(mode,v,n,self.pages[v])
        return n
    def count(self,v):return sum(f.nres() for f in self.files[v])
    def close(self):
        for a in self.files.values():
            for f in a:f.close()
