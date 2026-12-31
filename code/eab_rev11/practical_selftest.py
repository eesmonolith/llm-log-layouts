"""Fast dependency-free oracle and configuration regression checks; no server/data changes."""
import json
from types import SimpleNamespace
import practical as P


class Fake:
    def __init__(self,reply):
        self.reply=iter(reply)
    def query(self,*args,**kwargs):
        return SimpleNamespace(result_rows=next(self.reply))


def main():
    assert P.CONFIGS["B16_W24"]["block_MiB"]==P.CONFIGS["B16_W27"]["block_MiB"]==16
    assert P.CONFIGS["B16_W24"]["codec"]!=P.CONFIGS["B16_W27"]["codec"]
    assert "block_MiB" not in P.CONFIGS["percol128_W27"]
    assert P.CONFIGS["default"]==dict(codec="ZSTD(3)")
    assert P.percentile([1,2,3,4,5],50)==3 and P.percentile([1,2,3,4,5],95)==5
    assert P.cpu_quiet_sample([1,2,3,99],[0,1,2])
    assert not P.cpu_quiet_sample([6,6,6],[0,1,2])
    assert not P.cpu_quiet_sample([0]*15+[21],list(range(16)))
    reassemble=lambda rows: json.dumps(list(rows),separators=(",",":")).encode()
    probe=("fake",3)
    assert P.q1_body(Fake([[("[]",)]]),"test","req",probe,"id",reassemble)==b"[]"
    # Repeated ords and physical result order must preserve logical request order.
    fake=Fake([[([2,1,2],)],[(1,"a"),(2,"b")]])
    assert P.q1_body(fake,"test","msg",probe,"id",reassemble)==b'[["b"],["a"],["b"]]'
    try:
        P.q1_body(Fake([[([2],)],[(1,"a")]]),"test","msg",probe,"id",reassemble)
    except P.CheckFailure:
        pass
    else:
        raise AssertionError("missing message must fail")
    try:
        P.require(False,"expected")
    except P.CheckFailure:
        pass
    else:
        raise AssertionError("oracle false must fail")
    print("PASS practical config isolation, percentile, exact req/msg Q1 and fatal oracle mismatch")


if __name__=="__main__":
    main()
