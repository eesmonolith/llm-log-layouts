"""Target 1--3%, verify complete sets before SQL. Never export literal strings."""
from base import *
import collections,hashlib
pat=re.compile(rb"(?<![A-Za-z0-9+/=_])[A-Za-z]{6,14}(?![A-Za-z0-9+/=_])")
def text(r):
    return b'\n'.join((json.loads(x)['content'] or '').encode() for x in R.load(r)[0])
def main():
    data=check()['data']
    base=read(R.PAT)
    words=[v['pattern'].encode() for group in ('rare','medium','common') for v in base[group]]
    assert len(set(words))==9 and all(re.fullmatch(rb'[a-zA-Z]{6,14}',w) for w in words)
    counts=collections.Counter()
    hits={w:[] for w in words}
    for i,r in enumerate(data):
        s=text(r)
        counts.update(set(pat.findall(s)))
        for w in words:
            if w in s:hits[w].append(i)
    assert [len(hits[w]) for w in words[-3:]]==[8194,6255,6058]
    n=len(data)
    def usable(w):return .01<=len(hits[w])/n<=.03
    rare=[w for w in words[:3] if usable(w)]
    extras=[]
    if len(rare)<3:
        extras=sorted((w for w,c in counts.items() if .01<=c/n<=.03 and w not in hits),key=lambda w:(abs(counts[w]-.02*n),w))[:12]
        for w in extras:hits[w]=[]
        for i,r in enumerate(data):
            s=text(r)
            for w in extras:
                if w in s:hits[w].append(i)
        rare+=sorted((w for w in extras if usable(w)),key=lambda w:(abs(len(hits[w])-.02*n),w))[:3-len(rare)]
    assert len(rare)==3
    mid=min(words[3:6],key=lambda w:abs(len(hits[w])/n-.3))
    choice=rare+([mid] if .2<=len(hits[mid])/n<=.4 else [])+[words[-3]]
    tag=['rare1','rare2','rare3']+(['medium'] if mid in choice else [])+['common']
    private={k:dict(word=w.decode(),rows=hits[w]) for k,w in zip(tag,choice)}
    save(P/'targets.json',private)
    info={k:dict(count=len(hits[w]),fraction=len(hits[w])/n,apr21_index=(words.index(w) if w in words else None),
                 sha256=hashlib.sha256(w).hexdigest(),set_hash=R.digest(hits[w])) for k,w in zip(tag,choice)}
    save(O/'oracle.json',dict(targets=info,source_sessions=n,script=sha(Path(__file__)),stage=sha(R.O/'stage.json'),
            original_hits=[len(hits[w]) for w in words],extra_hits=[len(hits[w]) for w in extras],private=sha(P/'targets.json')))
    print('Original counts', [len(hits[w]) for w in words],'final', {k:v['count'] for k,v in info.items()})
if __name__=='__main__':main()
