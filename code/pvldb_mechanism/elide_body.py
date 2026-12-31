"""Change ONLY the unframed, sorted request-body payload. All outputs are aggregate."""
from pathlib import Path
import codecs, itertools, argparse, ctypes as C, hashlib, json, sys
sys.path.insert(0,str(Path(__file__).resolve().parent))
from section_ledger import sections, reencode, ROOT, HOME, ORDER
from native_regroup import compressed_frames
from measure_serializations import load_indices, load_dictionary, original_digests, digest_file

def arrays(data):
    """Parse concatenated JSON without a side channel for reduced array lengths."""
    dec = codecs.getincrementaldecoder('utf8')()
    parse = json.JSONDecoder().raw_decode
    at, text, pos = 0, '', 0
    while pos < len(text) or at < len(data):
        try:
            _, end = parse(text,pos)
        except json.JSONDecodeError:
            if at >= len(data):
                raise
            next_at = min(at + (1<<20),len(data))
            text = text[pos:] + dec.decode(data[at:next_at],final=next_at==len(data))
            at,pos = next_at,0
            continue
        yield text[pos:end]
        pos=end

def measure(tag,receipts):
    stage = HOME/'processed/eab'/('openhands' if tag=='ohs21' else 'exgentic')/tag
    frozen = json.loads((ROOT.parent/'serializations'/(tag+'.json')).read_text())
    for f,key in frozen['staged_inputs_sha256'].items():
        assert digest_file(stage/f) == key
    digests,total = original_digests(stage/'api.parquet')
    turns = load_indices(stage/'requests.parquet')
    msgs = load_dictionary(stage/'messages.parquet')
    assert set(turns)==set(msgs)
    reduced = bytearray()
    receipt = json.loads((receipts/(tag+'.json')).read_text())
    f, = [f for f in receipt['layout']['api']['files'] if f['raw_bytes']==total]
    cuts = list(itertools.accumulate(f['blocks']))
    assert cuts[-1]==total
    projected = [0]
    def retain(position,data):
        while len(projected)<=len(cuts) and cuts[len(projected)-1]<=position+len(data):
            projected.append(len(reduced)+max(0,cuts[len(projected)-1]-position))
        reduced.extend(data)
    nfirst = nrepeat = empty = longest = size = 0
    original = hashlib.sha256()
    for sid in sorted(turns):
        seen = {}
        for ords in turns[sid]:
            new = 0
            retain(size,b"[")
            start = size+1
            for i in ords:
                if i not in seen:
                    if new:
                        retain(start-1,b',')
                    retain(start,msgs[sid][i])
                    new+=1
                    nfirst += 1
                else:
                    nrepeat += 1
                    longest = max(longest,start-seen[i])
                seen[i] = start
                start += len(msgs[sid][i])+1
            size = start+int(not ords)
            retain(size-1,b']')
            empty += not new
    del msgs
    # Decode with ordinal lists, never using the original messages as a dictionary.
    lines = arrays(reduced)
    n = 0
    for sid in sorted(turns):
        known = {}
        for t,ords in enumerate(turns[sid]):
            text = next(lines)
            new_ids = [o for o in dict.fromkeys(ords) if o not in known]
            # JSONDecoder returns character offsets. Keep the source bytes of every object.
            p = 1
            for j,i in enumerate(new_ids):
                if j:
                    assert text[p]==','
                    p+=1
                _,stop = json.JSONDecoder().raw_decode(text,p)
                known[i] = text[p:stop].encode('utf-8')
                p=stop
            assert text[0]=='[' and text[p:]==']'
            body = b'[' + b','.join(known[i] for i in ords) + b']'
            assert hashlib.sha256(body).digest()==digests.pop((sid,t))
            original.update(body)
            n+=1
    assert not digests and n==frozen['canonical_requests_verified'] and size==total and next(lines,None) is None
    assert projected[-1]==len(reduced) and len(projected)==len(cuts)+1
    addr = C.addressof(C.c_char.from_buffer(reduced))
    split = [b-a for a,b in zip(projected,projected[1:])]
    projected_B=sum(len(reencode(addr+a,b-a,27)) for a,b in zip(projected,projected[1:]) if b>a)
    projected_wide=sum(len(reencode(addr+a,b-a,29)) for a,b in zip(projected,projected[1:]) if b>a)
    body_path=Path(receipt['layout']['api']['part_path'])/f['file']
    split_wide=sum(len(reencode(C.addressof(block),len(block),29)) for block,_,_ in compressed_frames(body_path))
    return dict(sample=tag,split512_B=split_wide,projected512_B=projected_wide,source_cuts=cuts,projected_lengths=split,projected128_B=projected_B,requests=n,body_B=total,body_sha256=original.hexdigest(),
                first=nfirst,repeats=nrepeat,empty_after_elision=empty,nearest_max_B=longest,
                elided_body_B=len(reduced),elided_sha256=hashlib.sha256(reduced).hexdigest(),
                first128=sections(reencode(addr,len(reduced),27)),
                first512=sections(reencode(addr,len(reduced),29)))

if __name__=='__main__':
    if not __debug__:
        raise RuntimeError('Assertions required')
    ap=argparse.ArgumentParser()
    ap.add_argument('samples',nargs='*')
    ap.add_argument('--receipts',type=Path,default=ROOT/'receipts')
    ap.add_argument('--output',type=Path,default=ROOT/'projected')
    a=ap.parse_args()
    a.output.mkdir(exist_ok=True,parents=True)
    for tag in a.samples or ORDER:
        rec=measure(tag,a.receipts)
        (a.output/(tag+'.json')).write_text(json.dumps(rec,indent=2)+'\n')
        print(tag,rec['requests'],rec['first512']['zstd_B'],flush=True)
