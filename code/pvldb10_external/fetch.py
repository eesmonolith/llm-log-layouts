"""Fetch the single pinned WildClaw trace file to an explicit private path."""
import sys,hashlib,urllib.request
from pathlib import Path
URL='https://huggingface.co/datasets/sammshen/wildclaw-opus-traces/resolve/a8f1321c92433992d5e20b2e38537002084c19ec/data/train.jsonl'
SHA='c0733a7a20b97038ac416c3b8601c8917eaa857ccb1a871254e8163b066b50f1'
if __name__=='__main__':
    import os
    os.umask(0o077)
    path=Path(sys.argv[1])
    if path.exists():raise FileExistsError('Use a new path')
    with urllib.request.urlopen(URL,timeout=50) as resp: data=resp.read(42680184)
    if len(data)!=42680183 or hashlib.sha256(data).hexdigest()!=SHA:raise ValueError('Unrecognized source file')
    with path.open('xb') as f:f.write(data)
    print('Verified public source size and digest.')
