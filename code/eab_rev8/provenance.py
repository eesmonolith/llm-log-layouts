"""rev8 item 7 (W10): provenance of the public trace files used. HF repo, revision (commit hash recorded by huggingface_hub in .cache/huggingface/download/*.metadata),
HF etag (for LFS files this is the sha256 of the content), and a freshly computed sha256 of the local file. Read-only on the dataset directory.
usage: python -I code/eab_rev8/provenance.py"""
import os as _os
import hashlib, os, glob, csv, json
BASE = _os.environ.get("EAB_DATA", "data") + "/external_traces"
OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "results/eab/rev8/provenance/v2_files.csv")
SRC = [("exgentic_agent_llm_traces_v2", "Exgentic/agent-llm-traces-v2", "v2 (windows v2*)", ["data/train/*.parquet", "README.md", "scripts/*.py"]),
       ("exgentic_agent_llm_traces_v1", "Exgentic/agent-llm-traces", "v1 (windows d0224, d0128, swebench)", ["data/*.parquet", "README.md"]),
       ("openhands_evaluation_outputs", "OpenHands/openhands-evaluation-outputs", "OpenHands ohs21 / ohs22",
        ["outputs/SWE-bench_Lite-test/CodeActAgent/claude-3-5-sonnet-20241022_maxiter_100_N_v2.1-no-hint/*",
         "outputs/SWE-bench_Lite-test/CodeActAgent/claude-3-5-sonnet-20241022_maxiter_100_N_v2.2-no-hint/*", "README.md"])]
def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""): h.update(b)
    return h.hexdigest()
rows = []
for d, repo, role, pats in SRC:
    for pat in pats:
        for p in sorted(glob.glob(os.path.join(BASE, d, pat))):
            rel = os.path.relpath(p, os.path.join(BASE, d)); mp = os.path.join(BASE, d, ".cache/huggingface/download", rel + ".metadata")
            rev = etag = ""
            if os.path.exists(mp):
                l = open(mp).read().split("\n"); rev, etag = l[0], l[1]
            s = sha(p)
            rows.append(dict(hf_repo=repo, role=role, file=rel, bytes=os.path.getsize(p), revision_commit=rev, hf_etag=etag, sha256_local=s,
                             etag_is_sha256=int(len(etag) == 64), etag_matches_local=int(etag == s) if len(etag) == 64 else ""))
            print(repo, rel, flush=True)
with open(OUT, "w", newline="") as fh:
    w = csv.DictWriter(fh, list(rows[0])); w.writeheader(); w.writerows(rows)
