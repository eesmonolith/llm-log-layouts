"""Q2 literals: same deterministic selection as tier-2 (3 per class); literals stay in processed/ (private), results get digests only."""
import json, os, hashlib
import common_fx as F
import patterns as P  # tier-2 module
for tag in F.TAGS:
    sel = P.select(tag); p = os.path.join(F.WORK, f"patterns_{tag}.json"); json.dump(sel, open(p, "w"), indent=1)
    dg = {k: [dict(sha256=hashlib.sha256(x["pattern"].encode()).hexdigest()[:16], sessions=x["sessions"], sessions_total=x["sessions_total"]) for x in v] for k, v in sel.items()}
    json.dump(dg, open(os.path.join(F.OUT, f"q2_literals_{tag}.json"), "w"), indent=1); print(tag, dg)
