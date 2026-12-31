"""Cross-session duplicate bytes: share whose nearest earlier copy lies within 2 MiB (raw message-view bytes) under N=1 and N=1000.
Also share of cross-session dup bytes whose earlier copy is in a session of the same repository (tenant). Aggregates only.
usage: python -I code/eab_arrival/msgview_diag2.py <outdir>"""
import hashlib, os, sys, json
import numpy as np, pandas as pd
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival import core as C
from eab_arrival.mech_scope import Lite
rows = []
for tag in ("smoke_v2", "full3g_r4"):
    ws = Lite("swe_agent", tag); mj, content, _ = ws.mj()
    role = ws.msg.column("role").to_pylist(); tn = ws.msg.column("tool_name").to_pylist()
    h = [hashlib.blake2b(((role[i] or "") + "\0" + (tn[i] or "") + "\0" + (content[i] or "")).encode(), digest_size=12).digest() for i in range(len(mj))]
    clen = np.array([len(c or "") for c in content]); mlen = ws.mlen + 1
    S = len(ws.sids); sidx = np.repeat(np.arange(S), ws.n_msg)
    ten = np.array(ws.ses.column("tenant").to_pylist())
    for N in (1, 10, 100, 1000):
        perm, _, _ = C.arrival_order(ws.n_req, N); order, _ = ws.message_order(perm)
        cum = np.concatenate([[0], np.cumsum(mlen[order])])
        lastpos, lastses, seen_ses = {}, {}, {}
        tot = xb = within = same_ten = 0
        for p, m in enumerate(order.tolist()):
            k = h[m]; s = sidx[m]; tot += clen[m]
            if k in seen_ses and not (seen_ses[k] == {s}) and s not in seen_ses[k]:
                xb += clen[m]
                if cum[p] - cum[lastpos[k]] <= (2 << 20): within += clen[m]
                if any(ten[t] == ten[s] for t in seen_ses[k]): same_ten += clen[m]
            seen_ses.setdefault(k, set()).add(s); lastpos[k] = p
        rows.append(dict(tag=tag, N=N, xsess_dup_content_share=xb / tot, within2MiB_of_xsess=within / max(xb, 1),
                         same_tenant_of_xsess=same_ten / max(xb, 1)))
        print(rows[-1], flush=True)
pd.DataFrame(rows).to_csv(os.path.join(sys.argv[1], "xsess_dup_by_N.csv"), index=False)
