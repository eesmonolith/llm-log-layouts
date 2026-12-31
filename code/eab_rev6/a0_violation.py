"""A0 (append-only history) violation rates on staged agent / chat windows (rev6, Task A).
A0: request t's message list extends request t-1's list. Main test is at CONTENT level (message identity = (role, tool_name, content), ts ignored), because the stager's ord
identity also includes the per-message ts, and a re-sent identical message that gets a new ts counts as a new ord. The ord-level count (stager's mutated_requests) is reported too.
Mutated = list[t][:len(list[t-1])] != list[t-1].
Types (priority order, one primary type per mutated request):
  echo        only the LAST message of request t-1 (the logged model output) differs from its re-sent form in request t (lcp == len(prev)-1)
  interleave  request t extends an EARLIER request k < t-1 of the session (thread switch / branch; A0 holds per thread)
  disjoint    request t shares no message (role, content) with t-1 and extends no earlier request: a new context inside the session (sub-agent / side call)
  sys_tool    the diff against t-1 touches a system / developer / tool_schema message
  reorder     a message removed from t-1 reappears elsewhere in t
  trunc       net deletion with nothing added (messages dropped)
  compact     deletion plus insertion with fewer bytes added than removed (replace by shorter content)
  edit        any other in-place replacement / insertion before the tail
Bytes (canonical message JSON bytes, same blen as the stager): tail_rewrite = bytes of request t beyond the common prefix with t-1
(what a prefix-delta store must write); changed = bytes of messages in the symmetric difference of the two ord sets.
usage: python -I code/eab_rev6/a0_violation.py <workload/tag> [...]   -> results/eab/rev6/a0/part_<tag>.json (+ per_session_<tag>.csv)"""
from __future__ import annotations
import sys, os, json, csv, collections, difflib
HERE = os.path.dirname(os.path.abspath(__file__)); CODE = os.path.dirname(HERE); sys.path.insert(0, CODE)
import pyarrow.parquet as pq, zstandard
from eab.common import join_msg, mjson, PROCESSED, ROOT  # noqa: E402
OUT = os.path.join(ROOT, "results", "eab", "rev6", "a0")
SYS = {"system", "developer", "tool_schema"}
TYPES = ["echo", "interleave", "disjoint", "sys_tool", "reorder", "trunc", "compact", "edit"]


def lcp(a, b):
    n = min(len(a), len(b)); i = 0
    while i < n and a[i] == b[i]: i += 1
    return i


def run(wt):
    d = os.path.join(PROCESSED, wt); tag = wt.replace("/", "_")
    m = pq.read_table(os.path.join(d, "messages.parquet"), columns=["sid", "ord", "role", "content", "tool_name", "tokens", "ts", "user", "extra"]).to_pydict()
    role, blen, mjs, ckey = {}, {}, collections.defaultdict(dict), collections.defaultdict(dict)
    for i in range(len(m["sid"])):
        s = m["sid"][i]; o = m["ord"][i]
        j = mjson(join_msg(m["role"][i], m["content"][i], m["tool_name"][i], m["tokens"][i], m["ts"][i], m["user"][i], m["extra"][i]))
        mjs[s][o] = j; blen.setdefault(s, {})[o] = len(j.encode("utf-8")); role.setdefault(s, {})[o] = m["role"][i]
        ckey[s][o] = (m["role"][i], m["tool_name"][i], m["content"][i])
    del m
    r = pq.read_table(os.path.join(d, "requests.parquet"), columns=["sid", "turn", "ords"]).to_pydict()
    by = collections.OrderedDict()
    for s, o in zip(r["sid"], r["ords"]): by.setdefault(s, []).append(o)
    cz = zstandard.ZstdCompressor(level=3)
    agg = collections.Counter(); tcnt = collections.Counter(); tbytes = collections.Counter()
    rows = []
    for s, L in by.items():
        bl, rl0 = blen[s], role[s]
        ids = {}; kid = {o: ids.setdefault(k, len(ids)) for o, k in ckey[s].items()}
        kb = {}; rl = {}
        for o in sorted(kid): kb.setdefault(kid[o], bl[o]); rl.setdefault(kid[o], rl0[o])
        LO = L; L = [[kid[o] for o in x] for x in LO]     # content-level lists
        def B(x): return sum(kb[k] for k in x)
        req_bytes = [2 + sum(bl[o] for o in x) + max(len(x) - 1, 0) for x in LO]
        n_mut = 0; n_mut_ord = 0; sess_tail = 0; sess_changed = 0; sess_types = collections.Counter()
        tail_all = 0
        for t, C in enumerate(L):
            P = L[t - 1] if t else []
            l = lcp(P, C)
            tail_all += B(C[l:])
            if t and LO[t][:len(LO[t - 1])] != LO[t - 1]: n_mut_ord += 1
            if t == 0 or l == len(P): continue
            n_mut += 1
            ch = B(set(P) ^ set(C)); tl = B(C[l:])
            sess_tail += tl; sess_changed += ch
            if l == len(P) - 1: ty = "echo"
            else:
                ty = None
                for k in range(t - 2, -1, -1):
                    Rk = L[k]
                    # an earlier request is extended by C, tolerating the echo of its last (output) message; >= 2 messages must match
                    if len(Rk) >= 2 and (C[:len(Rk)] == Rk or C[:len(Rk) - 1] == Rk[:-1]) and len(Rk) - 1 >= 2: ty = "interleave"; break
                if ty is None and not (set(P) & set(C)): ty = "disjoint"
                if ty is None:
                    sm = difflib.SequenceMatcher(None, P, C, autojunk=False)
                    ops = [o for o in sm.get_opcodes() if o[0] != "equal"]
                    if ops and ops[-1][0] == "insert" and ops[-1][1] == len(P): ops = ops[:-1]
                    rem = [x for o in ops for x in P[o[1]:o[2]]]; add = [x for o in ops for x in C[o[3]:o[4]]]
                    if any(rl[x] in SYS for x in rem + add): ty = "sys_tool"
                    elif set(rem) & set(add): ty = "reorder"
                    elif rem and not add: ty = "trunc"
                    elif rem and B(add) < B(rem): ty = "compact"
                    else: ty = "edit"
            tcnt[ty] += 1; tbytes[ty] += tl; sess_types[ty] += 1
        L = LO
        uniq = sorted(bl)
        api_raw = sum(req_bytes); mv_raw = sum(bl.values())
        # compressed sizes: request view = one zstd stream of all bodies of the session; message view = one stream of the unique message rows
        c = cz.compressobj(); api_z = 0
        for x in L:
            api_z += len(c.compress(("[" + ",".join(mjs[s][o] for o in x) + "]").encode())) 
        api_z += len(c.flush())
        mv_z = len(cz.compress("\n".join(mjs[s][o] for o in uniq).encode()))
        rows.append(dict(sid=s, n_req=len(L), n_mut=n_mut, n_mut_ord=n_mut_ord, api_raw=api_raw, mv_raw=mv_raw, api_z=api_z, mv_z=mv_z, tail_all=tail_all, tail_mut=sess_tail, changed=sess_changed,
                         **{"n_" + k: sess_types.get(k, 0) for k in TYPES}))
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, f"per_session_{tag}.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0])); w.writeheader(); w.writerows(rows)
    def S(f, sel=lambda x: True): return sum(x[f] for x in rows if sel(x))
    nreq = S("n_req"); nmut = S("n_mut"); ns = len(rows); nms = sum(1 for x in rows if x["n_mut"] > 0)
    res = dict(workload=wt, sessions=ns, requests=nreq, mutated_requests=nmut, frac_requests=nmut / nreq, mutated_requests_ordlevel=S("n_mut_ord"), mutated_sessions_ordlevel=sum(1 for x in rows if x["n_mut_ord"] > 0),
               mutated_sessions=nms, frac_sessions=nms / ns,
               sessions_gt50pct_mutated=sum(1 for x in rows if x["n_mut"] > 0.5 * x["n_req"]),
               requests_in_mutated_sessions=S("n_req", lambda x: x["n_mut"] > 0))
    for k in TYPES: res["n_" + k] = tcnt.get(k, 0)
    res["mutated_nonecho_nonint"] = nmut - tcnt.get("echo", 0) - tcnt.get("interleave", 0) - tcnt.get("disjoint", 0)
    tot_req_bytes = S("api_raw"); res["request_view_bytes"] = tot_req_bytes
    res["tail_rewrite_bytes_mutated"] = S("tail_mut"); res["tail_rewrite_bytes_all"] = S("tail_all")
    res["changed_bytes_mutated"] = S("changed")
    res["frac_tail_rewrite_of_request_bytes"] = S("tail_mut") / tot_req_bytes
    for k in TYPES: res["tailbytes_" + k] = tbytes.get(k, 0)
    for nm, sel in (("clean", lambda x: x["n_mut"] == 0), ("mut", lambda x: x["n_mut"] > 0)):
        res[f"sessions_{nm}"] = sum(1 for x in rows if sel(x))
        a, b, az, bz = S("api_raw", sel), S("mv_raw", sel), S("api_z", sel), S("mv_z", sel)
        res[f"api_raw_{nm}"] = a; res[f"mv_raw_{nm}"] = b; res[f"api_over_mv_raw_{nm}"] = a / b if b else ""
        res[f"api_z_{nm}"] = az; res[f"mv_z_{nm}"] = bz; res[f"api_over_mv_zstd3_{nm}"] = az / bz if bz else ""
        res[f"mv_over_content_raw_{nm}"] = ""
    json.dump(res, open(os.path.join(OUT, f"part_{tag}.json"), "w"), indent=1)
    print(tag, {k: (round(v, 4) if isinstance(v, float) else v) for k, v in res.items()}, flush=True)


if __name__ == "__main__":
    for wt in sys.argv[1:]: run(wt)
