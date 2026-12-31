"""SYNTHETIC LLM request-log generator (no real data). Produces the loader format of model.py.

Knobs
  n_sessions, turns (mean user turns / session), n_tenants, users_per_tenant
  sys_share        P(session uses one of its tenant's shared system prompts verbatim);
                   otherwise a unique persona prefix + the tenant's shared tool schemas
  tool_rate        P(another agent tool step) after a user turn (max 4 steps / turn)
  reread_rate      P(read_file returns a file already in the tenant pool)
  near_dup_rate    P(a re-read file was slightly edited since last read: 1-3 line edits)
  mutation_rate    fraction of sessions whose context is mutated (TrajectoryDB-style)
  mutation_event   per-turn P(a mutation event) in a mutating session
  mutation_mix     weights of (truncation, compaction, edit)
                   truncation: drop 2-6 oldest non-system messages
                   compaction: replace all but system + last 2 with a summary message that
                               quotes excerpts of the dropped assistant/tool messages
                   edit      : rewrite an earlier tool output (truncate to 30-70% + marker,
                               or redact 1-3 spans)
  multi_user_rate  P(session has a second human participant; 30% of its user turns)
  secret_rate      P(user message carries a unique marker 'SECRET<user>#n' (erasure tests))
Requests are emitted after every user message and after every tool output.
"""
from __future__ import annotations

import json

import numpy as np

TOOLS = ("read_file", "grep", "run_tests")


class _Text:
    def __init__(self, rng, vocab=6000):
        self.rng = rng
        lens = rng.integers(2, 11, size=vocab)
        letters = np.array(list("abcdefghijklmnopqrstuvwxyz"))
        self.words = ["".join(rng.choice(letters, size=L)) for L in lens]
        p = 1.0 / np.arange(1, vocab + 1) ** 1.1
        self.p = p / p.sum()
        self.cdf = np.cumsum(self.p)

    def _idx(self, k):
        return np.searchsorted(self.cdf, self.rng.random(k))

    def text(self, nbytes):
        k = max(1, int(nbytes) // 6)
        w = self.words
        return " ".join(w[i] for i in self._idx(k).tolist())

    def code(self, nbytes):
        lines = []
        size = 0
        w = self.words
        while size < nbytes:
            ind = "    " * int(self.rng.integers(0, 4))
            ii = self._idx(int(self.rng.integers(2, 9))).tolist()
            kind = self.rng.random()
            if kind < 0.15:
                ln = f"{ind}def {w[ii[0]]}_{w[ii[-1]]}({', '.join(w[i] for i in ii[1:-1])}):"
            elif kind < 0.5:
                ln = f"{ind}{w[ii[0]]} = {w[ii[1]]}({', '.join(w[i] for i in ii[2:])})"
            elif kind < 0.65:
                ln = f"{ind}# {' '.join(w[i] for i in ii)}"
            else:
                ln = f"{ind}return {' + '.join(w[i] for i in ii)}"
            lines.append(ln)
            size += len(ln) + 1
        return "\n".join(lines)


def _tok(s):
    return len(s.encode("utf-8")) // 4 + 4 if s else 4


def generate(n_sessions=100, turns=8, n_tenants=4, users_per_tenant=8, sys_prompts_per_tenant=3,
             sys_share=0.8, tool_rate=0.6, reread_rate=0.4, near_dup_rate=0.2,
             mutation_rate=0.0, mutation_event=0.3, mutation_mix=(0.4, 0.3, 0.3),
             multi_user_rate=0.1, secret_rate=0.3, file_size=(800, 6000), seed=0):
    """Return a list of sessions (SYNTHETIC)."""
    rng = np.random.default_rng(seed)
    T = _Text(rng)
    tenants = []
    for ti in range(n_tenants):
        schemas = "\n".join(json.dumps({"name": f"{t}_{ti}", "description": T.text(300),
                                        "parameters": {"type": "object", "properties": {
                                            w: {"type": "string", "description": T.text(60)}
                                            for w in T.text(40).split()[:4]}}})
                            for t in TOOLS)
        prompts = [T.text(int(rng.integers(800, 2500))) + "\n\n# Tools\n" + schemas
                   for _ in range(sys_prompts_per_tenant)]
        tenants.append({"name": f"tenant{ti}", "schemas": schemas, "prompts": prompts,
                        "users": [f"t{ti}u{j}" for j in range(users_per_tenant)], "files": []})
    secret_ctr = [0]
    sessions = []
    mix = np.array(mutation_mix, dtype=float)
    mix = mix / mix.sum()

    def msg(role, content, user, ts, tool=None):
        m = {"role": role, "content": content}
        if tool is not None:
            m["tool_name"] = tool
        m["tokens"] = _tok(content)
        m["ts"] = round(ts, 3)
        m["user"] = user
        return m

    for si in range(n_sessions):
        ten = tenants[int(rng.integers(n_tenants))]
        u = ten["users"][int(rng.integers(len(ten["users"])))]
        v = None
        if rng.random() < multi_user_rate and len(ten["users"]) > 1:
            others = [x for x in ten["users"] if x != u]
            v = others[int(rng.integers(len(others)))]
        ts = float(rng.uniform(0, 30 * 86400))
        if rng.random() < sys_share:
            sysc = ten["prompts"][int(rng.integers(len(ten["prompts"])))]
        else:
            sysc = T.text(int(rng.integers(800, 2500))) + "\n\n# Tools\n" + ten["schemas"]
        ctx = [msg("system", sysc, "sys:" + ten["name"], ts)]
        reqs = []
        mutating = rng.random() < mutation_rate
        n_turns = max(1, int(rng.poisson(turns)))
        assistants = []

        def emit():
            reqs.append(list(ctx))

        for _ in range(n_turns):
            ts += float(rng.exponential(40)) + 1
            author = v if (v is not None and rng.random() < 0.3) else u
            c = T.text(int(rng.integers(40, 600)))
            if rng.random() < secret_rate:
                secret_ctr[0] += 1
                c += f" SECRET<{author}>#{secret_ctr[0]}"
            if author == v and assistants:
                q = assistants[int(rng.integers(len(assistants)))]
                a = int(rng.integers(0, max(1, len(q) - 200)))
                c += "\n> " + q[a:a + 200]
            ctx.append(msg("user", c, author, ts))
            emit()
            steps = 0
            while steps < 4 and rng.random() < tool_rate:
                steps += 1
                tool = TOOLS[int(rng.choice(3, p=[0.6, 0.25, 0.15]))]
                files = ten["files"]
                if tool == "read_file":
                    if files and rng.random() < reread_rate:
                        fi = int(rng.integers(len(files)))
                        if rng.random() < near_dup_rate:
                            lines = files[fi][1].split("\n")
                            for _e in range(int(rng.integers(1, 4))):
                                j = int(rng.integers(len(lines)))
                                if rng.random() < 0.5:
                                    lines[j] = T.code(40)
                                else:
                                    lines.insert(j, T.code(40))
                            files[fi][1] = "\n".join(lines)
                    else:
                        files.append([f"src/{T.text(8).split()[0]}_{len(files)}.py",
                                      T.code(int(rng.integers(*file_size)))])
                        fi = len(files) - 1
                    path, body = files[fi]
                    args = json.dumps({"path": path})
                    out = f"{path}\n" + body
                elif tool == "grep" and files:
                    pat = T.text(8).split()[0]
                    picks = [files[int(rng.integers(len(files)))] for _ in range(3)]
                    out = "\n".join(f"{p}:{k + 1}:{ln}" for p, b in picks
                                    for k, ln in enumerate(b.split("\n")[:8]))
                    args = json.dumps({"pattern": pat})
                else:
                    tool = "run_tests"
                    args = json.dumps({"cmd": "pytest -q"})
                    out = "\n".join(f"test_{T.text(8).split()[0]} {'PASSED' if rng.random() < .8 else 'FAILED'}"
                                    f" [{int(rng.integers(0, 100))}%]" for _ in range(int(rng.integers(5, 40))))
                ts += float(rng.exponential(5)) + 0.5
                ctx.append(msg("assistant", args, u, ts, tool=tool))
                ts += float(rng.exponential(3)) + 0.1
                ctx.append(msg("tool", out, u, ts, tool=tool))
                emit()
            ts += float(rng.exponential(10)) + 1
            a = T.text(int(rng.integers(200, 1500)))
            if rng.random() < 0.3 and ctx[-1]["role"] == "tool":
                o = ctx[-1]["content"]
                k = int(rng.integers(0, max(1, len(o) - 300)))
                a += "\n```\n" + o[k:k + 300] + "\n```"
            assistants.append(a)
            ctx.append(msg("assistant", a, u, ts))
            # ---- context mutation (applies to later requests)
            if mutating and len(ctx) > 4 and rng.random() < mutation_event:
                kind = int(rng.choice(3, p=mix))
                if kind == 0:
                    k = int(rng.integers(2, 7))
                    if len(ctx) - 1 > k + 1:
                        ctx = [ctx[0]] + ctx[1 + k:]
                elif kind == 1:
                    dropped = ctx[1:-2]
                    src = [m for m in dropped if m["role"] in ("assistant", "tool") and m["content"]]
                    parts = []
                    for _q in range(min(3, len(src))):
                        m = src[int(rng.integers(len(src)))]
                        a0 = int(rng.integers(0, max(1, len(m["content"]) - 300)))
                        parts.append(m["content"][a0:a0 + int(rng.integers(100, 300))])
                    summ = "Summary of the conversation so far:\n" + "\n".join(parts) + "\n" + T.text(200)
                    ctx = [ctx[0], msg("user", summ, u, ts)] + ctx[-2:]
                else:
                    idx = [i for i, m in enumerate(ctx) if m["role"] == "tool" and len(m["content"]) > 400]
                    if idx:
                        i = idx[int(rng.integers(len(idx)))]
                        old = ctx[i]["content"]
                        if rng.random() < 0.5:
                            cut = int(len(old) * rng.uniform(0.3, 0.7))
                            new = old[:cut] + f"\n[... {len(old) - cut} bytes truncated ...]"
                        else:
                            new = old
                            for _r in range(int(rng.integers(1, 4))):
                                a0 = int(rng.integers(0, len(new) - 30))
                                new = new[:a0] + "[REDACTED]" + new[a0 + int(rng.integers(5, 30)):]
                        m2 = dict(ctx[i])
                        m2["content"] = new
                        m2["tokens"] = _tok(new)
                        ctx[i] = m2
        sessions.append({"sid": f"s{si:05d}", "tenant": ten["name"], "requests": reqs})
    return sessions


def user_with_most_sessions(sessions):
    from collections import Counter
    c = Counter()
    for s in sessions:
        us = {m["user"] for r in s["requests"] for m in r if not m["user"].startswith("sys:")}
        c.update(us)
    return c.most_common(1)[0][0]
