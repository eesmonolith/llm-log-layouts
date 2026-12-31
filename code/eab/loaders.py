"""Loader registry: every workload -> iterator of sessions in the code/k1/model.py contract.

    Session = {"sid": str, "tenant": str|None, "requests": [[message, ...], ...], "meta": {...}}

`meta` is optional loader bookkeeping (dropped_tail etc.); stores ignore it.
Downloaded files are untrusted data: only parquet / json / jsonl / csv are *parsed* (never executed,
never unpickled); config.toml / tools.json are not read at all. Restricted sources
are loaded in memory only; nothing here prints or logs content.

Per-workload semantics (API view, timestamps, users) are declared in REGISTRY and copied into
results/eab/workloads.csv so that every number can be traced to a rule.
"""
from __future__ import annotations

import collections
import csv
import datetime as dt
import glob
import gzip
import json
import os
import re
import sys
from dataclasses import dataclass, field
from typing import Callable, Iterator

import pyarrow.parquet as pq

from .common import (DS, est_tokens, make_msg, prune_none, requests_from_conv, synth_ts, synth_user)

csv.field_size_limit(sys.maxsize)


@dataclass
class Workload:
    name: str
    fn: Callable[..., Iterator[dict]]
    kind: str            # agent | chat | branching
    public: bool
    api_view: str        # native | semi-synthetic
    ts: str              # real | synthetic | day-level
    users: str           # real | derived | synthetic
    q2_pat: str          # substring for Q2b (ASCII, no JSON-escaped characters)
    q3_role: str         # role predicate for Q3c
    notes: str = ""
    kw: dict = field(default_factory=dict)


def _iter_parquet(path, columns=None, batch_rows=256):
    pf = pq.ParquetFile(path)
    for b in pf.iter_batches(batch_size=batch_rows, columns=columns):
        yield from b.to_pylist()


def _repo_owner(instance_id: str):
    # "owner__repo-123" or "owner__repo.commit.xxx"
    if "__" not in instance_id:
        return instance_id, instance_id
    owner, rest = instance_id.split("__", 1)
    repo = re.split(r"[-.]", rest, 1)[0] if rest else rest
    return f"{owner}/{repo}", owner


def _session(sid, tenant, msgs, extra_meta=None):
    reqs, dropped = requests_from_conv(msgs)
    if not reqs:
        return None
    meta = {"dropped_tail": dropped, "n_msgs_src": len(msgs)}
    if extra_meta:
        meta.update(extra_meta)
    return {"sid": sid, "tenant": tenant, "requests": reqs, "meta": meta}


def _schema_msg(tools, sid, user):
    c = tools if isinstance(tools, str) else json.dumps(tools, ensure_ascii=False, separators=(",", ":"))
    return make_msg("tool_schema", c, est_tokens(c), synth_ts(sid, 0), user)


# ===================================================================== agent trajectories (new)
def load_swe_rebench(include_tool_schema=True):
    """nebius/SWE-rebench-openhands-trajectories. One row = one OpenHands trajectory in OpenAI chat format.
    tenant = repo, user = repo owner (derived), ts synthetic (10 s per message)."""
    path = f"{DS}/nebius_SWE-rebench-openhands-trajectories/trajectories.parquet"
    cols = ["trajectory_id", "instance_id", "repo", "trajectory", "tools", "resolved"]
    for r in _iter_parquet(path, cols, 64):
        sid = r["trajectory_id"]
        repo = r["repo"] or r["instance_id"]
        user = repo.split("/")[0]
        msgs = []
        if include_tool_schema and r.get("tools"):
            msgs.append(_schema_msg(prune_none(r["tools"]), sid, user))
        for m in r["trajectory"]:
            i = len(msgs)
            role, content = m["role"], m.get("content")
            tcs = prune_none(m["tool_calls"]) if m.get("tool_calls") else None
            tool = None
            if role == "assistant" and tcs:
                tool = tcs[0].get("function", {}).get("name")
            elif role == "tool":
                tool = m.get("name")
            extra = {}
            if tcs:
                extra["tool_calls"] = tcs
            if m.get("tool_call_id"):
                extra["tool_call_id"] = m["tool_call_id"]
            msgs.append(make_msg(role, content, est_tokens(content, tcs), synth_ts(sid, i), user, tool, extra))
        s = _session(sid, repo, msgs, {"resolved": r.get("resolved")})
        if s:
            yield s


_SWEA_CMD = re.compile(r"```[a-zA-Z]*\n\s*([A-Za-z_][\w\-]*)")


def load_swe_agent_nebius():
    """nebius/SWE-agent-trajectories. role ai->assistant; system text is in system_prompt; training-only
    fields (mask, cutoff_date) dropped. tool_name of an assistant step = first word of its last ``` block
    (derived). tenant = repo from instance_id, user = owner (derived), ts synthetic."""
    files = sorted(glob.glob(f"{DS}/nebius_SWE-agent-trajectories/data/train-*.parquet"))
    for fi, f in enumerate(files):
        for ri, r in enumerate(_iter_parquet(f, ["instance_id", "model_name", "trajectory"], 128)):
            sid = f"{r['instance_id']}#{r['model_name']}#{fi}.{ri}"
            repo, user = _repo_owner(r["instance_id"])
            msgs = []
            for m in r["trajectory"]:
                role = {"ai": "assistant"}.get(m["role"], m["role"])
                content = m.get("text") if m.get("text") is not None else m.get("system_prompt")
                tool = None
                if role == "assistant" and content:
                    cm = _SWEA_CMD.findall(content)
                    tool = cm[-1] if cm else None
                msgs.append(make_msg(role, content, est_tokens(content), synth_ts(sid, len(msgs)), user, tool))
            s = _session(sid, repo, msgs)
            if s:
                yield s


_GYM_FN = re.compile(r"<function=([\w\-]+)>")
_GYM_REPO = re.compile(r"/workspace/([\w\-]+)__([\w\-]+)__")


def load_swe_gym():
    """SWE-Gym/OpenHands-SFT-Trajectories (success split). Messages have role/content only; tool calls are
    inline <function=NAME> text (tool_name derived). tenant/user derived from the /workspace path."""
    f = f"{DS}/SWE-Gym_OpenHands-SFT-Trajectories/data/train.success.oss-00000-of-00001.parquet"
    for ri, r in enumerate(_iter_parquet(f, None, 64)):
        sid = f"swegym:{ri}"
        src = r["messages"]
        rm = None
        for m in src[:3]:
            rm = rm or _GYM_REPO.search(m.get("content") or "")
        repo, user = (f"{rm.group(1)}/{rm.group(2)}", rm.group(1)) if rm else ("unknown", "unknown")
        msgs = []
        for m in src:
            c = m.get("content")
            tool = None
            if m["role"] == "assistant" and c:
                fm = _GYM_FN.findall(c)
                tool = fm[0] if fm else None
            msgs.append(make_msg(m["role"], c, est_tokens(c), synth_ts(sid, len(msgs)), user, tool))
        s = _session(sid, repo, msgs)
        if s:
            yield s


def _flat_content(c):
    if c is None or isinstance(c, str):
        return c
    if isinstance(c, list):
        return "".join((p.get("text") or "") if isinstance(p, dict) else str(p) for p in c)
    return json.dumps(c, ensure_ascii=False)


def load_swe_smith():
    """SWE-bench/SWE-smith-trajectories, tool split shard 4 only (3,012 rows). Kept API fields: role,
    content (list parts flattened to text), tool_calls, tool_call_ids; SWE-agent internals (thought, action,
    agent, message_type, cache_control) dropped. tenant = repo, user = owner (derived), ts synthetic."""
    f = f"{DS}/SWE-smith-trajectories_subset/data/tool-00004-of-00008.parquet"
    for r in _iter_parquet(f, ["messages", "instance_id", "traj_id", "model"], 64):
        sid = r["traj_id"]
        repo, user = _repo_owner(r["instance_id"])
        msgs = []
        for m in json.loads(r["messages"]):
            c = _flat_content(m.get("content"))
            tcs = m.get("tool_calls") or None
            tool = None
            if tcs:
                try:
                    tool = tcs[0]["function"]["name"]
                except Exception:
                    tool = None
            elif m["role"] == "assistant" and m.get("action"):
                tool = str(m["action"]).split(None, 1)[0] if str(m["action"]).strip() else None
            extra = {}
            if tcs:
                extra["tool_calls"] = tcs
            if m.get("tool_call_ids"):
                extra["tool_call_ids"] = m["tool_call_ids"]
            msgs.append(make_msg(m["role"], c, est_tokens(c, tcs), synth_ts(sid, len(msgs)), user, tool, extra))
        s = _session(sid, repo, msgs, {"model": r.get("model")})
        if s:
            yield s


def load_nemotron(include_tool_schema=True):
    """nvidia/Nemotron-Agentic-v1 interactive_agent.jsonl (synthetic tau-bench-style dialogues, CC-BY-4.0).
    tenant = domain (hash of the system prompt prefix, derived), user synthetic, ts synthetic."""
    f = f"{DS}/Nemotron-Agentic-v1_interactive/data/interactive_agent.jsonl"
    with open(f, encoding="utf-8") as fh:
        for line in fh:
            d = json.loads(line)
            sid = d["uuid"]
            src = d["messages"]
            sys0 = next((m.get("content") or "" for m in src if m["role"] == "system"), "")
            tenant = "dom%04x" % (hash_prefix(sys0[:200]) & 0xFFFF)
            user = synth_user(sid)
            msgs = []
            if include_tool_schema and d.get("tools"):
                msgs.append(_schema_msg(d["tools"], sid, user))
            for m in src:
                c = m.get("content")
                tcs = m.get("tool_calls") or None
                tool = tcs[0]["function"]["name"] if tcs else None
                extra = {k: m[k] for k in m if k not in ("role", "content")}
                if not extra.get("reasoning_content"):
                    extra.pop("reasoning_content", None)
                msgs.append(make_msg(m["role"], c, est_tokens(c, tcs, extra.get("reasoning_content")),
                                     synth_ts(sid, len(msgs)), user, tool, extra))
            s = _session(sid, tenant, msgs)
            if s:
                yield s


def hash_prefix(s: str) -> int:
    from .common import h64
    return h64(s, "dom")


_TOUCAN_NAME = re.compile(r"'name':\s*'([^']+)'")


def load_toucan(include_tool_schema=True):
    """Agent-Ark/Toucan-1.5M, two shards (SFT/00000, Kimi-K2/00000). MCP tool-use trajectories.
    SFT: roles tool_call -> assistant, tool_response -> tool (tool_name parsed from the call repr);
    `tools` column becomes a tool_schema pseudo-message. Kimi-K2: role function -> tool; tool declarations
    are already inside the system message. tenant = shard:subset_name, user synthetic, ts synthetic."""
    for shard, f in (("SFT", f"{DS}/Toucan-1.5M_subset/SFT/train-00000-of-00003.parquet"),
                     ("Kimi-K2", f"{DS}/Toucan-1.5M_subset/Kimi-K2/train-00000-of-00040.parquet")):
        cols = ["uuid", "subset_name", "messages"] + (["tools"] if shard == "SFT" else [])
        for r in _iter_parquet(f, cols, 128):
            sid = f"{shard}:{r['uuid']}"
            user = synth_user(sid)
            msgs = []
            if include_tool_schema and shard == "SFT" and r.get("tools"):
                msgs.append(_schema_msg(r["tools"], sid, user))
            pending = collections.deque()
            for m in json.loads(r["messages"]):
                role, c = m["role"], _flat_content(m.get("content"))
                tool, extra = None, {}
                if role == "tool_call":
                    role = "assistant"
                    mm = _TOUCAN_NAME.search(c or "")
                    tool = mm.group(1) if mm else None
                    pending.append(tool)
                elif role == "tool_response":
                    role = "tool"
                    tool = pending.popleft() if pending else None
                elif role == "function":
                    role = "tool"
                    tool = m.get("name")
                elif role == "assistant" and m.get("function_call"):
                    extra["function_call"] = m["function_call"]
                    tool = m["function_call"].get("name")
                msgs.append(make_msg(role, c, est_tokens(c, extra.get("function_call")),
                                     synth_ts(sid, len(msgs)), user, tool, extra))
            s = _session(sid, f"{shard}:{r['subset_name']}", msgs)
            if s:
                yield s


# ===================================================================== chat (new)
def _epoch(x):
    if x is None:
        return None
    if isinstance(x, (int, float)):
        return float(x)
    if isinstance(x, dt.datetime):
        if x.tzinfo is None:
            x = x.replace(tzinfo=dt.timezone.utc)
        return x.timestamp()
    if isinstance(x, str):
        try:
            d = dt.datetime.fromisoformat(x.replace("Z", "+00:00"))
        except Exception:
            return None
        if d.tzinfo is None:
            # naive strings are UTC.
            # Before 2026-10-26 they were parsed as host-local time (KST), i.e. shifted by -9 h.
            d = d.replace(tzinfo=dt.timezone.utc)
        return d.timestamp()
    return None


def load_wildchat():
    """allenai/WildChat-1M (non-toxic release, 14 shards). One row = one conversation.
    Dropped before anything reaches disk: hashed_ip, header, country, state (row and message level).
    user = dense surrogate 'w<rank of first appearance of hashed_ip>' (the hash itself is never stored),
    tenant = model. ts: assistant message timestamp (UTC, server-side, real); a user message inherits the ts
    of the assistant reply that follows it (its own timestamp is null in the dump)."""
    umap = {}
    files = sorted(glob.glob(f"{DS}/WildChat-1M/data/train-*.parquet"))
    cols = ["conversation_hash", "model", "timestamp", "conversation", "hashed_ip"]
    for f in files:
        for r in _iter_parquet(f, cols, 512):
            hip = r.get("hashed_ip") or ""
            u = umap.get(hip)
            if u is None:
                u = umap[hip] = "w%07d" % len(umap)
            conv = r["conversation"]
            t_conv = _epoch(r.get("timestamp"))
            ts = [_epoch(m.get("timestamp")) for m in conv]
            nxt = t_conv
            for i in range(len(conv) - 1, -1, -1):  # back-fill user ts from the following assistant ts
                if ts[i] is None:
                    ts[i] = nxt if nxt is not None else t_conv
                nxt = ts[i]
            msgs = []
            for m, t in zip(conv, ts):
                c = m.get("content")
                extra = {"language": m.get("language"), "redacted": m.get("redacted"),
                         "toxic": m.get("toxic"), "turn_identifier": m.get("turn_identifier")}
                msgs.append(make_msg(m["role"], c, est_tokens(c), t if t is not None else 0.0, u, None, extra))
            s = _session(r["conversation_hash"], r.get("model"), msgs)
            if s:
                yield s


def load_oasst2():
    """OpenAssistant/oasst2 (train + validation parquet, deleted messages and their subtrees removed).
    Each root-to-leaf path is one session (sid = tree_id:leaf_id); messages on shared prefixes are the same
    dict objects across paths. role prompter -> user. user = author user_id (real, pseudonymous; differs
    per message), tenant = language of the root, ts = created_date (real, UTC)."""
    files = sorted(glob.glob(f"{DS}/oasst2/data/*.parquet"))
    cols = ["message_id", "parent_id", "user_id", "created_date", "text", "role", "lang", "deleted",
            "message_tree_id"]
    rows = {}
    for f in files:
        for r in _iter_parquet(f, cols, 4096):
            if not r["deleted"]:
                rows[r["message_id"]] = r
    kids = collections.defaultdict(list)
    roots = []
    for mid, r in rows.items():
        p = r["parent_id"]
        if p is None:
            roots.append(mid)
        elif p in rows:
            kids[p].append(mid)
    for v in kids.values():
        v.sort(key=lambda m: (rows[m]["created_date"], m))
    cache = {}

    def msg(mid):
        m = cache.get(mid)
        if m is None:
            r = rows[mid]
            role = "user" if r["role"] == "prompter" else r["role"]
            m = cache[mid] = make_msg(role, r["text"], est_tokens(r["text"]), _epoch(r["created_date"]),
                                      r["user_id"])
        return m

    roots.sort(key=lambda m: (rows[m]["created_date"], m))
    for root in roots:
        tenant = rows[root]["lang"]
        stack = [(root, [root])]
        leaves = []
        while stack:
            node, path = stack.pop()
            ch = kids.get(node)
            if not ch:
                leaves.append(path)
            else:
                for c in reversed(ch):
                    stack.append((c, path + [c]))
        for path in leaves:
            s = _session(f"{rows[root]['message_tree_id']}:{path[-1]}", tenant, [msg(x) for x in path])
            if s:
                yield s
        for path in leaves:
            for x in path:
                cache.pop(x, None)


# ===================================================================== existing five (k1 feasibility)
def load_studychat():
    """StudyChat: one row = one logged API interaction (system + history + prompt) + response. NATIVE API view:
    request t = row.messages + [response]. History messages inherit the ts of the interaction in which the same
    (position, role, content) first appeared; prompt and response get the interaction ts (real, ms -> s).
    user = userId (real, pseudonymous), tenant = semester."""
    chats = collections.defaultdict(list)
    with open(f"{DS}/StudyChat/data.jsonl", encoding="utf-8") as fh:
        for line in fh:
            d = json.loads(line)
            chats[d["chatId"]].append((d["interactionCount"], d["timestamp"], d["userId"], d.get("semester"),
                                       d["messages"], d["response"]))
    for cid in chats:
        rs = sorted(chats[cid], key=lambda x: (x[0], x[1]))
        user, tenant = rs[0][2], rs[0][3]
        prev = []
        reqs = []
        for _, tms, _, _, hist, resp in rs:
            t = tms / 1000.0
            cur = []
            for i, m in enumerate(hist):
                key = (m["role"], m["content"])
                if i < len(prev) and prev[i][0] == key:
                    cur.append(prev[i])
                else:
                    cur.append((key, make_msg(m["role"], m["content"], est_tokens(m["content"]), t, user)))
            cur.append((("assistant", resp), make_msg("assistant", resp, est_tokens(resp), t, user)))
            reqs.append([x[1] for x in cur])
            prev = cur
        yield {"sid": cid, "tenant": tenant, "requests": reqs, "meta": {"dropped_tail": 0, "native_api": True}}
    del chats


def load_sharechat():
    """sharechat (5 platforms). One row = one message (url = conversation). role llm -> assistant.
    ts = message_create_time, else create_time, else synthetic. user synthetic (one per conversation),
    tenant = platform."""
    for f in sorted(glob.glob(f"{DS}/sharechat/*_results_final_language_filtered.csv")):
        plat = os.path.basename(f).split("_")[0]
        conv = collections.defaultdict(list)
        with open(f, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                try:
                    mi = int(float(r["message_index"]))
                except Exception:
                    mi = 0
                conv[r["url"]].append((mi, r["role"], r["plain_text"], r.get("message_create_time"),
                                       r.get("create_time")))
        for url, ms in conv.items():
            ms.sort(key=lambda x: x[0])
            sid = f"{plat}:{url}"
            user = synth_user(sid, 100000)
            msgs = []
            for mi, role, txt, mct, ct in ms:
                role = "assistant" if role == "llm" else role
                t = _num_ts(mct) or _num_ts(ct) or synth_ts(sid, len(msgs))
                msgs.append(make_msg(role, txt, est_tokens(txt), t, user))
            s = _session(sid, plat, msgs)
            if s:
                yield s
        del conv


def _num_ts(x):
    if x is None or x == "":
        return None
    try:
        v = float(x)
        return v / 1000.0 if v > 1e11 else v
    except Exception:
        return _epoch(x)


def load_devgpt():
    """DevGPT: ChatGPT sharings cited from GitHub, deduplicated by sharing URL across the 10 cumulative
    snapshots (first occurrence). Conversations [{Prompt, Answer}] -> user/assistant messages; ListOfCode is
    not added (it duplicates code inside Answer) and HTMLContent is excluded. ts = DateOfConversation
    (day-level) + 1 s per message. user = derived from the citing source Author, tenant = source Type."""
    seen = set()
    for f in sorted(glob.glob(f"{DS}/DevGPT/extracted/DevGPT/snapshot_*/*_sharings.json")):
        with open(f, encoding="utf-8") as fh:
            d = json.load(fh)
        for src in d.get("Sources", []):
            for sh in src.get("ChatgptSharing") or []:
                convs = sh.get("Conversations") or []
                u = sh.get("URL")
                if not convs or u in seen:
                    continue
                seen.add(u)
                try:
                    t0 = dt.datetime.strptime(sh.get("DateOfConversation") or "", "%B %d, %Y").replace(
                        tzinfo=dt.timezone.utc).timestamp()
                except Exception:
                    t0 = synth_ts(u, 0)
                user = synth_user(str(src.get("Author")), 100000)
                msgs = []
                for c in convs:
                    for role, txt in (("user", c.get("Prompt") or ""), ("assistant", c.get("Answer") or "")):
                        msgs.append(make_msg(role, txt, est_tokens(txt), t0 + len(msgs), user))
                s = _session(u, src.get("Type"), msgs)
                if s:
                    yield s






# ===================================================================== registry
_AG = "Traceback (most recent call last)"
REGISTRY = {w.name: w for w in [
    Workload("swe_rebench", load_swe_rebench, "agent", True, "semi-synthetic", "synthetic", "derived", _AG, "tool",
             "OpenHands; tool schemas prepended as a tool_schema message to every request"),
    Workload("swe_agent", load_swe_agent_nebius, "agent", True, "semi-synthetic", "synthetic", "derived", _AG,
             "user", "SWE-agent; observations are role=user; tool_name parsed from command block"),
    Workload("swe_gym", load_swe_gym, "agent", True, "semi-synthetic", "synthetic", "derived", _AG, "user",
             "OpenHands SFT, inline <function=> calls"),
    Workload("swe_smith", load_swe_smith, "agent", True, "semi-synthetic", "synthetic", "derived", _AG, "tool",
             "1 of 8 tool-split shards"),
    Workload("nemotron", load_nemotron, "agent", True, "semi-synthetic", "synthetic", "synthetic", "order",
             "tool", "synthetic tau-bench-style dialogues; tool schemas prepended"),
    Workload("toucan", load_toucan, "agent", True, "semi-synthetic", "synthetic", "synthetic", "error", "tool",
             "2 of 136 shards (SFT, Kimi-K2)"),
    Workload("wildchat", load_wildchat, "chat", True, "semi-synthetic", "real", "derived", "Python", "user",
             "hashed_ip/header/country/state dropped; user = dense surrogate"),
    Workload("oasst2", load_oasst2, "branching", True, "semi-synthetic", "real", "real", "Python", "user",
             "root-to-leaf path = session; shared prefixes across paths"),
    Workload("studychat", load_studychat, "chat", True, "native", "real", "real", "python", "user",
             "logged API interactions (history replayed by the client)"),
    Workload("sharechat", load_sharechat, "chat", True, "semi-synthetic", "real", "synthetic", "Python", "user",
             "shared conversations from 5 platforms"),
    Workload("devgpt", load_devgpt, "chat", True, "semi-synthetic", "day-level", "derived", "python", "user",
             "dedup by sharing URL"),
]}

PUBLIC = [n for n, w in REGISTRY.items() if w.public]
RESTRICTED = [n for n, w in REGISTRY.items() if not w.public]


def load(name: str, **kw) -> Iterator[dict]:
    w = REGISTRY[name]
    return w.fn(**{**w.kw, **kw})
