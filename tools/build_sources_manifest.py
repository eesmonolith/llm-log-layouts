#!/usr/bin/env python3
"""Maintainer tool: regenerate data/sources.json from the Hugging Face API at the pinned revisions.

For every file the manifest stores size, sha256 and the git blob sha1.  LFS files use the
sha256 published by the hub (lfs.oid); small non-LFS files are downloaded once to compute sha256
and the git blob sha1 is re-checked.  Only metadata is written; no dataset content is stored.
Network access to huggingface.co is required.  Usage: python3 tools/build_sources_manifest.py [--out data/sources.json]
"""
import argparse, hashlib, json, re, sys, urllib.parse, urllib.request
from pathlib import Path

OH = "outputs/SWE-bench_Lite-test/CodeActAgent/claude-3-5-sonnet-20241022_maxiter_100_N_v2.%d-no-hint/"
SOURCES = {
 "openhands": dict(repo="OpenHands/openhands-evaluation-outputs", revision="aa8977805b4cefd317001d80ddf1ad52790e9d23",
   license="MIT (dataset card)", select=["README.md", OH % 1 + "output.jsonl", OH % 1 + "metadata.json", OH % 2 + "output.jsonl", OH % 2 + "metadata.json"],
   used_for="OH run 1 (window ohs21, 300 sessions / 8,475 requests) and OH run 2 (ohs22, 299 sessions / 8,022 requests); public OH replay cohort"),
 "swe_agent": dict(repo="nebius/SWE-agent-trajectories", revision="68195a1450865274106246d0d0296a1d6807b88e",
   license="CC-BY-4.0 (dataset card)", select="all", used_for="SWE-agent 3 GB window (full3g_r4), interleaving schedules"),
 "swe_rebench": dict(repo="nebius/SWE-rebench-openhands-trajectories", revision="35455389ab51bf5e2306bfd436ef72d0f98bf882",
   license="CC-BY-4.0 (dataset card)", select="all", used_for="SWE-rebench 3 GB and 10 GB windows (full3g_v2, full10g_v2), interleaving schedules"),
 "wildchat": dict(repo="allenai/WildChat-1M", revision="7d6490e462285cf85d91eabea0f9a954fbddcd1f",
   license="ODC-BY (dataset card; additional AI2 terms on the card)", select=["README.md", "data/train-00000-of-00014.parquet"], used_for="general-chat replay cohort (shard 0 only)"),
 "oasst1": dict(repo="OpenAssistant/oasst1", revision="fdf72ae0827c1cda404aff25b6603abec9e3399b",
   license="Apache-2.0 (dataset card)", select=["README.md", "LICENSE", "data/train-00000-of-00001-b42a775f407cee45.parquet", "data/validation-00000-of-00001-134b8fd0c89408b6.parquet"], used_for="single-turn negative / general-chat replay cohorts"),
 "toolbench_mirror": dict(repo="Yhyu13/ToolBench_toolllama_G123_dfs", revision="d85025b41bba280e7b3d7edb5edeb4982c71cc32",
   license="Apache-2.0 (dataset card of the community mirror)", select=["README.md", "toolllama_G123_dfs_eval.json", "toolllama_G123_dfs_train.json"],
   used_for="tool-trajectory replay cohort; community mirror of ToolBench-derived trajectories, official byte identity unverified"),
 "exgentic_v2": dict(repo="Exgentic/agent-llm-traces-v2", revision="ccd4c607cb708b4bb9e043bdc63a9013df35a9bc",
   license="NONE STATED (no licence field, tag or text on the dataset card at 2026-12-05)", select="all",
   used_for="7 of the 8 headline samples, query log B, the 30 GB joined log, four of five sweep logs, three of four audit logs"),
}

def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "dataset-manifest-builder"}), timeout=120) as r:
        return r.read(), r.headers

def tree(repo, rev):
    url = "https://huggingface.co/api/datasets/%s/tree/%s?recursive=true" % (repo, rev); out = []
    while url:
        body, hdr = get(url); out += json.loads(body)
        m = re.search(r'<([^>]+)>;\s*rel="next"', hdr.get("Link", "")); url = m.group(1) if m else None
    return [x for x in out if x["type"] == "file"]

def blob_sha1(data): return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--out", type=Path, default=Path(__file__).resolve().parents[1] / "data/sources.json"); a = ap.parse_args()
    res = {}
    for name, s in SOURCES.items():
        meta = json.loads(get("https://huggingface.co/api/datasets/%s/revision/%s" % (s["repo"], s["revision"]))[0])
        assert meta["sha"] == s["revision"], name
        files = tree(s["repo"], s["revision"]); sel = None if s["select"] == "all" else set(s["select"])
        have = {f["path"] for f in files}
        if sel: assert sel <= have, (name, sel - have)
        rows = []
        for f in sorted(files, key=lambda x: x["path"]):
            if sel is not None and f["path"] not in sel: continue
            row = dict(path=f["path"], size=f["size"], git_blob_sha1=f["oid"])
            if "lfs" in f: row["sha256"] = f["lfs"]["oid"]; assert f["lfs"]["size"] == f["size"]
            else:
                assert f["size"] <= 200 * 2**20, f
                data = get("https://huggingface.co/datasets/%s/resolve/%s/%s" % (s["repo"], s["revision"], urllib.parse.quote(f["path"])))[0]
                assert len(data) == f["size"] and blob_sha1(data) == f["oid"], f["path"]; row["sha256"] = hashlib.sha256(data).hexdigest()
            rows.append(row)
        res[name] = dict(repo=s["repo"], revision=s["revision"], license_statement=s["license"], hub_license_field=meta.get("cardData", {}).get("license"),
                         hub_license_tags=[t for t in meta.get("tags", []) if t.startswith("license")], gated=bool(meta.get("gated")),
                         hub_last_modified=meta.get("lastModified"), used_for=s["used_for"], total_bytes=sum(r["size"] for r in rows), files=rows)
        print(name, len(rows), "files", sum(r["size"] for r in rows), "bytes", "license field:", res[name]["hub_license_field"], file=sys.stderr)
    a.out.parent.mkdir(parents=True, exist_ok=True); a.out.write_text(json.dumps(dict(schema=1, sources=res), indent=1) + "\n")
if __name__ == "__main__": main()
