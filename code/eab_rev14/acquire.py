"""Pinned anonymous public downloads for the rev14 generalization experiment.

Only metadata, byte counts and hashes are logged. Raw records stay under the
private processed directory and are not copied to the public artifact.
"""
from __future__ import annotations
import argparse
import hashlib
import json
from pathlib import Path
import time
import urllib.parse
import urllib.request

SOURCES = {
    "oasst1": dict(repo="OpenAssistant/oasst1",
        revision="fdf72ae0827c1cda404aff25b6603abec9e3399b", license="apache-2.0",
        files=["README.md", "LICENSE", "data/train-00000-of-00001-b42a775f407cee45.parquet",
               "data/validation-00000-of-00001-134b8fd0c89408b6.parquet"]),
    "wildchat_shard0": dict(repo="allenai/WildChat-1M",
        revision="7d6490e462285cf85d91eabea0f9a954fbddcd1f", license="odc-by",
        files=["README.md", "data/train-00000-of-00014.parquet"]),
    "toolbench_eval": dict(repo="Yhyu13/ToolBench_toolllama_G123_dfs",
        revision="d85025b41bba280e7b3d7edb5edeb4982c71cc32", license="apache-2.0",
        files=["README.md", "toolllama_G123_dfs_eval.json"],
        upstream_repository="https://github.com/OpenBMB/ToolBench",
        upstream_revision="d56fdd89faf8c91fa135090b212bb9057ee5cfc2",
        source_kind="community mirror of ToolBench-derived trajectories; official byte identity unverified"),
    "toolbench_train": dict(repo="Yhyu13/ToolBench_toolllama_G123_dfs",
        revision="d85025b41bba280e7b3d7edb5edeb4982c71cc32", license="apache-2.0",
        files=["README.md", "toolllama_G123_dfs_train.json"],
        upstream_repository="https://github.com/OpenBMB/ToolBench",
        upstream_revision="d56fdd89faf8c91fa135090b212bb9057ee5cfc2",
        source_kind="community mirror of ToolBench-derived trajectories; official byte identity unverified"),
}

def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 << 20), b""): h.update(chunk)
    return h.hexdigest()

def acquire(name, root):
    spec = SOURCES[name]
    dest = root / name / spec["revision"]
    if dest.exists(): raise ValueError("Use a fresh acquisition directory")
    dest.mkdir(parents=True)
    endpoint = f"https://huggingface.co/api/datasets/{spec['repo']}/revision/{spec['revision']}"
    with urllib.request.urlopen(endpoint, timeout=90) as stream: meta = json.load(stream)
    if meta["sha"] != spec["revision"] or meta.get("gated"):
        raise ValueError("Unexpected revision or gated source")
    if meta.get("cardData", {}).get("license") != spec["license"]:
        raise ValueError("Licence metadata changed")
    (dest / "HF_METADATA.json").write_text(json.dumps(meta, indent=2) + "\n")
    rows = []
    for relative in spec["files"]:
        target = dest / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        url = f"https://huggingface.co/datasets/{spec['repo']}/resolve/{spec['revision']}/" + urllib.parse.quote(relative)
        began = time.monotonic()
        temporary = target.with_suffix(target.suffix + ".partial")
        with urllib.request.urlopen(url, timeout=180) as stream, temporary.open("xb") as output:
            while chunk := stream.read(8 << 20): output.write(chunk)
        temporary.replace(target)
        row = dict(file=relative, url=url, bytes=target.stat().st_size, sha256=sha(target),
                   elapsed_seconds=round(time.monotonic() - began, 3))
        rows.append(row)
        print(json.dumps(dict(source=name, file=relative, bytes=row["bytes"], sha256=row["sha256"])), flush=True)
    receipt = dict(status="downloaded_and_hashed", source=name, **spec,
                   anonymous_download=True, downloaded_files=rows,
                   raw_records_printed=False, publicly_released=False,
                   native_provider_requests_verified=False)
    (dest / "SOURCE.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return receipt

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", choices=SOURCES)
    p.add_argument("--root", required=True, type=Path)
    a = p.parse_args()
    acquire(a.source, a.root)
