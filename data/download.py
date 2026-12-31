#!/usr/bin/env python3
"""Pinned download and hash verification of every upstream dataset used by the experiments.

Every source is fetched from its Hugging Face dataset repository at ONE immutable commit (ghcp_release: from a GitHub release tag, checked by sha256) (data/sources.json:
repo, revision, per-file size, sha256 and git blob sha1).  Nothing is taken from a branch head.  A file that is
present with the right size and sha256 is skipped; any mismatch aborts (the partial file is deleted).

usage:
  python3 data/download.py list
  python3 data/download.py fetch  --dest DIR [--source NAME ...]      download + verify (default: the public smoke source `openhands`)
  python3 data/download.py verify --dest DIR [--source NAME ...]      verify files that already exist under DIR (no network)
  (both accept --only SUBSTRING ... to restrict to some files)

Layout: DIR/<source name>/<revision>/<path in repo>.
Sources: openhands swe_agent swe_rebench wildchat oasst1 toolbench_mirror exgentic_v2 ghcp_release (a GitHub release asset of Azure/AzurePublicDataset, pinned by tag and sha256).
Exgentic v2 has NO stated licence (see DATA_LICENSES.md).  `fetch --source exgentic_v2` therefore requires --i-understand-no-licence;
the package never contains any Exgentic record, only this script and aggregate numeric results.
Python >= 3.8, standard library only.
"""
import argparse, hashlib, json, os, sys, time, urllib.parse, urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
MANIFEST = json.loads((HERE / "sources.json").read_text())["sources"]
DEFAULT = ["openhands"]
CHUNK = 8 << 20

def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(CHUNK), b""): h.update(b)
    return h.hexdigest()

def target(dest, name, rel):
    return Path(dest) / name / MANIFEST[name]["revision"] / rel

def check(path, entry):
    return path.is_file() and path.stat().st_size == entry["size"] and sha256_of(path) == entry["sha256"]

def fetch_one(name, entry, dest):
    s = MANIFEST[name]; p = target(dest, name, entry["path"])
    if check(p, entry): print("ok (present)", name, entry["path"], flush=True); return
    p.parent.mkdir(parents=True, exist_ok=True)
    if s.get("url_template"): url = s["url_template"].format(revision=s["revision"], path=urllib.parse.quote(entry["path"]))   # GitHub release asset
    else: url = "https://huggingface.co/datasets/%s/resolve/%s/%s" % (s["repo"], s["revision"], urllib.parse.quote(entry["path"]))
    tmp = p.with_suffix(p.suffix + ".partial"); t0 = time.time()
    req = urllib.request.Request(url, headers={"User-Agent": "pinned-dataset-fetch"})
    h = hashlib.sha256(); n = 0
    with urllib.request.urlopen(req, timeout=180) as r, open(tmp, "wb") as out:
        for b in iter(lambda: r.read(CHUNK), b""): out.write(b); h.update(b); n += len(b)
    if n != entry["size"] or h.hexdigest() != entry["sha256"]:
        tmp.unlink(); sys.exit("HASH/SIZE MISMATCH for %s/%s: got %d bytes sha256 %s, expected %d bytes sha256 %s" % (name, entry["path"], n, h.hexdigest(), entry["size"], entry["sha256"]))
    tmp.replace(p); print("ok (downloaded %.1f MB in %.0f s) %s %s" % (n / 1e6, time.time() - t0, name, entry["path"]), flush=True)

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["list", "fetch", "verify"]); ap.add_argument("--dest"); ap.add_argument("--source", nargs="*")
    ap.add_argument("--i-understand-no-licence", action="store_true")
    ap.add_argument("--only", nargs="*", help="restrict to files whose path contains one of these substrings")
    a = ap.parse_args()
    names = a.source or DEFAULT
    if a.cmd == "list":
        for n, s in MANIFEST.items():
            print("%-17s %s@%s  %d files %.2f GB  licence: %s" % (n, s["repo"], s["revision"][:12], len(s["files"]), s["total_bytes"] / 1e9, s["license_statement"]))
        return
    if not a.dest: ap.error("--dest required")
    for n in names:
        if n not in MANIFEST: ap.error("unknown source " + n)
        if n == "exgentic_v2" and a.cmd == "fetch" and not a.i_understand_no_licence:
            sys.exit("exgentic_v2 has no stated licence; read DATA_LICENSES.md and repeat with --i-understand-no-licence (public, ungated, download for local reproduction only; never redistribute)")
    bad = 0
    for n in names:
        for e in MANIFEST[n]["files"]:
            if a.only and not any(x in e["path"] for x in a.only): continue
            if a.cmd == "fetch": fetch_one(n, e, a.dest)
            else:
                p = target(a.dest, n, e["path"]); ok = check(p, e); bad += not ok
                print("OK  " if ok else "FAIL", n, e["path"])
    if bad: sys.exit("%d file(s) failed verification" % bad)
    print("all files verified against data/sources.json")

if __name__ == "__main__": main()
