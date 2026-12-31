#!/usr/bin/env python3
"""Scan the package for content that must not be published.

HARD failures (exit 1): forbidden file types or directories (parquet/jsonl/arrow/db/zip/pickle, processed/, notes/, .env, keys), absolute personal paths,
host/user names, e-mail addresses, credential-shaped strings, Exgentic or restricted-source record content, files above the size limit, and any file not listed in MANIFEST.sha256
(when --manifest is given).
Restricted-source references and private packaging helpers are hard failures.
Only public input tags and gated names are informational.

usage: python3 scripts/scan_package.py [--root DIR] [--manifest MANIFEST.sha256] [--json OUT.json]
"""
import argparse, hashlib, json, os, re, sys
from pathlib import Path

FORBID_EXT = {".parquet", ".jsonl", ".arrow", ".feather", ".db", ".sqlite", ".duckdb", ".zip", ".gz", ".zst", ".tar", ".pkl", ".pickle", ".npz", ".npy", ".pem", ".key", ".p12"}
ALLOW_EXT = {".pdf"}   # Vector figures are checked separately before release.
FORBID_DIR = {"processed", "notes", ".git", "__pycache__", ".venv", "venv", "build_private", "private_patterns"}
FORBID_NAME = re.compile(r"(^\.env|credential|secret|id_rsa|\.netrc|token)", re.I)
MAX_BYTES = 15 * 2**20
RESTRICTED = re.compile(r"[j]itda|[s]ocroom|[c]odle", re.I)
SENSITIVE = re.compile(RESTRICTED.pattern + r"|studychat|sharechat", re.I)
HARD = [
    ("restricted_source", RESTRICTED),
    ("local_host", re.compile(r"(?i)\b[\w-]+\.local\b|macbook-pro-\d+")),
    ("private_editorial_note", re.compile(r"[T]ODO-verify|review_draft\d+|\[TODO\]")),
    ("abs_path_user", re.compile(r"/Users/[A-Za-z0-9_.-]+|/home/(?!ubuntu\b)[A-Za-z0-9_.-]+|C:\\Users\\")),
    ("personal_name_or_host", re.compile(r"eom-?eunsang|[H]PIC|[j]ustin5324|korea\.ac\.kr|\.[g]uest\b", re.I)),
    ("email", re.compile(r"[A-Za-z0-9_.+-]+@[A-Za-z0-9-]+\.[A-Za-z0-9.-]+")),
    ("credential", re.compile(r"hf_[A-Za-z0-9]{20,}|ghp_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}|sk-[A-Za-z0-9]{20,}|BEGIN (RSA |OPENSSH |EC )?PRIVATE KEY|(?i:password|api[_-]?key|secret)\s*[:=]\s*['\"]?[A-Za-z0-9]{8,}")),
    ("exgentic_content", re.compile(r"\"parts\"\s*:\s*\[|\"gen_ai\.[a-z_.]+\"\s*:\s*\{")),
    ("internal_note_ref", re.compile(r"\bnotes/[A-Za-z0-9_]+\.md|CLAUDE\.md|MEMORY\.md")),
]
INFO = {
    "exgentic_tags": re.compile(r"\b(v2d\d{4}|v2r\d{4}|v2all|v2_all|exgentic)\b", re.I),
    "gated_names": re.compile(r"studychat|sharechat", re.I),
    "icde_word": re.compile(r"\bICDE\b"),
}
TEXT_EXT = {".py", ".sh", ".md", ".txt", ".csv", ".json", ".tex", ".cff", ".xml", ".toml", ".yml", ".yaml", ".cfg", ".cpp", ".sql", ".log", ".patch", ""}
# verification/SCAN_REPORT.json is written after the manifest and is exempt from the manifest check

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1]); ap.add_argument("--manifest", type=Path); ap.add_argument("--json", type=Path)
    a = ap.parse_args(); root = a.root.resolve()
    hard, info, files = [], {k: {} for k in INFO}, []
    for dp, dn, fn in os.walk(root):
        dn[:] = [d for d in dn if d!=".git" and not (d=="build" and Path(dp)==root)]   # build/ is generated output (gitignored)
        rel_dir = Path(dp).relative_to(root)
        for d in list(dn):
            if (Path(dp)/d).is_symlink(): hard.append(("symlink",str(rel_dir / d)))
            if d in FORBID_DIR: hard.append(("forbidden_dir", str(rel_dir / d)))
        for f in fn:
            p = Path(dp) / f; rel = str(p.relative_to(root)); files.append(rel)
            if p.is_symlink(): hard.append(("symlink",rel)); continue
            if f == ".DS_Store": hard.append(("junk_file", rel)); continue
            if p.suffix.lower() in FORBID_EXT or FORBID_NAME.search(f): hard.append(("forbidden_file", rel)); continue
            if p.stat().st_size > MAX_BYTES: hard.append(("too_large", "%s %d bytes" % (rel, p.stat().st_size))); continue
            if f == "MANIFEST.sha256" or p.suffix.lower() in ALLOW_EXT: continue
            if p.suffix.lower() not in TEXT_EXT: hard.append(("unexpected_type", rel)); continue
            if f in {"make_public_code.py","build_package.py","SANITIZED_NOTE_REFS.txt"}:
                hard.append(("private_build_helper", rel))
            if RESTRICTED.search(rel):
                hard.append(("restricted_path",rel))
            try: text = p.read_text(errors="strict")
            except UnicodeDecodeError: hard.append(("not_utf8", rel)); continue
            for name, rx in HARD:
                m = rx.search(text)
                if m: hard.append((name,rel))
            for k, rx in INFO.items():
                n = len(rx.findall(text))
                if n: info[k][rel] = n
    if a.manifest:
        listed = {}
        for line in a.manifest.read_text().splitlines():
            digest, rel = line.split("  ", 1)
            if rel in listed: hard.append(("duplicate_entry",rel))
            listed[rel] = digest
        for rel in files:
            if rel in listed and hashlib.sha256((root / rel).read_bytes()).hexdigest()!=listed[rel]:
                hard.append(("hash_mismatch",rel))
            if rel not in listed and rel != a.manifest.name and rel != "verification/SCAN_REPORT.json": hard.append(("not_in_manifest", rel))
        file_set = set(files)
        for rel in listed:
            if rel not in file_set: hard.append(("manifest_entry_missing", rel))
    rep = dict(root=str(root.name), files=len(files), hard_failures=hard, informational={k: dict(files=len(v), occurrences=sum(v.values()), top=sorted(v.items(), key=lambda x: -x[1])[:12]) for k, v in info.items()})
    rep["informational_full"] = info
    if a.json: a.json.write_text(json.dumps(rep, indent=1) + "\n")
    print("files scanned: %d; hard failures: %d" % (len(files), len(hard)))
    for h in hard[:60]: print("  HARD", *h)
    for k, v in rep["informational"].items(): print("  info %-17s %4d files, %5d occurrences" % (k, v["files"], v["occurrences"]))
    sys.exit(1 if hard else 0)

if __name__ == "__main__": main()
