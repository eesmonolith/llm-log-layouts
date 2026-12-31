#!/usr/bin/env python3
"""Write MANIFEST.sha256 (sha256sum format) for every file of the package except build/ and the manifest itself."""
import hashlib, os
from pathlib import Path
root = Path(__file__).resolve().parents[1]; rows = []
for dp, dn, fn in os.walk(root):
    dn[:] = sorted(d for d in dn if d not in (".git", "__pycache__", "work") and not (d=="build" and Path(dp)==root))
    for f in sorted(fn):
        p = Path(dp) / f
        if f in ("MANIFEST.sha256", ".DS_Store") or p.relative_to(root).as_posix() == "verification/SCAN_REPORT.json": continue   # written after the manifest
        rows.append("%s  %s" % (hashlib.sha256(p.read_bytes()).hexdigest(), p.relative_to(root)))
(root / "MANIFEST.sha256").write_text("\n".join(rows) + "\n"); print(len(rows), "files")
