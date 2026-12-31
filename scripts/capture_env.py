#!/usr/bin/env python3
"""Write the environment of the machine that ran the verification (no host name, no user name, no paths)."""
import json, platform, subprocess, sys, shutil, hashlib, os
def sh(*a):
    try: return subprocess.run(a, capture_output=True, text=True, timeout=20).stdout.strip()
    except Exception: return None
d = dict(python=sys.version.split()[0], platform=platform.platform(), machine=platform.machine(), cpu_count=os.cpu_count())
if sys.platform == "darwin":
    d["cpu"] = sh("sysctl", "-n", "machdep.cpu.brand_string"); d["mem_GiB"] = round(int(sh("sysctl", "-n", "hw.memsize")) / 2**30, 1)
elif sys.platform.startswith("linux"):
    d["mem_GiB"] = round(int(open("/proc/meminfo").read().split()[1]) / 2**20, 1)
ch = shutil.which("clickhouse"); d["clickhouse"] = sh("clickhouse", "--version") if ch else None
if ch: d["clickhouse_binary_sha256"] = hashlib.sha256(open(ch, "rb").read()).hexdigest()
for m in ["numpy", "pandas", "pyarrow", "matplotlib", "duckdb", "zstandard", "psutil", "clickhouse_connect", "PIL"]:
    try: d[m] = __import__(m).__version__
    except Exception: d[m] = None
d["pdftoppm"] = (sh("pdftoppm", "-v") or "") if False else bool(shutil.which("pdftoppm"))
print(json.dumps(d, indent=1))
