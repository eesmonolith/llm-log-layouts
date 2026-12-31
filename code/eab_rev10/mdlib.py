"""tiny markdown helpers for the rev10 README generators"""
import csv, os
def rd(p): return list(csv.DictReader(open(p)))
def md(rows, cols=None, hdr=None, fmt=None):
    cols = cols or list(rows[0]); hdr = hdr or cols
    s = "| " + " | ".join(hdr) + " |\n|" + "---|" * len(cols) + "\n"
    for r in rows: s += "| " + " | ".join(str((fmt or {}).get(c, lambda x: x)(r[c]) if c in (fmt or {}) else r[c]) for c in cols) + " |\n"
    return s
def num(x, d=2):
    try: return f"{float(x):.{d}f}"
    except Exception: return str(x)
