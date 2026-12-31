"""Exact one-pass in-scope fractions (mech_scope direct measurement) at synthetic slot orders N for a staged workload, written to <out>/mechanism/scope_direct.csv.
usage: python -I code/eab_rev5/scope_bulk.py <workload> <tag> <N,N,..> <out_dir>"""
import os, sys
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, os.path.dirname(HERE))
from eab_arrival import core as C
out = sys.argv[4]; os.makedirs(os.path.join(out, "mechanism"), exist_ok=True); C.RES = out
from eab_arrival import mech_scope as MS
MS.run(sys.argv[1], sys.argv[2], [int(x) for x in sys.argv[3].split(",")])
