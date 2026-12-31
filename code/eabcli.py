"""Launcher usable under `python -I` (isolated mode drops cwd from sys.path).
usage: python -I code/eabcli.py <module> [args...]   e.g.  eabcli.py profile_all --collect"""
import os, runpy, sys
CODE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, CODE)
mod = sys.argv[1]
sys.argv = [mod] + sys.argv[2:]
runpy.run_module("eab." + mod, run_name="__main__", alter_sys=True)
