#!/bin/sh
set -eu
umask 077
PY=processed/pvldb_final_exp2/venv/bin/python
name=$1
shift
case "$name" in *[!a-zA-Z0-9_]*|"") exit 1;; esac
if [ "$#" -eq 0 ]; then set -- build small swap large; fi
for phase in "$@"; do
  case "$phase" in build|small|swap|large) ;; *) exit 1;; esac
  log=$(mktemp "processed/pvldb_factor_reverse/$name-$phase-XXXXXX")
  echo "$(date +%T) $phase -> $log"
  "$PY" -uB code/pvldb_factor_reverse/run.py "$name" "$phase" > "$log" 2>&1
done
