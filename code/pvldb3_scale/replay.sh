#!/bin/sh
# Use a clean workspace with the data paths documented in README.md.
set -eu
umask 077
d=code/pvldb3_scale
p=processed/pvldb3_scale
o=results/pvldb3_scale
python=processed/pvldb_final_exp2/venv/bin/python
test ! -e "$p" && test ! -e "$o" || { echo "Use clean output paths"; exit 1; }
if pgrep -x clickhouse >/dev/null; then echo "Wait for the active server";exit 1;fi
mkdir "$p" "$o"
"$python" -Bu "$d/stage.py" > "$p/source.log" 2>&1
"$python" -Bu "$d/probecheck.py" > "$p/probecheck.log" 2>&1
for tuple in "C typ128 19650" "D msg128 19652" "E req128 19654" "F req16 19656" "G msg16 19658" "H typ16 19660"; do
  set -- $tuple
  "$python" -Bu "$d/fresh.py" "$@" > "$p/$1.log" 2>&1
  "$python" -Bu "$d/inspect_q1.py" "$1/$2"
done
"$python" -Bu "$d/report.py" --final C/typ128 D/msg128 E/req128 F/req16 G/msg16 H/typ16
for tuple in "I msg128 19662" "J typ128 19664"; do
  set -- $tuple
  "$python" -Bu "$d/retrieval.py" "$@" > "$p/$1.log" 2>&1
  "$python" -Bu "$d/inspect_q1.py" "$1/$2"
done
"$python" -Bu "$d/repcheck.py"
"$python" -Bu "$d/note.py"
