#!/usr/bin/env bash
# Local-to-VM deployment is owned by the main session. Run this only ON the VM.
# EAB_ROOT and EAB11_OUT must be selected explicitly; no output overwrites.
set -euo pipefail
: "${EAB_ROOT:?Set the existing staged work root}"
: "${EAB11_OUT:?Set a NEW practical output directory}"
if [[ -e "$EAB11_OUT" ]]; then
  echo 'Refusing existing output directory' >&2
  exit 2
fi
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
PRACTICAL_PYTHON=${PRACTICAL_PYTHON:-$HOME/llm-log-layouts/artifact/.venv/bin/python}
PRACTICAL_TIMEOUT=${PRACTICAL_TIMEOUT:-14400}
PRACTICAL_CPUS=${PRACTICAL_CPUS:-0-15}
timeout --signal=TERM --kill-after=60 "$PRACTICAL_TIMEOUT" taskset -c "$PRACTICAL_CPUS" \
  "$PRACTICAL_PYTHON" -I "$SCRIPT_DIR/practical.py" "$@"
"$PRACTICAL_PYTHON" -I "$SCRIPT_DIR/practical_summary.py" "$EAB11_OUT"
