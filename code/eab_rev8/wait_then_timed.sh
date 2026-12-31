#!/bin/zsh
cd "${EAB_ROOT:?set EAB_ROOT}"
until grep -q "DONE ohs21" results/eab/rev8/i6_pg_lz4_langfuse/chain.log; do sleep 5; done
pkill -f run_i6_chain.sh; pkill -f i6_langfuse.py; sleep 3
code/eab_rev8/run_timed_chain.sh
