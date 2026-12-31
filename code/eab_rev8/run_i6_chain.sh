#!/bin/zsh
cd "${EAB_ROOT:?set EAB_ROOT}"
for t in v2r0421 v2d0423 ohs21 v2d0224; do EAB8_NOWAIT=1 python3 -I code/eab_rev8/i6_langfuse.py $t >> results/eab/rev8/i6_pg_lz4_langfuse/chain.log 2>&1; done
echo CHAIN6_DONE >> results/eab/rev8/i6_pg_lz4_langfuse/chain.log
