#!/bin/zsh
cd "${EAB_ROOT:?set EAB_ROOT}"
for t in v2r0421 ohs21 d0224 v2d0224; do python3 -I code/eab_rev8/i2_jitter.py $t >> results/eab/rev8/i2_jitter/chain.log 2>&1; done
echo CHAIN_DONE >> results/eab/rev8/i2_jitter/chain.log
