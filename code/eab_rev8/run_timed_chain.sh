#!/bin/zsh
# rev8 timed experiments, run one after another (no concurrent jobs); each script logs the 1-min load average at the start of every timed cell (waits up to 120-180 s for < 4)
cd "${EAB_ROOT:?set EAB_ROOT}"
export EAB8_MAXWAIT=4     # the 1-min load average never fell below 4 in this session (desktop services + my own server): do not wait, log the load at every cell
L=results/eab/rev8/timed_chain.log
run() { echo "$(date +%H:%M:%S) START $*" >> $L; python3 -I "$@" >> $L 2>&1; echo "$(date +%H:%M:%S) END $* exit $?" >> $L; }
run code/eab_rev8/i4_optimize.py d0224 --modes forced,bg,live
run code/eab_rev8/i5_queries.py d0224 --reps 5
run code/eab_rev8/i4_optimize.py v2d0224 --modes forced,bg,live
run code/eab_rev8/i5_queries.py v2d0224 --reps 5
run code/eab_rev8/i4_optimize.py ohs21 --modes forced,bg
run code/eab_rev8/i5_queries.py ohs21 --reps 5
run code/eab_rev8/i4_optimize.py v2r0421 --modes forced,bg
run code/eab_rev8/i4_optimize.py v2d0423 --modes forced,bg
run code/eab_rev8/i4_optimize.py d0128 --modes forced,bg
run code/eab_rev8/i5_queries.py v2d0224 --reps 5 --systems pg --pgcodec lz4 --nogin
run code/eab_rev8/i6_pg_lz4_bytes.py d0224 v2d0224 ohs21 v2r0421 v2d0423 d0128
EAB8_NOWAIT=1 run code/eab_rev8/i6_langfuse.py v2d0224
echo TIMED_CHAIN_DONE >> $L
