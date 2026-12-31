#!/bin/bash
# W7: CLP (clp-s 0.14.1 Linux arm64 .deb, run in a Lima Ubuntu VM: 6 vCPU, 10 GB; macOS has no release binary and the source build failed) on SWE-rebench 3 GB and WildChat 3 GB, bulk and N=1000.
cd "${EAB_ROOT:?set EAB_ROOT}"
OUT=results/eab/rev5/baselines/clp.jsonl; mkdir -p results/eab/rev5/baselines
for W in "swe_rebench full3g_v2" "wildchat full3g_v2"; do
  set -- $W
  for N in 1 1000; do
    D=processed/eab_rev5/clp_in/$1_$N
    python3 -I code/eab_rev5/clp_export.py $1 $2 $N $D > results/eab/rev5/logs/clp_export_$1_$N.log 2>&1
    for V in req msg idx; do
      limactl shell clp -- python3 "$PWD/code/eab_rev5/clp_vm.py" "$PWD/$D" $V /tmp/clpwork | python3 -c "import sys,json; d=json.loads(sys.stdin.read().strip().splitlines()[-1]); d.update(workload='$1', tag='$2', N=$N); print(json.dumps(d))" >> $OUT
      echo "$1 N=$N $V done $(date +%T)"
    done
    rm -f $D/req.jsonl $D/msg.jsonl $D/idx.jsonl
  done
done
echo done > results/eab/rev5/logs/clp_DONE
