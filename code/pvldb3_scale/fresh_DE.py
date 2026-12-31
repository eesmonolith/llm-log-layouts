"""Fresh process for each condition. Check ports again with the harness."""
import os, sys, run
os.umask(0o077)
label,cell,port=sys.argv[1:4]
run.H.HTTP=int(port)
run.H.TCP=int(port)+1
run.main(label,[cell])
