"""Fresh process for each condition. Check ports again with the harness."""
import os, sys, run
os.umask(0o077)
label,cell,port=sys.argv[1:4]
run.H.HTTP=int(port)
run.H.TCP=int(port)+1
# Release the client pool after all measurements and before server teardown.
# Reuse all run.py code including startup and timing. Only post-run socket handling changes.
orig=run.H.chc
clients=[]
def remember():
    c=orig();clients.append(c);return c
run.H.chc=remember
terminate=run.psutil.Process.terminate
def cleanup(proc):
    for c in clients:c.close_connections()
    terminate(proc)
run.psutil.Process.terminate=cleanup
run.main(label,[cell])
