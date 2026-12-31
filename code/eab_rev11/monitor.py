"""Collect the authorized rev11 run, then stop its dedicated GCP VM.

The remote suite is launched separately after its smoke test. This process
keeps running independently of a chat connection and enforces a four-hour cap.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shlex
import subprocess
import time


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("directory", type=Path)
    ap.add_argument("--max-seconds", type=int, default=14460)
    args = ap.parse_args()
    local = args.directory.resolve()
    info = json.loads((local / "run_info.json").read_text())
    run_id, host = info["run_id"], info["host"]
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id) or not re.fullmatch(r"[a-z]+@[0-9.]+", host):
        raise SystemExit("Unexpected run identifier or host")
    remote = "llm-log-layouts/work/rev11/results/" + run_id
    start = time.monotonic()
    last, failures = None, 0
    result = dict(state="monitoring", run_id=run_id)

    def collect():
        return subprocess.run(["rsync", "-a", "--timeout=30", host + ":" + remote + "/", str(local) + "/"],
                              capture_output=True, text=True, timeout=90).returncode

    try:
        while time.monotonic() - start < args.max_seconds:
            command = "cat " + shlex.quote(remote + "/suite_status.json")
            response = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, command],
                                      capture_output=True, text=True, timeout=20)
            if response.returncode:
                failures += 1
                if failures >= 8:
                    raise RuntimeError("Repeated status connection failures")
                time.sleep(30)
                continue
            failures = 0
            state = json.loads(response.stdout)
            current = (state["state"], state.get("stage"))
            if current != last:
                print(json.dumps(dict(utc=datetime.now(timezone.utc).isoformat(), state=current)), flush=True)
                collect()
                last = current
            if state["state"] in ("complete", "failed"):
                result.update(state=state["state"], stage=state.get("stage"), collect_rc=collect())
                break
            time.sleep(30)
        else:
            result.update(state="timeout", collect_rc=collect())
    except BaseException as exc:
        result.update(state="monitor_error", error_type=type(exc).__name__)
        try:
            result["collect_rc"] = collect()
        except Exception:
            result["collect_rc"] = -1
    finally:
        # The root inspected this dedicated, previously stopped VM before launch.
        # Stopping preserves the persistent disk and all remote outputs.
        stop = subprocess.run(["gcloud", "compute", "instances", "stop", info["instance"],
                               "--zone=" + info["zone"], "--quiet"], capture_output=True, text=True, timeout=300)
        result.update(vm_stop_rc=stop.returncode, ended_utc=datetime.now(timezone.utc).isoformat())
        (local / "monitor_result.json").write_text(json.dumps(result, indent=2) + "\n")
        info.update(state=result["state"], vm_stopped=stop.returncode == 0)
        (local / "run_info.json").write_text(json.dumps(info, indent=2) + "\n")
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
