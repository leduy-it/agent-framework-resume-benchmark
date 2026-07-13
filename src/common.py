"""Shared harness: side-effect ledger + real SIGKILL, so 'resume' claims are measurable.

Every step body appends one line to <fw>.effects.log BEFORE doing work. After a crash
and a resume, counting lines tells us exactly which steps were re-executed.
"""
import os
import signal
import sys
import time
from pathlib import Path

BENCH = Path(__file__).parent
CRASH_AT = os.environ.get("CRASH_AT")  # step name to die inside of
WORK_SECONDS = float(os.environ.get("WORK_SECONDS", "0.4"))


def ledger(fw: str) -> Path:
    return BENCH / f"{fw}.effects.log"


def do_step(fw: str, name: str, payload: str) -> str:
    """Record the execution, burn real time, then maybe die uncleanly."""
    with open(ledger(fw), "a") as f:
        f.write(f"{name}\n")
    print(f"  [{fw}] executing {name}", flush=True)
    time.sleep(WORK_SECONDS)
    if CRASH_AT == name:
        print(f"  [{fw}] SIGKILL inside {name}", flush=True)
        sys.stdout.flush()
        os.kill(os.getpid(), signal.SIGKILL)  # no atexit, no finally, no mercy
    return f"{payload}|{name}"
