"""Cold-import cost per framework, measured in a fresh subprocess each time."""
import json
import subprocess
import sys
import time
from pathlib import Path

BENCH = Path(__file__).parent
PY = str(BENCH.parent / ".venv" / "bin" / "python")

PROBE = """
import time, resource, sys
t0 = time.perf_counter()
{imp}
t1 = time.perf_counter()
rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024 / 1024  # macOS: bytes -> MB
print("%.1f %.1f %d" % ((t1-t0)*1000, rss, len(sys.modules)))
"""

CASES = {
    "langgraph": "from langgraph.graph import StateGraph\nfrom langgraph.checkpoint.sqlite import SqliteSaver",
    "llamaindex": "from workflows import Workflow, Context, step\nfrom workflows.events import StartEvent, StopEvent",
    "agno": "from agno.workflow import Workflow, Step\nfrom agno.db.sqlite import SqliteDb",
}

print(f"{'framework':<12} {'import_ms':>10} {'peak_RSS_MB':>12} {'modules':>9}")
print("-" * 47)
for name, imp in CASES.items():
    best = None
    for _ in range(3):  # 3 cold subprocesses, keep the fastest
        out = subprocess.run(
            [PY, "-c", PROBE.format(imp=imp)], capture_output=True, text=True
        )
        if out.returncode != 0:
            print(f"{name:<12} FAILED: {out.stderr.strip().splitlines()[-1][:50]}")
            best = None
            break
        ms, rss, mods = out.stdout.split()
        cand = (float(ms), float(rss), int(mods))
        if best is None or cand[0] < best[0]:
            best = cand
    if best:
        print(f"{name:<12} {best[0]:>10.0f} {best[1]:>12.0f} {best[2]:>9}")
