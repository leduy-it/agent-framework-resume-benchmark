"""Agno: 4-step pipeline, SqliteDb, fixed session_id. Custom-function executors."""
import sys

from agno.db.sqlite import SqliteDb
from agno.workflow import Step, Workflow
from agno.workflow.types import StepInput, StepOutput

from common import BENCH, do_step

FW = "agno"


def _mk(name):
    def _f(step_input: StepInput) -> StepOutput:
        prev = step_input.previous_step_content or "start"
        return StepOutput(content=do_step(FW, name, str(prev)))

    _f.__name__ = name
    return _f


wf = Workflow(
    name="pdf-pipeline",
    db=SqliteDb(db_file=str(BENCH / "agno.sqlite")),
    steps=[Step(name=n, executor=_mk(n)) for n in ("fetch", "enrich", "validate", "push")],
)

if __name__ == "__main__":
    resume = "--resume" in sys.argv
    out = wf.run(input="start", session_id="pdf-001")
    print(f"  [{FW}] DONE trace={out.content}", flush=True)
