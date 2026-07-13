"""LangGraph: 4-step pipeline, SqliteSaver checkpointer, fixed thread_id."""
import sys
from typing import TypedDict

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph

from common import BENCH, do_step

FW = "langgraph"


class S(TypedDict):
    trace: str


def fetch(s: S) -> S:
    return {"trace": do_step(FW, "fetch", s["trace"])}


def enrich(s: S) -> S:
    return {"trace": do_step(FW, "enrich", s["trace"])}


def validate(s: S) -> S:
    return {"trace": do_step(FW, "validate", s["trace"])}


def push(s: S) -> S:
    return {"trace": do_step(FW, "push", s["trace"])}


g = StateGraph(S)
for fn in (fetch, enrich, validate, push):
    g.add_node(fn.__name__, fn)
g.add_edge(START, "fetch")
g.add_edge("fetch", "enrich")
g.add_edge("enrich", "validate")
g.add_edge("validate", "push")
g.add_edge("push", END)

if __name__ == "__main__":
    resume = "--resume" in sys.argv
    with SqliteSaver.from_conn_string(str(BENCH / "langgraph.sqlite")) as cp:
        app = g.compile(checkpointer=cp)
        cfg = {"configurable": {"thread_id": "pdf-001"}}
        out = app.invoke(None if resume else {"trace": "start"}, cfg)
        print(f"  [{FW}] DONE trace={out['trace']}", flush=True)
