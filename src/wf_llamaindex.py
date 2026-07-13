"""LlamaIndex Workflows: 4 event-driven steps.

Context.to_dict() is REFUSED inside a step ("only available from handler code"),
so the snapshot must be taken by the handler, at event boundaries. Steps announce
completion via ctx.write_event_to_stream(); the consumer persists the Context.
"""
import asyncio
import json
import sys

from workflows import Context, Workflow, step
from workflows.events import Event, StartEvent, StopEvent

from common import BENCH, do_step

FW = "llamaindex"
SNAP = BENCH / "llamaindex.ctx.json"


class Fetched(Event):
    trace: str


class Enriched(Event):
    trace: str


class Validated(Event):
    trace: str


class Done(Event):  # streamed progress marker
    after: str


class Pipeline(Workflow):
    @step
    async def fetch(self, ctx: Context, ev: StartEvent) -> Fetched:
        t = do_step(FW, "fetch", "start")
        ctx.write_event_to_stream(Done(after="fetch"))
        return Fetched(trace=t)

    @step
    async def enrich(self, ctx: Context, ev: Fetched) -> Enriched:
        t = do_step(FW, "enrich", ev.trace)
        ctx.write_event_to_stream(Done(after="enrich"))
        return Enriched(trace=t)

    @step
    async def validate(self, ctx: Context, ev: Enriched) -> Validated:
        t = do_step(FW, "validate", ev.trace)
        ctx.write_event_to_stream(Done(after="validate"))
        return Validated(trace=t)

    @step
    async def push(self, ctx: Context, ev: Validated) -> StopEvent:
        t = do_step(FW, "push", ev.trace)
        ctx.write_event_to_stream(Done(after="push"))
        return StopEvent(result=t)


async def main() -> None:
    resume = "--resume" in sys.argv
    wf = Pipeline(timeout=120)

    if resume and SNAP.exists():
        ctx = Context.from_dict(wf, json.loads(SNAP.read_text()))
        handler = wf.run(ctx=ctx)
    else:
        handler = wf.run()

    async for ev in handler.stream_events():
        if isinstance(ev, Done):
            SNAP.write_text(json.dumps(handler.ctx.to_dict()))
            print(f"  [{FW}] snapshot after {ev.after}", flush=True)

    print(f"  [{FW}] DONE trace={await handler}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
