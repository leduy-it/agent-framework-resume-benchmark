# Agent Framework Crash-Resume Benchmark

**LangGraph vs LlamaIndex Workflows vs Agno — what actually happens when your pipeline dies mid-run.**

Most framework comparisons are written from marketing pages and adjectives ("lightweight", "production-ready", "fast"). This repo does the opposite: it runs the **same 4-step pipeline** on all three frameworks, sends a real `SIGKILL` in the middle of step 3, restarts, and **counts how many times each step actually executed**.

That count is the whole argument.

## TL;DR — the one table that matters

Pipeline: `fetch → enrich → validate → push`. Process is killed with `SIGKILL` inside `validate`, then re-run with the same thread/session id.

| Step | LangGraph | LlamaIndex | Agno |
|---|---|---|---|
| `fetch` | 1 | 1 | **2** |
| `enrich` | 1 | **2** | **2** |
| `validate` ← crash site | 2 | 2 | 2 |
| `push` | 1 | 1 | 1 |

- **LangGraph replays exactly one step** — the one that died. Completed work is never redone.
- **LlamaIndex replays two steps** — the crashed step plus the one before it. Its recovery point is the event-queue boundary, not the step boundary.
- **Agno replays the entire pipeline from step 1.** Same `session_id`, same database, still re-runs `fetch`. **Agno has no crash-resume.** Its documented "resume" is for runs *paused by human-in-the-loop*, not for a killed process.

If each step is an LLM call, that table is a bill. A crash at step 3 under Agno means paying for steps 1 and 2 again, every time.

## Why the difference exists — look at the disk, not the docs

```
langgraph.sqlite   (28,672 bytes)  tables=['checkpoints', 'writes']
   checkpoints: 6 rows
   writes: 9 rows
agno.sqlite        (32,768 bytes)  tables=['agno_sessions', 'agno_schema_versions']
   agno_sessions: 1 rows
   agno_schema_versions: 1 rows
llamaindex.ctx.json ( 1,154 bytes)  hand-written snapshot
```

LangGraph writes a **chain of checkpoints plus pending writes**, one per superstep. Agno writes **a single session row**. LlamaIndex writes nothing on its own — it exposes `Context.to_dict()` / `Context.from_dict()` and leaves persistence to you (the JSON above is written by our own code).

This is the physical reason one framework resumes and another doesn't. It isn't about which team is smarter; it's about what each one chose to durably record.

## Part 1 — How the three frameworks actually model a workflow

### LlamaIndex Workflows — event-driven, deliberately not a DAG

Each step is a method decorated with `@step`. It consumes an `Event` and returns another `Event`; the returned event activates whichever step's type annotation accepts it. From the [docs](https://developers.llamaindex.ai/python/framework/understanding/workflows/): *"Branches are ordinary `if` statements that return different event types. Loops are steps that return an event handled by an earlier step."*

Key API: `StartEvent`, `StopEvent`, custom Pydantic `Event` subclasses, `ctx.store` for shared state, `ctx.send_event()` to emit dynamically, `ctx.collect_events()` to fan-in, `handler.stream_events()` for streaming.

Its agent layer is built on the same primitive: `FunctionAgent`, `ReActAgent`, `CodeActAgent`, and `AgentWorkflow` for multi-agent handoff. **Agents are just pre-built workflows** — a genuinely clean architecture. ([agent docs](https://developers.llamaindex.ai/python/framework/understanding/agent/))

### LangGraph — explicit state schema with reducers

You declare a `StateGraph` with a typed state schema. Fields can carry a **reducer** (signature `(Value, Value) -> Value`) that decides how concurrent writes merge. Nodes, edges, conditional edges, and the `Send` API for dynamic fan-out. You must call `.compile()` before running.

Persistence is the differentiator: checkpointers (`InMemorySaver`, `SqliteSaver`, `PostgresSaver` / `AsyncPostgresSaver`) snapshot state **at every superstep**, keyed by `thread_id`. When a node fails mid-superstep, LangGraph retains the pending writes of nodes that *did* succeed in that superstep, so resuming doesn't re-run them. `interrupt` (requires a checkpointer) gives human-in-the-loop; historical checkpoints give time travel; `Store` gives cross-thread long-term memory. ([persistence docs](https://docs.langchain.com/oss/python/langgraph/persistence))

### Agno — step DAG, batteries included

Primitives: `Step` (executor is an `Agent`, a `Team`, a plain Python function, or a nested `Workflow`), composed with `Steps`, `Parallel`, `Condition`, `Loop`, `Router`. Custom functions take `StepInput` and return `StepOutput`. Session state is deep-copied into nested workflows and merged back out. `store_events=True` persists events to SQLite/Postgres.

The docs position Workflows for *"predictable, repeatable execution"* with audit trails, and `Team` for free-form agent collaboration. ([overview](https://docs.agno.com/workflows/overview) · [building workflows](https://docs.agno.com/workflows/building-workflows))

## Part 2 — The experiment

### Method

`src/common.py` gives every step the same body:

1. Append the step name to a ledger file **before doing any work**.
2. Sleep for `WORK_SECONDS` (simulating real work).
3. If `CRASH_AT` matches this step, call `os.kill(os.getpid(), signal.SIGKILL)`.

`SIGKILL` matters: no `atexit`, no `finally`, no graceful shutdown, no chance for the framework to flush anything it hadn't already committed. That's what a real OOM-kill, a spot-instance reclaim, or `kill -9` looks like.

Because the ledger is appended *before* the work, counting lines after `run 1` (crash) + `run 2` (resume) tells you exactly which steps were re-executed. No instrumentation to trust, no framework self-reporting.

Every framework gets the same 4 steps, the same fixed run identifier, and a persistent store on disk.

### Cold import cost

Three cold subprocesses each, fastest kept:

| Framework | import (ms) | peak RSS | modules loaded |
|---|---|---|---|
| llamaindex | **139** | **36 MB** | **337** |
| langgraph | 366 | 70 MB | 907 |
| agno | **472** | **87 MB** | 936 |

Wall-clock import time moves with the filesystem cache — a second run on a warm cache gave 95 / 234 / 322 ms for the same three. **The ordering, the RSS, and the module counts did not change.** Treat the millisecond column as relative, not absolute; RSS and module count are the stable signal.

**Agno is the heaviest of the three to import**, not the lightest — the opposite of what its reputation suggests.

### The "microsecond agent" claim, tested

Agno is widely cited for microsecond-scale agent instantiation. That claim is **true**:

```
agno Agent() instantiation      : median =      9.7 us  (n=1000)
langgraph StateGraph()+compile(): median =    137.5 us  (n=1000)
```

But it measures *object construction*, not framework footprint, and not runtime behavior. In any pipeline where a step is an LLM call taking seconds, the difference between 9.7 µs and 137.5 µs is noise. It is a real number that answers a question almost nobody has.

### Friction found while building this (not in any doc)

- **Agno**: `SqliteDb` fails at runtime with `ModuleNotFoundError: sqlalchemy`, and after installing that, `ModuleNotFoundError: fastapi`. Two undeclared runtime dependencies for basic persistence.
- **LlamaIndex**: calling `ctx.to_dict()` inside a step is rejected — `ContextStateError: to_dict is only available from handler code, not from within steps`. Snapshots must be taken from the handler via `stream_events()`. This is why the LlamaIndex implementation is the longest.

### Lines of code, same workflow

| Framework | LOC |
|---|---|
| Agno | 31 |
| LangGraph | 48 |
| LlamaIndex | 81 |

Agno is the most concise — partly because it doesn't do the expensive thing (checkpointing).

## How to choose

- **Long-running, expensive, must survive a crash** → **LangGraph**. It is the only one of the three with real durable execution, and this benchmark shows it.
- **Retrieval over documents is the actual hard problem** → **LlamaIndex**. That's what it was built for; the workflow engine is a clean bonus, and it's the lightest to import.
- **Short-lived agents, minimal ceremony, orchestration doesn't need to survive a kill** → **Agno**. Genuinely the nicest DX and the least code. Just don't put it in charge of a pipeline whose steps cost money.

A common and defensible answer is to use more than one: Agno (or a plain SDK) at the leaf for individual agent calls, and a durable engine — LangGraph, or your own checkpointed orchestrator — above it.

## Reproduce

```bash
python3.11 -m venv .venv
.venv/bin/pip install -r requirements.txt
bash run_crash_test.sh          # the crash/resume ledger
.venv/bin/python src/measure.py # cold import cost
```

Raw, unedited outputs from the run described above are committed under [`results/`](results/).

## Caveats — what this does NOT prove

- Steps are deterministic sleeps, **not real LLM calls**. This isolates orchestration behavior; it does not measure model quality, token cost, or latency under real load.
- Single machine (Apple M4, macOS), single run shape, no concurrency or fan-out. A parallel/`Send`-style workload could behave differently.
- Agno's lack of crash-resume is a **design choice, not a bug** — its documented resume targets human-in-the-loop pauses. This benchmark measures what happens on `SIGKILL`, which is a different question than the one Agno set out to answer. If your workflows are short and cheap, this finding may not matter to you at all.
- LlamaIndex's 2-step replay reflects *our* snapshot strategy (persist at streamed-event boundaries). A more careful acknowledgement scheme could likely narrow it to one step. The point is that you must build that yourself; LangGraph ships it.
- Framework versions move fast. Everything here is pinned below and was true on the date of the run.

## Environment

```
Python 3.11.14 · Darwin 25.2.0 arm64 · Apple M4

agno                        2.7.2
langgraph                   1.2.9
langgraph-checkpoint        4.1.1
langgraph-checkpoint-sqlite 3.1.0
llama-index-workflows       2.22.2
pydantic                    2.13.4
SQLAlchemy                  2.0.51
fastapi                     0.139.0
openai                      2.45.0
```

## License

MIT
