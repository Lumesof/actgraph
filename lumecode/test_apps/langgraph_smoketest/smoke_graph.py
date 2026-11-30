"""The LangGraph graph of the smoke app.

`left` and `right` are registered leaves that run in parallel as Promise
tasks. Each one counts its runs in this process per `(thread_id, run, node)`
and adds `<node>:<run>:<count>` to `trail`, so a leaf that ran twice shows a
count of 2 in the output. Each one also writes one custom stream record,
`{"leaf": <node>}`. `left` sleeps `<seconds>` first when `mode` is
`sleep:<seconds>`.

`approve` runs in the driver after both leaves. When `mode` is `ask` it calls
`interrupt()` and stores the resume value in `approval`; otherwise it writes
nothing, so a later run on the resumed thread keeps it.
"""

from __future__ import annotations

import operator
import time
from collections import Counter
from typing import Annotated, Any, TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.config import get_stream_writer
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from lumecode.lumesof.langgraph.v1.actgraph_compile import registered_leaf

LEAVES = ("left", "right")
APPROVE_NODE = "approve"
ASK_MODE = "ask"
SLEEP_MODE_PREFIX = "sleep:"
INTERRUPT_QUESTION = "approve the run?"

_RUNS: Counter[tuple[str, str, str]] = Counter()


class SmokeState(TypedDict, total=False):
    run: str
    mode: str
    trail: Annotated[list[str], operator.add]
    approval: str


def _leaf(name: str):
    def node(state: SmokeState, config: RunnableConfig) -> dict[str, Any]:
        threadId = config["configurable"]["thread_id"]
        run = state.get("run", "")
        mode = state.get("mode", "")
        _RUNS[(threadId, run, name)] += 1
        get_stream_writer()({"leaf": name})
        if name == "left" and mode.startswith(SLEEP_MODE_PREFIX):
            time.sleep(float(mode.removeprefix(SLEEP_MODE_PREFIX)))
        return {"trail": [f"{name}:{run}:{_RUNS[(threadId, run, name)]}"]}

    return node


def _approve(state: SmokeState) -> dict[str, Any]:
    if state.get("mode") == ASK_MODE:
        return {"approval": interrupt(INTERRUPT_QUESTION)}
    return {}


def buildGraph() -> StateGraph:
    """The builder; `compile_on_actgraph` runs it on ActGraph and `compile` in process."""

    builder = StateGraph(SmokeState)
    for name in LEAVES:
        builder.add_node(name, registered_leaf(_leaf(name)))
        builder.add_edge(START, name)
    builder.add_node(APPROVE_NODE, _approve)
    builder.add_edge(list(LEAVES), APPROVE_NODE)
    builder.add_edge(APPROVE_NODE, END)
    return builder
