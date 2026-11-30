"""The Graph API and Functional API surfaces: `registered_leaf`,
`compile_on_actgraph`, and `entrypoint_on_actgraph` (LangGraph design §4, §11,
§12, §14).

`registered_leaf(fn)` marks a node callable to run as a Promise task. It
returns a copy of `fn` that behaves the same, so the builder still runs in
process with `builder.compile()`, and marking a function for one graph does
not mark it for another. Only a plain function or coroutine function can be a
registered leaf; anything else is returned wrapped so `compile_on_actgraph`
can refuse it by node name, and the wrapper raises if it is run in process.

`compile_on_actgraph(builder, **compileKwargs)` compiles the builder with
LangGraph, checks it against the first tier, and returns an `ActGraphGraph`.
It raises `ValueError`, naming the node or channel and the rule, for:

- a `checkpointer` argument other than `None` (the operator supplies the
  checkpointer);
- a node with a retry policy or a timeout (ActGraph is the only retry owner);
- a `DeltaChannel`;
- a state that reads any managed value, such as `RemainingSteps` or
  `IsLastStep` (the first tier supports none; LangGraph counts their steps per
  activation, not per run);
- static breakpoints (`interrupt_before`, `interrupt_after`);
- a `stream_mode` that includes `messages` (design §13);
- a registered leaf that is not a plain function or coroutine function;
- a registered leaf that is or calls a compiled subgraph, or calls a `@task`.

A node calls a compiled subgraph when it is one, when LangGraph lists one for
it, or when the names its source refers to include a compiled graph, including one compiled
with `checkpointer=False`, which LangGraph does not list. A node calls a
`@task` when those names include one. Both checks read the source of the
function, or of the function behind a bound method, so they miss a call
reached another way. A `@task` reached another way fails at run time in the
executor, which has no task call support, and the task records the error. When
reading those names raises an exception, the checks see only the function's
top-level values: the module globals it names and its closure cells. A name
reached only through an attribute that raises is then not seen.

A node that is not a registered leaf runs in the driver unchanged. When it
calls a compiled subgraph or a `@task`, one WARNING is logged: those inner
calls get no Promise durability and run again after a crash.

`entrypoint_on_actgraph(entrypoint)` checks a compiled `@entrypoint` and
returns an `ActGraphGraph` with an empty registry: the entrypoint and its
`@task` calls run in the driver. LangGraph records each finished call's result
as a pending write, and a rerun of the step takes the result from it; a call in
flight at a crash runs again. It raises `ValueError`, naming the entrypoint or
task and the rule, for:

- an entrypoint or `@task` with a retry policy (ActGraph is the only retry
  owner);
- an entrypoint or `@task` with a cache policy;
- static breakpoints;
- a `stream_mode` that includes `messages` (design §13);
- a compiled `StateGraph`, which goes to `compile_on_actgraph`.

The `@task` checks see only the tasks the entrypoint's source names directly,
and the tasks those tasks name, found as for `compile_on_actgraph`. A task
reached through a container, an attribute, or an argument is not checked.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import hashlib  # noqa: E402
import inspect  # noqa: E402
import json  # noqa: E402
import logging  # noqa: E402
import types  # noqa: E402
from collections.abc import Mapping  # noqa: E402
from dataclasses import dataclass  # noqa: E402
from typing import Any  # noqa: E402

from langchain_core.runnables.utils import get_function_nonlocals  # noqa: E402
from langgraph._internal._runnable import RunnableCallable  # noqa: E402
from langgraph.channels.delta import DeltaChannel  # noqa: E402
from langgraph.func import _TaskFunction  # noqa: E402
from langgraph.graph import StateGraph  # noqa: E402
from langgraph.graph.state import CompiledStateGraph  # noqa: E402
from langgraph.managed.is_last_step import IsLastStepManager, RemainingStepsManager  # noqa: E402
from langgraph.pregel import Pregel  # noqa: E402
from langgraph.pregel._read import PregelNode  # noqa: E402

LOG = logging.getLogger(__name__)

# The attribute `registered_leaf` sets on its copy of the function.
_LEAF_MARKER = "__actgraph_registered_leaf__"

# LangGraph's names for the managed values it defines; the first tier refuses every managed value.
_MANAGED_VALUE_NAMES = {RemainingStepsManager: "RemainingSteps", IsLastStepManager: "IsLastStep"}


@dataclass(frozen=True)
class ActGraphGraph:
    """A graph checked for ActGraph. `compiled` has no checkpointer; the
    operator sets its own. `registry` maps each registered leaf's registration
    id, its node name, to the compiled graph's `PregelNode`. `graphHash` is the
    hash the thread head stores for the graph's shape."""

    compiled: Pregel
    registry: Mapping[str, PregelNode]
    graphHash: bytes


class _UnsupportedLeaf:
    """What `registered_leaf` returns for a callable that cannot be a registered
    leaf. `compile_on_actgraph` refuses it."""

    def __init__(self, target: Any) -> None:
        self.target = target

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        raise TypeError(f"registered_leaf needs a plain function or coroutine function, got {self.target!r}")


def registered_leaf(fn: Any) -> Any:
    """Marks `fn` to run as a Promise task when its graph is compiled with
    `compile_on_actgraph`. Returns a marked copy of a plain function or
    coroutine function; `fn` itself is not changed."""
    if not _isPlainFunction(fn):
        return _UnsupportedLeaf(fn)
    leaf = types.FunctionType(fn.__code__, fn.__globals__, fn.__name__, fn.__defaults__, fn.__closure__)
    leaf.__kwdefaults__ = fn.__kwdefaults__
    leaf.__dict__.update(fn.__dict__)
    leaf.__qualname__ = fn.__qualname__
    leaf.__module__ = fn.__module__
    leaf.__doc__ = fn.__doc__
    leaf.__annotations__ = dict(fn.__annotations__)
    setattr(leaf, _LEAF_MARKER, True)
    return leaf


def compile_on_actgraph(builder: StateGraph, **compileKwargs: Any) -> ActGraphGraph:
    """Compiles `builder` with `compileKwargs` and checks it for the first tier.
    Raises `ValueError` for a graph the first tier refuses (module docstring)."""
    if compileKwargs.get("checkpointer") is not None:
        raise ValueError(
            f"checkpointer={compileKwargs['checkpointer']!r} is not supported: the operator supplies the checkpointer"
        )
    compiled = builder.compile(**compileKwargs)
    _refuseMessagesStream(compiled)
    if compiled.interrupt_before_nodes or compiled.interrupt_after_nodes:
        raise ValueError(
            "static breakpoints are not supported; use interrupt() in a node: "
            f"interrupt_before={compiled.interrupt_before_nodes!r} "
            f"interrupt_after={compiled.interrupt_after_nodes!r}"
        )
    for key, managed in builder.managed.items():
        name = _MANAGED_VALUE_NAMES.get(managed, getattr(managed, "__name__", repr(managed)))
        raise ValueError(
            f"state key '{key}' reads the managed value {name}, which is not supported: "
            "the first tier supports no managed values"
        )
    for name, channel in compiled.channels.items():
        if isinstance(channel, DeltaChannel):
            raise ValueError(f"channel '{name}' is a DeltaChannel, which is not supported")
    for name, node in compiled.nodes.items():
        if node.retry_policy:
            raise ValueError(f"node '{name}' has a retry policy; ActGraph owns retries, so it is not supported")
        if node.timeout is not None:
            raise ValueError(f"node '{name}' has a timeout; ActGraph owns retries, so it is not supported")

    registry: dict[str, PregelNode] = {}
    for name, spec in builder.nodes.items():
        callable_ = _nodeCallable(spec.runnable)
        if isinstance(callable_, _UnsupportedLeaf):
            if isinstance(callable_.target, Pregel):
                raise ValueError(f"registered leaf '{name}' is a compiled subgraph, which must run in the driver")
            raise ValueError(
                f"registered leaf '{name}' is not a plain function or coroutine function: {callable_.target!r}"
            )
        node = compiled.nodes[name]
        nonlocals = _nonlocals(callable_)
        callsSubgraph = (
            isinstance(callable_, Pregel)
            or bool(node.subgraphs)
            or any(isinstance(value, Pregel) for value in nonlocals)
        )
        callsTask = any(isinstance(value, _TaskFunction) for value in nonlocals)
        if getattr(callable_, _LEAF_MARKER, False):
            if callsSubgraph:
                raise ValueError(f"registered leaf '{name}' calls a compiled subgraph, which must run in the driver")
            if callsTask:
                raise ValueError(f"registered leaf '{name}' calls a @task, which must run in the driver")
            registry[name] = node
        elif callsSubgraph or callsTask:
            LOG.warning(
                f"node '{name}' runs in the driver and calls a compiled subgraph or a @task; "
                "those calls have no Promise durability and run again after a crash"
            )
    return ActGraphGraph(compiled=compiled, registry=registry, graphHash=graphHash(builder))


def entrypoint_on_actgraph(entrypoint: Pregel) -> ActGraphGraph:
    """Checks a compiled `@entrypoint` for the first tier. Raises `ValueError`
    for one the first tier refuses (module docstring)."""
    if not isinstance(entrypoint, Pregel) or isinstance(entrypoint, CompiledStateGraph):
        raise ValueError(
            f"entrypoint_on_actgraph takes a compiled @entrypoint, got {type(entrypoint).__name__}; "
            "use compile_on_actgraph for a StateGraph"
        )
    _refuseMessagesStream(entrypoint)
    if entrypoint.interrupt_before_nodes or entrypoint.interrupt_after_nodes:
        raise ValueError(
            "static breakpoints are not supported; use interrupt() in a task: "
            f"interrupt_before={entrypoint.interrupt_before_nodes!r} "
            f"interrupt_after={entrypoint.interrupt_after_nodes!r}"
        )
    for name, node in entrypoint.nodes.items():
        if entrypoint.retry_policy or node.retry_policy:
            raise ValueError(f"entrypoint '{name}' has a retry policy; ActGraph owns retries, so it is not supported")
        if entrypoint.cache_policy is not None or node.cache_policy is not None:
            raise ValueError(f"entrypoint '{name}' has a cache policy, which is not supported")
        for taskFunction in _calledTasks(_nodeCallable(node.bound)):
            taskName = taskFunction.__name__
            if taskFunction.retry_policy:
                raise ValueError(
                    f"@task '{taskName}' has a retry policy; ActGraph owns retries, so it is not supported"
                )
            if taskFunction.cache_policy is not None:
                raise ValueError(f"@task '{taskName}' has a cache policy, which is not supported")
    return ActGraphGraph(compiled=entrypoint, registry={}, graphHash=_entrypointHash(entrypoint))


def _refuseMessagesStream(graph: Pregel) -> None:
    modes = graph.stream_mode if isinstance(graph.stream_mode, (list, tuple)) else [graph.stream_mode]
    if "messages" in modes:
        raise ValueError(
            f"stream_mode {graph.stream_mode!r} includes 'messages', which is not supported: "
            "model callbacks run in task executors"
        )


def graphHash(builder: StateGraph) -> bytes:
    """SHA-256 over the graph's node names, edges, and branch names."""
    shape = {
        "nodes": sorted(builder.nodes),
        "edges": sorted([start, end] for start, end in builder.edges),
        "waitingEdges": sorted([sorted(starts), end] for starts, end in builder.waiting_edges),
        "branches": sorted([source, name] for source, branches in builder.branches.items() for name in branches),
    }
    return hashlib.sha256(json.dumps(shape, sort_keys=True).encode("utf-8")).digest()


def _entrypointHash(entrypoint: Pregel) -> bytes:
    """SHA-256 over the entrypoint's name, node names, and channel names and types."""
    shape = {
        "name": entrypoint.name,
        "nodes": sorted(entrypoint.nodes),
        "channels": sorted([name, type(channel).__name__] for name, channel in entrypoint.channels.items()),
    }
    return hashlib.sha256(json.dumps(shape, sort_keys=True).encode("utf-8")).digest()


def _calledTasks(callable_: Any) -> list[_TaskFunction]:
    """The `@task`s that `callable_`'s source names, and the ones their sources
    name, each once."""
    found: list[_TaskFunction] = []
    pending = [callable_]
    while pending:
        for value in _nonlocals(pending.pop()):
            if isinstance(value, _TaskFunction) and all(value is not seen for seen in found):
                found.append(value)
                pending.append(value.func)
    return found


def _isPlainFunction(fn: Any) -> bool:
    return inspect.isfunction(fn) and not inspect.isgeneratorfunction(fn) and not inspect.isasyncgenfunction(fn)


def _nodeCallable(runnable: Any) -> Any:
    """The callable `add_node` wrapped: a function's `RunnableCallable` keeps a
    sync function in `func` and a coroutine function in `afunc`."""
    if isinstance(runnable, RunnableCallable):
        return runnable.func if runnable.func is not None else runnable.afunc
    return runnable


def _nonlocals(callable_: Any) -> list[Any]:
    """The values of the names the function's source refers to, as LangGraph
    finds subgraphs. A bound method's value, such as `graph.invoke`, also adds
    the object it is bound to. Reading a name runs any property it goes through;
    when that raises an exception, the values are the function's top-level
    values only (`_topLevelValues`)."""
    if inspect.ismethod(callable_):
        callable_ = callable_.__func__
    if not inspect.isfunction(callable_):
        return []
    try:
        found = get_function_nonlocals(callable_)
    except Exception:
        found = _topLevelValues(callable_)
    values = []
    for value in found:
        values.append(value)
        if inspect.ismethod(value):
            values.append(value.__self__)
    return values


def _topLevelValues(fn: types.FunctionType) -> list[Any]:
    """The values of the names `fn` loads that are in its module globals, and
    the values of its closure cells. Reads no attributes. Skips a value whose
    lookup raises, such as an empty cell."""
    values = []
    for name in fn.__code__.co_names:
        try:
            values.append(fn.__globals__[name])
        except Exception:
            continue
    for cell in fn.__closure__ or ():
        try:
            values.append(cell.cell_contents)
        except Exception:
            continue
    return values
