"""The stream records of a LangGraph run (LangGraph design §13).

The driver passes `StepStreamCapture.config()` to the run's `astream` call.
LangGraph then sends the root graph's `checkpoints` and `tasks` events to the
capture as it emits them, and every custom stream write goes to the capture's
writer, which files it under the id of the root task that made it. A
registered leaf's stub writes its executor result's custom records the same
way. The driver takes what was captured with `drain` before each step's
checkpoint write and at the run's end. LangGraph emits task results and
custom writes in the order tasks finish, so `stepRecords` sorts them.

`stepRecords` returns the records as `(kind, value)` pairs, where kind is
`values`, `updates`, `checkpoints`, `tasks`, or `custom`:

1. For each task, in task id order: its `tasks` start events, its custom
   records in the order it wrote them, its `updates` built from its recorded
   writes with LangGraph's `map_output_updates`, and its `tasks` result
   events.
2. The root graph's `checkpoints` events, in the order LangGraph emitted them,
   less the event for the checkpoint the run started from: LangGraph emits it
   again when a run loads a checkpoint, and the run that wrote it sent it.
3. At the run's end, one `values` record: the state at its last checkpoint.

A checkpoint event carries only `values`, `metadata`, and `next`: a
redelivery writes the checkpoint again under a new id, and the configs and
next tasks carry ids derived from it. Task start and checkpoint events carry
no driver run metadata.

LangGraph does not run a task whose writes were pending before the run, such
as a sibling that finished before an interrupt; it gets no records, which went
out with the run that ran it. A registered leaf whose result a crashed
delivery stored runs its stub again, so its records are sent again with the
same sequences. An in-process task runs again on a redelivery; its custom
records are observability and may differ slightly (design §13).

The private LangGraph names used here are listed in `SHIM_SOURCES.md`.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import threading  # noqa: E402
from collections import defaultdict  # noqa: E402
from collections.abc import Collection, Mapping, Sequence  # noqa: E402
from dataclasses import dataclass  # noqa: E402
from typing import Any  # noqa: E402

from langchain_core.runnables import RunnableConfig  # noqa: E402
from langgraph._internal._constants import (  # noqa: E402
    CONF,
    CONFIG_KEY_CHECKPOINT_NS,
    CONFIG_KEY_RUNTIME,
    CONFIG_KEY_STREAM,
    ERROR,
    INTERRUPT,
    NS_END,
    NS_SEP,
)
from langgraph.config import get_config  # noqa: E402
from langgraph.pregel._io import map_output_updates  # noqa: E402
from langgraph.pregel.protocol import StreamProtocol  # noqa: E402
from langgraph.runtime import DEFAULT_RUNTIME  # noqa: E402

VALUES = "values"
UPDATES = "updates"
CHECKPOINTS = "checkpoints"
TASKS = "tasks"
CUSTOM = "custom"

StreamItem = tuple[str, Any]


@dataclass(frozen=True)
class _TaskView:
    """The task fields LangGraph's mappers read. `config` is None: hidden
    tasks emit no `tasks` event, so they never reach the mappers."""

    id: str
    name: str
    config: Any = None


class StepStreamCapture:
    """Collects a run's root `checkpoints` and `tasks` events and its custom
    records by root task id, until `drain`."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.checkpoints: list[Any] = []
        self.taskStarts: dict[str, list[Any]] = defaultdict(list)
        self.taskResults: dict[str, list[Any]] = defaultdict(list)
        self.custom: dict[str, list[Any]] = defaultdict(list)

    def drain(self) -> StepStreamCapture:
        """Returns what was captured since the last drain and starts over."""
        drained = StepStreamCapture()
        with self._lock:
            drained.checkpoints, self.checkpoints = self.checkpoints, []
            drained.taskStarts, self.taskStarts = self.taskStarts, defaultdict(list)
            drained.taskResults, self.taskResults = self.taskResults, defaultdict(list)
            drained.custom, self.custom = self.custom, defaultdict(list)
        return drained

    def taskIds(self) -> set[str]:
        """Every root task the step emitted an event or a custom record for."""
        with self._lock:
            return set(self.taskStarts) | set(self.taskResults) | set(self.custom)

    def config(self) -> RunnableConfig:
        """The config to merge into the step's `astream` config. With
        `CONFIG_KEY_STREAM` set and no `custom` stream mode requested, `astream`
        uses the runtime's stream writer and adds this stream to its own."""
        return {
            CONF: {
                CONFIG_KEY_STREAM: StreamProtocol(self._onEvent, {CHECKPOINTS, TASKS}),
                CONFIG_KEY_RUNTIME: DEFAULT_RUNTIME.override(stream_writer=self._onCustom),
            }
        }

    def _onEvent(self, chunk: tuple[tuple[str, ...], str, Any]) -> None:
        namespace, mode, payload = chunk
        if namespace:
            # A subgraph's event: subgraphs are not streamed.
            return
        with self._lock:
            if mode == CHECKPOINTS:
                self.checkpoints.append(payload)
            elif mode == TASKS:
                target = self.taskResults if "result" in payload else self.taskStarts
                target[payload["id"]].append(payload)

    def _onCustom(self, value: Any) -> None:
        # The task namespace is `<node>:<task id>`, then `|<inner node>:<id>`
        # inside a subgraph; the record belongs to the root task.
        namespace = get_config()[CONF].get(CONFIG_KEY_CHECKPOINT_NS, "")
        taskId = namespace.split(NS_SEP)[0].partition(NS_END)[2]
        with self._lock:
            self.custom[taskId].append(value)


def stepRecords(
    capture: StepStreamCapture,
    *,
    taskWrites: Mapping[str, Sequence[tuple[str, Any]]],
    writtenBefore: Collection[str],
    outputKeys: str | Sequence[str],
    streamKeys: str | Sequence[str],
    values: Any,
    startCheckpointId: str | None,
    hiddenMetadataKeys: Collection[str] = (),
) -> list[StreamItem]:
    """Returns the captured records in the order of the module docstring.

    `taskWrites` holds each task's recorded writes. `writtenBefore` names the
    tasks with writes pending before the run began. `values` is the state at
    the run's last checkpoint, or None for no `values` record.
    `startCheckpointId` is the checkpoint the run started from, None when
    there was none. `hiddenMetadataKeys` are run metadata keys removed from
    `tasks` start events and checkpoint events. `streamKeys` is accepted for
    the callers' symmetry with LangGraph's mappers.
    """
    del streamKeys
    records: list[StreamItem] = []
    for taskId in sorted(capture.taskIds()):
        ran = taskId in capture.taskResults
        if not ran and taskId in writtenBefore:
            continue
        starts = capture.taskStarts.get(taskId, [])
        results = capture.taskResults.get(taskId, [])
        named = next((payload["name"] for payload in (*starts, *results)), None)
        records.extend((TASKS, _withoutMetadata(payload, hiddenMetadataKeys)) for payload in starts)
        records.extend((CUSTOM, value) for value in capture.custom.get(taskId, ()))
        writes = list(taskWrites.get(taskId, ()))
        if named is not None and writes:
            task = _TaskView(id=taskId, name=named)
            # `map_output_updates` skips a task whose first write is ERROR or
            # INTERRUPT; held writes come in slot order, so those go first.
            ordered = sorted(writes, key=lambda write: write[0] not in (ERROR, INTERRUPT))
            records.extend((UPDATES, chunk) for chunk in map_output_updates(outputKeys, [(task, ordered)]))
        records.extend((TASKS, payload) for payload in results)
    records.extend(
        (CHECKPOINTS, _checkpointEvent(payload, hiddenMetadataKeys))
        for payload in capture.checkpoints
        if payload["config"][CONF].get("checkpoint_id") != startCheckpointId
    )
    if values is not None:
        records.append((VALUES, values))
    return records


def _withoutMetadata(payload: dict[str, Any], keys: Collection[str]) -> dict[str, Any]:
    metadata = {key: value for key, value in payload.get("metadata", {}).items() if key not in keys}
    stripped = {key: value for key, value in payload.items() if key != "metadata"}
    if metadata:
        stripped["metadata"] = metadata
    return stripped


def _checkpointEvent(payload: dict[str, Any], hiddenMetadataKeys: Collection[str]) -> dict[str, Any]:
    """The fields of a checkpoint event that are the same on every delivery:
    `values`, `metadata` without the driver's run keys, and `next`. Ids, the
    configs that hold them, and the next tasks (whose ids and namespaces
    derive from the checkpoint id) are dropped."""
    return {
        "values": payload["values"],
        "metadata": {key: value for key, value in payload["metadata"].items() if key not in hiddenMetadataKeys},
        "next": payload["next"],
    }
