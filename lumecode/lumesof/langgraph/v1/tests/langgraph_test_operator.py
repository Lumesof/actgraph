"""A `LangGraphOperator` for the end-to-end tests: `a` then `b` and `c` in
parallel, joined by a list reducer. All three are registered leaves, so each
runs as its own keyed Promise task. With `--api=functional` it runs
`functionalWorkflow` instead, an entrypoint whose `@task` calls run in the
driver; each call logs `LangGraph test task ran name=<name>`.

Each leaf logs `LangGraph test leaf ran node=<name> thread=<thread id>` once
per call and writes one custom stream record, `{"leaf": <name>}`. `b`
interrupts when the input's `mode` is `interrupt`, and calls `interrupt()`
twice when it is `twice`. `a` sleeps `<seconds>` when the mode is
`sleep:<seconds>`; `b` and `c` sleep that long when it is `slow:<seconds>`,
then log `LangGraph test leaf done node=<name> thread=<id>`. `c` adds
`BIG_CHARS` characters to the trail when the mode is `big`, so its result is
about 32 KiB, and returns a type the serializer does not know when it is
`unregistered`.

The request handler logs each request's message id and trace id, and the
thread's record in
the `threads` store before the claim: `LangGraph test record before
thread=<id> found=<bool> status=<status> owner=<message id or ''>
interrupts=<n>`. Each reply is logged with the message id of the request
whose delivery sends it and the trace id it is sent with.
Every leaf Promise the driver makes is logged as `LangGraph test leaf root
thread=<id> task=<name> root_id=<root> replayed=<bool>`.

`--role` picks the class the image runs: `graph` (default) is
`LangGraphTestOperator`; `streaming` is `LangGraphStreamingTestOperator`, the
same operator with the `stream` port; `sink` is `LangGraphStreamSinkOperator`,
which logs each `LangGraphStreamRecord` it gets as `LangGraph test stream
record thread=<id> claim_version=<v> sequence=<s> kind=<arm>`, with the
status after `status=` for a `terminal` record. The sink declares a `threads`
store of its own: on a `terminal` record it reads that thread's record from
it and logs `LangGraph test sink read thread=<id> found=<bool>`, which another
operator's store must not show.

`--raise-once-thread` names a thread whose run fails once in the driver after
`c` got its outcome: the delivery is nacked and its redelivery takes the
thread over. `--evict-while-waiting-thread` names a thread whose run fails
once while `c`'s stub waits on its Promise, before any leaf of that step
finished: the driver logs `LangGraph test driver evicted while waiting
thread=<id> root_id=<root>` and raises. `--nack-after-fulfill-thread` names a
thread whose first `a` task fulfills its own Promise and then nacks its
delivery, as when the task process dies after the fulfill and before the ack.

More modes, for `conformance_criteria_test`:
- `probe:<thread id>`: before the run, the handler tries to await and cancel
  the last leaf root it made for that thread and logs `LangGraph test owner
  probe root_id=<root> await=<outcome> cancel=<outcome>`. `a`'s custom record
  carries the same root as `probeRoot`; the sink tries the same two calls,
  logs `LangGraph test sink probe ...`, then writes that thread's key in its
  own store and logs `LangGraph test sink write thread=<id> outcome=<outcome>`.
- `reader:<thread id>,...`: before the run, the handler reads each named
  thread through the operator's saver, outside any run, and logs `LangGraph
  test reader thread=<id> latest=<json> listed=<json> older=<json>`.
- `slots`: the handler runs no graph. Through the saver, outside any run, it
  puts one checkpoint on the request's thread, records two writes to the same
  ordinary slot and two to the same reserved slot, reads the pending writes
  back, and replies COMPLETED with them as the output.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import operator
import time
from dataclasses import dataclass
from typing import Annotated, Any, Optional, TypedDict

from google.protobuf import wrappers_pb2
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import CheckpointTuple, empty_checkpoint
from langgraph.checkpoint.serde.types import INTERRUPT
from langgraph.config import get_stream_writer
from langgraph.func import entrypoint, task
from langgraph.graph import END, START, StateGraph
from langgraph.types import Interrupt, interrupt

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.actgraph_compile import compile_on_actgraph, entrypoint_on_actgraph, registered_leaf
from lumecode.lumesof.langgraph.v1.executor_protocol import (
    LangGraphExecutorRequest,
    LangGraphExecutorResult,
    decodeRequest,
    registerExecutorTypes,
)
from lumecode.lumesof.langgraph.v1.langgraph_operator import REPLY_PORT, REQUEST_PORT, STREAM_PORT, LangGraphOperator
from lumecode.lumesof.langgraph.v1.promise_dispatch import EXECUTE_TASK_NAME, PromiseTaskDispatcher
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumesof import actgraph
from lumesof.actgraph import Operator, operator_ports, opnet_types_pb2

LOG = logging.getLogger(__name__)

REGISTERED_NODES = ("a", "b", "c")

# `c` adds this many characters in `big` mode.
BIG_CHARS = 16384

# The sink's ingress port.
SINK_PORT = "records"

# The last leaf root this process made for each thread, for `probe:`.
_LEAF_ROOTS: dict[str, str] = {}


class State(TypedDict):
    mode: str
    trail: Annotated[list[str], operator.add]


@dataclass
class UnregisteredValue:
    """A type the serializer does not know; `unregistered` mode returns it."""

    value: int


def _leaf(name: str):
    def node(state: State, config: RunnableConfig) -> dict[str, Any]:
        threadId = config["configurable"]["thread_id"]
        LOG.info(f"LangGraph test leaf ran node={name} thread={threadId}")
        if name == "a" and state["mode"].startswith("probe:"):
            target = state["mode"].partition(":")[2]
            get_stream_writer()({"leaf": name, "probeRoot": _LEAF_ROOTS.get(target, ""), "probeThread": target})
        else:
            get_stream_writer()({"leaf": name})
        if name == "a" and state["mode"].startswith("sleep:"):
            time.sleep(float(state["mode"].partition(":")[2]))
        if name in ("b", "c") and state["mode"].startswith("slow:"):
            time.sleep(float(state["mode"].partition(":")[2]))
            LOG.info(f"LangGraph test leaf done node={name} thread={threadId}")
        if name == "c" and state["mode"] == "unregistered":
            return {"trail": [UnregisteredValue(1)]}
        if name == "b" and state["mode"] == "interrupt":
            answer = interrupt("approve b?")
            return {"trail": [f"b:{answer}"]}
        if name == "b" and state["mode"] == "twice":
            first = interrupt("approve b?")
            second = interrupt(f"confirm b after {first}?")
            return {"trail": [f"b:{first}:{second}"]}
        if name == "c" and state["mode"] == "big":
            return {"trail": ["c" * BIG_CHARS]}
        return {"trail": [name]}

    return node


def buildGraph() -> StateGraph:
    builder = StateGraph(State)
    for name in REGISTERED_NODES:
        builder.add_node(name, registered_leaf(_leaf(name)))
    builder.add_edge(START, "a")
    builder.add_edge("a", "b")
    builder.add_edge("a", "c")
    builder.add_edge("b", END)
    builder.add_edge("c", END)
    return builder


@task
def _double(value: int) -> int:
    LOG.info("LangGraph test task ran name=double")
    return value * 2


@task
def _describe(value: int) -> str:
    LOG.info("LangGraph test task ran name=describe")
    return f"big{value}"


def buildEntrypoint() -> Any:
    """Doubles the input, then describes it when it is more than 4."""

    @entrypoint()
    def functionalWorkflow(value: int) -> str:
        doubled = _double(value).result()
        if doubled > 4:
            return _describe(doubled).result()
        return f"kept{doubled}"

    return functionalWorkflow


class _TestDispatcher(PromiseTaskDispatcher):
    """Logs each leaf root, fails one run of `raiseOnceThread` after `c` got
    its outcome, and one run of `evictThread` while `c`'s stub waits on its
    Promise."""

    raiseOnceThread: Optional[str] = None
    evictThread: Optional[str] = None

    async def async_dispatch(self, requestId: str, request: LangGraphExecutorRequest) -> LangGraphExecutorResult:
        if request.threadId == type(self).evictThread and request.taskName == "c":
            type(self).evictThread = None
            waiting = asyncio.ensure_future(super().async_dispatch(requestId, request))
            # The leaves of this step sleep for seconds; none finishes before this.
            await asyncio.sleep(1.0)
            if waiting.done():
                raise AssertionError(f"a leaf of thread {request.threadId} finished before the eviction")
            LOG.info(
                f"LangGraph test driver evicted while waiting thread={request.threadId} "
                f"root_id={_LEAF_ROOTS.get(request.threadId, '')}"
            )
            waiting.cancel()
            raise RuntimeError("the driver is evicted while it waits on a leaf's Promise")
        result = await super().async_dispatch(requestId, request)
        if request.threadId == type(self).raiseOnceThread and request.taskName == "c":
            type(self).raiseOnceThread = None
            LOG.info(f"LangGraph test driver raises once for thread {request.threadId} after c's outcome")
            raise RuntimeError("the driver fails once after the leaves finished")
        return result


def _withoutInterruptIds(value: Any) -> Any:
    if isinstance(value, Interrupt):
        return ["Interrupt", _withoutInterruptIds(value.value)]
    if isinstance(value, (list, tuple)):
        return [_withoutInterruptIds(item) for item in value]
    return value


def summarizeTuple(found: CheckpointTuple | None) -> dict[str, Any] | None:
    """The parts of a checkpoint tuple two savers of the same run agree on;
    ids come from clocks and checkpoint ids, so they are left out."""
    if found is None:
        return None
    summary = {
        "step": found.metadata["step"],
        "source": found.metadata["source"],
        "values": found.checkpoint["channel_values"],
        "pendingWrites": sorted(
            [channel, repr(_withoutInterruptIds(value))] for _, channel, value in found.pending_writes or ()
        ),
    }
    # A JSON round trip, so this and a summary read back from a log compare equal.
    return json.loads(json.dumps(summary, sort_keys=True, default=repr))


def _port(name: str, messageType: Any) -> dict[str, Any]:
    return {
        "name": name,
        "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
        "type_url": messageType.DESCRIPTOR.full_name,
    }


@operator_ports(
    {
        "ingress": [_port(REQUEST_PORT, envelope.LangGraphRequest)],
        "egress": [_port(REPLY_PORT, envelope.LangGraphReply)],
        "kv": ["threads"],
    }
)
class LangGraphTestOperator(LangGraphOperator):
    dispatcherClass = _TestDispatcher

    def __init__(
        self,
        *,
        raise_once_thread: str = "",
        api: str = "graph",
        nack_after_fulfill_thread: str = "",
        evict_while_waiting_thread: str = "",
    ) -> None:
        _TestDispatcher.raiseOnceThread = raise_once_thread or None
        _TestDispatcher.evictThread = evict_while_waiting_thread or None
        if api == "functional":
            graph = entrypoint_on_actgraph(buildEntrypoint())
        else:
            graph = compile_on_actgraph(buildGraph())
        super().__init__(graph=graph)
        self._testSerde = StrictSerializer()
        registerExecutorTypes(self._testSerde)
        self._nackAfterFulfillThread = nack_after_fulfill_thread or None

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--raise-once-thread", default="")
        parser.add_argument("--api", choices=("graph", "functional"), default="graph")
        parser.add_argument("--nack-after-fulfill-thread", default="")
        parser.add_argument("--evict-while-waiting-thread", default="")

    async def async_makePromise(self, task: Any = None, *, key: Optional[str] = None) -> Any:
        promise, future = await super().async_makePromise(task, key=key)
        if task is not None and task.task.name == EXECUTE_TASK_NAME:
            request = decodeRequest(self._testSerde, task.message.value)
            _LEAF_ROOTS[request.threadId] = future.rootId
            LOG.info(
                f"LangGraph test leaf root thread={request.threadId} task={request.taskName} "
                f"root_id={future.rootId} replayed={future.replayed}"
            )
        return promise, future

    @Operator.task(EXECUTE_TASK_NAME, input=wrappers_pb2.BytesValue, output=wrappers_pb2.BytesValue)
    async def async_executeLangGraphTask(self, *, promise: actgraph.Promise, message: wrappers_pb2.BytesValue) -> Any:
        value = await LangGraphOperator.async_executeLangGraphTask.func(self, promise=promise, message=message)
        if self._nackAfterFulfillThread is not None:
            request = decodeRequest(self._testSerde, message.value)
            if request.threadId == self._nackAfterFulfillThread and request.taskName == "a":
                self._nackAfterFulfillThread = None
                await self.async_fulfillPromise(promise, value)
                LOG.info(
                    f"LangGraph test task fulfilled then nacks thread={request.threadId} "
                    f"root_id={promise.rootId} index={promise.index} epoch={promise.epoch}"
                )
                raise actgraph.PromiseQuotaError("nack after the fulfill", code=8)
        return value

    # Overrides the inherited request handler to log the thread's record first
    # and to serve the test modes; the run itself is inherited.
    @Operator.on_ingress(REQUEST_PORT)
    async def async_handleRequest(self, *, input_port: str, message: Any) -> None:
        traceId = _traceId(Operator.currentMessageContext())
        body = message.WhichOneof("body")
        LOG.info(
            f"LangGraph test request thread={message.thread_id} body={body} "
            f"request_id={Operator.currentMessageId()} trace_id={traceId}"
        )
        if len(message.thread_id.encode("utf-8")) <= 256 and message.thread_id:
            entry = await self.kv(objects.THREADS_KV).async_get(objects.threadKey(message.thread_id, ""))
            record = objects.decodeRecord(self._testSerde, entry.value) if entry is not None else None
            LOG.info(
                f"LangGraph test record before thread={message.thread_id} found={record is not None} "
                f"status={record.status if record else ''} "
                f"owner={record.owner.messageId if record and record.owner else ''} "
                f"interrupts={len(record.interruptIds) if record else 0}"
            )
        mode = ""
        if body == "input":
            value = self._testSerde.loads_typed((message.input.type, message.input.data))
            mode = value.get("mode", "") if isinstance(value, dict) else ""
        if mode.startswith("probe:"):
            rootId = _LEAF_ROOTS.get(mode.partition(":")[2], "")
            awaited, cancelled = await async_probeRoot(self, rootId)
            LOG.info(f"LangGraph test owner probe root_id={rootId} await={awaited} cancel={cancelled}")
        if mode.startswith("reader:"):
            for threadId in mode.partition(":")[2].split(","):
                await self._async_logReader(threadId)
        if mode == "slots":
            await self._async_recordSlots(message.thread_id)
            return
        await super().async_handleRequest(input_port=input_port, message=message)

    async def _async_logReader(self, threadId: str) -> None:
        config = {"configurable": {"thread_id": threadId, "checkpoint_ns": ""}}
        latest = await self.saver.aget_tuple(config)
        listed = [summarizeTuple(found) async for found in self.saver.alist(config)]
        older = None
        if latest is not None and latest.metadata["step"] > 0:
            # Any checkpoint but the latest finds nothing (design §14).
            older = summarizeTuple(
                await self.saver.aget_tuple(
                    {"configurable": {**config["configurable"], "checkpoint_id": "1f000000-0000-6000-8000-000000000000"}}
                )
            )
        LOG.info(
            f"LangGraph test reader thread={threadId} latest={json.dumps(summarizeTuple(latest), sort_keys=True)} "
            f"listed={json.dumps(listed, sort_keys=True)} older={json.dumps(older)}"
        )

    async def _async_recordSlots(self, threadId: str) -> None:
        """Puts one checkpoint, records the same ordinary slot and the same
        reserved slot twice each, and replies with the pending writes read back."""
        config = {"configurable": {"thread_id": threadId, "checkpoint_ns": ""}}
        stored = await self.saver.aput(config, empty_checkpoint(), {"source": "input", "step": -1, "parents": {}}, {})
        for writes in (
            [("trail", "first"), (INTERRUPT, "ask-1")],
            [("trail", "second"), (INTERRUPT, "ask-2")],
        ):
            await self.saver.aput_writes(stored, writes, "slot-task", "slot-path")
        pending = (await self.saver.aget_tuple(stored)).pending_writes
        LOG.info(f"LangGraph test slots thread={threadId} pending={pending}")
        valueType, data = self._testSerde.dumps_typed({"pending": pending})
        await self.async_emit(
            output_port=REPLY_PORT,
            message=envelope.LangGraphReply(
                thread_id=threadId,
                checkpoint_id=stored["configurable"]["checkpoint_id"],
                status=envelope.LANGGRAPH_REPLY_STATUS_COMPLETED,
                output=envelope.LangGraphValue(type=valueType, data=data),
            ),
        )

    async def async_emit(self, *, output_port: str, message_context: Any = None, message: Any) -> None:
        if output_port == REPLY_PORT:
            traceId = _traceId(message_context or Operator.currentMessageContext())
            LOG.info(
                f"LangGraph test reply thread={message.thread_id} "
                f"status={envelope.LangGraphReplyStatus.Name(message.status)} generation={message.generation} "
                f"busy={'is running' in message.error.message} request_id={Operator.currentMessageId()} "
                f"trace_id={traceId}"
            )
        await super().async_emit(output_port=output_port, message_context=message_context, message=message)


@operator_ports(
    {
        "ingress": [_port(REQUEST_PORT, envelope.LangGraphRequest)],
        "egress": [_port(REPLY_PORT, envelope.LangGraphReply), _port(STREAM_PORT, envelope.LangGraphStreamRecord)],
        "kv": ["threads"],
    }
)
class LangGraphStreamingTestOperator(LangGraphTestOperator):
    """`LangGraphTestOperator` with the `stream` port, so it sends stream records."""


@operator_ports(
    {"ingress": [_port(SINK_PORT, envelope.LangGraphStreamRecord)], "egress": [], "kv": ["threads"]}
)
class LangGraphStreamSinkOperator(Operator):
    """Logs every stream record it gets; its `threads` store is its own."""

    @Operator.on_ingress(SINK_PORT)
    async def async_handleRecord(self, *, input_port: str, message: Any) -> None:
        kind = message.WhichOneof("body")
        status = f" status={envelope.LangGraphReplyStatus.Name(message.terminal)}" if kind == "terminal" else ""
        LOG.info(
            f"LangGraph test stream record thread={message.thread_id} claim_version={message.claim_version} "
            f"sequence={message.sequence} kind={kind}{status}"
        )
        store = self.kv(objects.THREADS_KV)
        if kind == "custom":
            custom = _SINK_SERDE.loads_typed((message.custom.type, message.custom.data))
            if isinstance(custom, dict) and custom.get("probeRoot"):
                rootId = custom["probeRoot"]
                awaited, cancelled = await async_probeRoot(self, rootId)
                LOG.info(f"LangGraph test sink probe root_id={rootId} await={awaited} cancel={cancelled}")
                target = custom["probeThread"]
                try:
                    await store.async_createIfAbsent(objects.threadKey(target, ""), b"sink")
                    outcome = "created"
                except actgraph.KvConflictError as exc:
                    outcome = f"refused:{type(exc).__name__}"
                LOG.info(f"LangGraph test sink write thread={target} outcome={outcome}")
        if kind == "terminal":
            entry = await store.async_get(objects.threadKey(message.thread_id, ""))
            LOG.info(f"LangGraph test sink read thread={message.thread_id} found={entry is not None}")


_SINK_SERDE = StrictSerializer()


async def async_probeRoot(operator: Operator, rootId: str) -> tuple[str, str]:
    """Tries to read and then to cancel the Promise root `rootId` from
    `operator`. Returns each call's outcome: `ok`, or `refused:<error>:<code>`."""
    future = actgraph.Future(rootId=rootId)

    async def async_outcome(call: Any) -> str:
        try:
            await call
            return "ok"
        except Exception as exc:  # noqa: BLE001 - the outcome is what the test reads
            return f"refused:{type(exc).__name__}:{getattr(exc, 'code', '')}"

    awaited = await async_outcome(operator.async_awaitFuture(future, timeout=2.0))
    cancelled = await async_outcome(operator.async_cancelFuture(future, "probe"))
    return awaited, cancelled


def _traceId(context: Any) -> str:
    return context.trace_id if context is not None else ""


_ROLES = {
    "graph": LangGraphTestOperator,
    "streaming": LangGraphStreamingTestOperator,
    "sink": LangGraphStreamSinkOperator,
}


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--role", choices=sorted(_ROLES), default="graph")
    known, rest = parser.parse_known_args(argv)
    _ROLES[known.role].runMain(rest)


if __name__ == "__main__":
    main()
