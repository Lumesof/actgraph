"""The LangGraph operator and its ports (LangGraph design §2, §5, §6, §10).

The operator takes a `LangGraphRequest` on `request` and sends at most one
`LangGraphReply` on `reply` per request; `StreamingLangGraphOperator` also
declares the `stream` egress port for `LangGraphStreamRecord`s. Both declare
the KV store `threads` (`"kv": ["threads"]`), which every replica shares.

One delivery runs one request, from claim to finish (design §5):

1. A request with a `thread_id` that is empty, over 256 UTF-8 bytes, or
   holds `/`, a non-empty
   `checkpoint_ns`, an `input` or `command.resume` the serializer refuses, an
   `input` that is a `Command`, or a command that is not a plain resume is
   answered `FAILED/INVALID_REQUEST` before anything is stored.
2. It claims T by the rules of `thread_run`. A refused claim is answered
   `FAILED` with the claim's code (`CONFLICT` when the thread is busy); a
   request that already released T, or an older delivery of the request
   that now owns it, only acks.
3. `ThreadDriver` runs every superstep in this delivery; each step's
   checkpoint is written into T. Registered leaves run as `executeLangGraphTask`
   Promise tasks, one keyed Promise per task (`promise_dispatch`). A lease
   heartbeat renews T while a step runs past half the lease, and the SDK
   extends the delivery's ack window meanwhile.
4. Finish: the reply goes out with the delivery's deterministic message id;
   while T is still held, the delivery deletes the writes keys of the
   checkpoints it replaced; then T is released: IDLE, or SUSPENDED with the
   interrupt ids, with this request in `recentFinished` (a run that did not
   complete is released by `ThreadRun.async_release`); then it retires its
   leaf roots, and the handler returns and the delivery is acked.

A run whose write to T is refused as a conflict before its reply stops and is
nacked: after a transport retry the write may be the run's own, and the
redelivery reads T and decides. After the reply nothing nacks: any failure of
the finish or release (a conflict, a lease lost, a store error) is logged at
WARNING and acked, because a redelivery after a reply could run the request
twice. A heartbeat that fails after the driver returned is checked before the
reply is built, so it nacks too. A run whose write got no answer
and whose read then finds another owner was taken over: it stops with no
reply. A run whose leaf Promise was
cancelled stops with no reply and releases T. A run that cannot renew its
lease before it lapses stops and is nacked. Any other failure before the reply
raises, the delivery is nacked, and its redelivery takes T over.

A class that declares the `stream` port sends each step's records before the
step's checkpoint write, numbered `(thread_id, claim_version, sequence)` with
sequences from 0 per claim, and `terminal` with the reply's status right after
the reply. A same-request takeover continues the numbering from the sequence
the last checkpoint stores. A class without the port builds no records.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import asyncio  # noqa: E402
import logging  # noqa: E402
import re  # noqa: E402
import time  # noqa: E402
from collections.abc import Callable  # noqa: E402
from typing import Any  # noqa: E402

from google.protobuf import wrappers_pb2  # noqa: E402
from langgraph.types import Command  # noqa: E402

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects  # noqa: E402
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope  # noqa: E402
from lumecode.lumesof.langgraph.v1.actgraph_compile import ActGraphGraph  # noqa: E402
from lumecode.lumesof.langgraph.v1.checkpoint_saver import OpNetCheckpointSaver  # noqa: E402
from lumecode.lumesof.langgraph.v1.driver_loop import Failed, Halted, RunOutcome, Suspended, ThreadDriver  # noqa: E402
from lumecode.lumesof.langgraph.v1.promise_dispatch import (  # noqa: E402
    DEFAULT_MAX_INLINE_OUTCOME_BYTES,
    EXECUTE_TASK_NAME,
    PromiseTaskDispatcher,
    outcomeValue,
)
from lumecode.lumesof.langgraph.v1.serializer import DisallowedTypeError, StrictSerializer  # noqa: E402
from lumecode.lumesof.langgraph.v1.stream_records import (  # noqa: E402
    CHECKPOINTS,
    CUSTOM,
    TASKS,
    UPDATES,
    VALUES,
    StreamItem,
)
from lumecode.lumesof.langgraph.v1.task_dispatch import StepFailed  # noqa: E402
from lumecode.lumesof.langgraph.v1.task_executor import TaskExecutor  # noqa: E402
from lumecode.lumesof.langgraph.v1.thread_kv import DEFAULT_MAX_VALUE_BYTES, async_listAll  # noqa: E402
from lumecode.lumesof.langgraph.v1.thread_run import (  # noqa: E402
    DEFAULT_LEASE_SECONDS,
    AlreadyFinished,
    ClaimRefused,
    RunInput,
    Superseded,
    ThreadLeaseLost,
    ThreadWriteConflict,
    ThreadRun,
    ThreadSuperseded,
    async_claimThread,
    resumeIdsOf,
)
from lumesof import actgraph  # noqa: E402
from lumesof.actgraph import Operator, operator_ports, opnet_types_pb2  # noqa: E402

LOG = logging.getLogger(__name__)

REQUEST_PORT = "request"
REPLY_PORT = "reply"
STREAM_PORT = "stream"

# The `LangGraphStreamRecord` arm of each record kind.
_RECORD_ARMS = {
    VALUES: "values",
    UPDATES: "updates",
    CHECKPOINTS: "checkpoint_event",
    TASKS: "task_event",
    CUSTOM: "custom",
}

# The most UTF-8 bytes of a request's `thread_id` (design §2), so every key
# built from it stays under the store's 512-byte key bound.
MAX_THREAD_ID_BYTES = 256


def _isInterruptId(key: Any) -> bool:
    # LangGraph takes a resume dict as a map by interrupt id when every key is
    # an xxh3-128 hex digest (SHIM_SOURCES.md).
    return isinstance(key, str) and re.fullmatch(r"[0-9a-f]{32}", key) is not None


def _port(name: str, messageType: Any) -> dict[str, Any]:
    return {
        "name": name,
        "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
        "type_url": messageType.DESCRIPTOR.full_name,
    }


def _ports(*, streaming: bool) -> dict[str, Any]:
    egress = [_port(REPLY_PORT, envelope.LangGraphReply)]
    if streaming:
        egress.append(_port(STREAM_PORT, envelope.LangGraphStreamRecord))
    return {
        "ingress": [_port(REQUEST_PORT, envelope.LangGraphRequest)],
        "egress": egress,
        "kv": [objects.THREADS_KV],
    }


class _Refusal(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@operator_ports(_ports(streaming=False))
class LangGraphOperator(Operator):
    """Runs `graph`, from `compile_on_actgraph` or `entrypoint_on_actgraph`,
    one request per delivery. Its registered leaves run as Promise tasks;
    every other node runs in the driver. Threads live in the declared KV
    store `threads`.

    `leaseDuration` is the owner's lease in seconds (design §6).
    `maxValueBytes` is the substrate's `--braft_opnet_state_machine_kv_max_value_bytes`:
    a checkpoint or task result over it fails. `maxInlineOutcomeBytes` is
    `--braft_opnet_state_machine_promise_max_inline_outcome_bytes`: an
    interrupted leaf's result over it fails the leaf. `clock` returns seconds
    and is read for leases."""

    # The dispatcher class the driver uses; tests may replace it.
    dispatcherClass: type[PromiseTaskDispatcher] = PromiseTaskDispatcher

    def __init__(
        self,
        *,
        graph: ActGraphGraph,
        serde: StrictSerializer | None = None,
        leaseDuration: float = DEFAULT_LEASE_SECONDS,
        maxValueBytes: int = DEFAULT_MAX_VALUE_BYTES,
        maxInlineOutcomeBytes: int = DEFAULT_MAX_INLINE_OUTCOME_BYTES,
        clock: Callable[[], float] = time.time,
    ) -> None:
        super().__init__()
        self._serde = serde or StrictSerializer()
        self._leaseDuration = leaseDuration
        self._maxValueBytes = maxValueBytes
        self._maxInlineOutcomeBytes = maxInlineOutcomeBytes
        self._clock = clock
        kv = self.kv(objects.THREADS_KV)
        self.saver = OpNetCheckpointSaver(kv=kv, serde=self._serde, clock=clock)
        self._graph = graph.compiled.copy({"checkpointer": self.saver})
        self._graphHash = graph.graphHash
        self._executor = TaskExecutor(graph.registry, kv, self._serde, maxValueBytes=maxValueBytes)
        self._dispatcher = self.dispatcherClass(
            self, type(self)._promise_tasks[EXECUTE_TASK_NAME], kv, self._serde
        )
        # A registration id is its node name.
        self._driver = ThreadDriver({name: name for name in graph.registry}, self._dispatcher, self._serde)

    @property
    def graph(self) -> Any:
        """The compiled graph with the operator's saver, for reads such as `aget_state`."""
        return self._graph

    # --- Request handler ---

    @Operator.on_ingress(REQUEST_PORT)
    async def async_handleRequest(self, *, input_port: str, message: Any) -> None:
        if not isinstance(message, envelope.LangGraphRequest):
            raise TypeError(f"{type(self).__name__} expects LangGraphRequest, got {type(message).__name__}")
        try:
            runInput = self._runInput(message)
        except _Refusal as refusal:
            await self._async_replyFailed(message, refusal.code, refusal.message)
            return
        requestId = Operator.currentMessageId()
        attempt = Operator.currentDeliveryAttempt()
        if requestId is None or attempt is None:
            raise RuntimeError("a LangGraph request needs a delivery with a message id and an attempt")
        claim = await async_claimThread(
            self.kv(objects.THREADS_KV),
            self._serde,
            threadId=message.thread_id,
            checkpointNs=message.checkpoint_ns,
            requestId=requestId,
            attempt=attempt,
            graphHash=self._graphHash,
            request=runInput,
            leaseSeconds=self._leaseDuration,
            clock=self._clock,
            maxValueBytes=self._maxValueBytes,
        )
        if isinstance(claim, (AlreadyFinished, Superseded)):
            LOG.info(f"LangGraph request {requestId} attempt {attempt} on thread {message.thread_id}: {claim}; ack only")
            return
        if isinstance(claim, ClaimRefused):
            await self._async_replyFailed(message, claim.code, claim.message)
            return
        await self._async_runClaimed(claim.run, claim.streamInput)

    def _runInput(self, message: envelope.LangGraphRequest) -> RunInput:
        threadIdBytes = len(message.thread_id.encode("utf-8"))
        if threadIdBytes > MAX_THREAD_ID_BYTES:
            raise _Refusal(
                envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST,
                f"thread_id is {threadIdBytes} bytes; at most {MAX_THREAD_ID_BYTES} are allowed",
            )
        if not message.thread_id:
            raise _Refusal(envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, "thread_id must not be empty")
        if "/" in message.thread_id:
            # `/` separates the parts of every key built from it (design §2, §6).
            raise _Refusal(envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, "thread_id must not contain '/'")
        if message.checkpoint_ns:
            # The first tier runs root threads only; subgraphs run inside the driver.
            raise _Refusal(envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, "checkpoint_ns must be empty in the first tier")
        body = message.WhichOneof("body")
        if body == "input":
            try:
                value = self._decodeValue(message.input)
            except DisallowedTypeError as exc:
                raise _Refusal(envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, f"input does not decode: {exc}") from exc
            if isinstance(value, Command):
                # LangGraph would run a Command input as a resume or a goto; a resume goes in `command`.
                raise _Refusal(
                    envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, "input must not be a Command; send a resume in command"
                )
            return RunInput(kind="input", value=value)
        if body == "command" and message.command.HasField("resume"):
            if message.command.update.type or message.command.goto:
                raise _Refusal(envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, "a resume command takes no update or goto")
            try:
                resume = self._decodeValue(message.command.resume)
            except DisallowedTypeError as exc:
                raise _Refusal(
                    envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, f"command.resume does not decode: {exc}"
                ) from exc
            resumeIds, resumesAll = resumeIdsOf(resume, _isInterruptId)
            return RunInput(kind="resume", value=resume, resumeIds=resumeIds, resumesAll=resumesAll)
        raise _Refusal(envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST, "a request needs input or command.resume")

    async def _async_runClaimed(self, run: ThreadRun, streamInput: Any) -> None:
        streaming = STREAM_PORT in type(self).operatorPorts().egress
        runToken = self._dispatcher.beginRun()
        driving = asyncio.ensure_future(
            self._driver.async_run(
                self._graph,
                run,
                streamInput,
                onRecords=(lambda records: self._async_emitRecords(run, records)) if streaming else None,
            )
        )
        heartbeat = asyncio.ensure_future(self._async_heartbeats(run, driving))
        try:
            try:
                outcome = await driving
            except asyncio.CancelledError:
                if self._heartbeatStopped(run):
                    return
                raise
            except ThreadSuperseded as exc:
                LOG.info(f"LangGraph request {run.requestId} stops on thread {run.threadId}: {exc}")
                return
            except StepFailed as exc:
                if exc.code != envelope.LANGGRAPH_ERROR_CODE_CANCELLED:
                    raise
                LOG.info(f"LangGraph request {run.requestId} stops on thread {run.threadId}: {exc.message}")
                await self._async_stopHeartbeats(run, heartbeat)
                await self._async_dropReplacedWrites(run)
                if await self._async_release(run, None, replied=False):
                    await self._dispatcher.async_endRun(failed=True)
                return
            await self._async_stopHeartbeats(run, heartbeat)
            # A heartbeat in flight when the driver returned may have failed
            # after its cancel of the finished driver did nothing: checked here,
            # before the reply, so it nacks like any failure before the reply.
            if self._heartbeatStopped(run):
                return
            reply, status, interruptIds = self._reply(run, outcome)
            await self.async_emit(output_port=REPLY_PORT, message=reply)
            if streaming:
                try:
                    await self._async_emit(
                        run,
                        envelope.LangGraphStreamRecord(
                            thread_id=run.threadId,
                            claim_version=run.claimVersion,
                            sequence=run.streamSequence,
                            terminal=reply.status,
                        ),
                    )
                except Exception as exc:  # noqa: BLE001 - after the reply nothing nacks (design §5)
                    LOG.warning(
                        f"LangGraph request {run.requestId} terminal stream record of thread {run.threadId} "
                        f"failed after the reply: {exc!r}; releasing and acking"
                    )
            # Deleted while T is still held, so nothing here touches a later request's keys.
            await self._async_dropReplacedWrites(run)
            if await self._async_release(
                run, None if isinstance(outcome, Failed) else (status, interruptIds), replied=True
            ):
                # Retired only once T is released: a takeover before the release
                # gets the same roots back. They are keyed by this run's own
                # checkpoints, so no other request uses them.
                await self._dispatcher.async_endRun(failed=isinstance(outcome, Failed))
        finally:
            await self._async_stopHeartbeats(run, heartbeat)
            self._dispatcher.resetRun(runToken)

    async def _async_release(
        self, run: ThreadRun, finished: tuple[str, tuple[str, ...]] | None, *, replied: bool
    ) -> bool:
        """Writes T to its released state: `finished` (status, interrupt ids)
        for a run that halted or suspended, the release rule for one that did
        not complete (`ThreadRun.async_release`). Returns False when another
        delivery took T over first. After the reply (`replied`) nothing nacks:
        any failure of the write (a conflict, a lease lost, a store error) is
        logged at WARNING and returns False, so the delivery is acked, because
        a redelivery after a reply could run the request twice. Its leaf roots
        then stay unretired, since a takeover may still use them. Before the
        reply a failure raises, and the delivery is nacked."""
        try:
            if finished is None:
                await run.async_release()
            else:
                await run.async_finish(*finished)
        except ThreadSuperseded as exc:
            LOG.info(f"LangGraph request {run.requestId} lost thread {run.threadId} at its release: {exc}")
            return False
        except Exception as exc:
            if not replied:
                raise
            LOG.warning(
                f"LangGraph request {run.requestId} release of thread {run.threadId} from version {run.version} "
                f"(claim version {run.claimVersion}) failed after the reply: {exc!r}; acking, not nacking"
            )
            return False
        return True

    def _heartbeatStopped(self, run: ThreadRun) -> bool:
        """After the heartbeats stopped, before any reply: raises when a
        heartbeat failed in a way that nacks (`ThreadLeaseLost`,
        `ThreadWriteConflict`), returns True when its read found a takeover
        (the run stops with no reply and is acked), and False otherwise."""
        if run.leaseLost:
            # Nacked: the redelivery takes the thread over.
            raise ThreadLeaseLost(f"thread {run.threadId}: the lease could not be renewed") from None
        if run.writeConflicted:
            # Nacked: the conflicting write may be the run's own.
            raise ThreadWriteConflict(f"thread {run.threadId}: a heartbeat write conflicted") from None
        if run.superseded:
            LOG.info(f"LangGraph request {run.requestId} stops on thread {run.threadId}: taken over")
            return True
        return False

    async def _async_stopHeartbeats(self, run: ThreadRun, heartbeat: asyncio.Future) -> None:
        run.stopHeartbeats()
        await heartbeat

    async def _async_heartbeats(self, run: ThreadRun, driving: asyncio.Future) -> None:
        """Renews the lease while the driver runs, always before the reply.
        When it cannot (a renewal refused as a conflict or a lease about to
        lapse, both of which nack; or a takeover found by the read after an
        unanswered renewal, which acks with no reply), it cancels the driver;
        a renewal that fails after the driver returned is caught by
        `_heartbeatStopped` before the reply."""
        try:
            await run.async_runHeartbeats()
        except (ThreadSuperseded, ThreadLeaseLost, ThreadWriteConflict) as exc:
            LOG.warning(f"LangGraph lease heartbeat of thread {run.threadId} stops the run: {exc}")
            driving.cancel()

    def _reply(self, run: ThreadRun, outcome: RunOutcome) -> tuple[envelope.LangGraphReply, str, tuple[str, ...]]:
        reply = envelope.LangGraphReply(thread_id=run.threadId, generation=run.claimVersion)
        if run.latest is not None:
            reply.checkpoint_id = run.latest.checkpointId
        if isinstance(outcome, Suspended):
            reply.status = envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED
            reply.interrupts.items.extend(
                envelope.LangGraphInterrupt(id=item.id, value=self._encodeValue(item.value)) for item in outcome.interrupts
            )
            return reply, objects.SUSPENDED, tuple(item.id for item in outcome.interrupts)
        if isinstance(outcome, Halted):
            reply.status = envelope.LANGGRAPH_REPLY_STATUS_COMPLETED
            try:
                reply.output.CopyFrom(self._encodeValue(outcome.output))
            except DisallowedTypeError as exc:
                reply.status = envelope.LANGGRAPH_REPLY_STATUS_FAILED
                reply.error.CopyFrom(
                    envelope.LangGraphError(
                        code=envelope.LANGGRAPH_ERROR_CODE_INTERNAL, message=f"the output does not encode: {exc}"
                    )
                )
            return reply, objects.IDLE, ()
        if isinstance(outcome, Failed):
            reply.status = envelope.LANGGRAPH_REPLY_STATUS_FAILED
            reply.error.CopyFrom(envelope.LangGraphError(code=outcome.code, message=outcome.message))
            return reply, objects.IDLE, ()
        raise TypeError(f"unknown run outcome {outcome!r}")

    async def _async_emitRecords(self, run: ThreadRun, records: list[StreamItem]) -> None:
        """Sends records on `stream` with the run's next sequences. A record the
        serializer refuses is dropped with a WARNING; every delivery drops the
        same record, so sequences stay the same."""
        sent = 0
        for kind, value in records:
            try:
                encoded = self._encodeValue(value)
            except DisallowedTypeError as exc:
                LOG.warning(f"LangGraph stream record of thread_id={run.threadId} kind={kind} is dropped: {exc}")
                continue
            record = envelope.LangGraphStreamRecord(
                thread_id=run.threadId, claim_version=run.claimVersion, sequence=run.streamSequence
            )
            getattr(record, _RECORD_ARMS[kind]).CopyFrom(encoded)
            await self._async_emit(run, record)
            sent += 1
        LOG.info(
            f"LangGraph stream sent {sent} record(s) thread_id={run.threadId} claim_version={run.claimVersion} "
            f"next_sequence={run.streamSequence}"
        )

    async def _async_emit(self, run: ThreadRun, record: envelope.LangGraphStreamRecord) -> None:
        await self.async_emit(output_port=STREAM_PORT, message=record)
        run.streamSequence = record.sequence + 1

    async def _async_dropReplacedWrites(self, run: ThreadRun) -> None:
        """Deletes the writes keys of the checkpoints this delivery replaced.
        Only task entries of this thread namespace and checkpoint are deleted."""
        kv = self.kv(objects.THREADS_KV)
        try:
            for checkpointId in run.replacedCheckpointIds:
                for entry in await async_listAll(kv, objects.writesPrefix(run.threadId, run.checkpointNs, checkpointId)):
                    if objects.valueKind(self._serde, entry.value) != "task":
                        continue
                    task = objects.decodeTaskEntry(self._serde, entry.value)
                    if (task.threadId, task.checkpointNs, task.checkpointId) != (
                        run.threadId,
                        run.checkpointNs,
                        checkpointId,
                    ):
                        continue
                    try:
                        await kv.async_delete(entry.key, entry.version)
                    except actgraph.KvConflictError:
                        continue
        except Exception as exc:  # noqa: BLE001 - an older checkpoint's keys are never read again
            LOG.warning(f"LangGraph could not delete replaced writes of thread {run.threadId}: {exc}")

    async def _async_replyFailed(self, request: envelope.LangGraphRequest, code: int, text: str) -> None:
        LOG.info(f"LangGraph request for thread_id='{request.thread_id[:300]}' fails: {text}")
        await self.async_emit(
            output_port=REPLY_PORT,
            message=envelope.LangGraphReply(
                thread_id=request.thread_id,
                status=envelope.LANGGRAPH_REPLY_STATUS_FAILED,
                error=envelope.LangGraphError(code=code, message=text),
            ),
        )

    # --- Promise task ---

    @Operator.task(EXECUTE_TASK_NAME, input=wrappers_pb2.BytesValue, output=wrappers_pb2.BytesValue)
    async def async_executeLangGraphTask(self, *, promise: actgraph.Promise, message: wrappers_pb2.BytesValue) -> Any:
        """Runs the task whose encoded request is `message.value` and returns
        the value its Promise is fulfilled with (`promise_dispatch`)."""
        outcome = await self._executor.async_execute(message.value, deliveryAttempt=promise.epoch)
        return outcomeValue(outcome, self._maxInlineOutcomeBytes)

    # --- Values ---

    def _decodeValue(self, value: envelope.LangGraphValue) -> Any:
        return self._serde.loads_typed((value.type, value.data))

    def _encodeValue(self, value: Any) -> envelope.LangGraphValue:
        valueType, data = self._serde.dumps_typed(value)
        return envelope.LangGraphValue(type=valueType, data=data)


@operator_ports(_ports(streaming=True))
class StreamingLangGraphOperator(LangGraphOperator):
    """A `LangGraphOperator` that also declares the `stream` egress port."""
