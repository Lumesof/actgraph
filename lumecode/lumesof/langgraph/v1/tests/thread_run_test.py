"""The claim table and the run's writes to T (LangGraph design §5, §6), on the
real record codec and `InMemoryThreadKv`."""

from __future__ import annotations

import asyncio
import logging
import unittest
from dataclasses import replace
from typing import Any

from langgraph.types import Command

from lumecode.lumesof.langgraph.v1 import checkpoint_objects as objects
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.checkpoint_objects import Owner, PendingWrite, StoredCheckpoint, ThreadRecord
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumecode.lumesof.langgraph.v1.thread_kv import InMemoryThreadKv
from lumesof.actgraph import KvRequestError
from lumecode.lumesof.langgraph.v1.thread_run import (
    RECENT_FINISHED_LIMIT,
    AlreadyFinished,
    Claimed,
    ClaimRefused,
    RunInput,
    Superseded,
    ThreadLeaseLost,
    ThreadSuperseded,
    ThreadWriteConflict,
    async_claimThread,
)

logging.basicConfig(level=logging.INFO)

_THREAD = "thread-1"
_KEY = objects.threadKey(_THREAD, "")
_HASH = b"graph-hash"
_INTERRUPT_ID = "a" * 32
_NOW = 1_000_000.0


class _Clock:
    def __init__(self) -> None:
        self.now = _NOW

    def __call__(self) -> float:
        return self.now


def _checkpoint(appliedRequestId: str = "request-old", *, interrupted: bool = False, sequence: int = 0) -> StoredCheckpoint:
    serde = StrictSerializer()
    pending = (
        (PendingWrite("task-ask", "~__pregel_pull, ask", "__interrupt__", -3, objects.encodeValue(serde, ["q"])),)
        if interrupted
        else ()
    )
    return StoredCheckpoint(
        checkpoint={"id": "1f1e0000-0000-6000-8000-000000000000", "v": 4, "channel_values": {}},
        metadata={"step": 1},
        config={"configurable": {}},
        newVersions={},
        appliedRequestId=appliedRequestId,
        pendingWrites=pending,
        streamSequence=sequence,
    )


_INPUT = RunInput(kind="input", value={"count": 0})
_RESUME_ALL = RunInput(kind="resume", value="yes", resumesAll=True)
_RESUME_BY_ID = RunInput(kind="resume", value={_INTERRUPT_ID: "yes"}, resumeIds=(_INTERRUPT_ID,))
_RESUME_OTHER = RunInput(kind="resume", value={"b" * 32: "yes"}, resumeIds=("b" * 32,))
_RESUME_NONE = RunInput(kind="resume", value={}, resumeIds=())


class ClaimTableTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.kv = InMemoryThreadKv()
        self.serde = StrictSerializer()
        self.clock = _Clock()

    def _store(self, record: ThreadRecord) -> int:
        return self.kv.createIfAbsent(_KEY, objects.encodeRecord(self.serde, record))

    def _stored(self) -> ThreadRecord:
        return objects.decodeRecord(self.serde, self.kv.get(_KEY).value)

    def _owner(self, messageId: str, attempt: int, *, claimVersion: int = 0, live: bool = True) -> Owner:
        lease = int(_NOW * 1_000_000) + (30_000_000 if live else -1)
        return Owner(messageId=messageId, attempt=attempt, claimVersion=claimVersion, leaseExpiresAtMicros=lease)

    async def _async_claim(self, request: RunInput, requestId: str = "request-new", attempt: int = 1, graphHash: bytes = _HASH) -> Any:
        return await async_claimThread(
            self.kv,
            self.serde,
            threadId=_THREAD,
            checkpointNs="",
            requestId=requestId,
            attempt=attempt,
            graphHash=graphHash,
            request=request,
            clock=self.clock,
        )

    def _assertRefused(self, outcome: Any, code: int) -> None:
        self.assertIsInstance(outcome, ClaimRefused)
        self.assertEqual(outcome.code, code, outcome)

    async def test_absentWithInputCreatesTheRecord(self) -> None:
        outcome = await self._async_claim(_INPUT)
        self.assertIsInstance(outcome, Claimed)
        self.assertFalse(outcome.takeover)
        self.assertEqual(outcome.streamInput, {"count": 0})
        stored = self._stored()
        self.assertEqual(stored.status, objects.RUNNING)
        self.assertEqual(stored.graphHash, _HASH)
        self.assertEqual((stored.owner.messageId, stored.owner.attempt), ("request-new", 1))
        self.assertEqual(stored.owner.leaseExpiresAtMicros, int(_NOW * 1_000_000) + 60_000_000)
        # The claim cannot carry its own version; the run holds it as its claim version.
        self.assertEqual(stored.owner.claimVersion, 0)
        self.assertEqual(outcome.run.claimVersion, self.kv.get(_KEY).version)

    async def test_absentWithAResumeIsAnInvalidRequest(self) -> None:
        self._assertRefused(await self._async_claim(_RESUME_ALL), envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST)
        self.assertIsNone(self.kv.get(_KEY))

    async def test_idleWithInputClaims(self) -> None:
        self._store(ThreadRecord(_THREAD, "", objects.IDLE, _HASH, checkpoint=_checkpoint()))
        outcome = await self._async_claim(_INPUT)
        self.assertIsInstance(outcome, Claimed)
        self.assertEqual(outcome.streamInput, {"count": 0})
        self.assertEqual(self._stored().status, objects.RUNNING)

    async def test_idleWithAResumeIsAnInvalidRequest(self) -> None:
        version = self._store(ThreadRecord(_THREAD, "", objects.IDLE, _HASH, checkpoint=_checkpoint()))
        self._assertRefused(await self._async_claim(_RESUME_ALL), envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST)
        self.assertEqual(self.kv.get(_KEY).version, version)

    async def test_suspendedWithAMatchingResumeClaims(self) -> None:
        for request in (_RESUME_BY_ID, _RESUME_ALL):
            with self.subTest(request=request):
                self.kv = InMemoryThreadKv()
                self._store(
                    ThreadRecord(
                        _THREAD, "", objects.SUSPENDED, _HASH, (_INTERRUPT_ID,), checkpoint=_checkpoint(interrupted=True)
                    )
                )
                outcome = await self._async_claim(request)
                self.assertIsInstance(outcome, Claimed)
                self.assertEqual(outcome.streamInput, Command(resume=request.value))

    async def test_suspendedWithInputOrAnotherResumeConflicts(self) -> None:
        version = self._store(
            ThreadRecord(_THREAD, "", objects.SUSPENDED, _HASH, (_INTERRUPT_ID,), checkpoint=_checkpoint(interrupted=True))
        )
        for request in (_INPUT, _RESUME_OTHER, _RESUME_NONE):
            with self.subTest(request=request):
                self._assertRefused(await self._async_claim(request), envelope.LANGGRAPH_ERROR_CODE_CONFLICT)
        self.assertEqual(self.kv.get(_KEY).version, version)

    async def test_aResumeNamingNoInterruptWithSeveralPendingConflicts(self) -> None:
        version = self._store(
            ThreadRecord(
                _THREAD, "", objects.SUSPENDED, _HASH, (_INTERRUPT_ID, "b" * 32), checkpoint=_checkpoint(interrupted=True)
            )
        )
        self._assertRefused(await self._async_claim(_RESUME_ALL), envelope.LANGGRAPH_ERROR_CODE_CONFLICT)
        self.assertEqual(self.kv.get(_KEY).version, version)
        self.assertEqual(self._stored().status, objects.SUSPENDED)
        # Naming them by id still claims.
        self.assertIsInstance(await self._async_claim(_RESUME_BY_ID), Claimed)

    async def test_anotherGraphIsRefused(self) -> None:
        self._store(ThreadRecord(_THREAD, "", objects.IDLE, _HASH, checkpoint=_checkpoint()))
        self._assertRefused(
            await self._async_claim(_INPUT, graphHash=b"other"), envelope.LANGGRAPH_ERROR_CODE_GRAPH_HASH_MISMATCH
        )

    async def test_aRequestThatReleasedTheThreadOnlyAcks(self) -> None:
        self._store(ThreadRecord(_THREAD, "", objects.IDLE, _HASH, recentFinished=("request-done",), checkpoint=_checkpoint()))
        self.assertIsInstance(await self._async_claim(_INPUT, requestId="request-done", attempt=2), AlreadyFinished)

    async def test_runningUnderALiveLeaseIsBusy(self) -> None:
        version = self._store(
            ThreadRecord(_THREAD, "", objects.RUNNING, _HASH, owner=self._owner("request-owner", 1), checkpoint=_checkpoint())
        )
        self._assertRefused(await self._async_claim(_INPUT), envelope.LANGGRAPH_ERROR_CODE_CONFLICT)
        self.assertEqual(self.kv.get(_KEY).version, version)

    async def test_aRedeliveryOfTheOwnerTakesOverAndContinuesWithoutItsAppliedInput(self) -> None:
        version = self._store(
            ThreadRecord(
                _THREAD,
                "",
                objects.RUNNING,
                _HASH,
                owner=self._owner("request-owner", 1),
                checkpoint=_checkpoint("request-owner", sequence=7),
            )
        )
        outcome = await self._async_claim(_INPUT, requestId="request-owner", attempt=2)
        self.assertIsInstance(outcome, Claimed)
        self.assertTrue(outcome.takeover)
        self.assertIsNone(outcome.streamInput)
        # No write recorded a claim version, so T's version at the takeover is the claim's.
        self.assertEqual(outcome.run.claimVersion, version)
        self.assertEqual(outcome.run.streamSequence, 7)
        self.assertEqual(self._stored().owner.attempt, 2)

    async def test_aRedeliveryOfTheOwnerKeepsTheRecordedClaimVersionAndAppliesInputNotYetApplied(self) -> None:
        self._store(
            ThreadRecord(
                _THREAD,
                "",
                objects.RUNNING,
                _HASH,
                owner=self._owner("request-owner", 1, claimVersion=3),
                checkpoint=_checkpoint("request-before", sequence=7),
            )
        )
        outcome = await self._async_claim(_INPUT, requestId="request-owner", attempt=2)
        self.assertIsInstance(outcome, Claimed)
        self.assertEqual(outcome.streamInput, {"count": 0})
        self.assertEqual(outcome.run.claimVersion, 3)
        # The checkpoint is not this request's, so its stream sequence restarts.
        self.assertEqual(outcome.run.streamSequence, 0)

    async def test_anOlderDeliveryOfTheOwnerIsSuperseded(self) -> None:
        self._store(
            ThreadRecord(_THREAD, "", objects.RUNNING, _HASH, owner=self._owner("request-owner", 2), checkpoint=_checkpoint())
        )
        self.assertIsInstance(await self._async_claim(_INPUT, requestId="request-owner", attempt=1), Superseded)

    async def test_anExpiredLeaseIsTakenOverAsIdleOrSuspended(self) -> None:
        cases = [
            (_checkpoint(), _INPUT, None),
            (_checkpoint(), _RESUME_ALL, envelope.LANGGRAPH_ERROR_CODE_INVALID_REQUEST),
            (_checkpoint(interrupted=True), _RESUME_BY_ID, None),
            (_checkpoint(interrupted=True), _INPUT, envelope.LANGGRAPH_ERROR_CODE_CONFLICT),
        ]
        for checkpoint, request, refusal in cases:
            with self.subTest(interrupted=bool(checkpoint.pendingWrites), request=request.kind):
                self.kv = InMemoryThreadKv()
                self._store(
                    ThreadRecord(
                        _THREAD,
                        "",
                        objects.RUNNING,
                        _HASH,
                        (_INTERRUPT_ID,),
                        owner=self._owner("request-dropped", 1, live=False),
                        checkpoint=checkpoint,
                    )
                )
                outcome = await self._async_claim(request)
                if refusal is None:
                    self.assertIsInstance(outcome, Claimed)
                    self.assertTrue(outcome.takeover)
                    self.assertEqual(outcome.streamInput, request.streamInput())
                    self.assertEqual(outcome.run.claimVersion, self.kv.get(_KEY).version)
                    self.assertEqual(self._stored().owner.messageId, "request-new")
                else:
                    self._assertRefused(outcome, refusal)

    async def test_aClaimWhoseWriteLosesTwiceIsNackedNotAnsweredBusy(self) -> None:
        self._store(ThreadRecord(_THREAD, "", objects.IDLE, _HASH, checkpoint=_checkpoint()))
        original = self.kv.async_compareAndSet
        races = []

        async def async_racing(key: str, version: int, value: bytes) -> int:
            # Another writer moves T first, every time.
            races.append(version)
            entry = self.kv.get(key)
            self.kv.compareAndSet(key, entry.version, entry.value)
            return await original(key, version, value)

        self.kv.async_compareAndSet = async_racing
        # The second loss may be the claim's own resent write: the delivery is
        # nacked, and its redelivery reads T and decides (busy only from a read).
        with self.assertRaises(ThreadWriteConflict):
            await self._async_claim(_INPUT)
        self.assertEqual(len(races), 2)


class _FlakyKv(InMemoryThreadKv):
    """The in-memory store, except that the next `failures` compare-and-sets
    get no answer (UNAVAILABLE), applied first when `applyFirst`."""

    def __init__(self) -> None:
        super().__init__()
        self.failures = 0
        self.applyFirst = False
        self.casCalls = 0
        # Called after an injected failure (and its write, with `applyFirst`),
        # before the writer reads T again.
        self.onFailure: Any = None

    def compareAndSet(self, key: str, version: int, value: bytes) -> int:
        self.casCalls += 1
        if self.failures > 0:
            self.failures -= 1
            if self.applyFirst:
                super().compareAndSet(key, version, value)
            if self.onFailure is not None:
                self.onFailure()
            raise KvRequestError("injected: no answer", kvName=self.name, code=14)
        return super().compareAndSet(key, version, value)


class ThreadRunWriteTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.kv = _FlakyKv()
        self.serde = StrictSerializer()
        self.clock = _Clock()
        self.slept: list[float] = []

    async def _async_sleep(self, seconds: float) -> None:
        # Time passes only on the fake clock.
        self.slept.append(seconds)
        self.clock.now += seconds

    async def _async_claimed(self, requestId: str = "request-1", request: RunInput = _INPUT) -> Any:
        outcome = await async_claimThread(
            self.kv,
            self.serde,
            threadId=_THREAD,
            checkpointNs="",
            requestId=requestId,
            attempt=1,
            graphHash=_HASH,
            request=request,
            clock=self.clock,
            sleep=self._async_sleep,
        )
        self.assertIsInstance(outcome, Claimed)
        return outcome.run

    def _stored(self) -> ThreadRecord:
        return objects.decodeRecord(self.serde, self.kv.get(_KEY).value)

    async def test_theFirstWriteRecordsTheClaimVersionAndEachRenewsTheLease(self) -> None:
        run = await self._async_claimed()
        claimVersion = run.claimVersion
        self.clock.now += 10
        await run.async_heartbeat()
        stored = self._stored()
        self.assertEqual(stored.owner.claimVersion, claimVersion)
        self.assertEqual(stored.owner.leaseExpiresAtMicros, int((_NOW + 10) * 1_000_000) + 60_000_000)
        self.clock.now += 10
        await run.async_publishCheckpoint(_checkpoint())
        stored = self._stored()
        self.assertEqual(stored.owner.leaseExpiresAtMicros, int((_NOW + 20) * 1_000_000) + 60_000_000)
        self.assertEqual(stored.checkpoint.appliedRequestId, "request-1")
        self.assertEqual(run.version, self.kv.get(_KEY).version)

    async def test_aWriteAgainstAnOlderVersionStopsTheRun(self) -> None:
        run = await self._async_claimed()
        # T moved: another delivery took it over, or this run's own write was
        # resent; the run cannot tell, so it stops for a nack.
        entry = self.kv.get(_KEY)
        self.kv.compareAndSet(_KEY, entry.version, entry.value)
        with self.assertRaises(ThreadWriteConflict):
            await run.async_publishCheckpoint(_checkpoint())
        self.assertTrue(run.writeConflicted)
        with self.assertRaises(ThreadWriteConflict):
            await run.async_finish(objects.IDLE)
        self.assertEqual(self._stored().status, objects.RUNNING)

    async def test_theFinishStoresTheHeldWritesAndKeepsTheLast64FinishedRequests(self) -> None:
        older = tuple(f"request-old-{index}" for index in range(RECENT_FINISHED_LIMIT))
        self.kv.createIfAbsent(
            _KEY,
            objects.encodeRecord(
                self.serde, ThreadRecord(_THREAD, "", objects.IDLE, _HASH, recentFinished=older, checkpoint=_checkpoint())
            ),
        )
        run = await self._async_claimed("request-last")
        await run.async_publishCheckpoint(_checkpoint())
        checkpointId = run.latest.checkpointId
        run.recordWrites(checkpointId, "task-ask", "~__pregel_pull, ask", [("__interrupt__", -3, b"first")])
        run.recordWrites(checkpointId, "task-ask", "~__pregel_pull, ask", [("__interrupt__", -3, b"last")])
        run.recordWrites(checkpointId, "task-side", "~__pregel_pull, side", [("trail", 0, b"first")])
        run.recordWrites(checkpointId, "task-side", "~__pregel_pull, side", [("trail", 0, b"second")])
        await run.async_finish(objects.SUSPENDED, ("i" * 32,))

        stored = self._stored()
        self.assertEqual(stored.status, objects.SUSPENDED)
        self.assertIsNone(stored.owner)
        self.assertEqual(stored.interruptIds, ("i" * 32,))
        self.assertEqual(len(stored.recentFinished), RECENT_FINISHED_LIMIT)
        self.assertEqual(stored.recentFinished[-1], "request-last")
        self.assertNotIn("request-old-0", stored.recentFinished)
        # A reserved slot takes the last write; an ordinary slot keeps the first.
        self.assertEqual(
            sorted((write.taskId, write.channel, write.value) for write in stored.checkpoint.pendingWrites),
            [("task-ask", "__interrupt__", b"last"), ("task-side", "trail", b"first")],
        )

    async def test_aWriteWithNoAnswerIsRetriedWhileTheLeaseHasTime(self) -> None:
        run = await self._async_claimed()
        self.kv.failures = 2
        await run.async_publishCheckpoint(_checkpoint())
        self.assertEqual(self.kv.casCalls, 3)
        self.assertEqual(len(self.slept), 2)
        self.assertEqual(run.version, self.kv.get(_KEY).version)
        self.assertEqual(self._stored().checkpoint.appliedRequestId, "request-1")
        self.assertFalse(run.superseded)

    async def test_aWriteThatAppliedBeforeItsAnswerWasLostIsAdopted(self) -> None:
        run = await self._async_claimed()
        self.kv.failures = 1
        self.kv.applyFirst = True
        await run.async_publishCheckpoint(_checkpoint())
        # Not written twice: the re-read found this delivery's write and took its version.
        self.assertEqual(self.kv.casCalls, 1)
        self.assertEqual(run.version, self.kv.get(_KEY).version)
        self.assertFalse(run.superseded)
        await run.async_finish(objects.IDLE)
        self.assertEqual(self._stored().status, objects.IDLE)

    async def test_anAdoptedWriteWhoseLeaseIsHalfGoneRenewsAtOnce(self) -> None:
        run = await self._async_claimed()
        self.kv.failures = 1
        self.kv.applyFirst = True

        def later() -> None:
            # Half the lease passes between the write landing and the read that adopts it.
            self.clock.now += 31

        self.kv.onFailure = later
        await run.async_publishCheckpoint(_checkpoint())
        # The adopted write renewed the lease at _NOW; the run renewed it again at once.
        self.assertEqual(self.kv.casCalls, 2)
        self.assertEqual(self._stored().owner.leaseExpiresAtMicros, int((_NOW + 31) * 1_000_000) + 60_000_000)
        self.assertEqual(run.version, self.kv.get(_KEY).version)
        self.assertEqual(run.lastWriteAt, _NOW + 31)

    async def test_aLeaseLostWhileAdoptingIsNotRetried(self) -> None:
        run = await self._async_claimed()
        self.kv.failures = 1
        self.kv.applyFirst = True
        afterLoss: list[bool] = []
        original = self.kv.compareAndSet

        def recordingCompareAndSet(key: str, version: int, value: bytes) -> int:
            afterLoss.append(run.leaseLost)
            return original(key, version, value)

        def lateAndBroken() -> None:
            # Half the lease passes, and the renewal the adoption starts never lands.
            self.kv.onFailure = None
            self.clock.now += 31
            self.kv.failures = 10_000
            self.kv.applyFirst = False
            self.kv.compareAndSet = recordingCompareAndSet

        self.kv.onFailure = lateAndBroken
        with self.assertRaises(ThreadLeaseLost):
            await run.async_publishCheckpoint(_checkpoint())
        self.assertTrue(run.leaseLost)
        # No write was sent once the lease was declared lost.
        self.assertTrue(afterLoss)
        self.assertNotIn(True, afterLoss)

    async def test_aLostReleaseAnswerIsOursWhenRecentFinishedHoldsTheRequest(self) -> None:
        run = await self._async_claimed()
        await run.async_publishCheckpoint(_checkpoint())
        self.kv.failures = 1
        self.kv.applyFirst = True

        def nextRequest() -> None:
            # Another request claims T before the lost answer is looked into.
            entry = self.kv.get(_KEY)
            record = objects.decodeRecord(self.serde, entry.value)
            running = ThreadRecord(
                **{
                    **record.__dict__,
                    "status": objects.RUNNING,
                    "owner": Owner("request-2", 1, 0, int((self.clock.now + 60) * 1_000_000)),
                }
            )
            self.kv.compareAndSet(_KEY, entry.version, objects.encodeRecord(self.serde, running))

        self.kv.onFailure = nextRequest
        await run.async_finish(objects.IDLE)
        self.assertFalse(run.superseded)
        stored = self._stored()
        self.assertEqual(stored.owner.messageId, "request-2")
        self.assertIn("request-1", stored.recentFinished)

    async def test_anAdoptionNeedsTheCheckpointTheWriteCarried(self) -> None:
        run = await self._async_claimed()
        self.kv.failures = 1

        def sameOwnerOtherCheckpoint() -> None:
            entry = self.kv.get(_KEY)
            record = objects.decodeRecord(self.serde, entry.value)
            other = replace(_checkpoint(), checkpoint={**_checkpoint().checkpoint, "id": "1f1e0000-0000-6000-8000-0000000000bb"})
            owner = Owner("request-1", 1, run.claimVersion, int((self.clock.now + 60) * 1_000_000))
            changed = ThreadRecord(**{**record.__dict__, "checkpoint": other, "owner": owner})
            self.kv.compareAndSet(_KEY, entry.version, objects.encodeRecord(self.serde, changed))

        self.kv.onFailure = sameOwnerOtherCheckpoint
        with self.assertRaises(ThreadSuperseded):
            await run.async_publishCheckpoint(_checkpoint())
        self.assertTrue(run.superseded)

    async def test_aLostAnswerWhileAnotherDeliveryTookOverIsSupersession(self) -> None:
        run = await self._async_claimed()
        self.clock.now += 61
        takeover = await async_claimThread(
            self.kv, self.serde, threadId=_THREAD, checkpointNs="", requestId="request-2", attempt=1,
            graphHash=_HASH, request=_INPUT, clock=self.clock,
        )
        self.assertIsInstance(takeover, Claimed)
        self.kv.failures = 1
        with self.assertRaises(ThreadSuperseded):
            await run.async_heartbeat()
        self.assertEqual(self._stored().owner.messageId, "request-2")

    async def test_aWriteThatCannotLandBeforeTheLeaseLapsesLosesTheLease(self) -> None:
        run = await self._async_claimed()
        self.kv.failures = 1_000
        with self.assertRaises(ThreadLeaseLost):
            await run.async_heartbeat()
        self.assertTrue(run.leaseLost)
        # It gave up before the lease's end, and every later write refuses too.
        self.assertLess(self.clock.now, _NOW + 60)
        with self.assertRaises(ThreadLeaseLost):
            await run.async_publishCheckpoint(_checkpoint())

    async def test_theHeartbeatLoopRenewsAndRaisesWhenItCannot(self) -> None:
        run = await self._async_claimed()
        version = run.version
        # Half the lease has passed: the loop renews at once.
        self.clock.now += 31
        renewing = asyncio.ensure_future(run.async_runHeartbeats())
        for _ in range(50):
            await asyncio.sleep(0)
            if run.version != version:
                break
        self.assertGreater(run.version, version)
        self.assertEqual(self._stored().owner.leaseExpiresAtMicros, int((_NOW + 31) * 1_000_000) + 60_000_000)
        run.stopHeartbeats()
        await asyncio.wait_for(renewing, timeout=5)

        await run.async_finish(objects.IDLE)
        lapsing = await self._async_claimed("request-2")
        self.clock.now += 31
        self.kv.failures = 1_000
        with self.assertRaises(ThreadLeaseLost):
            await asyncio.wait_for(lapsing.async_runHeartbeats(), timeout=5)

    async def test_publishKeepsTheCheckpointsItReplaced(self) -> None:
        run = await self._async_claimed()
        first = _checkpoint()
        second = StoredCheckpoint(**{**first.__dict__, "checkpoint": {**first.checkpoint, "id": "1f1e0000-0000-6000-8000-0000000000aa"}})
        await run.async_publishCheckpoint(first)
        await run.async_publishCheckpoint(second)
        self.assertEqual(run.replacedCheckpointIds, [first.checkpointId])

    async def test_releaseWithNoStepWriteRestoresTheClaimedState(self) -> None:
        suspended = ThreadRecord(
            _THREAD, "", objects.SUSPENDED, _HASH, (_INTERRUPT_ID,), checkpoint=_checkpoint(interrupted=True)
        )
        self.kv.createIfAbsent(_KEY, objects.encodeRecord(self.serde, suspended))
        run = await self._async_claimed(request=_RESUME_BY_ID)
        self.assertEqual(self._stored().status, objects.RUNNING)
        # The resumed run fails before any step write; the run held more writes.
        run.recordWrites(suspended.checkpoint.checkpointId, "task-ask", "~__pregel_pull, ask", [("__error__", -1, b"e")])
        self.assertEqual(await run.async_release(), objects.SUSPENDED)
        stored = self._stored()
        self.assertEqual((stored.status, stored.interruptIds, stored.owner), (objects.SUSPENDED, (_INTERRUPT_ID,), None))
        self.assertEqual(stored.checkpoint, suspended.checkpoint)
        self.assertEqual(stored.recentFinished, ("request-1",))

    async def test_releaseAfterAStepWriteFollowsTheLatestCheckpoint(self) -> None:
        from langgraph.types import Interrupt

        for interrupted in (False, True):
            with self.subTest(interrupted=interrupted):
                self.kv = _FlakyKv()
                run = await self._async_claimed()
                await run.async_publishCheckpoint(_checkpoint())
                if interrupted:
                    value = objects.encodeValue(self.serde, [Interrupt(value="q", id="c" * 32)])
                    run.recordWrites(run.latest.checkpointId, "task-ask", "~__pregel_pull, ask", [("__interrupt__", -3, value)])
                status = await run.async_release()
                stored = self._stored()
                self.assertEqual(status, objects.SUSPENDED if interrupted else objects.IDLE)
                self.assertEqual(stored.status, status)
                self.assertEqual(stored.interruptIds, ("c" * 32,) if interrupted else ())

    async def test_aRecordOverTheValueBoundIsRefusedBeforeTheWrite(self) -> None:
        run = await self._async_claimed()
        version = run.version
        big = replace(_checkpoint(), checkpoint={**_checkpoint().checkpoint, "channel_values": {"x": "y" * 2_000_000}})
        from lumecode.lumesof.langgraph.v1.thread_run import CheckpointTooLargeError

        with self.assertRaisesRegex(CheckpointTooLargeError, "above the KV value limit"):
            await run.async_publishCheckpoint(big)
        self.assertEqual(self.kv.get(_KEY).version, version)
        self.assertFalse(run.superseded)


if __name__ == "__main__":
    unittest.main()
