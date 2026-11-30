"""The executor request and result round trip through `StrictSerializer`, and the
write slot rule."""

from __future__ import annotations

import logging
import unittest

from langgraph.checkpoint.serde.types import ERROR, INTERRUPT, RESUME

from lumecode.lumesof.langgraph.v1.executor_protocol import (
    ExecutorScratchpad,
    ExecutorWrite,
    InterruptRecord,
    LangGraphExecutorRequest,
    LangGraphExecutorResult,
    RegisteredException,
    decodeRequest,
    decodeResult,
    encodeRequest,
    encodeResult,
    registerExecutorTypes,
    slotIndex,
)
from lumecode.lumesof.langgraph.v1.serializer import DisallowedTypeError, StrictSerializer


def _request() -> LangGraphExecutorRequest:
    return LangGraphExecutorRequest(
        registrationId="retrieve",
        taskName="retrieve",
        threadId="thread-1",
        checkpointNs="",
        checkpointId="1f0-checkpoint",
        taskId="task-1",
        taskPath="~__pregel_pull, retrieve",
        checkpointMap={"": "1f0-checkpoint"},
        invocationId="invocation-1",
        input=b"msgpack\x00\x81\xa1q\xa1x",
        runtimeContext=b"",
        scratchpad=ExecutorScratchpad(step=3, stop=28, resume=("first",), nullResume="second"),
        metadata={"trace": "abc"},
    )


def _result() -> LangGraphExecutorResult:
    return LangGraphExecutorResult(
        returnValue={"docs": ["a", "b"]},
        writes=(ExecutorWrite("docs", 0, b"v0"), ExecutorWrite(RESUME, -4, b"v1")),
        interrupts=(InterruptRecord(id="i-1", value={"ask": "why"}),),
        streamRecords=({"progress": 1}, "done"),
    )


class ExecutorProtocolTest(unittest.TestCase):
    def setUp(self) -> None:
        self.serde = StrictSerializer()
        registerExecutorTypes(self.serde)

    def test_requestRoundTrips(self) -> None:
        request = _request()
        self.assertEqual(decodeRequest(self.serde, encodeRequest(self.serde, request)), request)

    def test_resultRoundTrips(self) -> None:
        for result in (
            _result(),
            LangGraphExecutorResult(
                exception=RegisteredException("builtins.ValueError", "boom"),
                writes=(ExecutorWrite(ERROR, -1, b"e"),),
            ),
            LangGraphExecutorResult(),
        ):
            with self.subTest(result=result):
                self.assertEqual(decodeResult(self.serde, encodeResult(self.serde, result)), result)

    def test_unregisteredSerializerRefusesTheProtocolTypes(self) -> None:
        with self.assertRaises(DisallowedTypeError):
            encodeRequest(StrictSerializer(), _request())

    def test_decodeRefusesTheOtherType(self) -> None:
        with self.assertRaises(TypeError):
            decodeResult(self.serde, encodeRequest(self.serde, _request()))

    def test_slotIndexFixesReservedChannels(self) -> None:
        self.assertEqual(slotIndex(ERROR, 5), -1)
        self.assertEqual(slotIndex(INTERRUPT, 0), -3)
        self.assertEqual(slotIndex(RESUME, 2), -4)
        self.assertEqual(slotIndex("docs", 2), 2)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
