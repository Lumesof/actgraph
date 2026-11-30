"""The envelope keeps every field and oneof arm through the wire, and each value
comes back from the strict serializer as the object that went in."""

from __future__ import annotations

import logging
import unittest
from typing import Any

from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer

_SERDE = StrictSerializer()


def _roundTrip(message):
    decoded = type(message)()
    decoded.ParseFromString(message.SerializeToString())
    return decoded


def _value(obj: Any) -> envelope.LangGraphValue:
    payloadType, data = _SERDE.dumps_typed(obj)
    return envelope.LangGraphValue(type=payloadType, data=data)


def _load(value: envelope.LangGraphValue) -> Any:
    return _SERDE.loads_typed((value.type, value.data))


class LangGraphEnvelopeTest(unittest.TestCase):
    def test_requestInputRoundTrips(self) -> None:
        request = envelope.LangGraphRequest(thread_id="t-1", checkpoint_ns="ns", input=_value({"a": 1}))
        decoded = _roundTrip(request)
        self.assertEqual(decoded, request)
        self.assertEqual(decoded.WhichOneof("body"), "input")
        self.assertEqual(_load(decoded.input), {"a": 1})

    def test_requestCarriesNoGenerationOrCheckpointId(self) -> None:
        # The thread's state decides a request (design §6); the old fields are reserved.
        fields = envelope.LangGraphRequest.DESCRIPTOR.fields_by_name
        self.assertNotIn("generation", fields)
        self.assertNotIn("checkpoint_id", fields)
        self.assertEqual(sorted(field.number for field in envelope.LangGraphRequest.DESCRIPTOR.fields), [1, 2, 3, 4])

    def test_bytesInputComesBackAsBytes(self) -> None:
        # 0x90 is also a valid msgpack payload (an empty array), so only the
        # type tag says the value is bytes.
        request = envelope.LangGraphRequest(thread_id="t-1", input=_value(b"\x90"))
        decoded = _roundTrip(request)
        self.assertEqual(decoded.input.type, "bytes")
        self.assertEqual(_load(decoded.input), b"\x90")

    def test_requestCommandRoundTrips(self) -> None:
        command = envelope.LangGraphCommand(resume=_value("yes"), update=_value({"k": [1, 2]}), goto=["a", "b"])
        request = envelope.LangGraphRequest(thread_id="t-1", checkpoint_ns="", command=command)
        decoded = _roundTrip(request)
        self.assertEqual(decoded.WhichOneof("body"), "command")
        self.assertTrue(decoded.command.HasField("resume"))
        self.assertEqual(_load(decoded.command.resume), "yes")
        self.assertEqual(_load(decoded.command.update), {"k": [1, 2]})
        self.assertEqual(list(decoded.command.goto), ["a", "b"])

    def test_nullResumeIsStillAResume(self) -> None:
        request = envelope.LangGraphRequest(
            thread_id="t-1", command=envelope.LangGraphCommand(resume=_value(None))
        )
        decoded = _roundTrip(request)
        self.assertEqual(decoded.WhichOneof("body"), "command")
        self.assertTrue(decoded.command.HasField("resume"))
        self.assertIsNone(_load(decoded.command.resume))

        noResume = _roundTrip(envelope.LangGraphRequest(thread_id="t-1", command=envelope.LangGraphCommand(goto=["a"])))
        self.assertEqual(noResume.WhichOneof("body"), "command")
        self.assertFalse(noResume.command.HasField("resume"))
        self.assertFalse(noResume.command.HasField("update"))

    def test_replyOutputRoundTrips(self) -> None:
        reply = envelope.LangGraphReply(
            thread_id="t-1",
            generation=3,
            checkpoint_id="cp-9",
            status=envelope.LANGGRAPH_REPLY_STATUS_COMPLETED,
            output=_value({"answer": "out"}),
        )
        decoded = _roundTrip(reply)
        self.assertEqual(decoded, reply)
        self.assertEqual(decoded.WhichOneof("body"), "output")
        self.assertEqual(_load(decoded.output), {"answer": "out"})
        self.assertEqual(decoded.checkpoint_id, "cp-9")

    def test_replyInterruptsRoundTrip(self) -> None:
        reply = envelope.LangGraphReply(
            thread_id="t-1",
            generation=3,
            status=envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED,
            interrupts=envelope.LangGraphInterrupts(
                items=[
                    envelope.LangGraphInterrupt(id="i-1", value=_value("approve?")),
                    envelope.LangGraphInterrupt(id="i-2", value=_value(None)),
                ]
            ),
        )
        decoded = _roundTrip(reply)
        self.assertEqual(decoded.WhichOneof("body"), "interrupts")
        self.assertEqual(
            [(item.id, _load(item.value)) for item in decoded.interrupts.items], [("i-1", "approve?"), ("i-2", None)]
        )

    def test_replyErrorRoundTrips(self) -> None:
        for code in envelope.LangGraphErrorCode.values():
            reply = envelope.LangGraphReply(
                thread_id="t-1",
                status=envelope.LANGGRAPH_REPLY_STATUS_FAILED,
                error=envelope.LangGraphError(code=code, message="boom", detail=_value({"node": "n1"})),
            )
            decoded = _roundTrip(reply)
            self.assertEqual(decoded.WhichOneof("body"), "error")
            self.assertEqual(
                (decoded.error.code, decoded.error.message, _load(decoded.error.detail)), (code, "boom", {"node": "n1"})
            )

    def test_streamRecordArmsRoundTrip(self) -> None:
        valueArms = {
            "values": {"messages": ["hi"]},
            "updates": {"node": {"x": 1}},
            "checkpoint_event": {"checkpoint_id": "cp-1"},
            "task_event": b"\x90",
            "custom": None,
        }
        for arm, obj in valueArms.items():
            record = envelope.LangGraphStreamRecord(thread_id="t-1", claim_version=2, sequence=11, **{arm: _value(obj)})
            decoded = _roundTrip(record)
            self.assertEqual(decoded.WhichOneof("body"), arm)
            self.assertEqual(_load(getattr(decoded, arm)), obj)
            self.assertEqual((decoded.thread_id, decoded.claim_version, decoded.sequence), ("t-1", 2, 11))
        # `claim_version` keeps the wire number the record's generation had.
        self.assertEqual(envelope.LangGraphStreamRecord.DESCRIPTOR.fields_by_name["claim_version"].number, 2)

        self.assertNotIn("debug", envelope.LangGraphStreamRecord.DESCRIPTOR.fields_by_name)

        terminal = _roundTrip(
            envelope.LangGraphStreamRecord(thread_id="t-1", terminal=envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED)
        )
        self.assertEqual(terminal.WhichOneof("body"), "terminal")
        self.assertEqual(terminal.terminal, envelope.LANGGRAPH_REPLY_STATUS_INTERRUPTED)

    def test_enumValueNames(self) -> None:
        self.assertEqual(
            envelope.LangGraphReplyStatus.keys(),
            [
                "LANGGRAPH_REPLY_STATUS_UNSPECIFIED",
                "LANGGRAPH_REPLY_STATUS_COMPLETED",
                "LANGGRAPH_REPLY_STATUS_INTERRUPTED",
                "LANGGRAPH_REPLY_STATUS_FAILED",
            ],
        )
        self.assertEqual(
            envelope.LangGraphErrorCode.keys(),
            [
                "LANGGRAPH_ERROR_CODE_UNSPECIFIED",
                "LANGGRAPH_ERROR_CODE_CONFLICT",
                "LANGGRAPH_ERROR_CODE_CANCELLED",
                "LANGGRAPH_ERROR_CODE_GRAPH_HASH_MISMATCH",
                "LANGGRAPH_ERROR_CODE_INVALID_REQUEST",
                "LANGGRAPH_ERROR_CODE_TASK_FAILED",
                "LANGGRAPH_ERROR_CODE_UNIMPLEMENTED",
                "LANGGRAPH_ERROR_CODE_INTERNAL",
            ],
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
