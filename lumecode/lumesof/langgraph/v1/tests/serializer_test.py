"""The strict serializer round-trips allowed types and refuses everything else.

`pickle.dumps` and `pickle.loads` raise for the whole test class, so any test
that reaches pickle fails.
"""

from __future__ import annotations

import dataclasses
import logging
import os
import pickle
import unittest
import uuid
from collections import deque
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any

import ormsgpack
import pydantic
from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    BaseMessage,
    BaseMessageChunk,
    ChatMessage,
    ChatMessageChunk,
    FunctionMessage,
    FunctionMessageChunk,
    HumanMessage,
    HumanMessageChunk,
    RemoveMessage,
    SystemMessage,
    SystemMessageChunk,
    ToolMessage,
    ToolMessageChunk,
)
from langgraph.checkpoint.serde.base import SerializerProtocol
from langgraph.checkpoint.serde.jsonplus import (
    EXT_CONSTRUCTOR_KW_ARGS,
    EXT_CONSTRUCTOR_POS_ARGS,
    EXT_CONSTRUCTOR_SINGLE_ARG,
    EXT_METHOD_SINGLE_ARG,
    EXT_PYDANTIC_V1,
    EXT_PYDANTIC_V2,
    JsonPlusSerializer,
)
from langgraph.types import Command, Interrupt, Overwrite, Send

from lumecode.lumesof.langgraph.v1.serializer import (
    DEFAULT_ALLOWED_TYPES,
    DisallowedTypeError,
    StrictSerializer,
)


class PickleUsedError(AssertionError):
    pass


def _refusePickle(*args: Any, **kwargs: Any) -> Any:
    raise PickleUsedError("pickle was called")


@dataclasses.dataclass
class RegisteredState:
    topic: str
    count: int
    tags: list[str]


@dataclasses.dataclass
class UnregisteredState:
    secret: str


@dataclasses.dataclass
class StateWithDerivedField:
    """Encodes `derived` as a keyword argument the constructor does not take."""

    base: int
    derived: int = dataclasses.field(init=False, default=0)


class BuildsDict:
    """Calling the class returns a dict, not an instance."""

    def __new__(cls, **kwargs: Any) -> Any:
        return dict(kwargs)


class UnregisteredModel(pydantic.BaseModel):
    name: str


class NoEncoding:
    """A plain class LangGraph has no msgpack encoding for."""


def _ext(code: int, record: Any) -> ormsgpack.Ext:
    """An extension record built by hand, as a stored checkpoint could hold it."""
    return ormsgpack.Ext(code, ormsgpack.packb(record))


def _payload(value: Any) -> tuple[str, bytes]:
    return "msgpack", ormsgpack.packb(value)


_UUID_HEX = "12345678123456781234567812345678"

_UTC_PLUS_2 = timezone(timedelta(hours=2))

# One instance of each default allowed type.
_DEFAULT_TYPE_SAMPLES: list[Any] = [
    {1, 2, 3},
    frozenset({"a", "b"}),
    deque([1, 2]),
    date(2026, 11, 6),
    datetime(2026, 11, 6, 12, 30, 15, 250, tzinfo=_UTC_PLUS_2),
    time(8, 15, 30, tzinfo=timezone.utc),
    timedelta(days=1, seconds=5, microseconds=7),
    _UTC_PLUS_2,
    Decimal("12.3400"),
    uuid.UUID("12345678-1234-5678-1234-567812345678"),
    AIMessage(content="hi", id="m1", tool_calls=[{"name": "f", "args": {"x": 1}, "id": "c1"}]),
    AIMessageChunk(content="h", id="m2"),
    BaseMessage(content="raw", type="custom"),
    BaseMessageChunk(content="raw", type="custom"),
    ChatMessage(content="c", role="critic"),
    ChatMessageChunk(content="c", role="critic"),
    FunctionMessage(content="r", name="f"),
    FunctionMessageChunk(content="r", name="f"),
    HumanMessage(content="hello", id="m3"),
    HumanMessageChunk(content="hel"),
    RemoveMessage(id="m3"),
    SystemMessage(content="be brief"),
    SystemMessageChunk(content="be"),
    ToolMessage(content="42", tool_call_id="c1"),
    ToolMessageChunk(content="4", tool_call_id="c1"),
    Command(goto="next", update={"k": 1}, resume="yes"),
    Interrupt(value={"ask": "approve?"}, id="i1"),
    Overwrite(value=[1, 2]),
    Send("worker", {"item": 3}),
]


class StrictSerializerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._realDumps = pickle.dumps
        cls._realLoads = pickle.loads
        pickle.dumps = _refusePickle
        pickle.loads = _refusePickle

    @classmethod
    def tearDownClass(cls) -> None:
        pickle.dumps = cls._realDumps
        pickle.loads = cls._realLoads

    def _roundTrip(self, serializer: StrictSerializer, value: Any) -> Any:
        return serializer.loads_typed(serializer.dumps_typed(value))

    def test_pickleIsRefusedDuringTheseTests(self) -> None:
        with self.assertRaises(PickleUsedError):
            JsonPlusSerializer(pickle_fallback=True).dumps_typed(NoEncoding())

    def test_implementsSerializerProtocol(self) -> None:
        self.assertIsInstance(StrictSerializer(), SerializerProtocol)

    def test_samplesCoverEveryDefaultType(self) -> None:
        sampled = {(type(v).__module__, type(v).__qualname__) for v in _DEFAULT_TYPE_SAMPLES}
        self.assertEqual(sampled, set(DEFAULT_ALLOWED_TYPES))

    def test_roundTripsEachDefaultType(self) -> None:
        serializer = StrictSerializer()
        for value in _DEFAULT_TYPE_SAMPLES:
            with self.subTest(type=type(value).__qualname__):
                decoded = self._roundTrip(serializer, value)
                self.assertIs(type(decoded), type(value))
                self.assertEqual(decoded, value)

    def test_roundTripsScalarsAndContainers(self) -> None:
        serializer = StrictSerializer()
        value = {
            "none": None,
            "flag": True,
            "count": 7,
            "ratio": 0.5,
            "text": "plain",
            "raw": b"\x00\x01",
            "items": [1, "two", {"three": 3}],
        }
        self.assertEqual(self._roundTrip(serializer, value), value)
        self.assertIsNone(self._roundTrip(serializer, None))
        self.assertEqual(self._roundTrip(serializer, b"bytes"), b"bytes")
        self.assertEqual(self._roundTrip(serializer, bytearray(b"ba")), bytearray(b"ba"))

    def test_roundTripsMessagesInsideGraphState(self) -> None:
        serializer = StrictSerializer()
        state = {
            "messages": [HumanMessage(content="q", id="1"), AIMessage(content="a", id="2")],
            "sends": [Send("worker", {"n": 1})],
        }
        self.assertEqual(self._roundTrip(serializer, state), state)

    def test_roundTripsRegisteredDataclass(self) -> None:
        serializer = StrictSerializer()
        serializer.registerType(RegisteredState)
        value = {"state": RegisteredState(topic="t", count=2, tags=["x"])}
        decoded = self._roundTrip(serializer, value)
        self.assertIs(type(decoded["state"]), RegisteredState)
        self.assertEqual(decoded, value)

    def test_encodingValueThatWouldNotReadBackRaises(self) -> None:
        serializer = StrictSerializer()
        serializer.registerType(StateWithDerivedField)
        with self.assertRaisesRegex(DisallowedTypeError, "StateWithDerivedField.*would not read back"):
            serializer.dumps_typed(StateWithDerivedField(base=1))

    def test_decodingRecordThatBuildsAnotherTypeRaises(self) -> None:
        serializer = StrictSerializer()
        serializer.registerType(BuildsDict)
        record = (BuildsDict.__module__, BuildsDict.__qualname__, {"k": 1})
        payload = _payload(_ext(EXT_CONSTRUCTOR_KW_ARGS, record))
        with self.assertRaisesRegex(DisallowedTypeError, "BuildsDict gave dict"):
            serializer.loads_typed(payload)

    def test_registrationIsPerSerializer(self) -> None:
        StrictSerializer().registerType(RegisteredState)
        with self.assertRaises(DisallowedTypeError):
            StrictSerializer().dumps_typed(RegisteredState(topic="t", count=1, tags=[]))

    def test_registerRejectsClassNotReachableByName(self) -> None:
        @dataclasses.dataclass
        class LocalState:
            value: int

        with self.assertRaises(ValueError):
            StrictSerializer().registerType(LocalState)

    def test_encodingUnregisteredDataclassRaises(self) -> None:
        with self.assertRaisesRegex(DisallowedTypeError, "UnregisteredState"):
            StrictSerializer().dumps_typed(UnregisteredState(secret="s"))

    def test_encodingUnregisteredPydanticModelRaises(self) -> None:
        with self.assertRaisesRegex(DisallowedTypeError, "UnregisteredModel"):
            StrictSerializer().dumps_typed({"m": [UnregisteredModel(name="n")]})

    def test_encodingClassWithNoEncodingRaises(self) -> None:
        with self.assertRaises(DisallowedTypeError):
            StrictSerializer().dumps_typed(NoEncoding())

    def test_decodingUnregisteredTypeRaises(self) -> None:
        payload = JsonPlusSerializer().dumps_typed(UnregisteredState(secret="s"))
        self.assertEqual(payload[0], "msgpack")
        with self.assertRaisesRegex(DisallowedTypeError, "UnregisteredState"):
            StrictSerializer().loads_typed(payload)

    def test_decodingUnregisteredTypeNestedInRegisteredTypeRaises(self) -> None:
        nested = RegisteredState(topic="t", count=1, tags=[UnregisteredState(secret="s")])
        payload = JsonPlusSerializer().dumps_typed({"state": nested})
        serializer = StrictSerializer()
        serializer.registerType(RegisteredState)
        with self.assertRaisesRegex(DisallowedTypeError, "UnregisteredState"):
            serializer.loads_typed(payload)

    def test_decodingPickleAndJsonPayloadsRaises(self) -> None:
        serializer = StrictSerializer()
        for payloadType in ("pickle", "json"):
            with self.subTest(payloadType=payloadType):
                with self.assertRaises(DisallowedTypeError):
                    serializer.loads_typed((payloadType, b"{}"))


    def test_registerRejectsNonClass(self) -> None:
        with self.assertRaises(TypeError):
            StrictSerializer().registerType(os.system)
        self.assertNotIn(("posix", "system"), StrictSerializer().allowedTypes())

    def test_decodingAllowedTypeWithBadKwargsRaises(self) -> None:
        payload = _payload(_ext(EXT_CONSTRUCTOR_KW_ARGS, ("langgraph.types", "Command", {"bogus": 1})))
        with self.assertRaisesRegex(DisallowedTypeError, r"langgraph\.types\.Command"):
            StrictSerializer().loads_typed(payload)

    def test_decodingAllowedTypeWithBadArgRaises(self) -> None:
        payload = _payload(_ext(EXT_CONSTRUCTOR_SINGLE_ARG, ("builtins", "set", 5)))
        with self.assertRaisesRegex(DisallowedTypeError, r"builtins\.set"):
            StrictSerializer().loads_typed(payload)

    def test_decodingMessageWithWrongTypeFieldRaises(self) -> None:
        fields = AIMessage(content="hi", id="m1").model_dump()
        fields["type"] = "human"
        record = ("langchain_core.messages.ai", "AIMessage", fields, "model_validate_json")
        payload = _payload(_ext(EXT_PYDANTIC_V2, record))
        with self.assertRaisesRegex(DisallowedTypeError, r"AIMessage"):
            StrictSerializer().loads_typed(payload)

    def test_decodingMethodNotInAllowlistRaises(self) -> None:
        record = ("datetime", "date", "2026-11-06", "fromisoformat")
        payload = _payload(_ext(EXT_METHOD_SINGLE_ARG, record))
        with self.assertRaisesRegex(DisallowedTypeError, r"datetime\.date\.fromisoformat"):
            StrictSerializer().loads_typed(payload)

    def test_decodingUnknownExtensionCodeRaises(self) -> None:
        for code in (42, EXT_PYDANTIC_V1):
            with self.subTest(code=code):
                payload = _payload(_ext(code, ("uuid", "UUID", {"hex": _UUID_HEX})))
                with self.assertRaisesRegex(DisallowedTypeError, f"msgpack extension {code}"):
                    StrictSerializer().loads_typed(payload)

    def test_decodingDisallowedTypeAsMapKeyRaises(self) -> None:
        key = ormsgpack.packb(_ext(EXT_CONSTRUCTOR_POS_ARGS, ("pathlib", "PurePosixPath", ["a"])))
        # A one-entry msgpack map whose key is the extension. ormsgpack 1.13
        # refuses extension keys before calling the ext hook, so the error
        # does not name the type.
        payload = ("msgpack", b"\x81" + key + ormsgpack.packb(1))
        with self.assertRaises(DisallowedTypeError):
            StrictSerializer().loads_typed(payload)

    def test_decodingDisallowedTypeNestedInExtArgsRaises(self) -> None:
        inner = _ext(EXT_CONSTRUCTOR_POS_ARGS, ("pathlib", "PurePosixPath", ["a"]))
        payload = _payload(_ext(EXT_CONSTRUCTOR_SINGLE_ARG, ("builtins", "frozenset", [inner])))
        with self.assertRaisesRegex(DisallowedTypeError, r"pathlib\.PurePosixPath"):
            StrictSerializer().loads_typed(payload)

    def test_decodingMalformedRecordRaises(self) -> None:
        records = {
            "extra field": ("uuid", "UUID", _UUID_HEX, "extra"),
            "missing field": ("uuid", "UUID"),
            "non-string module": (5, "UUID", _UUID_HEX),
            "not a list": "uuid.UUID",
        }
        for label, record in records.items():
            with self.subTest(record=label):
                payload = _payload(_ext(EXT_CONSTRUCTOR_SINGLE_ARG, record))
                with self.assertRaisesRegex(DisallowedTypeError, "malformed record"):
                    StrictSerializer().loads_typed(payload)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
