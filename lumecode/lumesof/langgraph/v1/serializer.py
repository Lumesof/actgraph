"""A LangGraph serializer that accepts only allowlisted types and never uses pickle.

Encoding goes through LangGraph's own `JsonPlusSerializer` msgpack path with
its pickle fallback off, and the result is checked: every type it names must be
in the allowlist, or the call raises `DisallowedTypeError`. Encoding also
decodes the result the way `loads_typed` does and raises `DisallowedTypeError`
if the value would not read back.

Decoding does not use LangGraph's ext hook, which returns the raw record when a
type is blocked or fails to rebuild. This serializer decodes with its own hook.
It raises `DisallowedTypeError` when a payload names a type or method not in the
allowlist, uses an unknown extension code, holds a malformed record, or holds a
record that fails to rebuild into an instance of its allowlisted class.
"""

from __future__ import annotations

from lumecode.lumesof.langgraph.v1.version_check import checkLangGraphVersion

checkLangGraphVersion()

import importlib  # noqa: E402
import inspect  # noqa: E402
from typing import Any  # noqa: E402

import ormsgpack  # noqa: E402
from langgraph.checkpoint.serde.base import SerializerProtocol  # noqa: E402
from langgraph.checkpoint.serde.jsonplus import (  # noqa: E402
    EXT_CONSTRUCTOR_KW_ARGS,
    EXT_CONSTRUCTOR_POS_ARGS,
    EXT_CONSTRUCTOR_SINGLE_ARG,
    EXT_METHOD_SINGLE_ARG,
    EXT_PYDANTIC_V2,
    JsonPlusSerializer,
)

# (module, qualname) of every type allowed by default, sorted. Plain scalars,
# str, bytes, list, tuple and dict need no entry: msgpack encodes them
# natively. The rest are the types `JsonPlusSerializer` at langgraph 1.2.17
# encodes as constructor records and that the first-tier graphs use.
DEFAULT_ALLOWED_TYPES: frozenset[tuple[str, str]] = frozenset(
    {
        ("builtins", "frozenset"),
        ("builtins", "set"),
        ("collections", "deque"),
        ("datetime", "date"),
        ("datetime", "datetime"),
        ("datetime", "time"),
        ("datetime", "timedelta"),
        ("datetime", "timezone"),
        ("decimal", "Decimal"),
        ("langchain_core.messages.ai", "AIMessage"),
        ("langchain_core.messages.ai", "AIMessageChunk"),
        ("langchain_core.messages.base", "BaseMessage"),
        ("langchain_core.messages.base", "BaseMessageChunk"),
        ("langchain_core.messages.chat", "ChatMessage"),
        ("langchain_core.messages.chat", "ChatMessageChunk"),
        ("langchain_core.messages.function", "FunctionMessage"),
        ("langchain_core.messages.function", "FunctionMessageChunk"),
        ("langchain_core.messages.human", "HumanMessage"),
        ("langchain_core.messages.human", "HumanMessageChunk"),
        ("langchain_core.messages.modifier", "RemoveMessage"),
        ("langchain_core.messages.system", "SystemMessage"),
        ("langchain_core.messages.system", "SystemMessageChunk"),
        ("langchain_core.messages.tool", "ToolMessage"),
        ("langchain_core.messages.tool", "ToolMessageChunk"),
        ("langgraph.types", "Command"),
        ("langgraph.types", "Interrupt"),
        ("langgraph.types", "Overwrite"),
        ("langgraph.types", "Send"),
        ("uuid", "UUID"),
    }
)

# (module, qualname, method) of the only class-method call allowed on decode.
# `JsonPlusSerializer` encodes `datetime.datetime` this way.
_ALLOWED_METHODS: frozenset[tuple[str, str, str]] = frozenset(
    {("datetime", "datetime", "fromisoformat")}
)

# Payload type tags this serializer writes and reads. "json" and "pickle" are
# refused.
_ALLOWED_PAYLOAD_TYPES = frozenset({"null", "bytes", "bytearray", "msgpack"})

# Number of fields in the record of each extension code this serializer reads:
# (module, name, args) for constructors, (module, name, kwargs, method) for
# pydantic v2 models, and (module, name, arg, method) for method calls.
_RECORD_LENGTHS = {
    EXT_CONSTRUCTOR_SINGLE_ARG: 3,
    EXT_CONSTRUCTOR_POS_ARGS: 3,
    EXT_CONSTRUCTOR_KW_ARGS: 3,
    EXT_PYDANTIC_V2: 4,
    EXT_METHOD_SINGLE_ARG: 4,
}


class DisallowedTypeError(TypeError):
    """A value or payload names a type that is not in the allowlist."""


class StrictSerializer(SerializerProtocol):
    """LangGraph `SerializerProtocol` limited to an explicit type allowlist.

    It refuses to encode or decode a type that is not in the allowlist, refuses
    a record that does not rebuild into its allowlisted class, and never uses
    pickle.
    """

    def __init__(self) -> None:
        self._allowedTypes: set[tuple[str, str]] = set(DEFAULT_ALLOWED_TYPES)
        self._inner = JsonPlusSerializer(
            pickle_fallback=False, allowed_json_modules=None, allowed_msgpack_modules=None
        )

    def allowedTypes(self) -> frozenset[tuple[str, str]]:
        return frozenset(self._allowedTypes)

    def registerType(self, cls: type) -> None:
        """Allows `cls`, for example a dataclass or pydantic model in graph state.

        The class must be reachable as an attribute of its module, because
        decoding imports it by module and name.
        """
        if not inspect.isclass(cls):
            raise TypeError(f"registerType needs a class, got {cls!r}")
        module = cls.__module__
        qualname = cls.__qualname__
        try:
            found = getattr(importlib.import_module(module), qualname, None)
        except ImportError:
            found = None
        if found is not cls:
            raise ValueError(
                f"{module}.{qualname} is not a module-level class; it cannot be "
                f"decoded by name"
            )
        self._allowedTypes.add((module, qualname))

    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        try:
            payloadType, data = self._inner.dumps_typed(obj)
        except ormsgpack.MsgpackEncodeError as exc:
            raise DisallowedTypeError(
                f"cannot encode {type(obj).__module__}.{type(obj).__qualname__}: {exc}"
            ) from exc
        if payloadType == "msgpack":
            try:
                self._unpackMsgpack(data)
            except DisallowedTypeError as exc:
                raise DisallowedTypeError(
                    f"{type(obj).__module__}.{type(obj).__qualname__} would not read "
                    f"back: {exc}"
                ) from exc
        return payloadType, data

    def loads_typed(self, data: tuple[str, bytes]) -> Any:
        payloadType, payload = data
        if payloadType not in _ALLOWED_PAYLOAD_TYPES:
            raise DisallowedTypeError(f"refusing payload type {payloadType!r}")
        if payloadType == "msgpack":
            return self._unpackMsgpack(payload)
        return self._inner.loads_typed(data)

    def _unpackMsgpack(self, payload: bytes) -> Any:
        """Decodes `payload`, checking and rebuilding every extension record.

        ormsgpack replaces an exception raised in an ext hook with a plain
        `ValueError`, so the first refusal is kept here and raised after.
        """
        refusals: list[DisallowedTypeError] = []

        def extHook(code: int, extData: bytes) -> Any:
            try:
                record = ormsgpack.unpackb(
                    extData, ext_hook=extHook, option=ormsgpack.OPT_NON_STR_KEYS
                )
                return self._readRecord(code, record)
            except DisallowedTypeError as exc:
                refusals.append(exc)
                raise
            except Exception:
                if refusals:
                    raise
                refusals.append(DisallowedTypeError(f"malformed msgpack extension {code}"))
                raise

        try:
            return ormsgpack.unpackb(
                payload, ext_hook=extHook, option=ormsgpack.OPT_NON_STR_KEYS
            )
        except Exception as exc:
            if refusals:
                raise refusals[0] from refusals[0].__cause__
            raise DisallowedTypeError(f"malformed msgpack payload: {exc}") from exc

    def _readRecord(self, code: int, record: Any) -> Any:
        """Checks one extension record and builds its object."""
        expectedLength = _RECORD_LENGTHS.get(code)
        if expectedLength is None:
            raise DisallowedTypeError(f"msgpack extension {code} is not allowed")
        if (
            not isinstance(record, (list, tuple))
            or len(record) != expectedLength
            or not isinstance(record[0], str)
            or not isinstance(record[1], str)
        ):
            raise DisallowedTypeError(f"malformed record for msgpack extension {code}")
        module, name, args = record[0], record[1], record[2]
        typeName = f"{module}.{name}"
        if code == EXT_METHOD_SINGLE_ARG:
            method = record[3]
            if (module, name, method) not in _ALLOWED_METHODS:
                raise DisallowedTypeError(f"method not in the allowlist: {typeName}.{method}")
        elif (module, name) not in self._allowedTypes:
            raise DisallowedTypeError(f"type not in the allowlist: {typeName}")
        try:
            cls = getattr(importlib.import_module(module), name)
            if code == EXT_CONSTRUCTOR_SINGLE_ARG:
                result = cls(args)
            elif code == EXT_CONSTRUCTOR_POS_ARGS:
                result = _buildFromPositionalArgs(cls, typeName, args)
            elif code == EXT_CONSTRUCTOR_KW_ARGS:
                result = cls(**args)
            elif code == EXT_PYDANTIC_V2:
                result = cls.model_validate(args)
            else:
                result = getattr(cls, record[3])(args)
        except Exception as exc:
            raise DisallowedTypeError(f"cannot rebuild {typeName}: {exc}") from exc
        if not isinstance(result, cls):
            raise DisallowedTypeError(
                f"rebuilding {typeName} gave {type(result).__qualname__}"
            )
        return result


def _buildFromPositionalArgs(cls: type, typeName: str, args: Any) -> Any:
    """Builds `cls(*args)`. A `Send` with a third argument takes it as `timeout`,
    as LangGraph does."""
    if typeName == "langgraph.types.Send" and len(args) == 3:
        return cls(args[0], args[1], timeout=args[2])
    return cls(*args)
