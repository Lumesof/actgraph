"""Declared KV stores on the operator wire (dataflow model §6.1, sidecar design §13.5).

An operator declares its KV stores by name in `@operator_ports({..., "kv": [...]})`
and reaches one with `Operator.kv(name)`. Each operation is one unary
`OperatorSidecar.Kv` call; the sidecar holds the store's handle and the operator
never sees it.

A version is the Raft log index of the write that produced it: unique, and
rising across a delete and re-create of the same key. A write the KV refuses
for its key's version raises a `KvConflictError` subclass and changed nothing;
any other failure (an undeclared name, an invalid key or value, a limit, the
sidecar or substrate unreachable) raises `KvRequestError` or the transport's
own error.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.operator.sidecar_codes import SIDECAR_TRANSPORT_CODES

LOG = logging.getLogger(__name__)

_GOOGLE_RPC_CODE_OK = 0
_GOOGLE_RPC_CODE_UNKNOWN = 2
# A KvRequestError with a code in `SIDECAR_TRANSPORT_CODES` (the substrate
# unreachable or between leaders, the stream or the sidecar failing) is
# retried by redelivery; INVALID_ARGUMENT, NOT_FOUND, RESOURCE_EXHAUSTED and the
# rest are the operator's to handle. A write refused for its key's version is
# a KvConflictError, never one of these.

KvCall = Callable[[operator_pb2.KvRequest], Awaitable[operator_pb2.KvResponse]]


@dataclass(frozen=True)
class KvEntry:
    """One key of a KV store with its value and version."""

    key: str
    value: bytes
    version: int


@dataclass(frozen=True)
class KvPage:
    """One page of `KvStore.async_list`, in key order.

    `nextPageToken` is empty on the last page; otherwise pass it as `after` to
    read the next page.
    """

    entries: tuple[KvEntry, ...]
    nextPageToken: str


class KvConflictError(Exception):
    """A write the KV refused for its key's state; it changed nothing."""

    def __init__(self, message: str, *, kvName: str, key: str) -> None:
        super().__init__(message)
        self.kvName = kvName
        self.key = key


class KvKeyExistsError(KvConflictError):
    """`async_createIfAbsent` found the key present, at `currentVersion`."""

    def __init__(self, *, kvName: str, key: str, currentVersion: int) -> None:
        super().__init__(
            f"KV store '{kvName}' already holds key {key!r} at version {currentVersion}",
            kvName=kvName,
            key=key,
        )
        self.currentVersion = currentVersion


class KvKeyAbsentError(KvConflictError):
    """`async_compareAndSet` or `async_delete` found no such key."""

    def __init__(self, *, kvName: str, key: str) -> None:
        super().__init__(f"KV store '{kvName}' has no key {key!r}", kvName=kvName, key=key)


class KvVersionMismatchError(KvConflictError):
    """`async_compareAndSet` or `async_delete` found the key at `currentVersion`, not `expectedVersion`."""

    def __init__(self, *, kvName: str, key: str, expectedVersion: int, currentVersion: int) -> None:
        super().__init__(
            f"KV store '{kvName}' holds key {key!r} at version {currentVersion}, not {expectedVersion}",
            kvName=kvName,
            key=key,
        )
        self.expectedVersion = expectedVersion
        self.currentVersion = currentVersion


class KvRequestError(Exception):
    """A KV operation that did not get the KV's answer.

    `code` is the `google.rpc.Code` the sidecar answered: `NOT_FOUND` for a store
    the operator did not declare, `INVALID_ARGUMENT` for a key or value over its
    bound, `RESOURCE_EXHAUSTED` for a create past the key count, `UNAVAILABLE`
    when the substrate could not be reached. Nothing was changed by a refusal; an
    `UNAVAILABLE` write may or may not have applied.
    """

    def __init__(self, message: str, *, kvName: str, code: int) -> None:
        super().__init__(message)
        self.kvName = kvName
        self.code = code


def _requireKey(key: str) -> None:
    if not isinstance(key, str) or not key:
        raise TypeError("a KV key must be a non-empty str")


def _requireValue(value: bytes) -> None:
    if not isinstance(value, (bytes, bytearray, memoryview)):
        raise TypeError("a KV value must be bytes")


def _requireVersion(version: int) -> None:
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise TypeError("a KV version must be an int of at least 1, as a read or write returned it")


class KvStore:
    """One declared KV store of the operator, by its declared name."""

    def __init__(
        self,
        *,
        name: str,
        call: KvCall,
        onNotAccepted: Optional[Callable[[BaseException], None]] = None,
    ) -> None:
        self._name = name
        self._call = call
        # Called with a KvRequestError whose code is in SIDECAR_TRANSPORT_CODES
        # before it is raised.
        self._onNotAccepted = onNotAccepted

    @property
    def name(self) -> str:
        return self._name

    async def async_get(self, key: str) -> Optional[KvEntry]:
        """Return the key's value and version, or `None` when the key is absent. Linearizable."""
        _requireKey(key)
        request = operator_pb2.KvRequest(kv_name=self._name, get=operator_pb2.KvGetOperation(key=key))
        response = await self._async_answer(request, key=key)
        if not response.kv.found:
            return None
        return KvEntry(key=key, value=response.kv.value, version=response.kv.version)

    async def async_createIfAbsent(self, key: str, value: bytes) -> int:
        """Write the key if it is absent and return its version.

        Raises `KvKeyExistsError` when the key is present, retried writes
        included: a retry cannot tell its own earlier write from another
        writer's (dataflow model §6.1, Rule).
        """
        _requireKey(key)
        _requireValue(value)
        request = operator_pb2.KvRequest(
            kv_name=self._name,
            create_if_absent=operator_pb2.KvCreateIfAbsentOperation(key=key, value=bytes(value)),
        )
        response = await self._async_answer(request, key=key)
        return response.kv.version

    async def async_compareAndSet(self, key: str, version: int, value: bytes) -> int:
        """Write the key if its version is `version` and return the new version.

        Raises `KvVersionMismatchError` (with the current version) or
        `KvKeyAbsentError`.
        """
        _requireKey(key)
        _requireVersion(version)
        _requireValue(value)
        request = operator_pb2.KvRequest(
            kv_name=self._name,
            compare_and_set=operator_pb2.KvCompareAndSetOperation(
                key=key, expected_version=version, value=bytes(value)
            ),
        )
        response = await self._async_answer(request, key=key, expectedVersion=version)
        return response.kv.version

    async def async_delete(self, key: str, version: int) -> None:
        """Remove the key if its version is `version`.

        Raises `KvVersionMismatchError` (with the current version) or
        `KvKeyAbsentError`.
        """
        _requireKey(key)
        _requireVersion(version)
        request = operator_pb2.KvRequest(
            kv_name=self._name,
            delete=operator_pb2.KvDeleteOperation(key=key, expected_version=version),
        )
        await self._async_answer(request, key=key, expectedVersion=version)

    async def async_list(self, prefix: str = "", *, limit: int = 0, after: str = "") -> KvPage:
        """Return the keys that start with `prefix`, in key order, one page at a time. Linearizable.

        A page ends at `limit` entries (0 is the substrate's default page size)
        or at the substrate's page byte bound. `after` is the previous page's
        `nextPageToken`; empty reads the first page.
        """
        if not isinstance(prefix, str):
            raise TypeError("a KV list prefix must be a str")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            raise TypeError("a KV list limit must be an int of at least 0")
        if not isinstance(after, str):
            raise TypeError("a KV list continuation token must be a str")
        request = operator_pb2.KvRequest(
            kv_name=self._name,
            list=operator_pb2.KvListOperation(prefix=prefix, limit=limit, page_token=after),
        )
        response = await self._async_answer(request, key=prefix)
        return KvPage(
            entries=tuple(
                KvEntry(key=entry.key, value=entry.value, version=entry.version) for entry in response.kv.entries
            ),
            nextPageToken=response.kv.next_page_token,
        )

    async def _async_answer(
        self,
        request: operator_pb2.KvRequest,
        *,
        key: str,
        expectedVersion: int = 0,
    ) -> operator_pb2.KvResponse:
        """Send `request`; return an OK answer, raise the typed error for any other."""
        op = request.WhichOneof("op")
        response = await self._call(request)
        if response.error.code != _GOOGLE_RPC_CODE_OK:
            LOG.info(
                f"KV operation failed kv_name={self._name} op={op} code={response.error.code} "
                f"message={response.error.message}"
            )
            error = KvRequestError(
                f"KV store '{self._name}' {op} failed: {response.error.message or 'no message'}",
                kvName=self._name,
                code=response.error.code,
            )
            if response.error.code in SIDECAR_TRANSPORT_CODES and self._onNotAccepted is not None:
                self._onNotAccepted(error)
            raise error
        outcome = response.outcome
        if outcome == operator_pb2.KV_OUTCOME_OK:
            return response
        LOG.info(f"KV write refused kv_name={self._name} op={op} outcome={operator_pb2.KvOutcome.Name(outcome)}")
        if outcome == operator_pb2.KV_OUTCOME_KEY_EXISTS:
            raise KvKeyExistsError(kvName=self._name, key=key, currentVersion=response.kv.current_version)
        if outcome == operator_pb2.KV_OUTCOME_KEY_ABSENT:
            raise KvKeyAbsentError(kvName=self._name, key=key)
        if outcome == operator_pb2.KV_OUTCOME_VERSION_MISMATCH:
            raise KvVersionMismatchError(
                kvName=self._name,
                key=key,
                expectedVersion=expectedVersion,
                currentVersion=response.kv.current_version,
            )
        raise KvRequestError(
            f"KV store '{self._name}' {op} answered with no outcome",
            kvName=self._name,
            code=_GOOGLE_RPC_CODE_UNKNOWN,
        )
