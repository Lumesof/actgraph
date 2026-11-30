"""The KV store surface the LangGraph package uses, and an in-process store.

On OpNet the operator passes `Operator.kv("threads")`, an
`actgraph.KvStore`: `async_get`, `async_createIfAbsent`,
`async_compareAndSet`, `async_delete`, and `async_list` (dataflow model
§6.1). `InMemoryThreadKv` keeps the same contract in process, for standalone
use and tests, with a sync twin of each method: a version is a counter that
rises on every write, so a key deleted and created again gets a higher one; a
refused write raises the same `KvConflictError` subclasses and changes
nothing; a key or value over its bound raises `KvRequestError` with
`INVALID_ARGUMENT`, as the sidecar answers.
"""

from __future__ import annotations

import threading
from typing import Protocol

from lumesof.actgraph import (
    KvEntry,
    KvKeyAbsentError,
    KvKeyExistsError,
    KvPage,
    KvRequestError,
    KvVersionMismatchError,
)

# The substrate's default `--braft_opnet_state_machine_kv_max_value_bytes`
# and `--..._kv_max_key_bytes`.
DEFAULT_MAX_VALUE_BYTES = 1048576
DEFAULT_MAX_KEY_BYTES = 512

_GOOGLE_RPC_CODE_INVALID_ARGUMENT = 3
_DEFAULT_PAGE_SIZE = 256


class ThreadKv(Protocol):
    """The async KV surface the driver, saver, and executor call."""

    async def async_get(self, key: str) -> KvEntry | None: ...

    async def async_createIfAbsent(self, key: str, value: bytes) -> int: ...

    async def async_compareAndSet(self, key: str, version: int, value: bytes) -> int: ...

    async def async_delete(self, key: str, version: int) -> None: ...

    async def async_list(self, prefix: str = "", *, limit: int = 0, after: str = "") -> KvPage: ...


async def async_listAll(kv: ThreadKv, prefix: str) -> list[KvEntry]:
    """Every entry under `prefix`, in key order, across pages."""
    entries: list[KvEntry] = []
    after = ""
    while True:
        page = await kv.async_list(prefix, after=after)
        entries.extend(page.entries)
        if not page.nextPageToken:
            return entries
        after = page.nextPageToken


class InMemoryThreadKv:
    """A declared KV store in process. `name` is the store name the errors
    carry."""

    def __init__(
        self,
        name: str = "threads",
        *,
        maxValueBytes: int = DEFAULT_MAX_VALUE_BYTES,
        maxKeyBytes: int = DEFAULT_MAX_KEY_BYTES,
    ) -> None:
        self._name = name
        self._maxValueBytes = maxValueBytes
        self._maxKeyBytes = maxKeyBytes
        self._lock = threading.Lock()
        self._entries: dict[str, tuple[bytes, int]] = {}
        self._lastVersion = 0

    @property
    def name(self) -> str:
        return self._name

    def snapshot(self) -> dict[str, KvEntry]:
        """Every key with its value and version."""
        with self._lock:
            return {key: KvEntry(key=key, value=value, version=version) for key, (value, version) in self._entries.items()}

    # --- Sync surface ---

    def get(self, key: str) -> KvEntry | None:
        self._checkKey(key)
        with self._lock:
            found = self._entries.get(key)
        return None if found is None else KvEntry(key=key, value=found[0], version=found[1])

    def createIfAbsent(self, key: str, value: bytes) -> int:
        self._checkKey(key)
        self._checkValue(key, value)
        with self._lock:
            found = self._entries.get(key)
            if found is not None:
                raise KvKeyExistsError(kvName=self._name, key=key, currentVersion=found[1])
            return self._write(key, value)

    def compareAndSet(self, key: str, version: int, value: bytes) -> int:
        self._checkKey(key)
        self._checkValue(key, value)
        with self._lock:
            self._checkVersion(key, version)
            return self._write(key, value)

    def delete(self, key: str, version: int) -> None:
        self._checkKey(key)
        with self._lock:
            self._checkVersion(key, version)
            del self._entries[key]

    def list(self, prefix: str = "", *, limit: int = 0, after: str = "") -> KvPage:
        size = limit or _DEFAULT_PAGE_SIZE
        with self._lock:
            keys = sorted(key for key in self._entries if key.startswith(prefix) and key > after)
            page = keys[:size]
            entries = tuple(KvEntry(key=key, value=self._entries[key][0], version=self._entries[key][1]) for key in page)
        return KvPage(entries=entries, nextPageToken=page[-1] if len(keys) > size else "")

    # --- Async surface ---

    async def async_get(self, key: str) -> KvEntry | None:
        return self.get(key)

    async def async_createIfAbsent(self, key: str, value: bytes) -> int:
        return self.createIfAbsent(key, value)

    async def async_compareAndSet(self, key: str, version: int, value: bytes) -> int:
        return self.compareAndSet(key, version, value)

    async def async_delete(self, key: str, version: int) -> None:
        self.delete(key, version)

    async def async_list(self, prefix: str = "", *, limit: int = 0, after: str = "") -> KvPage:
        return self.list(prefix, limit=limit, after=after)

    # --- Helpers ---

    def _write(self, key: str, value: bytes) -> int:
        self._lastVersion += 1
        self._entries[key] = (bytes(value), self._lastVersion)
        return self._lastVersion

    def _checkVersion(self, key: str, version: int) -> None:
        found = self._entries.get(key)
        if found is None:
            raise KvKeyAbsentError(kvName=self._name, key=key)
        if found[1] != version:
            raise KvVersionMismatchError(kvName=self._name, key=key, expectedVersion=version, currentVersion=found[1])

    def _checkKey(self, key: str) -> None:
        if not isinstance(key, str) or not key:
            raise TypeError("a KV key must be a non-empty str")
        if len(key.encode("utf-8")) > self._maxKeyBytes:
            raise KvRequestError(
                f"KV key is {len(key.encode('utf-8'))} bytes, above the limit of {self._maxKeyBytes}",
                kvName=self._name,
                code=_GOOGLE_RPC_CODE_INVALID_ARGUMENT,
            )

    def _checkValue(self, key: str, value: bytes) -> None:
        if len(value) > self._maxValueBytes:
            raise KvRequestError(
                f"KV value of key {key!r} is {len(value)} bytes, above the limit of {self._maxValueBytes}",
                kvName=self._name,
                code=_GOOGLE_RPC_CODE_INVALID_ARGUMENT,
            )
