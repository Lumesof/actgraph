"""A key-value store for checkpoint blobs, with integrity checks on read.

`put` writes a key once; writing the same key again with the same bytes
returns the same ref, and with other bytes fails. `get` checks the bytes it
reads against the size and SHA-256 digest in the ref.
"""

from __future__ import annotations

import abc
import asyncio
from dataclasses import dataclass
from functools import partial
import hashlib
import threading
from typing import Iterable


@dataclass(frozen=True)
class BlobRef:
    """A stored blob. `checksum` is the raw SHA-256 digest of the bytes."""

    key: str
    size: int
    checksum: bytes


class CheckpointBlobStore(abc.ABC):
    class Error(RuntimeError):
        pass

    class ConflictError(Error):
        """The key already holds different bytes."""

    class ChecksumError(Error):
        """The stored bytes do not match the ref's size or checksum."""

    class NotFoundError(Error):
        """No blob is stored under the key."""

    @abc.abstractmethod
    def put(self, key: str, data: bytes) -> BlobRef:
        """Stores `data` under `key` if the key is absent.

        Returns the existing ref if the key already holds the same bytes, and
        raises `ConflictError` if it holds other bytes. A `deletePrefix` that
        removes the key while a `put` of it is in progress can make the `put`
        raise `NotFoundError`; callers must not delete a prefix they are still
        writing.
        """

    @abc.abstractmethod
    def get(self, ref: BlobRef) -> bytes:
        """Returns the bytes under `ref.key` after checking size and checksum."""

    @abc.abstractmethod
    def list(
        self,
        prefix: str,
        *,
        reverse: bool = True,
        before: str | None = None,
        limit: int | None = None,
    ) -> list[BlobRef]:
        """Returns the refs whose key starts with `prefix`, sorted by key.

        Descending when `reverse`, ascending otherwise. `before` is an
        exclusive bound in the listing direction. `limit` caps the count.
        Object bodies are not read.
        """

    @abc.abstractmethod
    def deletePrefix(self, prefix: str) -> None:
        """Deletes every blob whose key starts with `prefix`."""

    async def async_put(self, key: str, data: bytes) -> BlobRef:
        return await asyncio.to_thread(partial(self.put, key, data))

    async def async_get(self, ref: BlobRef) -> bytes:
        return await asyncio.to_thread(partial(self.get, ref))

    async def async_list(
        self,
        prefix: str,
        *,
        reverse: bool = True,
        before: str | None = None,
        limit: int | None = None,
    ) -> list[BlobRef]:
        return await asyncio.to_thread(
            partial(self.list, prefix, reverse=reverse, before=before, limit=limit)
        )

    async def async_deletePrefix(self, prefix: str) -> None:
        await asyncio.to_thread(partial(self.deletePrefix, prefix))

    @staticmethod
    def _validatePut(key: str, data: bytes) -> None:
        if not key:
            raise ValueError("key must not be empty")
        if not data:
            raise ValueError("data must not be empty")

    @staticmethod
    def _validateDeletePrefix(prefix: str) -> None:
        if not prefix:
            raise ValueError("prefix must not be empty")

    @staticmethod
    def _makeRef(key: str, data: bytes) -> BlobRef:
        return BlobRef(key=key, size=len(data), checksum=hashlib.sha256(data).digest())

    @staticmethod
    def _checkData(ref: BlobRef, data: bytes) -> bytes:
        if len(data) != ref.size:
            raise CheckpointBlobStore.ChecksumError(
                f"blob {ref.key!r} has size {len(data)}, ref says {ref.size}"
            )
        if hashlib.sha256(data).digest() != ref.checksum:
            raise CheckpointBlobStore.ChecksumError(
                f"blob {ref.key!r} does not match the ref's SHA-256 checksum"
            )
        return data

    @staticmethod
    def _selectRefs(
        refs: Iterable[BlobRef],
        *,
        reverse: bool,
        before: str | None,
        limit: int | None,
    ) -> list[BlobRef]:
        if limit is not None and limit < 0:
            raise ValueError(f"limit must be >= 0, got {limit}")
        selected = sorted(refs, key=lambda ref: ref.key, reverse=reverse)
        if before is not None:
            if reverse:
                selected = [ref for ref in selected if ref.key < before]
            else:
                selected = [ref for ref in selected if ref.key > before]
        if limit is not None:
            selected = selected[:limit]
        return selected


class InMemoryCheckpointBlobStore(CheckpointBlobStore):
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._objects: dict[str, tuple[BlobRef, bytes]] = {}

    def put(self, key: str, data: bytes) -> BlobRef:
        self._validatePut(key, data)
        ref = self._makeRef(key, bytes(data))
        with self._lock:
            existing = self._objects.get(key)
            if existing is None:
                self._objects[key] = (ref, bytes(data))
                return ref
        if existing[0] != ref:
            raise CheckpointBlobStore.ConflictError(f"key {key!r} already holds other bytes")
        return existing[0]

    def get(self, ref: BlobRef) -> bytes:
        with self._lock:
            existing = self._objects.get(ref.key)
        if existing is None:
            raise CheckpointBlobStore.NotFoundError(f"no blob under key {ref.key!r}")
        return self._checkData(ref, existing[1])

    def list(
        self,
        prefix: str,
        *,
        reverse: bool = True,
        before: str | None = None,
        limit: int | None = None,
    ) -> list[BlobRef]:
        with self._lock:
            refs = [ref for key, (ref, _) in self._objects.items() if key.startswith(prefix)]
        return self._selectRefs(refs, reverse=reverse, before=before, limit=limit)

    def deletePrefix(self, prefix: str) -> None:
        self._validateDeletePrefix(prefix)
        with self._lock:
            for key in [key for key in self._objects if key.startswith(prefix)]:
                del self._objects[key]
