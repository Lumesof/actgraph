"""Test cases every `CheckpointBlobStore` implementation must pass.

A test class mixes in `CheckpointBlobStoreCases` with `unittest.TestCase` and
sets `self.store` in `setUp`.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib

from lumecode.base.python.blob.checkpoint_blob_store import BlobRef, CheckpointBlobStore


class CheckpointBlobStoreCases:
    store: CheckpointBlobStore

    def _putAll(self, keys: list[str]) -> None:
        for key in keys:
            self.store.put(key, f"data-{key}".encode())

    def _keys(self, refs: list[BlobRef]) -> list[str]:
        return [ref.key for ref in refs]

    def test_putAndGetRoundTrip(self) -> None:
        data = b"checkpoint bytes"
        ref = self.store.put("thread-1/ckpt-0001", data)
        self.assertEqual(
            ref,
            BlobRef(key="thread-1/ckpt-0001", size=len(data), checksum=hashlib.sha256(data).digest()),
        )
        self.assertEqual(len(ref.checksum), 32)
        self.assertEqual(self.store.get(ref), data)

    def test_putSameKeySameBytesReturnsSameRef(self) -> None:
        first = self.store.put("thread-1/ckpt-0001", b"same")
        second = self.store.put("thread-1/ckpt-0001", b"same")
        self.assertEqual(first, second)
        self.assertEqual(self.store.get(second), b"same")

    def test_putSameKeyOtherBytesRaisesConflict(self) -> None:
        ref = self.store.put("thread-1/ckpt-0001", b"first")
        with self.assertRaises(CheckpointBlobStore.ConflictError):
            self.store.put("thread-1/ckpt-0001", b"second")
        self.assertEqual(self.store.get(ref), b"first")

    def test_putRejectsEmptyKeyOrData(self) -> None:
        with self.assertRaises(ValueError):
            self.store.put("", b"data")
        with self.assertRaises(ValueError):
            self.store.put("thread-1/ckpt-0001", b"")

    def test_getWithWrongChecksumRaisesChecksumError(self) -> None:
        ref = self.store.put("thread-1/ckpt-0001", b"payload")
        wrong = dataclasses.replace(ref, checksum=hashlib.sha256(b"other").digest())
        with self.assertRaises(CheckpointBlobStore.ChecksumError):
            self.store.get(wrong)

    def test_getWithWrongSizeRaisesChecksumError(self) -> None:
        ref = self.store.put("thread-1/ckpt-0001", b"payload")
        wrong = dataclasses.replace(ref, size=ref.size + 1)
        with self.assertRaises(CheckpointBlobStore.ChecksumError):
            self.store.get(wrong)

    def test_getMissingKeyRaisesNotFound(self) -> None:
        missing = BlobRef(key="thread-1/missing", size=1, checksum=hashlib.sha256(b"x").digest())
        with self.assertRaises(CheckpointBlobStore.NotFoundError):
            self.store.get(missing)

    def test_errorsShareOneBaseClass(self) -> None:
        for error in (
            CheckpointBlobStore.ConflictError,
            CheckpointBlobStore.ChecksumError,
            CheckpointBlobStore.NotFoundError,
        ):
            self.assertTrue(issubclass(error, CheckpointBlobStore.Error))

    def test_listOrdersDescendingByDefault(self) -> None:
        self._putAll(["t/a", "t/c", "t/b"])
        refs = self.store.list("t/")
        self.assertEqual(self._keys(refs), ["t/c", "t/b", "t/a"])
        self.assertEqual(refs[0], BlobRef(key="t/c", size=len(b"data-t/c"), checksum=hashlib.sha256(b"data-t/c").digest()))

    def test_listOrdersAscendingWhenNotReverse(self) -> None:
        self._putAll(["t/a", "t/c", "t/b"])
        self.assertEqual(self._keys(self.store.list("t/", reverse=False)), ["t/a", "t/b", "t/c"])

    def test_listBeforeIsExclusiveInListingDirection(self) -> None:
        self._putAll(["t/a", "t/b", "t/c", "t/d"])
        self.assertEqual(self._keys(self.store.list("t/", before="t/c")), ["t/b", "t/a"])
        self.assertEqual(
            self._keys(self.store.list("t/", reverse=False, before="t/b")), ["t/c", "t/d"]
        )

    def test_listLimitAppliesAfterBefore(self) -> None:
        self._putAll(["t/a", "t/b", "t/c", "t/d"])
        self.assertEqual(self._keys(self.store.list("t/", limit=2)), ["t/d", "t/c"])
        self.assertEqual(self._keys(self.store.list("t/", before="t/d", limit=2)), ["t/c", "t/b"])
        self.assertEqual(self.store.list("t/", limit=0), [])

    def test_listFiltersByPrefix(self) -> None:
        self._putAll(["t1/a", "t1/b", "t10/a", "t2/a"])
        self.assertEqual(self._keys(self.store.list("t1/")), ["t1/b", "t1/a"])
        self.assertEqual(self._keys(self.store.list("t1", reverse=False)), ["t1/a", "t1/b", "t10/a"])
        self.assertEqual(self.store.list("t3/"), [])

    def test_deletePrefixRemovesOnlyThatPrefixAndIsIdempotent(self) -> None:
        self._putAll(["t1/a", "t1/b", "t2/a"])
        self.store.deletePrefix("t1/")
        self.assertEqual(self.store.list("t1/"), [])
        self.assertEqual(self._keys(self.store.list("t2/")), ["t2/a"])
        self.store.deletePrefix("t1/")
        self.assertEqual(self._keys(self.store.list("t2/")), ["t2/a"])
        # A deleted key can be written again with other bytes.
        ref = self.store.put("t1/a", b"new bytes")
        self.assertEqual(self.store.get(ref), b"new bytes")

    def test_deletePrefixRejectsEmptyPrefix(self) -> None:
        self._putAll(["t1/a"])
        with self.assertRaises(ValueError):
            self.store.deletePrefix("")
        self.assertEqual(self._keys(self.store.list("t1/")), ["t1/a"])

    def test_asyncMethods(self) -> None:
        async def run() -> None:
            ref = await self.store.async_put("t/a", b"async bytes")
            self.assertEqual(await self.store.async_get(ref), b"async bytes")
            await self.store.async_put("t/b", b"more bytes")
            refs = await self.store.async_list("t/", reverse=False, before="t/a", limit=5)
            self.assertEqual(self._keys(refs), ["t/b"])
            await self.store.async_deletePrefix("t/")
            self.assertEqual(await self.store.async_list("t/"), [])

        asyncio.run(run())
