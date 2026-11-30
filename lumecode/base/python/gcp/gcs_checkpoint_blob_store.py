"""A `CheckpointBlobStore` backed by one Google Cloud Storage bucket.

Objects live at `<root>/<key>`. Each object carries its SHA-256 digest in the
`sha256` metadata field (hex), so `list` builds refs from the listing alone.
"""

from __future__ import annotations

import hashlib

from google.api_core import exceptions as gcs_exceptions
from google.cloud import storage

from lumecode.base.python.blob.checkpoint_blob_store import BlobRef, CheckpointBlobStore

_SHA256_METADATA_KEY = "sha256"


class GcsCheckpointBlobStore(CheckpointBlobStore):
    def __init__(self, *, bucketName: str, root: str = "", credentials=None) -> None:
        self._client = storage.Client(credentials=credentials)
        self._bucket = self._client.bucket(bucketName)
        self._root = root.strip("/")

    def put(self, key: str, data: bytes) -> BlobRef:
        self._validatePut(key, data)
        ref = self._makeRef(key, bytes(data))
        blob = self._bucket.blob(self._objectName(key))
        blob.metadata = {_SHA256_METADATA_KEY: ref.checksum.hex()}
        try:
            # Generation 0 means the write succeeds only if no object exists.
            blob.upload_from_string(bytes(data), if_generation_match=0)
            return ref
        except gcs_exceptions.PreconditionFailed:
            pass
        existing = self._download(key)
        if hashlib.sha256(existing).digest() != ref.checksum:
            raise CheckpointBlobStore.ConflictError(f"key {key!r} already holds other bytes")
        return ref

    def get(self, ref: BlobRef) -> bytes:
        return self._checkData(ref, self._download(ref.key))

    def list(
        self,
        prefix: str,
        *,
        reverse: bool = True,
        before: str | None = None,
        limit: int | None = None,
    ) -> list[BlobRef]:
        refs = [self._refFromListing(blob) for blob in self._listBlobs(prefix)]
        return self._selectRefs(refs, reverse=reverse, before=before, limit=limit)

    def deletePrefix(self, prefix: str) -> None:
        self._validateDeletePrefix(prefix)
        for blob in self._listBlobs(prefix):
            try:
                blob.delete()
            except gcs_exceptions.NotFound:
                pass

    def _objectName(self, key: str) -> str:
        return f"{self._root}/{key}" if self._root else key

    def _keyFromObjectName(self, name: str) -> str:
        return name[len(self._root) + 1 :] if self._root else name

    def _listBlobs(self, prefix: str) -> list[storage.Blob]:
        return list(self._client.list_blobs(self._bucket, prefix=self._objectName(prefix)))

    def _download(self, key: str) -> bytes:
        try:
            return self._bucket.blob(self._objectName(key)).download_as_bytes()
        except gcs_exceptions.NotFound as e:
            raise CheckpointBlobStore.NotFoundError(f"no blob under key {key!r}") from e

    def _refFromListing(self, blob: storage.Blob) -> BlobRef:
        key = self._keyFromObjectName(blob.name)
        checksumHex = (blob.metadata or {}).get(_SHA256_METADATA_KEY)
        if checksumHex is None:
            raise CheckpointBlobStore.Error(f"blob {key!r} has no {_SHA256_METADATA_KEY} metadata")
        try:
            checksum = bytes.fromhex(checksumHex)
        except ValueError:
            checksum = b""
        if len(checksum) != hashlib.sha256().digest_size:
            raise CheckpointBlobStore.Error(
                f"blob {key!r} has malformed {_SHA256_METADATA_KEY} metadata {checksumHex!r}"
            )
        return BlobRef(key=key, size=int(blob.size), checksum=checksum)
