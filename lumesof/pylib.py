"""Public Lumesof SDK import surface.

Import user-facing symbols from this module:

    from lumesof.pylib import Blob, Net
"""

from lumecode.base.python.blob.checkpoint_blob_store import BlobRef as _BlobRef
from lumecode.base.python.blob.checkpoint_blob_store import (
    CheckpointBlobStore as _CheckpointBlobStore,
)
from lumecode.base.python.blob.checkpoint_blob_store import (
    InMemoryCheckpointBlobStore as _InMemoryCheckpointBlobStore,
)
from lumecode.base.python.net.target_parser import NetTarget as _NetTarget


class _BlobNamespace:
    BlobRef = _BlobRef
    CheckpointBlobStore = _CheckpointBlobStore
    InMemoryCheckpointBlobStore = _InMemoryCheckpointBlobStore

    def __getattr__(self, name: str) -> type:
        # The GCS store loads on first use so importing this module does not need the Google Cloud client libraries.
        if name == "GcsCheckpointBlobStore":
            from lumecode.base.python.gcp.gcs_checkpoint_blob_store import GcsCheckpointBlobStore

            return GcsCheckpointBlobStore
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")


class _NetNamespace:
    NetTarget = _NetTarget


Blob = _BlobNamespace()
Net = _NetNamespace()

__all__ = [
    "Blob",
    "Net",
]
