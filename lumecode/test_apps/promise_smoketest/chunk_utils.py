"""Chunk text helpers shared by the chunk worker and the smoke checks."""

from __future__ import annotations

import hashlib


def embedChunkText(*, text: str) -> str:
    """Return a stand-in embedding for one chunk: the first 16 hex digits of its SHA-256."""

    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


# A document whose id ends with this suffix makes the chunk worker exit its
# process on chunk 0's first task attempt, so the task is delivered again.
FAIL_TASK_SUFFIX = "-fail-task"
# A document whose id ends with this suffix makes the chunk worker's handler
# raise after making its Promises on its first delivery, so the input is delivered again.
FAIL_ACTIVATION_SUFFIX = "-fail-activation"
