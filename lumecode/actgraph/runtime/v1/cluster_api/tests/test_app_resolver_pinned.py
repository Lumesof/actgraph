"""A pinned call (a keyed invoke resent after a 202) whose job is gone answers OUTCOME_UNKNOWN.

Exercises `AppResolver.async_callForActiveJob`'s pinned error mapping with the
real resolver; only the Flow Server read is replaced, by a subclass answering a
fixed fresh resolution, so the branch under test is the real one.
"""

import logging
import unittest
import uuid

from lumecode.actgraph.runtime.v1.cluster_api.app_resolver import AppResolver, ResolvedJob
from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError

_JOB = ResolvedJob(
    app_id="app-1",
    job_id=uuid.UUID("0b6f1e2a-7c4d-4e8f-9a1b-2c3d4e5f6a7b"),
    job_type="SYNCHRONOUS",
    status="STARTED",
    cluster_id="cluster-1",
    producer_handle="",
)


class _FreshResolver(AppResolver):
    """The real resolver; the read always answers `_JOB`, fresh (not from the cache)."""

    async def async_resolve(self, appId, *, loopDeadline, useCache=True):
        return _JOB, False


def _pinMissed() -> ApiError:
    return ApiError(code="OUTCOME_UNKNOWN", message="pinned job gone", http_status=504, retryable=False)


class PinnedJobGoneTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.resolver = _FreshResolver(flowAdapter=None, ttlSeconds=30.0, maxEntries=8)

    async def _async_callFailingWith(self, error: ApiError, *, pinned: bool):
        async def failingCall(job: ResolvedJob):
            raise error

        return await self.resolver.async_callForActiveJob(
            "app-1",
            failingCall,
            jobType="SYNCHRONOUS",
            wrongTypeMessage="not synchronous",
            retryOn=frozenset({"FAILED_PRECONDITION", "NOT_FOUND"}),
            loopDeadline=None,
            deadlineError=lambda: ApiError(
                code="DEADLINE_EXCEEDED", message="deadline", http_status=504, retryable=True
            ),
            matchesPin=(lambda job: job.job_id == _JOB.job_id) if pinned else None,
            pinMissedError=_pinMissed if pinned else None,
        )

    async def test_aPinnedJobDeletedBeforeItsSessionReadsItsMetadataIsOutcomeUnknown(self) -> None:
        # The session's GetJobInjectionMetadata answers an unsent 404 NOT_FOUND.
        deleted = ApiError(code="NOT_FOUND", message="job not found", http_status=404, retryable=False)
        with self.assertRaises(ApiError) as raised:
            await self._async_callFailingWith(deleted, pinned=True)
        self.assertEqual(raised.exception.code, "OUTCOME_UNKNOWN")
        self.assertEqual(raised.exception.http_status, 504)

    async def test_anUnpinnedCallKeepsTheNotFound(self) -> None:
        deleted = ApiError(code="NOT_FOUND", message="job not found", http_status=404, retryable=False)
        with self.assertRaises(ApiError) as raised:
            await self._async_callFailingWith(deleted, pinned=False)
        self.assertEqual(raised.exception.code, "NOT_FOUND")

    async def test_aSentNotFoundOnAPinnedCallIsNotRewritten(self) -> None:
        # A failure after the call may have reached the substrate keeps its own answer.
        sent = ApiError(code="NOT_FOUND", message="gone after send", http_status=404, retryable=False, sent=True)
        with self.assertRaises(ApiError) as raised:
            await self._async_callFailingWith(sent, pinned=True)
        self.assertEqual(raised.exception.code, "NOT_FOUND")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
