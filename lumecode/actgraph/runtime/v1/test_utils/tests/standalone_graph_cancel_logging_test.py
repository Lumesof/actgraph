"""Unit tests for `StandaloneGraphTestDriver._async_cancelJobBestEffort`.

The method runs from `async_run`'s `finally` and is the only trigger for
local-executor container teardown on the happy path, so what it does when the
cancel fails is load bearing: it must never raise, and it must never be silent.
These tests pin one log record per outcome.

Everything here is hermetic -- the driver is constructed directly (its
`__init__` does validation and attribute assignment only) and driven with a
hand-written stub double. No process, socket, database, or Docker daemon is
involved.
"""

from __future__ import annotations

import asyncio
import logging
import unittest
from typing import Sequence
from unittest import mock

from grpclib import GRPCError
from grpclib.const import Status

from lumecode.actgraph.runtime.v1.flow_server import dag_pb2, flow_server_grpc, flow_server_pb2
from lumecode.actgraph.runtime.v1.test_utils import standalone_graph_test_driver as driver_module
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import StandaloneGraphTestDriver

_DRIVER_LOGGER_NAME = driver_module.LOG.name

#: The exact text the server produces at `flow_server.py` for a terminal job:
#: `raise GRPCError(Status.FAILED_PRECONDITION, f"Cannot cancel terminal job
#: with status={status}.")`. The driver discriminates on this substring, so an
#: invented message would test a branch that never fires in production.
_TERMINAL_JOB_MESSAGE = "Cannot cancel terminal job with status=FINISHED."

_JOB_ID = "3f1a2b4c-0000-4000-8000-000000000001"


async def _unusedConnFactory() -> object:
    raise AssertionError("The cancel path must not open a database connection.")


class _NoopPublisher(driver_module.BasePublisher):
    """A real `BasePublisher`; never invoked by the cancel path."""

    async def publish(self) -> None:
        raise AssertionError("The cancel path must not publish.")


class _NoopAsyncGeneratorAndVerifier(driver_module.AsyncGeneratorAndVerifier):
    """A real `AsyncGeneratorAndVerifier`; never invoked by the cancel path."""

    async def startVerifier(self) -> None:
        raise AssertionError("The cancel path must not start a verifier.")

    async def generate(self):
        raise AssertionError("The cancel path must not generate.")

    async def getVerificationResult(self) -> bool:
        raise AssertionError("The cancel path must not verify.")


class _FakeFlowServerStub:
    """Hand-written double for the two RPCs the cancel path calls.

    Deliberately not a `unittest.mock` object: a mock answers every attribute,
    so it would keep passing if `CancelJob` were renamed or if the driver
    started reading a field `GetJobStatusResponse` does not have. This class
    accepts only the real request protos and returns only the real response
    protos, and `test_fakeStubMatchesTheRealServiceContract` checks the method
    names against the generated service.
    """

    def __init__(
        self,
        *,
        cancelError: BaseException | None = None,
        statuses: Sequence[int] = (),
        statusError: BaseException | None = None,
    ) -> None:
        self._cancelError = cancelError
        self._statuses = tuple(statuses)
        self._statusError = statusError
        self.cancelRequests: list[flow_server_pb2.CancelJobRequest] = []
        self.statusRequests: list[flow_server_pb2.GetJobStatusRequest] = []

    async def CancelJob(
        self, request: flow_server_pb2.CancelJobRequest
    ) -> flow_server_pb2.CancelJobResponse:
        if not isinstance(request, flow_server_pb2.CancelJobRequest):
            raise TypeError(f"CancelJob expects CancelJobRequest; got {type(request)!r}")
        self.cancelRequests.append(request)
        if self._cancelError is not None:
            raise self._cancelError
        return flow_server_pb2.CancelJobResponse(job_id=request.job_id)

    async def GetJobStatus(
        self, request: flow_server_pb2.GetJobStatusRequest
    ) -> flow_server_pb2.GetJobStatusResponse:
        if not isinstance(request, flow_server_pb2.GetJobStatusRequest):
            raise TypeError(f"GetJobStatus expects GetJobStatusRequest; got {type(request)!r}")
        self.statusRequests.append(request)
        if self._statusError is not None:
            raise self._statusError
        index = min(len(self.statusRequests) - 1, len(self._statuses) - 1)
        return flow_server_pb2.GetJobStatusResponse(
            job_id=request.job_id,
            status=self._statuses[index],
        )


class StandaloneGraphCancelLoggingTest(unittest.IsolatedAsyncioTestCase):
    def _buildDriver(self) -> StandaloneGraphTestDriver:
        # `__init__` only validates and assigns; the cancel path reads nothing
        # but `_statusTimeoutSeconds` and `_statusPollSeconds`.
        return StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=_unusedConnFactory,
            clusterDialectUrl="cockroachdb+asyncpg://unused/unused",
            graphObject=dag_pb2.Dag(),
            publisher=_NoopPublisher(),
            generatorAndVerifier=_NoopAsyncGeneratorAndVerifier(),
            testClassName="StandaloneGraphCancelLoggingTest",
            statusTimeoutSeconds=1.0,
            statusPollSeconds=0.01,
        )

    async def _async_runCancel(self, stub: _FakeFlowServerStub) -> object:
        driver = self._buildDriver()
        return await driver._async_cancelJobBestEffort(flowServerStub=stub, jobId=_JOB_ID)

    @staticmethod
    def _recordsWithToken(records: list[logging.LogRecord], token: str) -> list[logging.LogRecord]:
        return [record for record in records if token in record.getMessage()]

    def _assertNoWarningsOrWorse(self, records: list[logging.LogRecord]) -> None:
        loud = [
            f"{record.levelname}:{record.getMessage()}"
            for record in records
            if record.levelno >= logging.WARNING
        ]
        self.assertEqual([], loud)

    def test_fakeStubMatchesTheRealServiceContract(self) -> None:
        # Guards the fixture itself: if either RPC is renamed in the proto, the
        # fake stops standing for anything and this test says so.
        for methodName in ("CancelJob", "GetJobStatus"):
            self.assertTrue(
                hasattr(flow_server_grpc.FlowServerBase, methodName),
                f"{methodName} is not an RPC on the generated FlowServer service",
            )
            self.assertTrue(hasattr(_FakeFlowServerStub, methodName))

    async def test_confirmedCancelLogsSuccessAndStaysQuiet(self) -> None:
        stub = _FakeFlowServerStub(statuses=(flow_server_pb2.JOB_STATUS_CANCELLED,))
        with self.assertLogs(_DRIVER_LOGGER_NAME, level="INFO") as logs:
            result = await self._async_runCancel(stub)
        self.assertIsNone(result)
        confirmed = self._recordsWithToken(logs.records, "outcome=confirmed")
        self.assertEqual(1, len(confirmed), msg=[r.getMessage() for r in logs.records])
        self.assertEqual("INFO", confirmed[0].levelname)
        self.assertIn(_JOB_ID, confirmed[0].getMessage())
        self._assertNoWarningsOrWorse(logs.records)
        self.assertEqual(1, len(stub.cancelRequests))
        self.assertEqual(_JOB_ID, stub.cancelRequests[0].job_id)
        self.assertEqual("StandaloneGraphTestDriver cleanup", stub.cancelRequests[0].reason)

    async def test_terminalJobRejectionLogsInfoAndStaysQuiet(self) -> None:
        stub = _FakeFlowServerStub(
            cancelError=GRPCError(Status.FAILED_PRECONDITION, _TERMINAL_JOB_MESSAGE)
        )
        with self.assertLogs(_DRIVER_LOGGER_NAME, level="INFO") as logs:
            result = await self._async_runCancel(stub)
        self.assertIsNone(result)
        terminal = self._recordsWithToken(logs.records, "outcome=already_terminal")
        self.assertEqual(1, len(terminal), msg=[r.getMessage() for r in logs.records])
        self.assertEqual("INFO", terminal[0].levelname)
        self.assertIn(_JOB_ID, terminal[0].getMessage())
        self.assertIn(_TERMINAL_JOB_MESSAGE, terminal[0].getMessage())
        self._assertNoWarningsOrWorse(logs.records)
        # The benign case must not be confused with the generic rejection.
        self.assertEqual([], self._recordsWithToken(logs.records, "outcome=rejected"))
        self.assertEqual([], stub.statusRequests)

    async def test_otherGrpcErrorLogsWarningWithStatus(self) -> None:
        stub = _FakeFlowServerStub(cancelError=GRPCError(Status.NOT_FOUND, "job_id is not found."))
        with self.assertLogs(_DRIVER_LOGGER_NAME, level="INFO") as logs:
            result = await self._async_runCancel(stub)
        self.assertIsNone(result)
        rejected = self._recordsWithToken(logs.records, "outcome=rejected")
        self.assertEqual(1, len(rejected), msg=[r.getMessage() for r in logs.records])
        self.assertEqual("WARNING", rejected[0].levelname)
        message = rejected[0].getMessage()
        self.assertIn(_JOB_ID, message)
        self.assertIn(str(Status.NOT_FOUND), message)
        self.assertIn("job_id is not found.", message)
        self.assertEqual([], self._recordsWithToken(logs.records, "outcome=already_terminal"))
        self.assertEqual([], stub.statusRequests)

    async def test_nonGrpcCancelFailureLogsWarningWithTraceback(self) -> None:
        stub = _FakeFlowServerStub(cancelError=ConnectionResetError("channel went away"))
        with self.assertLogs(_DRIVER_LOGGER_NAME, level="INFO") as logs:
            result = await self._async_runCancel(stub)
        self.assertIsNone(result)
        failed = self._recordsWithToken(logs.records, "outcome=call_failed")
        self.assertEqual(1, len(failed), msg=[r.getMessage() for r in logs.records])
        self.assertEqual("WARNING", failed[0].levelname)
        self.assertIn(_JOB_ID, failed[0].getMessage())
        # The cause has to survive into the log, otherwise the record says a
        # cancel failed without saying how.
        self.assertIsNotNone(failed[0].exc_info)
        self.assertIn("channel went away", logs.output[logs.records.index(failed[0])])
        self.assertEqual([], stub.statusRequests)

    async def test_waitTimeoutLogsErrorAboutPossiblyLeakedContainers(self) -> None:
        # The real budget is 90s. Patching the module constant is the only way
        # to exercise this branch quickly; the assertions below still prove the
        # timeout branch ran (the ERROR token) rather than that patching worked,
        # and the logged budget must be the patched value, which proves the log
        # names the constant the wait actually used.
        stub = _FakeFlowServerStub(statuses=(flow_server_pb2.JOB_STATUS_STARTED,))
        with mock.patch.object(driver_module, "_CANCEL_WAIT_TIMEOUT_SECONDS", 0.2):
            with self.assertLogs(_DRIVER_LOGGER_NAME, level="INFO") as logs:
                result = await self._async_runCancel(stub)
        self.assertIsNone(result)
        timedOut = self._recordsWithToken(logs.records, "outcome=wait_timed_out")
        self.assertEqual(1, len(timedOut), msg=[r.getMessage() for r in logs.records])
        self.assertEqual("ERROR", timedOut[0].levelname)
        message = timedOut[0].getMessage()
        self.assertIn(_JOB_ID, message)
        self.assertIn("0.2s", message)
        self.assertIn("leaked", message)
        self.assertEqual([], self._recordsWithToken(logs.records, "outcome=confirmed"))
        # Proves the wait really polled to its deadline instead of the branch
        # being reached some other way.
        self.assertGreater(len(stub.statusRequests), 1)

    async def test_waitFailureLogsWarning(self) -> None:
        stub = _FakeFlowServerStub(
            statuses=(flow_server_pb2.JOB_STATUS_STARTED,),
            statusError=GRPCError(Status.UNAVAILABLE, "flow server is gone"),
        )
        with self.assertLogs(_DRIVER_LOGGER_NAME, level="INFO") as logs:
            result = await self._async_runCancel(stub)
        self.assertIsNone(result)
        waitFailed = self._recordsWithToken(logs.records, "outcome=wait_failed")
        self.assertEqual(1, len(waitFailed), msg=[r.getMessage() for r in logs.records])
        self.assertEqual("WARNING", waitFailed[0].levelname)
        self.assertIn(_JOB_ID, waitFailed[0].getMessage())
        self.assertIsNotNone(waitFailed[0].exc_info)
        self.assertEqual([], self._recordsWithToken(logs.records, "outcome=wait_timed_out"))
        self.assertEqual([], self._recordsWithToken(logs.records, "outcome=confirmed"))

    async def test_cancelNeverRaisesOnAnyFailureFixture(self) -> None:
        failureStubs = {
            "terminal": _FakeFlowServerStub(
                cancelError=GRPCError(Status.FAILED_PRECONDITION, _TERMINAL_JOB_MESSAGE)
            ),
            "grpc_other": _FakeFlowServerStub(cancelError=GRPCError(Status.INTERNAL, "boom")),
            "non_grpc": _FakeFlowServerStub(cancelError=ConnectionResetError("channel went away")),
            "wait_timeout": _FakeFlowServerStub(statuses=(flow_server_pb2.JOB_STATUS_STARTED,)),
            "wait_error": _FakeFlowServerStub(
                statuses=(flow_server_pb2.JOB_STATUS_STARTED,),
                statusError=RuntimeError("status stream broke"),
            ),
        }
        with mock.patch.object(driver_module, "_CANCEL_WAIT_TIMEOUT_SECONDS", 0.2):
            for label, stub in failureStubs.items():
                with self.subTest(fixture=label):
                    with self.assertLogs(_DRIVER_LOGGER_NAME, level="INFO"):
                        self.assertIsNone(await self._async_runCancel(stub))

    async def test_cancelledErrorFromCancelJobPropagates(self) -> None:
        # Cleanup that swallows the cancellation of its own task hangs the
        # caller. `CancelledError` is a `BaseException`, and nothing here may
        # widen its except clauses to catch it.
        stub = _FakeFlowServerStub(cancelError=asyncio.CancelledError())
        with self.assertRaises(asyncio.CancelledError):
            await self._async_runCancel(stub)
        self.assertEqual(1, len(stub.cancelRequests))

    async def test_cancelledErrorFromStatusWaitPropagates(self) -> None:
        stub = _FakeFlowServerStub(
            statuses=(flow_server_pb2.JOB_STATUS_STARTED,),
            statusError=asyncio.CancelledError(),
        )
        with self.assertRaises(asyncio.CancelledError):
            await self._async_runCancel(stub)
        self.assertEqual(1, len(stub.statusRequests))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
