import contextlib
import io
import logging
import unittest

from grpclib import GRPCError
from grpclib.const import Status

from lumecode.actgraph.runtime.v1.flow_server import flow_server_pb2, flow_submit_job_cli


def setUpModule() -> None:
    logging.basicConfig(level=logging.INFO, force=True)


class _ScriptedStartJobStub:
    """A Flow Server stub that answers `StartJob` from a script.

    Hand-written rather than a mock: it accepts exactly the request the CLI
    sends, records it, and returns the real `StartJobResponse` message, so a
    field name the CLI gets wrong is a failure here rather than an attribute a
    mock invents. The remote Flow Server is the one dependency the CLI cannot
    have in-process, and this stands in for it and nothing else.
    """

    def __init__(self, *, outcomes: list[GRPCError | None]) -> None:
        self._outcomes = list(outcomes)
        self.startJobRequests: list[flow_server_pb2.StartJobRequest] = []

    async def StartJob(
        self, request: flow_server_pb2.StartJobRequest
    ) -> flow_server_pb2.StartJobResponse:
        self.startJobRequests.append(request)
        if not self._outcomes:
            raise AssertionError("StartJob called more times than the script allows")
        outcome = self._outcomes.pop(0)
        if outcome is not None:
            raise outcome
        return flow_server_pb2.StartJobResponse(job_id=request.job_id)


class StartJobWhenReadyTests(unittest.IsolatedAsyncioTestCase):
    """The submitter is the only thing that retries a refused `StartJob`.

    The server's `CreateLoop` selects `SUBMITTED` and `CANCEL_PENDING` jobs, so
    a `CREATED` job whose `StartJob` was refused is nobody else's to start
    again. An `UNAVAILABLE` -- the Flow Server aborting a start it made no
    progress on because the Security Controller was unreachable -- therefore
    ended the submission before this retry existed, even though the job was
    left `CREATED`, still admitted, and immediately startable.
    """

    JOB_ID = "0e2a1a1c-9d1b-4a4e-9d1a-2b7c6e5f4a31"

    async def test_startJobRetriesAnUnavailableAndSucceeds(self) -> None:
        stub = _ScriptedStartJobStub(
            outcomes=[
                GRPCError(
                    Status.UNAVAILABLE,
                    "the Security Controller could not be reached to place "
                    "the job; the job is unchanged and StartJob can be retried",
                ),
                None,
            ]
        )

        await flow_submit_job_cli.async_startJobWhenReady(
            stub=stub,
            job_id=self.JOB_ID,
            timeout_seconds=5.0,
        )

        self.assertEqual(len(stub.startJobRequests), 2)
        self.assertEqual(
            [request.job_id for request in stub.startJobRequests],
            [self.JOB_ID, self.JOB_ID],
        )

    async def test_startJobStillRaisesARefusalItCannotRetry(self) -> None:
        """The widened predicate must not swallow a real refusal.

        `PERMISSION_DENIED` is a decision about the job, not an outage: retrying
        it would burn the whole `--ready-timeout-s` budget and then report a
        timeout instead of the reason.
        """
        stub = _ScriptedStartJobStub(
            outcomes=[GRPCError(Status.PERMISSION_DENIED, "capability token rejected")]
        )

        with self.assertRaises(GRPCError) as caught:
            await flow_submit_job_cli.async_startJobWhenReady(
                stub=stub,
                job_id=self.JOB_ID,
                timeout_seconds=5.0,
            )

        self.assertEqual(caught.exception.status, Status.PERMISSION_DENIED)
        self.assertEqual(len(stub.startJobRequests), 1)


class ParseOperatorInitArgOverridesTests(unittest.TestCase):
    def test_emptyListReturnsEmptyMapping(self) -> None:
        self.assertEqual(flow_submit_job_cli._parseOperatorInitArgOverrides([]), {})

    def test_singleOverrideParsed(self) -> None:
        parsed = flow_submit_job_cli._parseOperatorInitArgOverrides(["sorter=threshold=50"])
        self.assertEqual(list(parsed.keys()), ["sorter"])
        self.assertEqual(dict(parsed["sorter"].values), {"threshold": "50"})

    def test_multipleKeysForSameOperatorAreMerged(self) -> None:
        parsed = flow_submit_job_cli._parseOperatorInitArgOverrides(
            ["sorter=threshold=50", "sorter=mode=fast"]
        )
        self.assertEqual(dict(parsed["sorter"].values), {"threshold": "50", "mode": "fast"})

    def test_multipleOperatorsAreSeparate(self) -> None:
        parsed = flow_submit_job_cli._parseOperatorInitArgOverrides(
            ["sorter=threshold=50", "verifier=strict=true"]
        )
        self.assertEqual(dict(parsed["sorter"].values), {"threshold": "50"})
        self.assertEqual(dict(parsed["verifier"].values), {"strict": "true"})

    def test_valueMayContainEqualsSign(self) -> None:
        parsed = flow_submit_job_cli._parseOperatorInitArgOverrides(["sorter=expr=a=b"])
        self.assertEqual(dict(parsed["sorter"].values), {"expr": "a=b"})

    def test_emptyValueIsAllowed(self) -> None:
        parsed = flow_submit_job_cli._parseOperatorInitArgOverrides(["sorter=flagish="])
        self.assertEqual(dict(parsed["sorter"].values), {"flagish": ""})

    def test_lastWinsForRepeatedKey(self) -> None:
        parsed = flow_submit_job_cli._parseOperatorInitArgOverrides(
            ["sorter=threshold=1", "sorter=threshold=2"]
        )
        self.assertEqual(dict(parsed["sorter"].values), {"threshold": "2"})

    def test_missingKeySeparatorRejected(self) -> None:
        with self.assertRaises(RuntimeError):
            flow_submit_job_cli._parseOperatorInitArgOverrides(["sorter=threshold"])

    def test_missingOperatorSeparatorRejected(self) -> None:
        with self.assertRaises(RuntimeError):
            flow_submit_job_cli._parseOperatorInitArgOverrides(["threshold"])

    def test_emptyOperatorNameRejected(self) -> None:
        with self.assertRaises(RuntimeError):
            flow_submit_job_cli._parseOperatorInitArgOverrides(["=threshold=5"])

    def test_emptyKeyRejected(self) -> None:
        with self.assertRaises(RuntimeError):
            flow_submit_job_cli._parseOperatorInitArgOverrides(["sorter==5"])


class ClusterIdFlagTests(unittest.TestCase):
    """`--cluster-id` has no default: no cluster is ever recorded under one."""

    def test_aSubmitWithoutClusterIdIsRefusedBeforeAnyConnection(self) -> None:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            flow_submit_job_cli.main(
                [
                    "--flow-target=unix:///nonexistent/flow.sock",
                    "--app-id=app",
                    "--sorter-image-url=registry.example/sorter:t",
                    "--verifier-image-url=registry.example/verifier:t",
                ]
            )

        self.assertEqual(raised.exception.code, 2)
        self.assertIn("--cluster-id", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
