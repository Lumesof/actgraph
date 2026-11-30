"""The smoke apps' calls, through the real cluster API gateway, against a real synchronous job.

The fixtures are the gateway's own sync integration suite
(`SyncInvokeThroughTheGatewayTest` in `cluster_api/tests/test_sync_integration.py`),
as `//lumesof:actgraph_sdk_invoke_test` uses them: one synchronous even-odd job
under `StandaloneGraphTestDriver` -- the flow schema's in-memory PostgreSQL, a
real Flow Server, a real braft substrate, a real sidecar per operator and the
two real operator classes in this process -- and the gateway's own app under
uvicorn on a UDS. Only the operator containers are replaced
(`InProcessOperatorDockerApi`).

The smoke code reaches that gateway exactly as it reaches a cluster: through
`cluster_api_access.async_openClusterApiClient` with the gateway's
`unix://<socket>` URL, the SDK's `Client`, and the job's `SyncJobClient`.
Nothing here holds a substrate session or dials Flow Server. The demo's
`submitRequest` goes through `_RecordingProxy`, a Unix socket proxy in front of
the real gateway that forwards every request whole and keeps a copy, so the
body the demo sent can be read back.

`load_tests` keeps the inherited suite out of this target.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import shutil
import tempfile
import unittest

from lumecode.test_apps.opnet_reliability_test.workloads import EvenOddAdapter
from lumecode.test_apps.smoke_test.cluster_api_access import async_openClusterApiClient
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import (
    _SMOKE_DROPPED_VERDICT,
    async_runSmokeCase,
    async_runSmokeCases,
)
from lumecode.actgraph.runtime.v1.cluster_api.tests import (
    test_sync_integration as sync_integration,
)
from lumecode.actgraph.runtime.v1.demo import demo_main


async def _async_readHttpMessage(reader: asyncio.StreamReader) -> tuple[bytes, bytes] | None:
    """One HTTP/1.1 message, its head and body; None at the end of the stream.

    The gateway's answers and the SDK's requests all carry a `content-length`.
    """
    try:
        head = await reader.readuntil(b"\r\n\r\n")
    except asyncio.IncompleteReadError:
        return None
    length = 0
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.strip().lower() == b"transfer-encoding":
            raise AssertionError(f"_RecordingProxy reads only content-length bodies: {head!r}")
        if name.strip().lower() == b"content-length":
            length = int(value.strip())
    return head, await reader.readexactly(length)


class _RecordingProxy:
    """A Unix socket proxy in front of the real gateway, keeping each request it forwards."""

    def __init__(self, *, upstreamPath: str, socketPath: str) -> None:
        self.upstreamPath = upstreamPath
        self.socketPath = socketPath
        self.requests: list[tuple[str, bytes]] = []
        self._server: asyncio.AbstractServer | None = None
        self._tasks: set[asyncio.Task] = set()

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(self._async_serve, path=self.socketPath)

    async def async_close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for task in list(self._tasks):
            task.cancel()
        for task in list(self._tasks):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    def bodiesOf(self, requestLinePrefix: str) -> list[dict]:
        """The JSON bodies of the requests whose request line starts with `requestLinePrefix`."""
        return [json.loads(body) for line, body in self.requests if line.startswith(requestLinePrefix)]

    async def _async_serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._tasks.add(asyncio.current_task())
        upstreamReader, upstreamWriter = await asyncio.open_unix_connection(self.upstreamPath)
        try:
            while True:
                request = await _async_readHttpMessage(reader)
                if request is None:
                    return
                head, body = request
                self.requests.append((head.split(b"\r\n", 1)[0].decode("ascii"), body))
                upstreamWriter.write(head + body)
                await upstreamWriter.drain()
                answer = await _async_readHttpMessage(upstreamReader)
                if answer is None:
                    return
                writer.write(answer[0] + answer[1])
                await writer.drain()
        finally:
            upstreamWriter.close()
            writer.close()
            self._tasks.discard(asyncio.current_task())


def setUpModule() -> None:
    sync_integration.setUpModule()


def tearDownModule() -> None:
    sync_integration.tearDownModule()


class SmokeCallsThroughTheGatewayTest(sync_integration.SyncInvokeThroughTheGatewayTest):
    async def test_theSmokeCasesAndTheOtherCallersGetTheJobsVerdicts(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())
            url = f"unix://{gateway.socketPath}"
            async with async_openClusterApiClient(url) as client:
                job = await client.async_getJob(jobId=run.jobId)
                self.assertEqual((job.type(), job.appId()), ("sync", run.appId))

                # The even-odd smoke run's cases: every number answered by
                # the job itself, through the gateway.
                cases = [(number, "pass") for number in (3, 4, 17, 50)]
                results = await async_runSmokeCases(job, cases, report=logging.info)
                self.assertEqual(
                    [(r.number, r.actualVerdict, r.failure()) for r in results],
                    [(n, "pass", None) for n, _ in cases],
                )
                self.assertEqual(sorted(run.gates.seen), [3, 4, 17, 50])

                # A number the job does not answer: for a case that expects a
                # drop, no answer inside the budget is the drop; for one that
                # expects a verdict it is a failure naming the unknown outcome.
                # Both are held, so each call's timeout only has to outlast reaching the gate.
                run.gates.hold(61, 62)
                dropped = await async_runSmokeCase(
                    job.syncClient(),
                    61,
                    _SMOKE_DROPPED_VERDICT,
                    warmupSeconds=1.0,
                    callTimeoutSeconds=20.0,
                )
                self.assertEqual(dropped.actualVerdict, _SMOKE_DROPPED_VERDICT)
                self.assertIsNone(dropped.failure())
                unanswered = await async_runSmokeCase(
                    job.syncClient(), 62, "pass", warmupSeconds=1.0, callTimeoutSeconds=20.0
                )
                self.assertEqual(unanswered.actualVerdict, "<error>")
                self.assertIn("SyncCallOutcomeUnknownError", unanswered.failure())
                run.gates.release(61, 62)

                # The reliability workload decodes the reply bytes the SDK
                # hands it as the job's verdict.
                adapter = EvenOddAdapter(sorterImage="unused", verifierImage="unused")
                reply = await job.syncClient().async_call(
                    payload=adapter.buildPayload(8),
                    payloadTypeUrl=adapter.payloadTypeUrl,
                    timeoutMs=20_000,
                )
                self.assertEqual(adapter.verifyPayload(8, reply), (True, ""))

            # The demo's submitRequest, from its own command line: it finds
            # the running job by its app ID and prints the job's verdict. It
            # sends the SDK's default call timeout, 60 s.
            workDir = tempfile.mkdtemp(prefix="smoke_invoke_", dir="/tmp")
            self.addCleanup(shutil.rmtree, workDir, True)
            proxy = _RecordingProxy(
                upstreamPath=gateway.socketPath, socketPath=os.path.join(workDir, "proxy.sock")
            )
            await proxy.async_start()
            try:
                args = demo_main.buildParser().parse_args(
                    [
                        "submitRequest",
                        "9",
                        f"--cluster-api-url=unix://{proxy.socketPath}",
                        f"--app-id={run.appId}",
                    ]
                )
                self.assertEqual(await demo_main.async_submitRequest(args), "pass")
            finally:
                await proxy.async_close()
            self.assertIn(9, run.gates.seen)
            (invoked,) = proxy.bodiesOf(f"POST /v1/apps/{run.appId}:invoke ")
            self.assertEqual(invoked["timeout_ms"], 60000)

        await self._async_runScenario(async_scenario)


def load_tests(loader, tests, pattern):
    """This class's own tests, not those it inherits."""
    del tests, pattern
    suite = unittest.TestSuite()
    for test in loader.loadTestsFromTestCase(SmokeCallsThroughTheGatewayTest):
        if test._testMethodName in vars(SmokeCallsThroughTheGatewayTest):
            suite.addTest(test)
    return suite


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
