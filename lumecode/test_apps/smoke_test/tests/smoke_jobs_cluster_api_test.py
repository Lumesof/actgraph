"""The smoke apps' job lifecycle through the real cluster API gateway.

Nothing between the smoke code and Flow Server is stubbed. The fixtures are the
gateway's own jobs integration suite (`JobsThroughTheGatewayTest` in
`cluster_api/tests/test_jobs_integration.py`), as `//lumesof:actgraph_sdk_gateway_test`
and lumectl's `jobs_cluster_api_test` use them: the binary's own app under
uvicorn on a UDS, a real `FlowServerService` over the flow schema's in-memory
PostgreSQL admitting each submission at a real Security Controller, and Flow
Server's own OpNet Manager and executor fixtures, which report a job's nodes
running so a start reaches `STARTED`. Capability tokens are minted by the real
minter under the harness's test signing key and handed to the smoke code as a
`--capability-token-file`, as a Capability Token Service token would be.

Each caller runs its own submit and cleanup code -- the even-odd smoke run,
the scatter-gather smoke run (from its own command line), and the reliability
test's `WorkloadRunner` -- against the gateway's `unix://<socket>` URL through
`cluster_api_access`, the SDK's `Client` and nothing else.

A submit that does not complete is driven through `_GatewayProxy`, a Unix
socket proxy in front of the real gateway that forwards each request whole and
then, for the submissions a test names, drops the connection, answers with a
plain 502 as a proxy would, holds the answer past the client's timeout, or
presents a second minted token, as a `fake` cluster's fixed token is a new
submission each time it is sent; it also counts starts, and can refuse one in
the gateway's envelope without forwarding it. Everything behind it is the real
gateway. A
submit or start that runs past the caller's deadline (`X-Lumesof-Timeout-Ms`)
is held inside Flow Server by the suite's own gates: the Security Controller's
answer to the admission, and the operator launch a start makes.

`load_tests` keeps the inherited suites out of this target.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timedelta, timezone
import logging
import os
import shutil
import tempfile
import unittest
import uuid

from lumecode.test_apps.scatter_gather_smoketest import launch_test_main as scatter_gather_launch
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildSyncDag
from lumecode.test_apps.opnet_reliability_test.workloads import EvenOddAdapter, WorkloadRunner
from lumecode.test_apps.smoke_test.cluster_api_access import (
    async_cancelAndAwaitCancelled,
    async_openClusterApiClient,
    async_submitAndAwaitStarted,
)
from lumecode.test_apps.smoke_test.even_odd import launch_test_main as even_odd_launch
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import (
    SmokeLaunchRequest,
    async_submitSmokeJob,
    buildEvenOddDag,
    buildSmokeSubmission,
)
from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumesof.actgraph import ClusterApiError
from lumecode.actgraph.runtime.v1.cluster_api.tests import (
    test_jobs_integration as jobs_integration,
)
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    DEFAULT_OWNER,
)

_DIGEST = "sha256:" + "1" * 64
_SORTER_IMAGE = f"registry.example/even-odd-sorter@{_DIGEST}"
_VERIFIER_IMAGE = f"registry.example/even-odd-verifier@{_DIGEST}"
_SMOKE_OVERRIDES = {"even-odd-sorter": {"threshold": "0"}}


_SUBMIT_REQUEST_LINE = b"POST /v1/jobs "
_START_REQUEST_PREFIX = b"POST /v1/jobs/"
_START_REQUEST_ROUTE = b":start "

#: A refusal of a start in the gateway's envelope, neither retryable nor
#: "not startable": a submit-only capability's 403 would be one.
_START_REFUSAL = (
    b'{"error":{"code":"PERMISSION_DENIED","message":"this capability may not start jobs",'
    b'"request_id":"proxy-refusal","retryable":false}}'
)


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
            raise AssertionError(f"_GatewayProxy reads only content-length bodies: {head!r}")
        if name.strip().lower() == b"content-length":
            length = int(value.strip())
    return head, await reader.readexactly(length)


def _withCapabilityToken(head: bytes, token: str) -> bytes:
    lines = head.split(b"\r\n")
    replaced = [
        f"X-Lumesof-Capability-Token: {token}".encode("ascii")
        if line.lower().startswith(b"x-lumesof-capability-token:")
        else line
        for line in lines
    ]
    assert replaced != lines, "the submission carried no X-Lumesof-Capability-Token header"
    return b"\r\n".join(replaced)


class _GatewayProxy:
    """A Unix socket proxy in front of the real gateway, failing chosen submissions.

    `faults` maps a submission's number (1 for the first `POST /v1/jobs`) to
    what happens to it. Every request is forwarded whole to the gateway first,
    so the gateway acts on it exactly as on one that was answered:

    - `"drop"`: the client's connection is closed once the request is
      forwarded, before any answer;
    - `"502"`: the gateway's answer is replaced by a plain `502 Bad Gateway`;
    - `"hold"`: the gateway's answer is read and never passed on;
    - `("token", <token>)`: the request is forwarded with that capability token.

    `startFaults` maps a start's number (1 for the first `POST
    /v1/jobs/{id}:start`) to `"refuse"`: that start is not forwarded and is
    answered with `_START_REFUSAL`, a 403 in the gateway's envelope.
    `starts` counts every start received.

    Everything else is passed through unchanged.
    """

    def __init__(
        self, *, upstreamPath: str, socketPath: str, faults: dict, startFaults: dict | None = None
    ) -> None:
        self.upstreamPath = upstreamPath
        self.socketPath = socketPath
        self.faults = faults
        self.startFaults = startFaults or {}
        self.submissions = 0
        self.starts = 0
        self._server: asyncio.AbstractServer | None = None
        self._tasks: set[asyncio.Task] = set()

    async def async_start(self) -> None:
        if self._server is None:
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

    async def _async_serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._tasks.add(asyncio.current_task())
        upstreamReader, upstreamWriter = await asyncio.open_unix_connection(self.upstreamPath)
        try:
            while True:
                request = await _async_readHttpMessage(reader)
                if request is None:
                    return
                head, body = request
                fault = None
                if head.startswith(_SUBMIT_REQUEST_LINE):
                    self.submissions += 1
                    fault = self.faults.get(self.submissions)
                    logging.info("proxy: submission %d, fault %r", self.submissions, fault)
                elif head.startswith(_START_REQUEST_PREFIX) and _START_REQUEST_ROUTE in head.split(b"\r\n", 1)[0]:
                    self.starts += 1
                    fault = self.startFaults.get(self.starts)
                    logging.info("proxy: start %d, fault %r", self.starts, fault)
                if fault == "refuse":
                    writer.write(
                        b"HTTP/1.1 403 Forbidden\r\ncontent-type: application/json\r\n"
                        b"content-length: "
                        + str(len(_START_REFUSAL)).encode("ascii")
                        + b"\r\n\r\n"
                        + _START_REFUSAL
                    )
                    await writer.drain()
                    continue
                if isinstance(fault, tuple) and fault[0] == "token":
                    head = _withCapabilityToken(head, fault[1])
                    fault = None
                upstreamWriter.write(head + body)
                await upstreamWriter.drain()
                if fault == "drop":
                    writer.close()
                    await _async_readHttpMessage(upstreamReader)
                    return
                answer = await _async_readHttpMessage(upstreamReader)
                if answer is None:
                    return
                if fault == "502":
                    text = b"Bad Gateway"
                    writer.write(
                        b"HTTP/1.1 502 Bad Gateway\r\ncontent-type: text/plain\r\n"
                        b"connection: close\r\ncontent-length: "
                        + str(len(text)).encode("ascii")
                        + b"\r\n\r\n"
                        + text
                    )
                    await writer.drain()
                    return
                if fault == "hold":
                    # Until the client gives up on it and closes.
                    await reader.read()
                    return
                writer.write(answer[0] + answer[1])
                await writer.drain()
        finally:
            upstreamWriter.close()
            writer.close()
            self._tasks.discard(asyncio.current_task())


def setUpModule() -> None:
    jobs_integration.setUpModule()


def tearDownModule() -> None:
    jobs_integration.tearDownModule()


class SmokeJobsThroughTheGatewayTest(jobs_integration.JobsThroughTheGatewayTest):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.workDir = tempfile.mkdtemp(prefix="smoke_cluster_api_", dir="/tmp")
        self.addCleanup(shutil.rmtree, self.workDir, True)
        self.clusterApiUrl = f"unix://{self.gateway.socketPath}"

    # ------------------------------------------------------------- helpers

    def _writeTokenFile(
        self,
        dagBytes: bytes,
        *,
        overrides: dict[str, dict[str, str]] | None = None,
    ) -> str:
        """A real token for exactly this submission, in a file, as a submitter holds one."""
        token = self.harness.mintCapabilityToken(
            submission_hash=jobSubmissionHashHex(
                serialized_dag=dagBytes,
                operator_init_args_overrides=overrides,
            ),
            service_principals=[self.defaultIdentity],
            owner=DEFAULT_OWNER,
            token_id=uuid.uuid4(),
        )
        path = os.path.join(self.workDir, f"token-{uuid.uuid4()}")
        with open(path, "w", encoding="ascii") as handle:
            handle.write(token)
        return path

    def _evenOddRequest(self, *, appId: str, clusterApiUrl: str) -> tuple[SmokeLaunchRequest, object]:
        dag = buildEvenOddDag(sorterImage=_SORTER_IMAGE, verifierImage=_VERIFIER_IMAGE)
        tokenFile = self._writeTokenFile(dag.SerializeToString(), overrides=_SMOKE_OVERRIDES)
        request = SmokeLaunchRequest(
            clusterApiUrl=clusterApiUrl,
            clusterId=str(self.cluster_id),
            owner=DEFAULT_OWNER,
            appId=appId,
            sorterImage=_SORTER_IMAGE,
            verifierImage=_VERIFIER_IMAGE,
            capabilityTokenFile=tokenFile,
        )
        return request, dag

    async def _async_proxy(
        self,
        faults: dict,
        *,
        upstreamPath: str | None = None,
        start: bool = True,
        startFaults: dict | None = None,
    ) -> _GatewayProxy:
        proxy = _GatewayProxy(
            upstreamPath=upstreamPath or self.gateway.socketPath,
            socketPath=os.path.join(self.workDir, f"proxy-{uuid.uuid4().hex[:8]}.sock"),
            faults=faults,
            startFaults=startFaults,
        )
        self.addAsyncCleanup(proxy.async_close)
        if start:
            await proxy.async_start()
        return proxy

    async def _async_submitThroughFaultyProxy(
        self, fault: object, *, timeoutSeconds: float | None = None
    ) -> tuple[object, list[str], _GatewayProxy]:
        """The even-odd smoke submit, its first submission failed by `fault`."""
        proxy = await self._async_proxy({1: fault})
        appId = f"smoke-resend-{uuid.uuid4().hex[:8]}"
        request, dag = self._evenOddRequest(appId=appId, clusterApiUrl=f"unix://{proxy.socketPath}")
        submission = buildSmokeSubmission(request=request, dag=dag)
        reported: list[str] = []
        options = {} if timeoutSeconds is None else {"timeoutSeconds": timeoutSeconds}
        async with async_openClusterApiClient(request.clusterApiUrl, **options) as client:
            job = await async_submitSmokeJob(
                client, submission, startTimeoutSeconds=60.0, report=reported.append
            )
        logging.info("reported: %s", reported)
        self.assertEqual(job.appId(), appId)
        return job, reported, proxy

    async def _async_assertTheOneJobStarted(self, job, reported: list[str], proxy: _GatewayProxy) -> None:
        self.assertTrue(any("sending the same submission again" in line for line in reported), reported)
        self.assertEqual(proxy.submissions, 2)
        self.assertEqual(await self._async_getStatus(uuid.UUID(job.id())), "STARTED")
        # The same token's resend returned the one job; none made another.
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def _async_listed(self, jobId: str) -> dict:
        listed = await self.http.get("/v1/jobs", params={"include_terminal": "true"})
        self.assertEqual(listed.status_code, 200, listed.text)
        (job,) = [j for j in listed.json()["jobs"] if j["job_id"] == jobId]
        return job

    # --------------------------------------------------------------- tests

    async def test_theEvenOddSmokeRunSubmitsStartsAndCancelsThroughTheGateway(self) -> None:
        appId = f"smoke-even-odd-{uuid.uuid4().hex[:8]}"
        request, dag = self._evenOddRequest(appId=appId, clusterApiUrl=self.clusterApiUrl)
        submission = buildSmokeSubmission(request=request, dag=dag)
        self.assertEqual(submission.serializedDag, dag.SerializeToString())

        async with async_openClusterApiClient(self.clusterApiUrl) as client:
            job = await async_submitSmokeJob(client, submission, report=logging.info)
            self.assertEqual((job.type(), job.appId()), ("sync", appId))
            listed = await self._async_listed(job.id())
            self.assertEqual(
                (listed["status"], listed["app_id"], listed["owner"], listed["job_type"]),
                ("STARTED", appId, DEFAULT_OWNER, "SYNCHRONOUS"),
            )
            self.assertEqual(await self._async_getStatus(uuid.UUID(job.id())), "STARTED")
            # No --enable-debug: started with no debug hold.
            self.assertEqual(await self._async_debugColumns(job.id()), (False, None))

            await async_cancelAndAwaitCancelled(
                client, job.id(), reason="smoke test cleanup", timeoutSeconds=60.0, report=logging.info
            )
        self.assertEqual(await self._async_getStatus(uuid.UUID(job.id())), "CANCELLED")
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def test_theEvenOddLaunchersEnableDebugStartsTheJobWithAnHourLongDebugHold(self) -> None:
        appId = f"smoke-debug-{uuid.uuid4().hex[:8]}"
        dag = buildEvenOddDag(sorterImage=_SORTER_IMAGE, verifierImage=_VERIFIER_IMAGE)
        tokenFile = self._writeTokenFile(dag.SerializeToString(), overrides=_SMOKE_OVERRIDES)
        request = even_odd_launch.buildLaunchRequest(
            even_odd_launch.buildParser().parse_args(
                [
                    f"--cluster-api-url={self.clusterApiUrl}",
                    f"--cluster-id={self.cluster_id}",
                    f"--owner={DEFAULT_OWNER}",
                    f"--app-id={appId}",
                    f"--capability-token-file={tokenFile}",
                    f"--sorter-image={_SORTER_IMAGE}",
                    f"--verifier-image={_VERIFIER_IMAGE}",
                    "--enable-debug",
                ]
            )
        )
        submission = buildSmokeSubmission(request=request, dag=dag)

        async with async_openClusterApiClient(request.clusterApiUrl) as client:
            job = await async_submitSmokeJob(client, submission, report=logging.info)
            self.assertEqual(await self._async_getStatus(uuid.UUID(job.id())), "STARTED")
            # The start carried enable_debug, and the SDK's one-hour hold (§9.2).
            self.assertEqual(await self._async_debugColumns(job.id()), (True, 3600))
            await async_cancelAndAwaitCancelled(
                client, job.id(), reason="smoke test cleanup", timeoutSeconds=60.0, report=logging.info
            )

    async def test_aSubmitPastTheCallersDeadlineIsSentAgainAndTheOneJobStarted(self) -> None:
        # The Security Controller's answer to the admission is held past the
        # client's 1 s deadline: the gateway answers 504 DEADLINE_EXCEEDED,
        # and the submit it sent goes on. The identical resend, under the same
        # token, returns that job, and the SDK starts it.
        self.admissionGate.close()
        appId = f"smoke-slow-submit-{uuid.uuid4().hex[:8]}"
        request, dag = self._evenOddRequest(appId=appId, clusterApiUrl=self.clusterApiUrl)
        submission = buildSmokeSubmission(request=request, dag=dag)
        reported: list[str] = []

        async def async_openTheGateThenSleep(seconds: float) -> None:
            self.admissionGate.open()
            await asyncio.sleep(seconds)

        # The gate holds the request, so the deadline only has to outlast reaching it.
        async with async_openClusterApiClient(request.clusterApiUrl, timeoutSeconds=20.0) as client:
            job = await async_submitAndAwaitStarted(
                client,
                owner=submission.owner,
                serializedDag=submission.serializedDag,
                capabilityToken=submission.capabilityToken,
                appId=submission.appId,
                operatorInitArgsOverrides=submission.operatorInitArgsOverrides,
                startTimeoutSeconds=60.0,
                report=reported.append,
                sleep=async_openTheGateThenSleep,
            )
        logging.info("reported: %s", reported)

        self.assertTrue(self.admissionGate.entered.is_set())
        self.assertTrue(any("DEADLINE_EXCEEDED" in line for line in reported), reported)
        self.assertTrue(any("sending the same submission again" in line for line in reported), reported)
        self.assertEqual(job.appId(), appId)
        self.assertEqual(await self._async_getStatus(uuid.UUID(job.id())), "STARTED")
        # The same token's resend returned the one job; none made another.
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def _async_submitPastTheDeadlineUnderASecondToken(
        self, *, startTimeoutSeconds: float
    ) -> tuple[object, list[str], str, _GatewayProxy]:
        """The `fake`-cluster resend: past the caller's deadline, then a new submission.

        The admission is held past the client's 1 s deadline, so the first
        submission is answered 504 `DEADLINE_EXCEEDED`; its submit goes on and
        makes the job. Before the resend the admission is let through and the
        job is waited for. The resend carries a second minted token ID, as a
        `fake` cluster's fixed token is a new submission each time, and is
        refused on the app id the first job holds. Returns what the submit
        returned or raised, what it reported, the app id and the proxy.
        """
        self.admissionGate.close()
        appId = f"smoke-fixed-token-{uuid.uuid4().hex[:8]}"
        dag = buildEvenOddDag(sorterImage=_SORTER_IMAGE, verifierImage=_VERIFIER_IMAGE)
        with open(
            self._writeTokenFile(dag.SerializeToString(), overrides=_SMOKE_OVERRIDES), encoding="ascii"
        ) as handle:
            secondToken = handle.read()
        proxy = await self._async_proxy({2: ("token", secondToken)})
        request, dag = self._evenOddRequest(appId=appId, clusterApiUrl=f"unix://{proxy.socketPath}")
        submission = buildSmokeSubmission(request=request, dag=dag)
        self.assertNotEqual(submission.capabilityToken, secondToken)
        reported: list[str] = []

        async def async_letTheFirstJobInThenSleep(seconds: float) -> None:
            self.admissionGate.open()

            async def async_persisted() -> bool:
                return await self._async_jobRowCount() == 1

            await self._async_waitFor(async_persisted)
            await asyncio.sleep(seconds)

        # The gate holds the request, so the deadline only has to outlast reaching it.
        async with async_openClusterApiClient(request.clusterApiUrl, timeoutSeconds=20.0) as client:
            try:
                outcome = await async_submitAndAwaitStarted(
                    client,
                    owner=submission.owner,
                    serializedDag=submission.serializedDag,
                    capabilityToken=submission.capabilityToken,
                    appId=submission.appId,
                    operatorInitArgsOverrides=submission.operatorInitArgsOverrides,
                    startTimeoutSeconds=startTimeoutSeconds,
                    report=reported.append,
                    sleep=async_letTheFirstJobInThenSleep,
                )
            except Exception as exc:  # returned for the caller to assert on
                outcome = exc
        logging.info("reported: %s; outcome: %r", reported, outcome)
        self.assertEqual(proxy.submissions, 2)
        self.assertTrue(any("DEADLINE_EXCEEDED" in line for line in reported), reported)
        return outcome, reported, appId, proxy

    async def test_aResendUnderAFreshTokenIsRefusedAndTheFirstJobAdoptedAndStarted(self) -> None:
        job, reported, appId, _ = await self._async_submitPastTheDeadlineUnderASecondToken(
            startTimeoutSeconds=60.0
        )

        self.assertNotIsInstance(job, Exception, reported)
        self.assertTrue(
            any(f"The first submission holds app_id={appId}: job {job.id()}" in line for line in reported),
            reported,
        )
        self.assertEqual(job.appId(), appId)
        # Nothing but this call started the adopted job.
        self.assertEqual(await self._async_getStatus(uuid.UUID(job.id())), "STARTED")
        # The second submission was refused: it made no row.
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def test_anAdoptedJobStillCreatedAtTheStartTimeoutIsReportedNotStarted(self) -> None:
        # The operator launch a start makes is held for the whole call, so the
        # adopted job's start never goes through and it stays CREATED.
        self.launchGate.close()
        # The closed launch gate decides the outcome; the budget outlasts the submit's deadline.
        outcome, reported, appId, _ = await self._async_submitPastTheDeadlineUnderASecondToken(
            startTimeoutSeconds=60.0
        )

        self.assertIsInstance(outcome, TimeoutError, reported)
        (adopted,) = [line for line in reported if line.startswith("The first submission holds")]
        jobId = adopted.rsplit(" ", 1)[-1]
        self.assertTrue(self.launchGate.entered.is_set(), "no start reached the launch")
        self.assertIn(f"Job {jobId} (app_id={appId}) is still CREATED", str(outcome))
        self.assertIn("reported as not started", str(outcome))
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "CREATED")
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def test_aJobWhoseStartRunsOutIsReportedNotStartedAndNotSubmittedAgain(self) -> None:
        # The submit answers; the start the SDK then sends is held at the
        # launch until the budget runs out. The SDK's start step raises with
        # the job's id: the job is this call's, and is neither submitted again
        # nor mistaken for another run's.
        self.launchGate.close()
        proxy = await self._async_proxy({})
        appId = f"smoke-slow-start-{uuid.uuid4().hex[:8]}"
        request, dag = self._evenOddRequest(appId=appId, clusterApiUrl=f"unix://{proxy.socketPath}")
        submission = buildSmokeSubmission(request=request, dag=dag)
        reported: list[str] = []
        startsWhenReported: list[int] = []

        def record(line: str) -> None:
            reported.append(line)
            startsWhenReported.append(proxy.starts)

        async with async_openClusterApiClient(request.clusterApiUrl) as client:
            with self.assertRaises(TimeoutError) as raised:
                await async_submitSmokeJob(
                    # Spent against the closed launch gate.
                    client, submission, startTimeoutSeconds=20.0, report=record
                )
        logging.info("reported: %s; raised: %r; starts: %d", reported, raised.exception, proxy.starts)

        (index,) = [
            i for i, line in enumerate(reported) if "was submitted; starting it did not complete" in line
        ]
        jobId = reported[index].split(" ")[1]
        # The SDK's start step spent the budget: no start follows it.
        self.assertGreaterEqual(startsWhenReported[index], 1)
        self.assertEqual(proxy.starts, startsWhenReported[index])
        self.assertFalse(any(line.startswith("Starting job") for line in reported), reported)
        self.assertTrue(self.launchGate.entered.is_set(), "no start reached the launch")
        self.assertIn(f"Job {jobId} (app_id={appId}) is still CREATED", str(raised.exception))
        self.assertIn("reported as not started", str(raised.exception))
        self.assertFalse(any("held by another active job" in line for line in reported), reported)
        self.assertEqual(proxy.submissions, 1)
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "CREATED")
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def test_aStartRefusedOutrightSaysAJobMayHoldTheAppIdInCreated(self) -> None:
        # The submit answers; the gateway refuses the start the SDK then sends
        # with a non-retryable error that is not "not startable". That refusal
        # names no job, so the error says where the job this submit made is.
        proxy = await self._async_proxy({}, startFaults={1: "refuse"})
        appId = f"smoke-refused-start-{uuid.uuid4().hex[:8]}"
        request, dag = self._evenOddRequest(appId=appId, clusterApiUrl=f"unix://{proxy.socketPath}")
        submission = buildSmokeSubmission(request=request, dag=dag)
        reported: list[str] = []

        async with async_openClusterApiClient(request.clusterApiUrl) as client:
            with self.assertRaises(ClusterApiError) as raised:
                await async_submitSmokeJob(
                    client, submission, startTimeoutSeconds=30.0, report=reported.append
                )
        logging.info("reported: %s; raised: %r", reported, raised.exception)

        error = raised.exception
        self.assertEqual(error.code, "PERMISSION_DENIED")
        self.assertFalse(error.retryable)
        self.assertIn("this capability may not start jobs", error.message)
        self.assertIn(
            f"a job may now hold app_id={appId} in CREATED: `lumectl jobs list` shows it, "
            f"cancel or start it",
            error.message,
        )
        self.assertIsInstance(error.__cause__, ClusterApiError)
        self.assertEqual(error.__cause__.message, "this capability may not start jobs")
        self.assertEqual(proxy.submissions, 1)
        self.assertEqual(proxy.starts, 1)
        # The job the submit made is there, CREATED, holding the app id.
        self.assertEqual(await self._async_jobRowCount(), 1)
        listed = await self.http.get("/v1/jobs")
        self.assertEqual(listed.status_code, 200, listed.text)
        (job,) = [j for j in listed.json()["jobs"] if j["app_id"] == appId]
        self.assertEqual(await self._async_getStatus(uuid.UUID(job["job_id"])), "CREATED")

    async def test_aSubmitWhoseConnectionDropsAfterItWasSentIsSentAgain(self) -> None:
        # The connection closes once the submission reached the gateway, as a
        # port-forward losing its stream does: the gateway made and started
        # the job, and the client never heard.
        job, reported, proxy = await self._async_submitThroughFaultyProxy("drop")

        self.assertTrue(any("OUTCOME_UNKNOWN" in line for line in reported), reported)
        await self._async_assertTheOneJobStarted(job, reported, proxy)

    async def test_aSubmitAnsweredByAProxys502IsSentAgain(self) -> None:
        job, reported, proxy = await self._async_submitThroughFaultyProxy("502")

        self.assertTrue(any("HTTP 502" in line for line in reported), reported)
        await self._async_assertTheOneJobStarted(job, reported, proxy)

    async def test_aSubmitWhoseAnswerTimesOutIsSentAgain(self) -> None:
        job, reported, proxy = await self._async_submitThroughFaultyProxy("hold", timeoutSeconds=20.0)

        self.assertTrue(any("ReadTimeout" in line for line in reported), reported)
        await self._async_assertTheOneJobStarted(job, reported, proxy)

    async def test_aSubmitThatCouldNotConnectIsSentAgain(self) -> None:
        # Nothing listens on the URL at the first attempt; it is up by the
        # resend, as a port-forward that was still starting would be.
        proxy = await self._async_proxy({}, start=False)
        appId = f"smoke-connect-{uuid.uuid4().hex[:8]}"
        request, dag = self._evenOddRequest(appId=appId, clusterApiUrl=f"unix://{proxy.socketPath}")
        submission = buildSmokeSubmission(request=request, dag=dag)
        reported: list[str] = []

        async def async_listenThenSleep(seconds: float) -> None:
            await proxy.async_start()
            await asyncio.sleep(seconds)

        async with async_openClusterApiClient(request.clusterApiUrl) as client:
            job = await async_submitAndAwaitStarted(
                client,
                owner=submission.owner,
                serializedDag=submission.serializedDag,
                capabilityToken=submission.capabilityToken,
                appId=submission.appId,
                operatorInitArgsOverrides=submission.operatorInitArgsOverrides,
                startTimeoutSeconds=60.0,
                report=reported.append,
                sleep=async_listenThenSleep,
            )
        logging.info("reported: %s", reported)

        self.assertTrue(any("cannot reach the cluster API" in line for line in reported), reported)
        self.assertEqual(job.appId(), appId)
        # The first attempt never reached the gateway.
        self.assertEqual(proxy.submissions, 1)
        self.assertEqual(await self._async_getStatus(uuid.UUID(job.id())), "STARTED")
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def _async_resubmitOverAnOlderJob(
        self, proxy: _GatewayProxy, *, sleep=asyncio.sleep, wallClock=None
    ) -> tuple[str, str, object, list[str]]:
        """An active job holds an app id; then a new submit of that app id goes through `proxy`.

        The older job is a separate earlier run's: submitted and started
        straight at the gateway under its own token. The new submit carries a
        second minted token, so the gateway refuses it on the app id. Returns
        the app id, the older job's id, what the new submit raised (or
        returned), and what it reported.
        """
        appId = f"smoke-held-{uuid.uuid4().hex[:8]}"
        olderRequest, olderDag = self._evenOddRequest(appId=appId, clusterApiUrl=self.clusterApiUrl)
        olderSubmission = buildSmokeSubmission(request=olderRequest, dag=olderDag)
        async with async_openClusterApiClient(self.clusterApiUrl) as client:
            older = await async_submitSmokeJob(client, olderSubmission, report=logging.info)
        request, dag = self._evenOddRequest(appId=appId, clusterApiUrl=f"unix://{proxy.socketPath}")
        submission = buildSmokeSubmission(request=request, dag=dag)
        self.assertNotEqual(submission.capabilityToken, olderSubmission.capabilityToken)
        reported: list[str] = []
        options = {} if wallClock is None else {"wallClock": wallClock}
        async with async_openClusterApiClient(request.clusterApiUrl) as client:
            try:
                outcome = await async_submitAndAwaitStarted(
                    client,
                    owner=submission.owner,
                    serializedDag=submission.serializedDag,
                    capabilityToken=submission.capabilityToken,
                    appId=submission.appId,
                    operatorInitArgsOverrides=submission.operatorInitArgsOverrides,
                    startTimeoutSeconds=30.0,
                    report=reported.append,
                    sleep=sleep,
                    **options,
                )
            except Exception as exc:  # returned for the caller to assert on
                outcome = exc
        logging.info("reported: %s; outcome: %r", reported, outcome)
        return appId, older.id(), outcome, reported

    async def _async_assertRefusedOverTheOlderJob(
        self,
        appId: str,
        olderJobId: str,
        outcome: object,
        reported: list[str],
        proxy: _GatewayProxy,
        *,
        submissionsSeen: int,
    ) -> None:
        self.assertIsInstance(outcome, ClusterApiError, reported)
        self.assertEqual(outcome.code, "FAILED_PRECONDITION")
        self.assertIn(f"app_id={appId} is held by another active job, {olderJobId}", str(outcome))
        self.assertIn("--unique-app-id", str(outcome))
        self.assertFalse(any("The first submission holds" in line for line in reported), reported)
        self.assertEqual(proxy.submissions, submissionsSeen)
        # The older job is untouched, and the refused submissions made no row.
        self.assertEqual(await self._async_getStatus(uuid.UUID(olderJobId)), "STARTED")
        self.assertEqual(await self._async_jobRowCount(), 1)

    async def test_aResendAfterAFailedConnectionDoesNotAdoptAnOlderJobHoldingTheAppId(self) -> None:
        # Nothing listens at the first attempt, so it sent nothing: the job
        # the resend's refusal points at cannot be this call's.
        proxy = await self._async_proxy({}, start=False)

        async def async_listenThenSleep(seconds: float) -> None:
            await proxy.async_start()
            await asyncio.sleep(seconds)

        appId, olderJobId, outcome, reported = await self._async_resubmitOverAnOlderJob(
            proxy, sleep=async_listenThenSleep
        )

        self.assertTrue(any("cannot reach the cluster API" in line for line in reported), reported)
        # Only the resend reached the proxy.
        await self._async_assertRefusedOverTheOlderJob(
            appId, olderJobId, outcome, reported, proxy, submissionsSeen=1
        )

    async def test_aResendAfterADroppedSubmitDoesNotAdoptAJobCreatedBeforeTheCall(self) -> None:
        # A `fake` cluster's fixed token: the first submission reached the
        # gateway (which refused it on the app id) before the connection
        # dropped, so for all this call knows it made a job; the resend is a
        # new submission under a second token ID, refused on the app id too.
        # The call starts a minute after the older job was created, by its
        # wall clock: past the clock-skew allowance, so the job found is not
        # this call's. (Under one token the resend is never refused on the app
        # id: Flow Server answers that token "being admitted; retry".)
        dag = buildEvenOddDag(sorterImage=_SORTER_IMAGE, verifierImage=_VERIFIER_IMAGE)
        with open(
            self._writeTokenFile(dag.SerializeToString(), overrides=_SMOKE_OVERRIDES), encoding="ascii"
        ) as handle:
            secondToken = handle.read()
        proxy = await self._async_proxy({1: "drop", 2: ("token", secondToken)})

        def aMinuteLater() -> datetime:
            return datetime.now(timezone.utc) + timedelta(minutes=1)

        appId, olderJobId, outcome, reported = await self._async_resubmitOverAnOlderJob(
            proxy, wallClock=aMinuteLater
        )

        self.assertTrue(any("OUTCOME_UNKNOWN" in line for line in reported), reported)
        await self._async_assertRefusedOverTheOlderJob(
            appId, olderJobId, outcome, reported, proxy, submissionsSeen=2
        )

    async def test_theScatterGatherSmokeRunSubmitsFromItsCommandLineAndCancels(self) -> None:
        images = {
            "entrypointImage": f"registry.example/entrypoint@{_DIGEST}",
            "lcmImage": f"registry.example/lcm@{_DIGEST}",
            "gcdImage": f"registry.example/gcd@{_DIGEST}",
            "productImage": f"registry.example/product@{_DIGEST}",
        }
        dag = buildSyncDag(**images)
        tokenFile = self._writeTokenFile(dag.SerializeToString())
        appId = f"smoke-scatter-gather-{uuid.uuid4().hex[:8]}"
        args = scatter_gather_launch.buildParser().parse_args(
            [
                f"--cluster-api-url={self.clusterApiUrl}",
                f"--cluster-id={self.cluster_id}",
                f"--owner={DEFAULT_OWNER}",
                f"--app-id={appId}",
                f"--capability-token-file={tokenFile}",
                f"--entrypoint-image={images['entrypointImage']}",
                f"--lcm-image={images['lcmImage']}",
                f"--gcd-image={images['gcdImage']}",
                f"--product-image={images['productImage']}",
                "--enable-debug",
            ]
        )
        clusterApiUrl = scatter_gather_launch.validateArgs(args)
        submission = scatter_gather_launch.buildSubmission(args, dag)

        async with async_openClusterApiClient(clusterApiUrl) as client:
            job = await scatter_gather_launch.async_submitScatterGatherJob(
                client, submission, report=logging.info
            )
            listed = await self._async_listed(job.id())
            self.assertEqual((listed["status"], listed["app_id"]), ("STARTED", appId))
            # --enable-debug reached the start: the SDK's one-hour hold (§9.2).
            self.assertEqual(await self._async_debugColumns(job.id()), (True, 3600))
            await async_cancelAndAwaitCancelled(
                client, job.id(), reason="smoke test cleanup", timeoutSeconds=60.0, report=logging.info
            )
        self.assertEqual(await self._async_getStatus(uuid.UUID(job.id())), "CANCELLED")

    async def test_theReliabilityWorkloadStartsAndCleansUpThroughTheGateway(self) -> None:
        adapter = EvenOddAdapter(sorterImage=_SORTER_IMAGE, verifierImage=_VERIFIER_IMAGE)
        tokenFile = self._writeTokenFile(adapter.buildDag().SerializeToString())
        appId = f"opnet-reliability-{uuid.uuid4().hex[:8]}-even-odd-0"
        runner = WorkloadRunner(
            adapter=adapter,
            clusterApiUrl=self.clusterApiUrl,
            clusterId=str(self.cluster_id),
            owner=DEFAULT_OWNER,
            appId=appId,
            # One request, at once; this fixture runs no operator, so it is
            # not answered, and the run records that rather than failing.
            requestIntervalMs=3_600_000,
            requestTimeoutMs=20_000,
            maxConcurrency=1,
            capabilityTokenFile=tokenFile,
            startTimeoutSeconds=60.0,
        )
        await runner.async_start()
        jobId = runner.statistics.jobId
        self.assertEqual((await self._async_listed(jobId))["app_id"], appId)
        # Started with debug on, as the reliability test always started its jobs.
        self.assertEqual(await self._async_debugColumns(jobId), (True, 3600))
        self.assertTrue(await runner.async_checkHealthy())
        self.assertEqual(runner.statistics.finalJobStatus, "JOB_STATUS_STARTED")

        await runner.async_stop()
        await runner.async_cleanup()

        self.assertEqual(runner.statistics.cleanupError, "")
        self.assertEqual(runner.statistics.finalJobStatus, "JOB_STATUS_CANCELLED")
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "CANCELLED")
        self.assertEqual(len(runner.statistics.observations), 1)
        self.assertNotEqual(runner.statistics.observations[0].outcome, "success")


def load_tests(loader, tests, pattern):
    """This class's own tests, not those it inherits."""
    del tests, pattern
    suite = unittest.TestSuite()
    for test in loader.loadTestsFromTestCase(SmokeJobsThroughTheGatewayTest):
        if test._testMethodName in vars(SmokeJobsThroughTheGatewayTest):
            suite.addTest(test)
    return suite


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
