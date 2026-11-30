"""The SDK's `Client` against the real cluster API gateway, over its UDS.

Nothing between the SDK and Flow Server is stubbed. The fixtures are the
gateway's own inject integration suite (`InjectThroughTheGatewayTest` in
`cluster_api/tests/test_jobs_integration.py`), as its tests use them: the
binary's own app under uvicorn on a UDS, a real `FlowServerService` over the
flow schema's in-memory PostgreSQL admitting each submission at a real
Security Controller, and the real OpNet Manager, behind which the substrate
is Flow Server's fake node holding connections as braft does. Capability
tokens are minted by the real minter under the harness's test signing key.

The SDK's `Client` is the public one, given an `httpx.AsyncClient` whose
transport is the gateway's UDS: every request it sends is a real HTTP
request through the gateway's middleware, version check and routes. Where a
test asserts what the SDK sent, the transport is the same UDS transport
wrapped to keep each request (`_RecordingTransport`), not a stand-in for it.

`load_tests` keeps the inherited suites out of this target.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
import json
import logging
import os
import ssl
import tempfile
import time
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
import httpx

from lumecode.actgraph.runtime.v1.cluster_api.app import createApp
from lumecode.actgraph.runtime.v1.cluster_api.cluster_api_main import DEFAULT_MIN_SDK_VERSION
from lumecode.actgraph.runtime.v1.cluster_api.sdk_version import (
    SDK_VERSION_HEADER as GATEWAY_SDK_VERSION_HEADER,
)
from lumecode.actgraph.runtime.v1.cluster_api.tests import (
    test_jobs_integration as jobs_integration,
)
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import (
    ORIGIN,
    ClusterApiServer,
    buildConfig,
)
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    DEFAULT_OWNER,
)
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumesof.actgraph import (
    AsyncJobClient,
    CancelResult,
    Client,
    ClusterApiError,
    DeleteResult,
    InjectResult,
    JobArtifactRef,
    JobInfo,
    JobResolutionError,
    JobStatus,
    JobTypeMismatchError,
    SyncCallOutcomeUnknownError,
    SyncJobClient,
)
from lumesof import _actgraph_sdk

_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
_TYPE_URL = "type.googleapis.com/lumecode.test.Message"
_TIMEOUT_HEADER = "x-lumesof-timeout-ms"


class _RecordingTransport(httpx.AsyncBaseTransport):
    """The gateway's real UDS transport, keeping each request the SDK sends."""

    def __init__(self, socketPath: str) -> None:
        self._inner = httpx.AsyncHTTPTransport(uds=socketPath)
        self.requests: list[httpx.Request] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()

    def sent(self, method: str, path: str) -> list[httpx.Request]:
        return [r for r in self.requests if (r.method, r.url.path) == (method, path)]


def setUpModule() -> None:
    jobs_integration.setUpModule()


def tearDownModule() -> None:
    jobs_integration.tearDownModule()


class SdkThroughTheGatewayTest(jobs_integration.InjectThroughTheGatewayTest):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.sdk = self._sdkClientFor(self.injectGateway)

    def _sdkClientFor(self, gateway: ClusterApiServer) -> Client:
        return self._recordingSdkClientFor(gateway)[0]

    def _recordingSdkClientFor(
        self, gateway: ClusterApiServer, *, timeoutSeconds: float | None = None
    ) -> tuple[Client, _RecordingTransport]:
        transport = _RecordingTransport(gateway.socketPath)
        http = httpx.AsyncClient(transport=transport)
        # Cleanups run after `asyncTearDown` has stopped the gateways.
        self.addAsyncCleanup(http.aclose)
        client = Client(ORIGIN, http_client=http, timeout_seconds=timeoutSeconds)
        self.addAsyncCleanup(client.async_close)
        return client, transport

    async def _async_submitUnstarted(self, appId: str, *, client: Client | None = None) -> str:
        """An asynchronous job submitted through the SDK and not started: its id."""
        dagBytes = self._dagBytes(linkName=f"link-{appId}")
        info = await (client or self.sdk).async_submitJob(
            owner=DEFAULT_OWNER,
            serializedDag=dagBytes,
            capabilityToken=self._mintToken(dagBytes, tokenId=uuid.uuid4()),
            appId=appId,
        )
        return info.jobId

    async def _async_startGatewayRequiring(self, minSdkVersion: str) -> ClusterApiServer:
        config = buildConfig(
            clusterId=self.cluster_id,
            flowServerTarget=f"unix://{self.flowSocketPath}",
            minSdkVersion=minSdkVersion,
        )
        gateway = ClusterApiServer(config, createApp(config))
        self._gateways.append(gateway)
        await gateway.async_start()
        return gateway

    def _accessRecords(self, route: str) -> list[logging.LogRecord]:
        return [
            r
            for r in self.logs.records
            if r.name == _ACCESS_LOGGER and getattr(r, "route", None) == route
        ]

    # --------------------------------------------------------------- tests

    async def test_submitGetListAndCancelThroughTheSdk(self) -> None:
        dagBytes = self._dagBytes()
        token = self._mintToken(dagBytes, tokenId=uuid.uuid4())

        info = await self.sdk.async_submitJob(
            owner=DEFAULT_OWNER,
            serializedDag=dagBytes,
            capabilityToken=token,
            appId="ingest",
            startJob=True,
        )

        self.assertIsInstance(info, JobInfo)
        self.assertEqual(str(uuid.UUID(info.jobId)), info.jobId)
        self.assertEqual(info.status, "STARTED")
        self.assertEqual(info.owner, DEFAULT_OWNER)
        # An app id on an ASYNC_INJECTOR DAG: the links make it asynchronous.
        self.assertEqual((info.jobType, info.appId), ("async", "ingest"))
        # A job names no node pool (cluster shapes design §9): the gateway
        # refuses an unknown body field, so this submit being admitted is what
        # proves the SDK sent none, and the job it reads back reports none.
        self.assertFalse(hasattr(info, "nodePool"))
        self.assertIsNotNone(info.createdAt)
        # One row in Flow Server's database, for exactly the bytes sent.
        self.assertEqual(await self._async_jobRowCountFor(info.jobId), 1)
        # The token travelled in X-Lumesof-Capability-Token: an identical retry with
        # it is the same job, not a second one.
        again = await self.sdk.async_submitJob(
            owner=DEFAULT_OWNER, serializedDag=dagBytes, capabilityToken=token, appId="ingest"
        )
        self.assertEqual(again.jobId, info.jobId)
        self.assertEqual(await self._async_jobRowCountFor(info.jobId), 1)

        job = await self.sdk.async_getJob(jobId=info.jobId)
        self.assertEqual((job.id(), job.type()), (info.jobId, "async"))
        self.assertIsInstance(job.client(), AsyncJobClient)
        with self.assertRaises(JobTypeMismatchError):
            job.syncClient()

        status = await job.async_getStatus()
        self.assertIsInstance(status, JobStatus)
        self.assertEqual((status.jobId, status.status), (info.jobId, "STARTED"))
        self.assertEqual(await job.async_getStatusName(), "STARTED")
        # Already started: nothing more is started.
        self.assertEqual((await job.async_startWhenReady()).status, "STARTED")
        self.assertEqual(self.startCalls.calls, 1)

        listed = {item.jobId: item for item in await self.sdk.async_listJobs()}
        self.assertEqual(listed[info.jobId].jobType, "async")
        self.assertEqual(listed[info.jobId].owner, DEFAULT_OWNER)

        cancelled = await job.async_cancel(reason="sdk test")
        self.assertEqual(cancelled, CancelResult(jobId=info.jobId))
        final = await job.async_waitForStatus(targetStatus="CANCELLED", timeoutSeconds=60)
        self.assertEqual(final.status, "CANCELLED")
        with self.assertRaises(RuntimeError) as refused:
            await job.async_startWhenReady()
        self.assertEqual(
            str(refused.exception),
            f"Job {info.jobId} reached CANCELLED before StartJob: sdk test",
        )

        # Terminal jobs are listed only when asked for; the row is kept.
        self.assertNotIn(info.jobId, {item.jobId for item in await self.sdk.async_listJobs()})
        withTerminal = await self.sdk.async_listJobs(includeTerminal=True)
        self.assertEqual(
            {item.jobId: item.status for item in withTerminal}[info.jobId], "CANCELLED"
        )
        self.assertEqual(await self._async_jobRowCountFor(info.jobId), 1)

        # Every one of those went through the gateway's job routes.
        self.assertEqual(len(self._accessRecords("/v1/jobs/{job_id}:cancel")), 1)
        self.assertTrue(self._accessRecords("/v1/jobs/{job_id}"))

    async def test_aReferenceSubmitThroughTheSdkIsSubmitted(self) -> None:
        """`jobArtifact` end to end: the gateway forwards it, the controller fetches it.

        The token is minted over the bytes LORe answers with, as `lumectl jobs
        submit --job-ref` mints it over the bytes it fetched.
        """
        dagBytes = self._dagBytes()
        jobArtifact = self._jobArtifact()
        self._scriptFetched(jobArtifact, dagBytes)
        sdk, transport = self._recordingSdkClientFor(self.injectGateway)
        # Held, so the read-back sees the submission's own status rather than
        # whatever the create loop has made of it since.
        await self.flowServer.async_stopCreateLoop()

        info = await sdk.async_submitJob(
            owner=DEFAULT_OWNER,
            jobArtifact=JobArtifactRef(
                loreInstance=jobArtifact["lore_instance"],
                jobName=jobArtifact["job_name"],
                manifestDigest=jobArtifact["manifest_digest"],
            ),
            capabilityToken=self._mintToken(dagBytes, tokenId=uuid.uuid4()),
            appId="by-reference",
        )

        self.assertIsInstance(info, JobInfo)
        self.assertEqual(info.status, "SUBMITTED")
        self.assertEqual(
            (info.appId, info.owner, info.jobType), ("by-reference", DEFAULT_OWNER, "async")
        )
        (submit,) = transport.sent("POST", "/v1/jobs")
        self.assertEqual(json.loads(submit.content)["job_artifact"], jobArtifact)
        self.assertNotIn("serialized_dag_base64", json.loads(submit.content))
        self.assertEqual(
            self.jobArtifactFetcher.calls,
            [(jobArtifact["lore_instance"], jobArtifact["job_name"], jobArtifact["manifest_digest"])],
        )
        self.assertEqual(await self._async_jobRowCountFor(info.jobId), 1)

    async def test_submitStripsTheAppIdBeforeSending(self) -> None:
        dagBytes = self._dagBytes()
        token = self._mintToken(dagBytes, tokenId=uuid.uuid4())

        # The gateway's pattern refuses surrounding whitespace with a 400; the
        # SDK strips it first, as Flow Server does.
        info = await self.sdk.async_submitJob(
            owner=DEFAULT_OWNER,
            serializedDag=dagBytes,
            capabilityToken=token,
            appId=" padded-app ",
        )

        self.assertEqual(info.appId, "padded-app")
        listed = {item.jobId: item for item in await self.sdk.async_listJobs()}
        self.assertEqual(listed[info.jobId].appId, "padded-app")

    async def test_injectReachesTheJobsLinkThroughTheAsyncClient(self) -> None:
        jobId, appId = await self._async_startedJob()
        sdk, transport = self._recordingSdkClientFor(self.injectGateway)
        job = await sdk.async_getJob(jobId=jobId)
        self.assertEqual(job.appId(), appId)
        client = job.asyncClient()
        # Not UTF-8: the bytes cross the boundary base64-encoded, unchanged.
        payloads = [b"\xff\x00sdk-one\x80", b"sdk-two"]
        deadline = int(time.time() * 1000) + 30_000

        first = await client.async_injectMessage(payload=payloads[0], payloadTypeUrl=_TYPE_URL)
        second = await client.async_injectMessage(
            payload=payloads[1], payloadTypeUrl=_TYPE_URL, deadlineTsUnixMs=deadline
        )

        for result in (first, second):
            self.assertIsInstance(result, InjectResult)
            self.assertIs(result.accepted, True)
            # Generated by the gateway: the body carries no trace field.
            self.assertEqual(str(uuid.UUID(result.traceId)), result.traceId)
        (connectionId,) = {c for c, _ in self.substrateNode.enqueued}
        delivered = self._messagesOn(connectionId)
        self.assertEqual([m.payload for m in delivered], payloads)
        self.assertEqual(
            [m.message_context.trace_id for m in delivered], [first.traceId, second.traceId]
        )
        # Through the app-keyed route, with exactly the invoke body: no trace field.
        self.assertEqual(len(self._accessRecords("/v1/apps/{app_id}:inject")), 2)
        sent = transport.sent("POST", f"/v1/apps/{appId}:inject")
        self.assertEqual(len(sent), 2)
        bodies = [json.loads(r.content) for r in sent]
        # With an absolute deadline, `timeout_ms` is the time left to it, not
        # the 60 s default: the deadline is the deadline. The deadline itself
        # is never sent (boundary design §9).
        secondTimeoutMs = bodies[1].pop("timeout_ms")
        self.assertGreater(secondTimeoutMs, 20_000)
        self.assertLessEqual(secondTimeoutMs, 30_000)
        self.assertEqual(
            bodies,
            [
                {
                    "payload_base64": base64.b64encode(payloads[0]).decode("ascii"),
                    "payload_type_url": _TYPE_URL,
                    "payload_serialization_format": "PROTO",
                    "timeout_ms": 60000,
                },
                {
                    "payload_base64": base64.b64encode(payloads[1]).decode("ascii"),
                    "payload_type_url": _TYPE_URL,
                    "payload_serialization_format": "PROTO",
                },
            ],
        )
        # The data plane's deadline is the body's; no lifecycle header.
        self.assertTrue(all(_TIMEOUT_HEADER not in r.headers for r in sent))
        for message in delivered:
            self.assertEqual(message.payload_type.type_url, _TYPE_URL)
            self.assertEqual(
                message.payload_type.serialization_format, opnet_types_pb2.OpNetPayloadType.PROTO
            )
        self.assertEqual(self.flowInjectCalls.calls, 0)

    async def test_anInjectRepeatedWithItsIdempotencyKeyIsStoredOnce(self) -> None:
        jobId, appId = await self._async_startedJob()
        sdk, transport = self._recordingSdkClientFor(self.injectGateway)
        client = (await sdk.async_getJob(jobId=jobId)).asyncClient()

        # The same key twice, the second as a resend after an unknown outcome
        # would be: both accepted, one message on the link.
        first = await client.async_injectMessage(
            payload=b"k1-first", payloadTypeUrl=_TYPE_URL, idempotencyKey="k1"
        )
        repeated = await client.async_injectMessage(
            payload=b"k1-resent", payloadTypeUrl=_TYPE_URL, idempotencyKey="k1"
        )
        for result in (first, repeated):
            self.assertIsInstance(result, InjectResult)
            self.assertIs(result.accepted, True)
        (connectionId,) = {c for c, _ in self.substrateNode.enqueued}
        self.assertEqual([m.payload for m in self._messagesOn(connectionId)], [b"k1-first"])
        self.assertEqual(self.substrateNode.storedMessageIds, [self._derivedId(jobId, "k1")])

        # Another key is another message.
        third = await client.async_injectMessage(
            payload=b"k2", payloadTypeUrl=_TYPE_URL, idempotencyKey="k2"
        )
        self.assertIs(third.accepted, True)
        self.assertEqual(
            [m.payload for m in self._messagesOn(connectionId)], [b"k1-first", b"k2"]
        )
        self.assertEqual(
            self.substrateNode.storedMessageIds,
            [self._derivedId(jobId, "k1"), self._derivedId(jobId, "k2")],
        )

        # What the SDK sent: the key as `idempotency_key`, and no such field
        # without one.
        unkeyed = await client.async_injectMessage(payload=b"unkeyed", payloadTypeUrl=_TYPE_URL)
        self.assertIs(unkeyed.accepted, True)
        sent = [json.loads(r.content) for r in transport.sent("POST", f"/v1/apps/{appId}:inject")]
        self.assertEqual(
            [body.get("idempotency_key", "<absent>") for body in sent],
            ["k1", "k1", "k2", "<absent>"],
        )
        self.assertEqual(len(self.substrateNode.storedMessageIds), 3)

    async def test_gatewayRefusalsArriveAsClusterApiErrors(self) -> None:
        dagBytes = self._dagBytes()
        syncDag = base64.b64decode(self._buildSerializedSynchronousDag())
        syncJobId, _ = await self._async_startedJob(syncDag, appId="sdk-sync-app")
        syncJob = await self.sdk.async_getJob(jobId=syncJobId)
        self.assertEqual((syncJob.type(), syncJob.appId()), ("sync", "sdk-sync-app"))
        self.assertIsInstance(syncJob.client(), SyncJobClient)

        # The gateway refuses an inject into a synchronous job.
        with self.assertRaises(ClusterApiError) as raised:
            await self.sdk.async_injectMessage(
                appId="sdk-sync-app", payload=b"x", payloadTypeUrl=_TYPE_URL
            )
        error = raised.exception
        self.assertEqual(
            (error.code, error.status, error.retryable),
            ("FAILED_PRECONDITION", 409, False),
        )
        self.assertEqual(error.message, "job is not a running asynchronous job")
        refusal = self._accessRecords("/v1/apps/{app_id}:inject")[-1]
        self.assertEqual(error.request_id, refusal.request_id)
        self.assertIn(error.request_id, str(error))

        # An app no job holds, and one not started yet: the data plane's own codes.
        with self.assertRaises(ClusterApiError) as raised:
            await self.sdk.async_injectMessage(
                appId="no-such-app", payload=b"x", payloadTypeUrl=_TYPE_URL
            )
        self.assertEqual(
            (raised.exception.code, raised.exception.status, raised.exception.retryable),
            ("JOB_NOT_FOUND", 404, False),
        )
        await self.flowServer.async_stopCreateLoop()
        try:
            notStartedDag = self._dagBytes(linkName="link-not-started")
            submitted = await self._async_submit(
                self._body(notStartedDag, appId="sdk-not-started"),
                token=self._mintToken(notStartedDag, tokenId=uuid.uuid4()),
            )
            self.assertEqual(submitted.status_code, 200, submitted.text)
            with self.assertRaises(ClusterApiError) as raised:
                await self.sdk.async_injectMessage(
                    appId="sdk-not-started", payload=b"x", payloadTypeUrl=_TYPE_URL
                )
            self.assertEqual(
                (raised.exception.code, raised.exception.status, raised.exception.retryable),
                ("JOB_NOT_STARTED", 409, True),
            )
        finally:
            await self.flowServer.async_startCreateLoop()

        # An unknown job: Flow Server's NOT_FOUND through the envelope.
        missing = str(uuid.uuid4())
        with self.assertRaises(ClusterApiError) as raised:
            await self.sdk.async_getJobStatus(jobId=missing)
        self.assertEqual((raised.exception.code, raised.exception.status), ("NOT_FOUND", 404))
        with self.assertRaises(JobResolutionError) as resolution:
            await self.sdk.async_getJob(jobId=missing)
        self.assertEqual(resolution.exception.jobId, missing)

        # A token minted for other bytes is refused, and no job is made.
        rowsBefore = await self._async_jobRowCount()
        wrongToken = self._mintToken(self._dagBytes(linkName="other"), tokenId=uuid.uuid4())
        with self.assertRaises(ClusterApiError) as raised:
            await self.sdk.async_submitJob(
                owner=DEFAULT_OWNER,
                serializedDag=dagBytes,
                capabilityToken=wrongToken,
                appId="wrong-token",
            )
        self.assertGreaterEqual(raised.exception.status, 400)
        self.assertLess(raised.exception.status, 500)
        self.assertEqual(await self._async_jobRowCount(), rowsBefore)

        # Refused locally, before a request: a protobuf where bytes belong.
        with self.assertRaises(TypeError):
            await self.sdk.async_submitJob(
                owner=DEFAULT_OWNER,
                serializedDag="not bytes",  # type: ignore[arg-type]
                capabilityToken=wrongToken,
                appId="not-bytes",
            )

    async def test_submitWithoutStartJobLeavesTheJobUnstarted(self) -> None:
        dagBytes = self._dagBytes()

        info = await self.sdk.async_submitJob(
            owner=DEFAULT_OWNER,
            serializedDag=dagBytes,
            capabilityToken=self._mintToken(dagBytes, tokenId=uuid.uuid4()),
            appId="start-later",
        )

        self.assertIn(info.status, ("SUBMITTED", "CREATED"))
        await self._async_waitForStatus(info.jobId, "CREATED")
        self.assertEqual(self.startCalls.calls, 0)
        self.assertEqual((await self.sdk.async_getJobStatus(jobId=info.jobId)).status, "CREATED")

        # Started later, by the caller.
        job = await self.sdk.async_getJob(jobId=info.jobId)
        started = await job.async_startWhenReady(timeoutSeconds=30)
        self.assertEqual((started.jobId, started.status), (info.jobId, "STARTED"))
        self.assertEqual(self.startCalls.calls, 1)
        self.assertEqual(await self._async_debugColumns(info.jobId), (False, None))

    async def test_startJobStartsTheJobWithTheDebugHoldItIsGiven(self) -> None:
        sdk, transport = self._recordingSdkClientFor(self.injectGateway)
        cases = (
            ("no debug", {}, {"enable_debug": False}, (False, None)),
            (
                "a 30 s hold",
                {"debugHoldSeconds": 30},
                {"enable_debug": False, "debug_hold_seconds": 30},
                (True, 30),
            ),
            # enableDebug alone is shorthand for a one-hour hold (design §9.2).
            (
                "enableDebug alone",
                {"enableDebug": True},
                {"enable_debug": True, "debug_hold_seconds": 3600},
                (True, 3600),
            ),
        )
        for index, (name, debug, expectedBody, expectedColumns) in enumerate(cases):
            with self.subTest(case=name):
                dagBytes = self._dagBytes(linkName=f"link-debug-{index}")
                info = await sdk.async_submitJob(
                    owner=DEFAULT_OWNER,
                    serializedDag=dagBytes,
                    capabilityToken=self._mintToken(dagBytes, tokenId=uuid.uuid4()),
                    appId=f"debug-{index}",
                    startJob=True,
                    **debug,
                )

                self.assertEqual(info.status, "STARTED")
                (start,) = transport.sent("POST", f"/v1/jobs/{info.jobId}:start")
                self.assertEqual(json.loads(start.content), expectedBody)
                self.assertEqual(await self._async_debugColumns(info.jobId), expectedColumns)
        self.assertEqual(self.startCalls.calls, len(cases))

    async def test_startJobWhenReadyTimesOutBeforeCreatedAndRefusesACancelledJob(self) -> None:
        # With the create loop stopped the job never leaves SUBMITTED.
        await self.flowServer.async_stopCreateLoop()
        try:
            jobId = await self._async_submitUnstarted("never-created")
            # Long enough for its reads on a loaded runner; the stopped create
            # loop, not the bound, decides the outcome.
            with self.assertRaises(TimeoutError) as timedOut:
                await self.sdk.async_startJobWhenReady(jobId=jobId, timeoutSeconds=20)
            self.assertEqual(
                str(timedOut.exception),
                f"Timed out waiting for job {jobId} to reach CREATED (last_status=SUBMITTED)",
            )
            self.assertEqual(self.startCalls.calls, 0)
        finally:
            await self.flowServer.async_startCreateLoop()

        cancelledId, _ = await self._async_startedJob()
        await self._async_cancelAndWait(cancelledId)
        startsBefore = self.startCalls.calls
        with self.assertRaises(RuntimeError) as refused:
            await self.sdk.async_startJobWhenReady(jobId=cancelledId)
        self.assertTrue(
            str(refused.exception).startswith(f"Job {cancelledId} reached CANCELLED before StartJob"),
            str(refused.exception),
        )
        self.assertEqual(self.startCalls.calls, startsBefore)

    async def test_deleteRemovesATerminalJobAndRefusesAnActiveOne(self) -> None:
        jobId, _ = await self._async_startedJob()
        job = await self.sdk.async_getJob(jobId=jobId)

        with self.assertRaises(ClusterApiError) as refused:
            await job.async_delete()
        self.assertEqual(
            (refused.exception.code, refused.exception.status, refused.exception.retryable),
            ("FAILED_PRECONDITION", 409, False),
        )
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)

        await job.async_cancel(reason="sdk delete test")
        await job.async_waitForStatus(targetStatus="CANCELLED", timeoutSeconds=60)
        deleted = await self.sdk.async_deleteJob(jobId=jobId)

        self.assertEqual(deleted, DeleteResult(jobId=jobId))
        self.assertEqual(await self._async_jobRowCountFor(jobId), 0)
        with self.assertRaises(JobResolutionError):
            await self.sdk.async_getJobInfo(jobId=jobId)
        self.assertEqual(len(self._accessRecords("/v1/jobs/{job_id}:delete")), 2)

    async def test_anInjectIntoAJobNotStartedIsRetriedWithinTheReadyWait(self) -> None:
        sdk, transport = self._recordingSdkClientFor(self.injectGateway)
        appId = "ready-wait"
        jobId = await self._async_submitUnstarted(appId, client=sdk)
        await self._async_waitForStatus(jobId, "CREATED")
        path = f"/v1/apps/{appId}:inject"

        # No wait: the refusal is raised at once, after one request.
        with self.assertRaises(ClusterApiError) as refused:
            await sdk.async_injectMessage(appId=appId, payload=b"now", payloadTypeUrl=_TYPE_URL)
        self.assertEqual(
            (refused.exception.code, refused.exception.retryable), ("JOB_NOT_STARTED", True)
        )
        self.assertEqual(len(transport.sent("POST", path)), 1)

        # A wait that runs out: retried, then the same refusal.
        began = time.monotonic()
        with self.assertRaises(ClusterApiError) as refused:
            await sdk.async_injectMessage(
                appId=appId, payload=b"later", payloadTypeUrl=_TYPE_URL, readyWaitSeconds=20.0
            )
        self.assertEqual(refused.exception.code, "JOB_NOT_STARTED")
        self.assertGreaterEqual(time.monotonic() - began, 20.0)
        self.assertGreaterEqual(len(transport.sent("POST", path)), 3)
        self.assertEqual(self.opnetInject.calls, 0)

        # A wait the start lands inside: the message is accepted.
        waiting = asyncio.create_task(
            sdk.async_injectMessage(
                appId=appId, payload=b"once-started", payloadTypeUrl=_TYPE_URL, readyWaitSeconds=60
            )
        )
        await asyncio.sleep(1.0)
        self.assertFalse(waiting.done())
        await sdk.async_startJobWhenReady(jobId=jobId)
        accepted = await asyncio.wait_for(waiting, timeout=60)
        self.assertIs(accepted.accepted, True)
        self.assertEqual(self.opnetInject.calls, 1)
        (connectionId,) = {c for c, _ in self.substrateNode.enqueued}
        self.assertEqual([m.payload for m in self._messagesOn(connectionId)], [b"once-started"])

    async def test_theClientsTimeoutTravelsAsTheTimeoutHeader(self) -> None:
        bounded, boundedSent = self._recordingSdkClientFor(self.injectGateway, timeoutSeconds=60)
        unbounded, unboundedSent = self._recordingSdkClientFor(self.injectGateway)

        for client in (bounded, unbounded):
            await client.async_listJobs()
        jobId = await self._async_submitUnstarted("timeout-header", client=bounded)
        await bounded.async_startJobWhenReady(jobId=jobId)
        await bounded.async_getJobStatus(jobId=jobId)
        await unbounded.async_getJobStatus(jobId=jobId)

        # Every lifecycle request of the bounded client carried its deadline,
        # or the start budget's remainder where that was shorter; the gateway
        # served each.
        self.assertTrue(boundedSent.requests)
        for request in boundedSent.requests:
            with self.subTest(request=f"{request.method} {request.url.path}"):
                self.assertIn(_TIMEOUT_HEADER, request.headers)
                self.assertGreater(int(request.headers[_TIMEOUT_HEADER]), 0)
                self.assertLessEqual(int(request.headers[_TIMEOUT_HEADER]), 60000)
        self.assertEqual(boundedSent.sent("GET", "/v1/jobs")[0].headers[_TIMEOUT_HEADER], "60000")
        self.assertTrue(boundedSent.sent("POST", f"/v1/jobs/{jobId}:start"))
        # The unbounded client sent the cluster API's 90 s request ceiling.
        self.assertTrue(unboundedSent.requests)
        for request in unboundedSent.requests:
            self.assertEqual(request.headers[_TIMEOUT_HEADER], "90000")
        self.assertEqual(
            (await unbounded.async_getJobStatus(jobId=jobId)).status, "STARTED"
        )

    async def test_theSdkVersionHeaderReachesTheGateway(self) -> None:
        self.assertEqual(_actgraph_sdk.SDK_VERSION_HEADER, GATEWAY_SDK_VERSION_HEADER)
        # Under Bazel the distribution is not installed.
        self.assertEqual(_actgraph_sdk.SDK_VERSION, _actgraph_sdk.UNINSTALLED_SDK_VERSION)

        # A gateway whose minimum is above this SDK refuses it ...
        strict = await self._async_startGatewayRequiring("1.0.0")
        with self.assertRaises(ClusterApiError) as raised:
            await self._sdkClientFor(strict).async_listJobs()
        self.assertEqual(
            (raised.exception.code, raised.exception.status, raised.exception.retryable),
            ("UNSUPPORTED_SDK_VERSION", 400, False),
        )
        self.assertIn("1.0.0", raised.exception.message)
        # ... while it serves a request that carries no version at all, so the
        # refusal is the SDK's header, not the route.
        bare = await strict.http.get("/v1/jobs")
        self.assertEqual(bare.status_code, 200, bare.text)

        # The binary's default minimum serves the SDK as Bazel runs it.
        default = await self._async_startGatewayRequiring(DEFAULT_MIN_SDK_VERSION)
        self.assertIsInstance(await self._sdkClientFor(default).async_listJobs(), list)

        # A gateway whose minimum is exactly this SDK's version serves it.
        exact = await self._async_startGatewayRequiring(_actgraph_sdk.SDK_VERSION)
        self.assertIsInstance(await self._sdkClientFor(exact).async_listJobs(), list)


#: Every transport-failure call is bounded by this, far above the 2 s read
#: timeout under test, so a regression hangs the test for a minute, not forever.
_HANG_GUARD_SECONDS = 60.0
#: The HTTP client's timeout where a server accepts and never answers: the
#: behaviour under test, not a guard.
_READ_TIMEOUT_SECONDS = 2.0
#: A 404 with no body, what the TLS server answers once a handshake succeeds.
_NOT_FOUND_ANSWER = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"


def _certificate(
    *, subjectName: str, issuerName: str, publicKey, signingKey, isCa: bool, sans: list | None = None
) -> x509.Certificate:
    now = datetime.datetime.now(datetime.timezone.utc)
    builder = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subjectName)]))
        .issuer_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, issuerName)]))
        .public_key(publicKey)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=isCa, path_length=None), critical=True)
    )
    if sans:
        builder = builder.add_extension(x509.SubjectAlternativeName(sans), critical=False)
    return builder.sign(signingKey, hashes.SHA256())


def _pem(certificate: x509.Certificate) -> bytes:
    return certificate.public_bytes(serialization.Encoding.PEM)


def _keyPem(key) -> bytes:
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


class SdkTransportFailureTest(unittest.IsolatedAsyncioTestCase):
    """The SDK's own codes for transport failures (managed cluster API boundary
    design §14), through real `httpx` transports against real sockets: a name
    that does not resolve, a socket nobody listens on, a TLS server the
    client cannot verify, and a server that accepts and never answers. Every
    server and every refused dial is a Unix socket; nothing binds TCP.
    Nothing in the transport is stubbed."""

    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    async def asyncSetUp(self) -> None:
        self._tempDir = tempfile.TemporaryDirectory(prefix="sdk_transport_")
        self._servers: list[asyncio.AbstractServer] = []
        self._clients: list[httpx.AsyncClient] = []
        self._hungWriters: list[asyncio.StreamWriter] = []

    async def asyncTearDown(self) -> None:
        for client in self._clients:
            await client.aclose()
        for writer in self._hungWriters:
            writer.close()
        for server in self._servers:
            server.close()
            await server.wait_closed()
        self._tempDir.cleanup()

    def _httpClient(self, **kwargs) -> httpx.AsyncClient:
        client = httpx.AsyncClient(**kwargs)
        self._clients.append(client)
        return client

    async def _async_raises(self, call) -> ClusterApiError:
        with self.assertRaises(ClusterApiError) as raised:
            await asyncio.wait_for(call, _HANG_GUARD_SECONDS)
        logging.info(f"raised {type(raised.exception).__name__}: {raised.exception}")
        return raised.exception

    def _assertNotReachable(self, exc: ClusterApiError) -> None:
        self.assertNotIsInstance(exc, SyncCallOutcomeUnknownError)
        self.assertEqual(
            (exc.code, exc.retryable, exc.status, exc.request_id), ("CLUSTER_NOT_REACHABLE", False, 0, "")
        )

    async def _async_assertNotReachableForEveryCall(self, client: Client) -> None:
        # Nothing was sent: the same code on a read and on a mutation.
        for name, call in (
            ("list", lambda: client.async_listJobs()),
            ("cancel", lambda: client.async_cancelJob(jobId=str(uuid.uuid4()), reason="test")),
        ):
            with self.subTest(call=name):
                self._assertNotReachable(await self._async_raises(call()))

    async def test_aNameThatDoesNotResolveIsNotReachable(self) -> None:
        # The SDK's own HTTP client, as a caller that passes none gets it.
        client = Client("https://nonexistent.invalid")
        try:
            await self._async_assertNotReachableForEveryCall(client)
        finally:
            await client.async_close()

    async def test_aSocketNobodyListensOnIsNotReachable(self) -> None:
        # A path in the test's own directory: nothing listens there.
        socketPath = os.path.join(self._tempDir.name, "refused.sock")
        http = self._httpClient(transport=httpx.AsyncHTTPTransport(uds=socketPath))
        client = Client("http://cluster-api.test", http_client=http)
        await self._async_assertNotReachableForEveryCall(client)

    async def _async_startTlsServer(self, *, certPem: bytes, keyPem: bytes) -> str:
        """A TLS server on a Unix socket answering every request 404; its path."""
        certPath = os.path.join(self._tempDir.name, f"{uuid.uuid4().hex}.crt")
        keyPath = os.path.join(self._tempDir.name, f"{uuid.uuid4().hex}.key")
        with open(certPath, "wb") as certFile:
            certFile.write(certPem)
        with open(keyPath, "wb") as keyFile:
            keyFile.write(keyPem)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certPath, keyPath)

        async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await reader.readuntil(b"\r\n\r\n")
                writer.write(_NOT_FOUND_ANSWER)
                await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionError, ssl.SSLError):
                pass
            finally:
                writer.close()

        socketPath = os.path.join(self._tempDir.name, f"tls-{uuid.uuid4().hex[:8]}.sock")
        server = await asyncio.start_unix_server(answer, path=socketPath, ssl=context)
        self._servers.append(server)
        return socketPath

    def _tlsClient(self, *, url: str, socketPath: str, verify: ssl.SSLContext) -> Client:
        """A client dialling `socketPath` for `url`: the URL's host is the name
        the TLS handshake sends (SNI) and verifies the certificate against."""
        http = self._httpClient(transport=httpx.AsyncHTTPTransport(uds=socketPath, verify=verify))
        return Client(url, http_client=http)

    def _caPath(self, ca: x509.Certificate) -> str:
        caPath = os.path.join(self._tempDir.name, f"ca-{uuid.uuid4().hex[:8]}.crt")
        with open(caPath, "wb") as caFile:
            caFile.write(_pem(ca))
        return caPath

    @staticmethod
    def _ca(name: str) -> tuple[x509.Certificate, ec.EllipticCurvePrivateKey]:
        key = ec.generate_private_key(ec.SECP256R1())
        ca = _certificate(
            subjectName=name, issuerName=name, publicKey=key.public_key(), signingKey=key, isCa=True,
        )
        return ca, key

    async def test_aCertificateTheClientCannotVerifyIsNotReachable(self) -> None:
        ca, caKey = self._ca("transport-test-ca")
        leafKey = ec.generate_private_key(ec.SECP256R1())
        # Issued for cluster-ok.test only: cluster-other.test is another name.
        leaf = _certificate(
            subjectName="cluster-ok.test", issuerName="transport-test-ca",
            publicKey=leafKey.public_key(), signingKey=caKey, isCa=False,
            sans=[x509.DNSName("cluster-ok.test")],
        )
        socketPath = await self._async_startTlsServer(certPem=_pem(leaf), keyPem=_keyPem(leafKey))
        trusting = ssl.create_default_context(cafile=self._caPath(ca))

        # The control: trusting the CA, at the name the certificate carries,
        # the handshake succeeds and the server's 404 is the answer.
        reached = await self._async_raises(
            self._tlsClient(
                url="https://cluster-ok.test", socketPath=socketPath, verify=trusting
            ).async_listJobs()
        )
        self.assertEqual((reached.code, reached.status), ("HTTP_404", 404))

        with self.subTest(case="a certificate for another name"):
            await self._async_assertNotReachableForEveryCall(
                self._tlsClient(url="https://cluster-other.test", socketPath=socketPath, verify=trusting)
            )
        with self.subTest(case="a CA the client does not trust"):
            otherCa, _ = self._ca("transport-test-other-ca")
            trustingAnother = ssl.create_default_context(cafile=self._caPath(otherCa))
            await self._async_assertNotReachableForEveryCall(
                self._tlsClient(url="https://cluster-ok.test", socketPath=socketPath, verify=trustingAnother)
            )

    async def _async_startHungServer(self) -> str:
        """A server on a Unix socket that accepts and never answers; its path."""
        socketPath = os.path.join(self._tempDir.name, "hung.sock")

        async def hold(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            self._hungWriters.append(writer)

        server = await asyncio.start_unix_server(hold, path=socketPath)
        self._servers.append(server)
        return socketPath

    async def test_aRequestSentAndNotAnsweredIsDeadlineExceededOnAReadAndUnknownOnAChange(self) -> None:
        socketPath = await self._async_startHungServer()
        http = self._httpClient(
            transport=httpx.AsyncHTTPTransport(uds=socketPath), timeout=httpx.Timeout(_READ_TIMEOUT_SECONDS)
        )
        # Each lifecycle request is bounded by the SDK's own per-request
        # timeout, never the HTTP client's: without `timeout_seconds` that is
        # the 90 s ceiling plus the margin, past the hang guard.
        client = Client("http://cluster-api.test", http_client=http, timeout_seconds=_READ_TIMEOUT_SECONDS)

        read = await self._async_raises(client.async_listJobs())
        self.assertNotIsInstance(read, SyncCallOutcomeUnknownError)
        self.assertEqual((read.code, read.retryable, read.status), ("DEADLINE_EXCEEDED", True, 0))

        changed = await self._async_raises(client.async_cancelJob(jobId=str(uuid.uuid4()), reason="test"))
        self.assertIsInstance(changed, SyncCallOutcomeUnknownError)
        self.assertEqual((changed.code, changed.retryable, changed.status), ("OUTCOME_UNKNOWN", False, 0))


def load_tests(loader, tests, pattern):
    """This module's own tests, not those `SdkThroughTheGatewayTest` inherits."""
    del tests, pattern
    suite = unittest.TestSuite()
    for test in loader.loadTestsFromTestCase(SdkThroughTheGatewayTest):
        if test._testMethodName in vars(SdkThroughTheGatewayTest):
            suite.addTest(test)
    suite.addTests(loader.loadTestsFromTestCase(SdkTransportFailureTest))
    return suite


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
