"""`SyncJobClient.async_call` against the real gateway and a real synchronous job.

The fixtures are the gateway's own sync integration suite
(`SyncInvokeThroughTheGatewayTest` in `cluster_api/tests/test_sync_integration.py`),
as its tests use them: one synchronous even-odd job under
`StandaloneGraphTestDriver` -- the flow schema's in-memory PostgreSQL, a real
Flow Server, a real braft substrate, a real sidecar per operator and the two
real operator classes in this process -- and the gateway's own app under
uvicorn on a UDS, whose sessions are real `OpNetSubstrateSyncClient`s. Only
the operator containers are replaced (`InProcessOperatorDockerApi`).

The SDK's public `Client` reaches that gateway through an `httpx.AsyncClient`
on its UDS: each call is one HTTP request, and the SDK holds no substrate
session of its own.

`load_tests` keeps the inherited suite out of this target.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import unittest

import httpx

from lumecode.actgraph.runtime.v1.cluster_api.tests import (
    test_sync_integration as sync_integration,
)
from lumecode.actgraph.runtime.v1.cluster_api.idempotency import deriveJobPin
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import ORIGIN
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumesof.actgraph import (
    Client,
    ClusterApiError,
    SyncCallOutcomeUnknownError,
    SyncJobClient,
)

_NUMBER_TYPE_URL = f"type.googleapis.com/{even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name}"
_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
_INVOKE_ROUTE = "/v1/apps/{app_id}:invoke"


def setUpModule() -> None:
    sync_integration.setUpModule()


def tearDownModule() -> None:
    sync_integration.tearDownModule()


def _number(value: int) -> bytes:
    return even_odd_operator_pb2.NumberMessage(number=value).SerializeToString()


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


class SdkInvokeThroughTheGatewayTest(sync_integration.SyncInvokeThroughTheGatewayTest):
    def _invokeRecords(self) -> list[logging.LogRecord]:
        return [
            r
            for r in self.logs.records
            if r.name == _ACCESS_LOGGER and getattr(r, "route", None) == _INVOKE_ROUTE
        ]

    async def test_syncJobClientCallsTheJobByAppIdAndReturnsTheReplyBytes(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            factory = sync_integration._CountingSessionFactory()
            # A small body limit, so a body over it is cheap to send.
            gateway = await run.async_startGateway(factory, max_request_body_bytes=64 * 1024)
            transport = _RecordingTransport(gateway.socketPath)
            http = httpx.AsyncClient(transport=transport)
            sdk = Client(ORIGIN, http_client=http)
            try:
                job = await sdk.async_getJob(jobId=run.jobId)
                self.assertEqual((job.type(), job.appId()), ("sync", run.appId))
                client = job.client()
                self.assertIsInstance(client, SyncJobClient)

                for number in (7, 8):
                    reply = await client.async_call(
                        payload=_number(number), payloadTypeUrl=_NUMBER_TYPE_URL, timeoutMs=20_000
                    )
                    # The reply's payload bytes, as the pre-gateway SDK returned them.
                    self.assertIsInstance(reply, bytes)
                    verdict = even_odd_operator_pb2.VerdictMessage.FromString(reply)
                    self.assertEqual((verdict.number, verdict.verdict), (number, "pass"))
                self.assertEqual(run.gates.seen, [7, 8])
                # Keyed by the app id, never the job id, with the call's own
                # arguments as the body.
                invokes = [r for r in transport.requests if r.method == "POST"]
                self.assertEqual(
                    [r.url.path for r in invokes], [f"/v1/apps/{run.appId}:invoke"] * 2
                )
                self.assertNotIn(str(run.jobId), invokes[0].url.path)
                self.assertEqual(
                    json.loads(invokes[0].content),
                    {
                        "payload_base64": "CAc=",
                        "payload_type_url": _NUMBER_TYPE_URL,
                        "payload_serialization_format": "PROTO",
                        "timeout_ms": 20_000,
                    },
                )

                # An absolute deadline travels as the time left to it, never
                # as itself (boundary design §9).
                deadline = int(time.time() * 1000) + 20_000
                reply = await client.async_call(
                    payload=_number(9),
                    payloadTypeUrl=_NUMBER_TYPE_URL,
                    deadlineTsUnixMs=deadline,
                    timeoutMs=30_000,
                )
                self.assertEqual(
                    even_odd_operator_pb2.VerdictMessage.FromString(reply).number, 9
                )
                sent = json.loads(transport.requests[-1].content)
                self.assertNotIn("deadline_unix_ms", sent)
                self.assertGreater(sent["timeout_ms"], 0)
                self.assertLessEqual(sent["timeout_ms"], 20_000)
                # Each call was one request through the gateway's invoke route,
                # over the gateway's one session for the job.
                self.assertEqual(len(self._invokeRecords()), 3)
                self.assertEqual(factory.calls, 1)

                # A call the job does not answer in time: the gateway cannot
                # tell whether it ran, and the SDK says exactly that.
                # The gate holds the call, so the timeout only has to outlast reaching it.
                run.gates.hold(901)
                with self.assertRaises(SyncCallOutcomeUnknownError) as raised:
                    await client.async_call(
                        payload=_number(901), payloadTypeUrl=_NUMBER_TYPE_URL, timeoutMs=20_000
                    )
                unknown = raised.exception
                self.assertEqual(
                    (unknown.code, unknown.status, unknown.retryable),
                    ("OUTCOME_UNKNOWN", 504, False),
                )
                self.assertEqual(unknown.request_id, self._invokeRecords()[-1].request_id)
                self.assertIn(901, run.gates.seen)
                run.gates.release(901)

                # A request the gateway refuses before sending anything is a
                # plain refusal, not an unknown outcome: here a body over the
                # gateway's request body limit.
                seenBefore = list(run.gates.seen)
                with self.assertRaises(ClusterApiError) as raised:
                    await client.async_call(
                        payload=b"\x00" * (64 * 1024),
                        payloadTypeUrl=_NUMBER_TYPE_URL,
                        timeoutMs=20_000,
                    )
                self.assertNotIsInstance(raised.exception, SyncCallOutcomeUnknownError)
                self.assertEqual(
                    (raised.exception.code, raised.exception.status), ("PAYLOAD_TOO_LARGE", 413)
                )
                self.assertEqual(run.gates.seen, seenBefore)
            finally:
                await sdk.async_close()
                await http.aclose()

        await self._async_runScenario(async_scenario)


    async def test_aCallRepeatedWithItsIdempotencyKeyReturnsTheFirstCallsReply(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())
            transport = _RecordingTransport(gateway.socketPath)
            http = httpx.AsyncClient(transport=transport)
            sdk = Client(ORIGIN, http_client=http)
            try:
                client = (await sdk.async_getJob(jobId=run.jobId)).syncClient()

                # The SDK fixes a keyed call's deadline at the first attempt;
                # no later than this.
                firstDeadline = int(time.time() * 1000) + 20_000
                reply = await client.async_call(
                    payload=_number(11),
                    payloadTypeUrl=_NUMBER_TYPE_URL,
                    deadlineTsUnixMs=firstDeadline,
                    idempotencyKey="order-11",
                )
                verdict = even_odd_operator_pb2.VerdictMessage.FromString(reply)
                self.assertEqual((verdict.number, verdict.verdict), (11, "pass"))

                # The same key once the call has finished, resent as a caller
                # would after an unknown outcome, with the first call's
                # deadline: the stored reply, and the job does not run it again.
                repeated = await client.async_call(
                    payload=_number(11),
                    payloadTypeUrl=_NUMBER_TYPE_URL,
                    deadlineTsUnixMs=firstDeadline,
                    idempotencyKey="order-11",
                )
                self.assertEqual(repeated, reply)
                self.assertEqual(run.gates.seen, [11])

                # Another key is another call.
                other = await client.async_call(
                    payload=_number(11),
                    payloadTypeUrl=_NUMBER_TYPE_URL,
                    timeoutMs=20_000,
                    idempotencyKey="order-11-b",
                )
                self.assertEqual(even_odd_operator_pb2.VerdictMessage.FromString(other).number, 11)
                self.assertEqual(run.gates.seen, [11, 11])
                sent = [
                    json.loads(r.content).get("idempotency_key")
                    for r in transport.requests
                    if r.method == "POST"
                ]
                self.assertEqual(sent, ["order-11", "order-11", "order-11-b"])
                self.assertEqual(len(self._invokeRecords()), 3)
            finally:
                await sdk.async_close()
                await http.aclose()

        await self._async_runScenario(async_scenario)

    async def test_aKeyedReplyTooLargeToRetainRaisesItsReason(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())
            http = httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=gateway.socketPath))
            sdk = Client(ORIGIN, http_client=http)
            run.gates.largeReplies.add(13)
            try:
                client = (await sdk.async_getJob(jobId=run.jobId)).syncClient()
                deadline = int(time.time() * 1000) + 60_000
                # The call ran; its reply is too large to retain for the key,
                # so the first call and the repeat raise the same refusal.
                for _ in range(2):
                    with self.assertRaises(ClusterApiError) as raised:
                        await client.async_call(
                            payload=_number(13),
                            payloadTypeUrl=_NUMBER_TYPE_URL,
                            deadlineTsUnixMs=deadline,
                            idempotencyKey="order-13",
                        )
                    refused = raised.exception
                    self.assertNotIsInstance(refused, SyncCallOutcomeUnknownError)
                    self.assertEqual(
                        (refused.code, refused.status, refused.retryable, refused.reason),
                        ("FAILED_PRECONDITION", 400, False, "IDEMPOTENT_REPLY_TOO_LARGE"),
                    )
                    self.assertEqual(
                        refused.message,
                        "performed; its reply is too large to retain for an idempotent call",
                    )
                self.assertEqual(run.gates.seen, [13])
                # A refusal without a reason reads as empty.
                with self.assertRaises(ClusterApiError) as raised:
                    await client.async_call(
                        payload=_number(15),
                        payloadTypeUrl=_NUMBER_TYPE_URL,
                        deadlineTsUnixMs=int(time.time() * 1000) - 1000,
                        idempotencyKey="order-15",
                    )
                self.assertEqual(
                    (raised.exception.code, raised.exception.retryable, raised.exception.reason),
                    ("DEADLINE_EXCEEDED", False, ""),
                )
            finally:
                await sdk.async_close()
                await http.aclose()

        await self._async_runScenario(async_scenario)


    async def test_aKeyedCallStillRunningAtTheCeilingIsResentAndReturnsTheReply(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            # The real gateway with a ceiling shorter than 90 s, so the test
            # does not wait it out; the gate holds the call at the sorter.
            gateway = await run.async_startGateway(
                sync_integration._CountingSessionFactory(),
                requestHoldSeconds=sync_integration._SHORT_CEILING_SECONDS,
            )
            transport = _RecordingTransport(gateway.socketPath)
            http = httpx.AsyncClient(transport=transport)
            sdk = Client(ORIGIN, http_client=http)
            try:
                client = (await sdk.async_getJob(jobId=run.jobId)).syncClient()
                warm = await client.async_call(
                    payload=_number(30), payloadTypeUrl=_NUMBER_TYPE_URL, timeoutMs=20_000
                )
                self.assertEqual(even_odd_operator_pb2.VerdictMessage.FromString(warm).number, 30)

                run.gates.hold(31)
                calling = asyncio.create_task(
                    client.async_call(
                        payload=_number(31),
                        payloadTypeUrl=_NUMBER_TYPE_URL,
                        timeoutMs=300_000,
                        idempotencyKey="order-31",
                    )
                )

                def keyedPosts() -> list[dict]:
                    return [
                        json.loads(r.content)
                        for r in transport.requests
                        if r.method == "POST" and r.url.path.endswith(":invoke")
                    ][1:]

                # The gateway answered the first request 202 at its ceiling,
                # and the SDK resent the key at once.
                await self._async_waitFor(
                    lambda: len(keyedPosts()) >= 2,
                    timeoutSeconds=sync_integration._HANG_GUARD_SECONDS,
                )
                self.assertFalse(calling.done())
                run.gates.release(31)
                reply = await asyncio.wait_for(
                    calling, timeout=sync_integration._HANG_GUARD_SECONDS
                )
                self.assertEqual(even_odd_operator_pb2.VerdictMessage.FromString(reply).number, 31)
                sent = keyedPosts()
                self.assertEqual({body["idempotency_key"] for body in sent}, {"order-31"})
                self.assertLess(sent[1]["timeout_ms"], sent[0]["timeout_ms"])
                # The gateway's 202 carried the job's opaque pin; every resend
                # carried it back.
                self.assertNotIn("expected_job_pin", sent[0])
                self.assertEqual(
                    {body.get("expected_job_pin") for body in sent[1:]},
                    {
                        deriveJobPin(
                            clusterId=str(run.runContext.clusterId), jobId=str(run.jobId)
                        )
                    },
                )
                statuses = [
                    getattr(r, "status", None)
                    for r in self._invokeRecords()
                    if getattr(r, "error_code", None) == "CALL_IN_PROGRESS"
                ]
                self.assertTrue(statuses)
                self.assertEqual(set(statuses), {202})

                # Without a key, a timeout past the ceiling is refused before
                # anything is sent.
                postsBefore = len(transport.requests)
                with self.assertRaises(ValueError):
                    await client.async_call(
                        payload=_number(33), payloadTypeUrl=_NUMBER_TYPE_URL, timeoutMs=90_001
                    )
                self.assertEqual(len(transport.requests), postsBefore)
                self.assertNotIn(33, run.gates.seen)
            finally:
                await sdk.async_close()
                await http.aclose()

        await self._async_runScenario(async_scenario)


def load_tests(loader, tests, pattern):
    """This class's own tests, not those it inherits."""
    del tests, pattern
    suite = unittest.TestSuite()
    for test in loader.loadTestsFromTestCase(SdkInvokeThroughTheGatewayTest):
        if test._testMethodName in vars(SdkInvokeThroughTheGatewayTest):
            suite.addTest(test)
    return suite


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
