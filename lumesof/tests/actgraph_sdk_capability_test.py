"""The SDK's `capability_token_provider` against a real `lumesof`-mode cluster API.

The gateway is `cluster_api:capability_routes_test`'s (`_GatewayTestCase`,
reused as is): the binary's own serving path under uvicorn on a UDS in
`lumesof` mode, verifying offline with its own `HttpxCtsApiClient`,
`CapabilityKeyCache` and `CachedClusterCapabilityVerifier` against the
Security Controller's test JWKS server, a grpclib server implementing Flow
Server's lifecycle RPCs behind the real `FlowAdapter`, and a stand-in for the
Kubernetes API server behind the real `KubernetesPodReader`. Tokens are minted
by `mintClusterCapabilityToken` under the key that JWKS publishes.

The SDK's `Client` is the public one, given an `httpx.AsyncClient` whose
transport is the gateway's UDS transport wrapped to keep each request it
sends (`_RecordingTransport`), so a test reads the headers that went out.
"""

from __future__ import annotations

import logging
import time
import unittest

import httpx

from lumecode.iam.job_capability_tokens.contract import CLUSTER_READ, JOBS_CANCEL, JOBS_READ
from lumecode.actgraph.runtime.v1.cluster_api.tests import (
    test_capability_routes as routes,
)
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import ORIGIN
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
import lumesof._actgraph_sdk as _actgraph_sdk_module
from lumesof.actgraph import CancelResult, Client, ClusterApiError, DeleteResult, JobInfo

_CAPABILITY_HEADER = "X-Lumesof-Capability-Token"
#: A DAG the submit's fallback answer can read its job type from.
_DAG_BYTES = dag_pb2.Dag(name="orders").SerializeToString()


def setUpModule() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )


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


class _AdvancedMonotonic:
    """The `time` module the SDK reads, with `monotonic` moved on by `advance`."""

    def __init__(self) -> None:
        self._offset = 0.0

    def advance(self, seconds: float) -> None:
        self._offset += seconds

    def monotonic(self) -> float:
        return time.monotonic() + self._offset

    def __getattr__(self, name: str):
        return getattr(time, name)


class _RecordingProvider:
    """A capability token provider: the token it was given, and each action asked for."""

    def __init__(self, token: str | None) -> None:
        self.token = token
        self.actions: list[str] = []

    async def __call__(self, action: str) -> str | None:
        self.actions.append(action)
        return self.token


class CapabilityProviderTest(routes._GatewayTestCase):
    """`lumesof` mode: the provider's token reaches every protected route."""

    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.transport = _RecordingTransport(self.gateway.socketPath)
        self.httpClient = httpx.AsyncClient(transport=self.transport, timeout=routes._WAIT_SECONDS)
        self.addAsyncCleanup(self.httpClient.aclose)

    def _client(self, provider=None) -> Client:
        return Client(ORIGIN, http_client=self.httpClient, capability_token_provider=provider)

    def _sentTokens(self) -> list[tuple[str, str | None, str | None]]:
        """(method and path, capability header, Authorization header) of each request sent."""
        return [
            (
                f"{request.method} {request.url.path}",
                request.headers.get(_CAPABILITY_HEADER),
                request.headers.get("authorization"),
            )
            for request in self.transport.requests
        ]

    async def test_withAProviderEveryProtectedCallReachesTheCluster(self) -> None:
        token = self._token(JOBS_READ, JOBS_CANCEL, CLUSTER_READ)
        provider = _RecordingProvider(token)
        client = self._client(provider)
        jobId = self.flow.jobId

        listed = await client.async_listJobs()
        status = await client.async_getJobStatus(jobId=jobId)
        await client.async_startJob(jobId=jobId)
        cancelled = await client.async_cancelJob(jobId=jobId, reason="done")
        deleted = await client.async_deleteJob(jobId=jobId)
        health = await client.async_getPodHealth()

        self.assertEqual([info.jobId for info in listed], [jobId])
        self.assertEqual(status.status, "CREATED")
        self.assertEqual(cancelled, CancelResult(jobId=jobId))
        self.assertEqual(deleted, DeleteResult(jobId=jobId))
        self.assertEqual(self.flow.calls, ["List", "GetJobStatus", "StartJob", "CancelJob", "DeleteJob"])
        self.assertEqual(
            provider.actions,
            [JOBS_READ, JOBS_READ, JOBS_CANCEL, JOBS_CANCEL, JOBS_CANCEL, CLUSTER_READ],
        )
        # The token in its own header on every request, never in `Authorization`.
        self.assertEqual(
            self._sentTokens(),
            [
                ("GET /v1/jobs", token, None),
                (f"GET /v1/jobs/{jobId}", token, None),
                (f"POST /v1/jobs/{jobId}:start", token, None),
                (f"POST /v1/jobs/{jobId}:cancel", token, None),
                (f"POST /v1/jobs/{jobId}:delete", token, None),
                ("GET /v1/podhealth", token, None),
            ],
        )
        # The route's body as it answered it: a plain `dict`, no SDK type.
        self.assertEqual(
            health, {"cluster_id": str(self.clusterId), "services": routes._EXPECTED_SERVICES}
        )
        self.assertIs(type(health), dict)

    async def test_aJobHandleSendsTheTokenOnCancelAndDelete(self) -> None:
        provider = _RecordingProvider(self._token(JOBS_READ, JOBS_CANCEL))
        client = self._client(provider)

        job = await client.async_getJob(jobId=self.flow.jobId)
        await job.async_cancel()
        await job.async_delete()

        self.assertEqual(self.flow.calls, ["List", "CancelJob", "DeleteJob"])
        self.assertEqual(provider.actions, [JOBS_READ, JOBS_CANCEL, JOBS_CANCEL])

    async def test_withoutAProviderEachProtectedCallIsTheTyped401(self) -> None:
        for label, provider in (("no provider", None), ("a provider answering None", _RecordingProvider(None))):
            client = self._client(provider)
            calls = {
                "list": client.async_listJobs(),
                "get": client.async_getJobStatus(jobId=self.flow.jobId),
                "start": client.async_startJob(jobId=self.flow.jobId),
                "cancel": client.async_cancelJob(jobId=self.flow.jobId),
                "delete": client.async_deleteJob(jobId=self.flow.jobId),
                "podhealth": client.async_getPodHealth(),
            }
            for name, call in calls.items():
                with self.subTest(case=label, route=name):
                    with self.assertRaises(ClusterApiError) as raised:
                        await call
                    self.assertEqual(raised.exception.status, 401)
                    self.assertEqual(raised.exception.code, "UNAUTHENTICATED")
                    self.assertFalse(raised.exception.retryable)
        self.assertEqual(self.flow.calls, [])
        self.assertEqual(self.kubernetes.requests, [])
        self.assertTrue(all(sent is None for _, sent, _ in self._sentTokens()))

    async def test_aTokenWithoutTheRoutesActionIsTheTyped403(self) -> None:
        client = self._client(_RecordingProvider(self._token(JOBS_READ)))

        with self.assertRaises(ClusterApiError) as raised:
            await client.async_cancelJob(jobId=self.flow.jobId)

        self.assertEqual((raised.exception.status, raised.exception.code), (403, "PERMISSION_DENIED"))
        self.assertEqual(self.flow.calls, [])

    async def test_submitSendsItsLaunchTokenAndAsksTheProviderOnlyForTheReadBack(self) -> None:
        reusable = self._token(JOBS_READ)
        provider = _RecordingProvider(reusable)
        client = self._client(provider)

        info = await client.async_submitJob(
            owner="user:someone",
            serializedDag=b"dag",
            capabilityToken="launch-token-the-gateway-only-checks-is-present",
            appId="orders",
        )

        self.assertEqual(info.jobId, self.flow.jobId)
        self.assertEqual(self.flow.calls, ["SubmitJob", "List"])
        self.assertEqual(provider.actions, [JOBS_READ])
        self.assertEqual(
            self._sentTokens(),
            [
                ("POST /v1/jobs", "launch-token-the-gateway-only-checks-is-present", None),
                ("GET /v1/jobs", reusable, None),
            ],
        )

    async def test_aProviderFailureOnSubmitsReadBackReturnsTheSubmittedJob(self) -> None:
        class _ProviderFailed(Exception):
            pass

        async def failingProvider(action: str) -> str:
            raise _ProviderFailed(f"no capability for {action}")

        with self.assertLogs("lumesof._actgraph_sdk", level="WARNING") as logs:
            info = await self._client(failingProvider).async_submitJob(
                owner="user:someone",
                serializedDag=_DAG_BYTES,
                capabilityToken="launch-token-the-gateway-only-checks-is-present",
                appId="orders",
            )

        # The job the cluster made, from the submit's own answer: never a
        # failed submit for a job that exists.
        self.assertEqual(
            info,
            JobInfo(
                jobId=self.flow.jobId,
                # The submit's answer: the gateway answers `SUBMITTED`.
                status="SUBMITTED",
                owner="user:someone",
                appId="orders",
                jobType="async",
                createdAt=None,
                updatedAt=None,
            ),
        )
        self.assertEqual(self.flow.calls, ["SubmitJob"])
        self.assertEqual(
            self._sentTokens(),
            [("POST /v1/jobs", "launch-token-the-gateway-only-checks-is-present", None)],
        )
        self.assertIn(f"Submitted job {self.flow.jobId}, but reading it back failed", logs.output[0])
        self.assertIn("_ProviderFailed", logs.output[0])

    async def test_aProviderFailureWhileSubmitStartsTheJobLeavesItNamed(self) -> None:
        class _ProviderFailed(Exception):
            pass

        actions: list[str] = []

        async def failingProvider(action: str) -> str:
            actions.append(action)
            raise _ProviderFailed(f"no capability for {action}")

        # The provider fails on every poll, so the budget (the SDK's minimum,
        # one second) runs out whatever the machine's speed: the outcome does
        # not race the clock.
        with self.assertRaises(TimeoutError) as raised:
            await self._client(failingProvider).async_submitJob(
                owner="user:someone",
                serializedDag=_DAG_BYTES,
                capabilityToken="launch-token-the-gateway-only-checks-is-present",
                appId="orders",
                startJob=True,
                startTimeoutSeconds=1.0,
            )

        self.assertEqual(raised.exception.jobId, self.flow.jobId)
        self.assertIn(self.flow.jobId, str(raised.exception))
        self.assertIsInstance(raised.exception.__cause__, _ProviderFailed)
        self.assertEqual(self.flow.calls, ["SubmitJob"])
        self.assertGreaterEqual(len(actions), 2, "the provider was not asked again on the next poll")
        self.assertEqual(set(actions), {JOBS_READ})

    async def test_aProviderFailureForTheStartLeavesACreatedJobNamedAndUnstarted(self) -> None:
        """The read-back succeeds and the stand-in reports `CREATED`, so the
        start loop reaches its `jobs.cancel` request; the provider refuses it
        every time, the budget runs out, and the job is named, never started.

        The budget ends on the SDK's clock, not the runner's: the provider
        moves that clock past the whole budget when the loop first asks for
        `jobs.cancel`. A loaded runner cannot use the budget up on the reads
        before the loop gets there; the real budget is only a bound."""

        class _ProviderFailed(Exception):
            pass

        budgetSeconds = 60.0
        clock = _AdvancedMonotonic()
        realTime = _actgraph_sdk_module.time
        _actgraph_sdk_module.time = clock
        self.addCleanup(setattr, _actgraph_sdk_module, "time", realTime)

        readToken = self._token(JOBS_READ)
        actions: list[str] = []

        async def readOnlyProvider(action: str) -> str:
            actions.append(action)
            if action == JOBS_READ:
                return readToken
            if action == JOBS_CANCEL and actions.count(JOBS_CANCEL) == 1:
                clock.advance(budgetSeconds)
            raise _ProviderFailed(f"no capability for {action}")

        with self.assertRaises(TimeoutError) as raised:
            await self._client(readOnlyProvider).async_submitJob(
                owner="user:someone",
                serializedDag=_DAG_BYTES,
                capabilityToken="launch-token-the-gateway-only-checks-is-present",
                appId="orders",
                startJob=True,
                startTimeoutSeconds=budgetSeconds,
            )

        # Without the start loop's tolerance the provider's own exception would
        # escape instead of the TimeoutError. The chained cause is not asserted:
        # the last poll can meet the deadline at the cluster first.
        self.assertEqual(raised.exception.jobId, self.flow.jobId)
        self.assertIn(JOBS_CANCEL, actions, "the start loop never asked for jobs.cancel")
        self.assertNotIn("StartJob", self.flow.calls)

    async def test_whateverTheProviderRaisesPropagatesAndNothingIsSent(self) -> None:
        class _ProviderFailed(Exception):
            pass

        async def failingProvider(action: str) -> str:
            raise _ProviderFailed(action)

        with self.assertRaises(_ProviderFailed):
            await self._client(failingProvider).async_listJobs()
        self.assertEqual(self.transport.requests, [])


if __name__ == "__main__":
    unittest.main()
