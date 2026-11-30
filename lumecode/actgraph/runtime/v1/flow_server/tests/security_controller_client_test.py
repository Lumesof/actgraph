"""Flow Server's Security Controller client, against a real Security Controller.

Nothing on this path is stubbed. `SecurityControllerHarness` runs the real
`SecurityControllerApiService` on a UNIX socket over the security schema's own
in-memory PostgreSQL, with the real admitter, the real store, real enrollment,
real Flow Server certification and the real token exchange behind it; the only
fakes are `FakeSimApi` and `FakeKubernetesApi`, which enforce the real state
machine and the real API-server invariants respectively. Every token here is
minted by a real minter and verified by a real verifier.

The properties this file exists to hold:

- Flow Server's bearer on the four admission RPCs is the projected
  ServiceAccount token the control-namespace manifest mounts, read from the
  file on every call, exactly as the deployed one presents it -- not a token a
  test minted for it, and not a Lumesof access token: the Security Controller
  refuses Flow Server's own Lumesof token, and this client reports that
  refusal as `CredentialsRejected`.
- A token file that cannot be read is `CredentialsUnavailable` and no RPC is
  made.
- The two refusals of `ResolveServiceAccount` stay two different exception
  types, because one is permanent and the other means "retry".
- Every way a Security Controller can go away mid-RPC arrives at the caller as
  `SecurityControllerUnavailable`, and the call is retryable afterwards. The
  two shapes that are not an `OSError` are produced here for real -- a relay
  that severs the connection with the RPC in flight, and a real grpclib server
  answering `UNAVAILABLE` the way a draining one does -- because both used to
  escape as raw grpclib exceptions into callers with no `except` for them.
- `FetchJobArtifact` carries the one client-side deadline, and its expiry is
  `SecurityControllerUnavailable` over a channel that is kept: the server was
  slow, the connection is fine.
"""

from __future__ import annotations

import asyncio
import datetime
import errno
import logging
import os
import tempfile
import time
import unittest
import uuid

from grpclib import GRPCError
from grpclib.const import Status
from grpclib.server import Server

from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.actgraph.runtime.v1.flow_server.security_controller_client import (
    FETCH_JOB_ARTIFACT_DEADLINE_SECONDS,
    FETCH_VERIFY_AND_MINT_MARGIN_SECONDS,
    SUBMIT_ADMISSION_HEADROOM_SECONDS,
    AdmissionRefused,
    AlreadyAdmitted,
    CredentialsRejected,
    CredentialsUnavailable,
    FetchedJobArtifact,
    IdentityNotAdmitted,
    IdentityNotReady,
    JobArtifactRefused,
    ProjectedServiceAccountToken,
    SecurityControllerClient,
    SecurityControllerUnavailable,
)
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    IDENTITY_SERVICE_ACCOUNT_NAME,
    RECONCILIATION_GRACE_SECONDS,
    SecurityControllerHarness,
    _ScriptedJobArtifactFetcher,
    _UnknownOutcomeApiService,
)
from lumecode.actgraph.security_controller import security_controller_api_pb2
from lumecode.actgraph.security_controller.workload.flow_server_api import (
    SecurityControllerApiService,
)
from lumecode.actgraph.security_controller.workload import job_artifact_fetch
from lumecode.actgraph.security_controller.workload.job_artifact_fetch import (
    FetchOutcome,
    FetchResult,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    OPERATION_CREATE_NETWORK_POLICY,
    OPERATION_CREATE_TOKEN_REVIEW,
)

logger = logging.getLogger(__name__)

_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=b"\x0a\x08payments")
_ONE_MINUTE = datetime.timedelta(minutes=1)
_JOB_BYTES = b"\x0a\x08payments"
_JOB_REF = {
    "lore_instance": "acme",
    "job_name": "orders",
    "manifest_digest": "sha256:" + "ab" * 32,
}
#: Far enough behind `as_of` that the Security Controller's reconciliation
#: grace window no longer spares a reference.
_PAST_THE_GRACE_WINDOW = datetime.timedelta(
    seconds=RECONCILIATION_GRACE_SECONDS + 60
)


class _CollectingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(f"{self.format(record)} {record.__dict__}")



class _SeveringRelay:
    """A byte relay in front of the Security Controller's socket.

    Real sockets on both sides and no knowledge of HTTP/2: it forwards bytes
    between the client and the Security Controller until it is armed, and the
    next thing the client sends is then dropped and both connections are torn
    down with the RPC in flight. That is what a Pod being deleted looks like
    from a client that has a stream open, and it is the only way to produce a
    genuine `StreamTerminatedError` without pretending to be one.

    The alternative -- raising `StreamTerminatedError` from a stub -- would
    assert that the client handles an exception the test constructed, which
    proves nothing about whether that exception is what a real severed
    connection produces.
    """

    def __init__(self, *, upstreamPath: str, listenPath: str) -> None:
        self._upstreamPath = upstreamPath
        self._listenPath = listenPath
        self._server: asyncio.AbstractServer | None = None
        self._armed = False
        self._connections: list[asyncio.StreamWriter] = []

    @property
    def target(self) -> str:
        return f"unix://{self._listenPath}"

    def armSeverOnNextRequest(self) -> None:
        self._armed = True

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(
            self._async_handleClient, path=self._listenPath
        )

    async def async_close(self) -> None:
        for writer in self._connections:
            self._abort(writer)
        self._connections.clear()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    @staticmethod
    def _abort(writer: asyncio.StreamWriter) -> None:
        transport = writer.transport
        if transport is not None and not transport.is_closing():
            transport.abort()

    async def _async_handleClient(self, reader, writer) -> None:
        upstreamReader, upstreamWriter = await asyncio.open_unix_connection(
            path=self._upstreamPath
        )
        self._connections.extend((writer, upstreamWriter))

        async def _async_pump(src, dst, fromClient: bool) -> None:
            while True:
                data = await src.read(65536)
                if not data:
                    break
                if fromClient and self._armed:
                    # Armed: this is the request that never arrives. Both ends
                    # are aborted rather than closed, so the client sees the
                    # connection vanish under an open stream.
                    self._armed = False
                    self._abort(upstreamWriter)
                    self._abort(writer)
                    return
                dst.write(data)
                await dst.drain()

        try:
            await asyncio.gather(
                _async_pump(reader, upstreamWriter, True),
                _async_pump(upstreamReader, writer, False),
                return_exceptions=True,
            )
        finally:
            self._abort(upstreamWriter)
            self._abort(writer)


class _DrainingApiService(SecurityControllerApiService):
    """The real service, answering `UNAVAILABLE` while it is draining.

    A subclass of the service the Security Controller actually serves, on a
    real grpclib server: when `draining` is cleared every RPC reaches the real
    implementation and the real database behind it. `UNAVAILABLE` from a server
    that is shutting down is a decision the server makes, not a transport
    failure, which is why it needs its own test -- the client sees a perfectly
    healthy channel and a status code.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.draining = True
        self.refusals = 0

    async def ResolveServiceAccount(self, stream) -> None:
        if self.draining:
            self.refusals += 1
            raise GRPCError(Status.UNAVAILABLE, "the server is shutting down")
        await super().ResolveServiceAccount(stream)


class _NewerOutcomeApiService(SecurityControllerApiService):
    """The real service, answering `AdmitJob` with an outcome number it sets.

    Stands in for a Security Controller newer than the client: the request is
    read off the real stream and the answer is the real `AdmitJobResponse`
    message, carrying an outcome this build's generated enum has no name for.
    """

    def __init__(self, *args, outcome: int, reason: str, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.outcome = outcome
        self.reason = reason
        self.requests: list = []

    async def AdmitJob(self, stream) -> None:
        self.requests.append(await stream.recv_message())
        await stream.send_message(
            security_controller_api_pb2.AdmitJobResponse(
                outcome=self.outcome, reason=self.reason
            )
        )


class _SlowFetchApiService(SecurityControllerApiService):
    """The real service, whose `FetchJobArtifact` outlasts any deadline.

    Every other RPC is the real one over the real database, so the call made
    after the deadline expires proves the channel the expired call ran on still
    works.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.fetchesStarted = 0

    async def FetchJobArtifact(self, stream) -> None:
        self.fetchesStarted += 1
        await asyncio.sleep(60)
        await super().FetchJobArtifact(stream)


class SecurityControllerClientTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self.fetcher = _ScriptedJobArtifactFetcher()
        self.harness = SecurityControllerHarness(job_artifact_fetcher=self.fetcher)
        await self.harness.async_start()
        self.addAsyncCleanup(self.harness.async_close)

        self.tokenDir = tempfile.TemporaryDirectory(prefix="flow_server_identity_")
        self.addCleanup(self.tokenDir.cleanup)
        self.tokenPath = self.harness.writeFlowServerProjectedToken(
            self.tokenDir.name
        )

        self.bearer = ProjectedServiceAccountToken(token_path=self.tokenPath)
        self.client = SecurityControllerClient(
            target=self.harness.target(), bearer=self.bearer
        )
        self.addAsyncCleanup(self.client.async_close)

        self.logHandler = _CollectingHandler()
        packageLogger = logging.getLogger("lumecode.actgraph.runtime.v1.flow_server")
        packageLogger.addHandler(self.logHandler)
        packageLogger.setLevel(logging.INFO)
        self.addCleanup(packageLogger.removeHandler, self.logHandler)

    # ------------------------------------------------------------ credentials

    async def test_theBearerIsObtainedTheWayTheDeployedFlowServerObtainsIt(
        self,
    ) -> None:
        """Flow Server is not handed a token; it presents its pod's own.

        The projected token is one the fake API server considers it issued for
        the control namespace's `flow-server` ServiceAccount, which is the one
        ServiceAccount the admission calls admit. The proof that it worked is
        that an admission RPC -- which refuses every other ServiceAccount on the
        cluster -- accepts it.
        """
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        admitted = await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[principal],
                token_id=tokenId,
            ),
        )
        self.assertEqual(
            [identity.principal for identity in admitted.identities], [principal]
        )

    async def test_theFourRpcsCarryTheProjectedTokenReadFreshPerCall(
        self,
    ) -> None:
        """Every call re-reads the file the kubelet rotates, and caches nothing.

        Before each call the file is rewritten with a newly issued token and
        the previous one is retired at the API server, as an expired token is.
        A client that kept the token it read first -- or that cached across
        calls -- is refused on the second call; each call succeeding is the
        proof it sent what the file held at that moment.
        """
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        capabilityToken = self.harness.mintCapabilityToken(
            submission_hash=_SUBMISSION_HASH,
            service_principals=[principal],
            token_id=tokenId,
        )
        with open(self.tokenPath, "r", encoding="ascii") as handle:
            current = handle.read().strip()
        reviewsBefore = self._tokenReviewCount()

        async def _async_admit():
            await self.client.async_admitJob(
                service_principals=[principal], capability_token=capabilityToken
            )

        async def _async_resolve():
            await self.client.async_resolveServiceAccount(
                capability_token_id=tokenId, service_principal=principal
            )

        async def _async_report():
            await self.client.async_reportLiveJobs(
                live_capability_token_ids=[tokenId], as_of=self.harness.clock()
            )

        async def _async_release():
            await self.client.async_releaseJob(capability_token_id=tokenId)

        for call in (_async_admit, _async_resolve, _async_report, _async_release):
            rotated = self.harness.rotateFlowServerProjectedToken(self.tokenPath)
            self.harness.kubernetes.projectedTokens[current].invalidated = True
            current = rotated
            await call()

        self.assertEqual(self._tokenReviewCount() - reviewsBefore, 4)
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=principal
            )
        )

    async def test_aLumesofAccessTokenIsRefusedOnAnAdmissionRpc(self) -> None:
        """Flow Server's own Lumesof token is not a bearer for its cluster.

        It is a genuine token for this cluster's Flow Server principal, minted
        under the certificate the Security Controller holds for it. A client
        that still exchanged its projected token and sent the result would pass
        every other admission test against a server that accepted it; this one
        pins that the server does not, and that the refusal reaches Flow Server
        as the permanent `CredentialsRejected` it branches on.
        """
        lumesofToken = await self.harness.async_flowServerBearer()

        class _LumesofTokenBearer:
            async def async_accessToken(self) -> str:
                return lumesofToken

        wrong = SecurityControllerClient(
            target=self.harness.target(), bearer=_LumesofTokenBearer()
        )
        self.addAsyncCleanup(wrong.async_close)
        with self.assertRaises(CredentialsRejected) as caught:
            await wrong.async_releaseJob(capability_token_id=uuid.uuid4())
        self.assertIn("ReleaseJob", str(caught.exception))

    async def test_anotherServiceAccountIsCredentialsRejected(self) -> None:
        """A Pod deployed under the wrong ServiceAccount is refused, permanently.

        The token is genuinely issued and genuinely reviewed; only the account
        is not the control namespace's `flow-server`.
        """
        strangerDir = tempfile.TemporaryDirectory(prefix="flow_server_stranger_")
        self.addCleanup(strangerDir.cleanup)
        strangerPath = self.harness.writeFlowServerProjectedToken(
            strangerDir.name, service_account="not-the-flow-server"
        )
        stranger = SecurityControllerClient(
            target=self.harness.target(),
            bearer=ProjectedServiceAccountToken(token_path=strangerPath),
        )
        self.addAsyncCleanup(stranger.async_close)
        with self.assertRaises(CredentialsRejected):
            await stranger.async_resolveServiceAccount(
                capability_token_id=uuid.uuid4(),
                service_principal=self.harness.principal("payments"),
            )

    async def test_anUnreadableTokenFileIsCredentialsUnavailable(self) -> None:
        """Not mounted yet, or mid-swap: ask again, and send nothing meanwhile.

        No RPC is made -- the API server is asked to review nothing -- and the
        message names the path but not a byte of any token.
        """
        os.unlink(self.tokenPath)
        reviewsBefore = self._tokenReviewCount()

        with self.assertRaises(CredentialsUnavailable) as caught:
            await self.client.async_releaseJob(capability_token_id=uuid.uuid4())
        self.assertIn(self.tokenPath, str(caught.exception))

        with open(self.tokenPath, "w", encoding="ascii") as handle:
            handle.write("  \n")
        with self.assertRaises(CredentialsUnavailable) as caught:
            await self.client.async_releaseJob(capability_token_id=uuid.uuid4())
        self.assertIn("empty", str(caught.exception))
        self.assertEqual(self._tokenReviewCount(), reviewsBefore)

        # Mounted again, and the very next call goes through.
        self.harness.rotateFlowServerProjectedToken(self.tokenPath)
        await self.client.async_releaseJob(capability_token_id=uuid.uuid4())

    def _tokenReviewCount(self) -> int:
        return self.harness.kubernetes.operationCount(OPERATION_CREATE_TOKEN_REVIEW)

    # ------------------------------------------------------------- admission

    async def test_admitJobRoundTripsTheAdmittedIdentities(self) -> None:
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        admitted = await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[principal],
                token_id=tokenId,
            ),
        )
        self.assertEqual(admitted.capability_token_id, tokenId)
        self.assertEqual(len(admitted.identities), 1)
        self.assertEqual(admitted.identities[0].principal, principal)
        self.assertEqual(
            admitted.identities[0].namespace, await self.harness.async_namespaceFor(principal)
        )
        self.assertEqual(
            admitted.identities[0].service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME
        )
        self.assertTrue(admitted.identities[0].kubernetes_objects_ready)

    async def test_aRefusalIsATypedExceptionCarryingTheOutcomeAndReason(
        self,
    ) -> None:
        """A refusal is a response on the wire and an exception here.

        The outcome is what a caller branches on and the reason is what a user
        reads, so both survive the client rather than being flattened into a
        message.
        """
        tokenId = uuid.uuid4()
        granted = self.harness.principal("payments")
        notGranted = self.harness.principal("ledger")
        with self.assertRaises(AdmissionRefused) as caught:
            await self.client.async_admitJob(
                service_principals=[notGranted],
                capability_token=self.harness.mintCapabilityToken(
                    submission_hash=_SUBMISSION_HASH,
                    service_principals=[granted],
                    token_id=tokenId,
                ),
            )
        self.assertEqual(caught.exception.outcome, "REJECTED_IDENTITY_NOT_GRANTED")
        self.assertNotEqual(caught.exception.reason, "")
        self.assertIn(notGranted, caught.exception.reason)

    async def test_anEndedIdentityIsARefusalNamingTheOutcomeAndTheCause(
        self,
    ) -> None:
        """Outcome 7 reaches Flow Server as `AdmissionRefused`, cause and all.

        The job's identity is admitted for one job and then ends -- written
        through the real store, as the Security Controller's certifier ends
        it when SIM refuses the pinned incarnation -- while that job still
        runs. The next submission naming it is refused with the outcome name
        a caller branches on and the reason a user reads, which says the
        identity was deleted or replaced and that its jobs are still running.
        """
        principal = self.harness.principal("payments")
        await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[principal],
                token_id=uuid.uuid4(),
            ),
        )
        record = await self.harness.store.async_loadIdentity(principal=principal)
        assert record is not None and record.identity_uuid is not None
        self.assertTrue(
            await self.harness.store.async_endIncarnation(
                principal=principal, identity_uuid=record.identity_uuid
            )
        )

        with self.assertRaises(AdmissionRefused) as caught:
            await self.client.async_admitJob(
                service_principals=[principal],
                capability_token=self.harness.mintCapabilityToken(
                    submission_hash=_SUBMISSION_HASH,
                    service_principals=[principal],
                    token_id=uuid.uuid4(),
                ),
            )

        self.assertEqual(caught.exception.outcome, "REJECTED_IDENTITY_ENDED")
        self.assertIn(principal, caught.exception.reason)
        self.assertIn("deleted or replaced", caught.exception.reason)
        self.assertIn("still running on this cluster", caught.exception.reason)
        self.assertIn("REJECTED_IDENTITY_ENDED", str(caught.exception))
        self.assertIn("still running on this cluster", str(caught.exception))

    async def test_anOutcomeThisClientDoesNotKnowIsStillARefusal(self) -> None:
        """An outcome number with no name here is `AdmissionRefused`, reason kept.

        A Security Controller newer than this Flow Server answers outcome 99,
        on a real grpclib server over a Unix socket. The client names it
        `OUTCOME_99` rather than raising `ValueError` out of `Outcome.Name`,
        and the server's reason reaches the caller verbatim.
        """
        unknown = 99
        self.assertNotIn(
            unknown, security_controller_api_pb2.AdmitJobResponse.Outcome.values()
        )
        reason = "refused for a reason this Flow Server was built before"
        socketDir = tempfile.TemporaryDirectory(prefix="sc_newer_")
        self.addCleanup(socketDir.cleanup)
        socketPath = os.path.join(socketDir.name, "newer.sock")
        service = _NewerOutcomeApiService(
            api=self.harness.api, outcome=unknown, reason=reason
        )
        server = Server([service])
        await server.start(path=socketPath)

        async def _async_stopServer() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_stopServer)
        client = SecurityControllerClient(
            target=f"unix://{socketPath}", bearer=self.bearer
        )
        self.addAsyncCleanup(client.async_close)
        principal = self.harness.principal("payments")

        with self.assertRaises(AdmissionRefused) as caught:
            await client.async_admitJob(
                service_principals=[principal],
                capability_token=self.harness.mintCapabilityToken(
                    submission_hash=_SUBMISSION_HASH,
                    service_principals=[principal],
                    token_id=uuid.uuid4(),
                ),
            )

        self.assertEqual(caught.exception.outcome, f"OUTCOME_{unknown}")
        self.assertEqual(caught.exception.reason, reason)
        self.assertIn(f"OUTCOME_{unknown}", str(caught.exception))
        self.assertEqual(
            [list(request.service_principals) for request in service.requests],
            [[principal]],
        )

    async def test_aSecondAdmissionOfOneTokenIsAlreadyAdmittedNotARefusal(
        self,
    ) -> None:
        """The retry path, and why it needs a type of its own.

        A `jti` admits one job. The second presentation is usually Flow Server
        asking again after a lost response, and the answer it needs is the token
        id so it can find the job the first one made. Folding this into
        `AdmissionRefused` would turn every dropped SubmitJob response into a
        permanent failure for a token that cannot be re-minted.
        """
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        token = self.harness.mintCapabilityToken(
            submission_hash=_SUBMISSION_HASH,
            service_principals=[principal],
            token_id=tokenId,
        )
        await self.client.async_admitJob(
            service_principals=[principal], capability_token=token
        )

        with self.assertRaises(AlreadyAdmitted) as caught:
            await self.client.async_admitJob(
                service_principals=[principal], capability_token=token
            )

        self.assertEqual(caught.exception.capability_token_id, tokenId)
        self.assertNotIsInstance(caught.exception, AdmissionRefused)

    async def test_resolveServiceAccountReturnsThePairAdmissionRecorded(
        self,
    ) -> None:
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[principal],
                token_id=tokenId,
            ),
        )
        resolved = await self.client.async_resolveServiceAccount(
            capability_token_id=tokenId, service_principal=principal
        )
        self.assertEqual(resolved.namespace, await self.harness.async_namespaceFor(principal))
        self.assertEqual(
            resolved.service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME
        )

    async def test_anUnadmittedIdentityIsPermanentlyRefused(self) -> None:
        tokenId = uuid.uuid4()
        admitted = self.harness.principal("payments")
        other = self.harness.principal("ledger")
        await self.client.async_admitJob(
            service_principals=[admitted],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[admitted, other],
                token_id=tokenId,
            ),
        )
        with self.assertRaises(IdentityNotAdmitted):
            await self.client.async_resolveServiceAccount(
                capability_token_id=tokenId, service_principal=other
            )

    async def test_anIdentityWhoseObjectsAreNotReadyIsRetryablyRefused(
        self,
    ) -> None:
        """`FAILED_PRECONDITION` surfaces typed, and separately from the other.

        A 403 on the NetworkPolicy leaves the identity's Kubernetes objects
        incomplete, which is exactly the state design §8.3 says `Flow Server`
        must wait through rather than fail the job over. Collapsing the two
        refusals into one exception would make a slow API server look like a
        permission failure.
        """
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        self.harness.kubernetes.queueApiError(
            OPERATION_CREATE_NETWORK_POLICY, status=403, reason="Forbidden"
        )
        admitted = await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[principal],
                token_id=tokenId,
            ),
        )
        self.assertFalse(admitted.identities[0].kubernetes_objects_ready)

        with self.assertRaises(IdentityNotReady):
            await self.client.async_resolveServiceAccount(
                capability_token_id=tokenId, service_principal=principal
            )

        # And it is genuinely temporary: the background pass completes it.
        self.assertEqual(
            await self.harness.objectManager.async_retryPendingObjects(), 1
        )
        resolved = await self.client.async_resolveServiceAccount(
            capability_token_id=tokenId, service_principal=principal
        )
        self.assertEqual(resolved.namespace, await self.harness.async_namespaceFor(principal))

    # ------------------------------------------------------------- transport

    async def _async_admitReadyIdentity(self, *, tokenId, principal) -> None:
        await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[principal],
                token_id=tokenId,
            ),
        )

    async def test_aSeveredStreamIsTypedUnavailableAndTheCallIsRetryable(
        self,
    ) -> None:
        """A connection cut with the RPC in flight, through a real relay.

        `StreamTerminatedError` is what grpclib raises when the connection goes
        away under an open stream, and it is not an `OSError`, so before the one
        translation point it escaped this client untyped: Flow Server's callers
        catch `SecurityControllerUnavailable` and nothing else, and an untyped
        escape there fails a job permanently over a Security Controller
        restart.

        The retry afterwards is half the point. The client drops the channel on
        a connection-level failure, so the next call has to dial afresh; a
        client that kept the dead channel would raise forever and the typed
        exception would be a nicer name for the same outage.
        """
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        await self._async_admitReadyIdentity(tokenId=tokenId, principal=principal)

        relayDir = tempfile.TemporaryDirectory(prefix="sc_relay_")
        self.addCleanup(relayDir.cleanup)
        relay = _SeveringRelay(
            upstreamPath=self.harness.socketPath,
            listenPath=os.path.join(relayDir.name, "relay.sock"),
        )
        await relay.async_start()
        self.addAsyncCleanup(relay.async_close)

        client = SecurityControllerClient(target=relay.target, bearer=self.bearer)
        self.addAsyncCleanup(client.async_close)

        # Through the relay first, so the failure below is a severed connection
        # rather than one that never worked.
        resolved = await client.async_resolveServiceAccount(
            capability_token_id=tokenId, service_principal=principal
        )
        self.assertEqual(resolved.namespace, await self.harness.async_namespaceFor(principal))

        relay.armSeverOnNextRequest()
        with self.assertRaises(SecurityControllerUnavailable) as caught:
            await client.async_resolveServiceAccount(
                capability_token_id=tokenId, service_principal=principal
            )
        self.assertIn("ResolveServiceAccount", str(caught.exception))

        # The relay is no longer armed, so this is the retry a caller makes.
        retried = await client.async_resolveServiceAccount(
            capability_token_id=tokenId, service_principal=principal
        )
        self.assertEqual(retried.namespace, await self.harness.async_namespaceFor(principal))

    async def test_aDrainingServerAnsweringUnavailableIsTypedAndRetryable(
        self,
    ) -> None:
        """`UNAVAILABLE` from a real server, not a severed socket.

        A Security Controller that has begun shutting down answers rather than
        disappearing, and grpclib delivers that as a `GRPCError` the client used
        to re-raise verbatim. `ResolveServiceAccount` already inspects
        `GRPCError`, so an `UNAVAILABLE` fell through its two typed refusals and
        out as a raw grpclib error -- indistinguishable, to a caller, from a
        `PERMISSION_DENIED` it must never retry.

        The same real service answers normally once draining is cleared, so the
        retry proves the channel survived the refusal: unlike a severed
        connection, this one is healthy and must not be dropped.
        """
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        await self._async_admitReadyIdentity(tokenId=tokenId, principal=principal)

        socketDir = tempfile.TemporaryDirectory(prefix="sc_draining_")
        self.addCleanup(socketDir.cleanup)
        socketPath = os.path.join(socketDir.name, "draining.sock")
        service = _DrainingApiService(api=self.harness.api)
        server = Server([service])
        await server.start(path=socketPath)

        async def _async_stopServer() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_stopServer)

        client = SecurityControllerClient(
            target=f"unix://{socketPath}", bearer=self.bearer
        )
        self.addAsyncCleanup(client.async_close)

        with self.assertRaises(SecurityControllerUnavailable) as caught:
            await client.async_resolveServiceAccount(
                capability_token_id=tokenId, service_principal=principal
            )
        self.assertIn("UNAVAILABLE", str(caught.exception))
        self.assertEqual(service.refusals, 1)

        service.draining = False
        resolved = await client.async_resolveServiceAccount(
            capability_token_id=tokenId, service_principal=principal
        )
        self.assertEqual(resolved.namespace, await self.harness.async_namespaceFor(principal))
        self.assertEqual(service.refusals, 1)

    # ------------------------------------------------------ job artifact fetch

    async def test_fetchJobArtifactReturnsTheBytesTheControllerFetched(
        self,
    ) -> None:
        """A `FETCHED` answer arrives as `FetchedJobArtifact`, bytes intact.

        The request crossed the real server: Flow Server's projected token was
        reviewed, the reference's shape checked and the capability token
        verified before the fetcher was asked, and it was asked with exactly
        the reference sent.
        """
        principal = self.harness.principal("payments")
        self.fetcher.scriptFetched(**_JOB_REF, job_bytes=_JOB_BYTES)

        fetched = await self.client.async_fetchJobArtifact(
            **_JOB_REF,
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH, service_principals=[principal]
            ),
        )

        self.assertIsInstance(fetched, FetchedJobArtifact)
        self.assertEqual(fetched.job_bytes, _JOB_BYTES)
        self.assertEqual(fetched.size_bytes, len(_JOB_BYTES))
        self.assertTrue(fetched.layer_digest.startswith("sha256:"))
        self.assertEqual(
            self.fetcher.calls,
            [(_JOB_REF["lore_instance"], _JOB_REF["job_name"], _JOB_REF["manifest_digest"])],
        )

    async def test_aFetchOutcomeOtherThanFetchedIsJobArtifactRefused(self) -> None:
        """Every other outcome is one typed refusal, carrying its name.

        `NOT_FOUND` comes from the fetcher; `REJECTED_TOKEN` from the real
        verifier, over a token signed by a key the controller never learned,
        with no fetch made.
        """
        principal = self.harness.principal("payments")
        self.fetcher.script(
            **_JOB_REF,
            result=FetchResult(
                outcome=FetchOutcome.NOT_FOUND, message="manifest: HTTP 404"
            ),
        )

        with self.assertRaises(JobArtifactRefused) as caught:
            await self.client.async_fetchJobArtifact(
                **_JOB_REF,
                capability_token=self.harness.mintCapabilityToken(
                    submission_hash=_SUBMISSION_HASH, service_principals=[principal]
                ),
            )
        self.assertEqual(caught.exception.outcome, "NOT_FOUND")
        self.assertEqual(caught.exception.message, "manifest: HTTP 404")
        self.assertEqual(len(self.fetcher.calls), 1)

        with self.assertRaises(JobArtifactRefused) as caught:
            await self.client.async_fetchJobArtifact(
                **_JOB_REF,
                capability_token=self.harness.mintCapabilityToken(
                    submission_hash=_SUBMISSION_HASH,
                    service_principals=[principal],
                    signing_key=self.harness.foreignKey,
                ),
            )
        self.assertEqual(caught.exception.outcome, "REJECTED_TOKEN")
        self.assertEqual(len(self.fetcher.calls), 1, "a rejected token fetches nothing")

    async def test_anExpiredFetchDeadlineIsUnavailableAndKeepsTheChannel(
        self,
    ) -> None:
        """The client's own deadline on `FetchJobArtifact`, and its aftermath.

        grpclib raises an expired client deadline as `asyncio.TimeoutError`,
        an `OSError` subclass, so a client that only had the `OSError` arm
        would close a perfectly healthy channel over a slow server. The call
        must end at the deadline as `SecurityControllerUnavailable`, and the
        next call must run on the same channel. The outer one-second bound is
        what turns a missing deadline into a failure instead of a hang.
        """
        principal = self.harness.principal("payments")
        socketDir = tempfile.TemporaryDirectory(prefix="sc_slow_")
        self.addCleanup(socketDir.cleanup)
        socketPath = os.path.join(socketDir.name, "slow.sock")
        service = _SlowFetchApiService(api=self.harness.api)
        server = Server([service])
        await server.start(path=socketPath)

        async def _async_stopServer() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_stopServer)

        client = SecurityControllerClient(
            target=f"unix://{socketPath}",
            bearer=self.bearer,
            fetch_job_artifact_deadline_seconds=0.2,
        )
        self.addAsyncCleanup(client.async_close)

        started = time.monotonic()
        with self.assertRaises(SecurityControllerUnavailable) as caught:
            await asyncio.wait_for(
                client.async_fetchJobArtifact(
                    **_JOB_REF,
                    capability_token=self.harness.mintCapabilityToken(
                        submission_hash=_SUBMISSION_HASH,
                        service_principals=[principal],
                    ),
                ),
                timeout=1.0,
            )
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertIn("deadline", str(caught.exception))
        self.assertEqual(
            caught.exception.reason, SecurityControllerUnavailable.DEADLINE
        )
        self.assertEqual(service.fetchesStarted, 1)
        self.assertEqual(self.fetcher.calls, [], "the slow server never fetched")
        channel = client._channel
        self.assertIsNotNone(channel, "an expired deadline must not drop the channel")

        admitted = await client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH, service_principals=[principal]
            ),
        )
        self.assertEqual(admitted.identities[0].principal, principal)
        self.assertIs(client._channel, channel)

    async def test_anOutcomeNumberTheClientCannotNameIsARefusalNotACrash(
        self,
    ) -> None:
        """Outcome 99 over a real wire is `JobArtifactRefused("UNKNOWN_99")`.

        `Outcome.Name(99)` raises `ValueError`; left unguarded that escapes as
        an internal error instead of the refusal Flow Server maps to
        `UNAVAILABLE`.
        """
        socketDir = tempfile.TemporaryDirectory(prefix="sc_unknown_")
        self.addCleanup(socketDir.cleanup)
        socketPath = os.path.join(socketDir.name, "unknown.sock")
        server = Server([_UnknownOutcomeApiService(api=self.harness.api)])
        await server.start(path=socketPath)

        async def _async_stopServer() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_stopServer)
        client = SecurityControllerClient(
            target=f"unix://{socketPath}", bearer=self.bearer
        )
        self.addAsyncCleanup(client.async_close)

        with self.assertRaises(JobArtifactRefused) as caught:
            await client.async_fetchJobArtifact(**_JOB_REF, capability_token="t")
        self.assertEqual(caught.exception.outcome, "UNKNOWN_99")
        self.assertEqual(caught.exception.message, "a newer refusal")

    def test_theFetchDeadlinesFitUnderTheSubmitBound(self) -> None:
        """A reference submit, fetch plus admission, fits inside the submit bound.

        The Security Controller's whole-fetch bound plus its verification and
        mint margin sits inside Flow Server's deadline on `FetchJobArtifact`,
        and that deadline plus the admission headroom inside the submitter's
        bound (Security Controller design section 8.3, "Deadlines").
        """
        # 80.0 is lumectl's submit bound (`START_REQUEST_TIMEOUT_SECONDS`,
        # `lumectl/jobs/shared.py`; LUMECTL_DESIGN "Jobs"), under the edge's
        # ~100 s origin limit. It is a literal here because Flow Server must not
        # depend on lumectl.
        lumectlSubmitBoundSeconds = 80.0
        self.assertLessEqual(
            FETCH_JOB_ARTIFACT_DEADLINE_SECONDS + SUBMIT_ADMISSION_HEADROOM_SECONDS,
            lumectlSubmitBoundSeconds,
        )
        self.assertLessEqual(
            job_artifact_fetch.DEFAULT_FETCH_DEADLINE_SECONDS
            + FETCH_VERIFY_AND_MINT_MARGIN_SECONDS,
            FETCH_JOB_ARTIFACT_DEADLINE_SECONDS,
        )

    async def test_aKernelTimeoutOnADeadlineCallDropsTheChannel(self) -> None:
        """`ETIMEDOUT` from the socket is a transport failure, deadline or not.

        It is the same `TimeoutError` type grpclib raises for its deadline, but
        with an `errno`, and it means the connection is bad. Keeping the
        channel would make every later call fail on that dead socket, so it is
        dropped, exactly as for any other `OSError`. The call is stubbed at the
        one seam the client translates through, `_async_invoke`, because a
        kernel `ETIMEDOUT` cannot be produced on demand over a UNIX socket.
        """
        principal = self.harness.principal("payments")
        await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH, service_principals=[principal]
            ),
        )
        self.assertIsNotNone(self.client._channel)

        async def _async_perform():
            raise TimeoutError(errno.ETIMEDOUT, "x")

        with self.assertRaises(SecurityControllerUnavailable) as caught:
            await self.client._async_invoke(
                "FetchJobArtifact", _async_perform, timeout=55.0
            )
        self.assertIsNone(self.client._channel, "a kernel timeout must drop the channel")
        self.assertEqual(
            caught.exception.reason, SecurityControllerUnavailable.UNREACHABLE
        )

    # -------------------------------------------------- release and reconcile

    async def test_releaseJobDropsTheReferenceInTheStore(self) -> None:
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[principal],
                token_id=tokenId,
            ),
        )
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=principal
            )
        )

        await self.client.async_releaseJob(capability_token_id=tokenId)

        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=principal
            )
        )
        # Idempotent: a job that ends twice, or a restart that releases again.
        await self.client.async_releaseJob(capability_token_id=tokenId)

    async def test_reportLiveJobsReleasesOnlyWhatIsAbsentFromTheSet(self) -> None:
        staleTokenId = uuid.uuid4()
        liveTokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        for tokenId in (staleTokenId, liveTokenId):
            await self.client.async_admitJob(
                service_principals=[principal],
                capability_token=self.harness.mintCapabilityToken(
                    submission_hash=_SUBMISSION_HASH,
                    service_principals=[principal],
                    token_id=tokenId,
                ),
            )
        # The stamp is written by the database with its own now(), so it is read
        # back rather than assumed to agree with the injected clock.
        asOf = await self._async_referenceCreatedAt(capability_token_id=liveTokenId)

        # Past the reconciliation grace window: inside it nothing is released
        # at all, which is that window's own test rather than this one.
        released = await self.client.async_reportLiveJobs(
            live_capability_token_ids=[liveTokenId],
            as_of=asOf + _PAST_THE_GRACE_WINDOW,
        )

        self.assertEqual(released, [staleTokenId])
        self.assertFalse(
            await self.harness.async_hasReference(
                capability_token_id=staleTokenId, principal=principal
            )
        )
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=liveTokenId, principal=principal
            )
        )

    async def test_reportLiveJobsSparesAJobAdmittedAfterTheStamp(self) -> None:
        """The stamp is the whole safety argument, so it is tested as such."""
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=_SUBMISSION_HASH,
                service_principals=[principal],
                token_id=tokenId,
            ),
        )
        asOf = await self._async_referenceCreatedAt(capability_token_id=tokenId)

        released = await self.client.async_reportLiveJobs(
            live_capability_token_ids=[], as_of=asOf - _ONE_MINUTE
        )

        self.assertEqual(released, [])
        self.assertTrue(
            await self.harness.async_hasReference(
                capability_token_id=tokenId, principal=principal
            )
        )

    # ------------------------------------------------------------------- logs

    async def test_noTokenOfAnyKindReachesALogRecord(self) -> None:
        tokenId = uuid.uuid4()
        principal = self.harness.principal("payments")
        capabilityToken = self.harness.mintCapabilityToken(
            submission_hash=_SUBMISSION_HASH,
            service_principals=[principal],
            token_id=tokenId,
        )
        await self.client.async_admitJob(
            service_principals=[principal],
            capability_token=capabilityToken,
        )
        # The fetch carries the same capability token, and both of its answers
        # are logged on the Flow Server side of the wire.
        self.fetcher.scriptFetched(**_JOB_REF, job_bytes=_JOB_BYTES)
        await self.client.async_fetchJobArtifact(
            **_JOB_REF, capability_token=capabilityToken
        )
        refusedRef = dict(_JOB_REF, job_name="missing")
        self.fetcher.script(
            **refusedRef,
            result=FetchResult(outcome=FetchOutcome.NOT_FOUND, message="HTTP 404"),
        )
        with self.assertRaises(JobArtifactRefused):
            await self.client.async_fetchJobArtifact(
                **refusedRef, capability_token=capabilityToken
            )
        with open(self.tokenPath, "r", encoding="ascii") as handle:
            projectedToken = handle.read().strip()

        haystack = "\n".join(self.logHandler.lines)
        for secret in (
            capabilityToken,
            projectedToken,
            *capabilityToken.split("."),
            *projectedToken.split("."),
        ):
            self.assertNotIn(secret, haystack)

    async def _async_referenceCreatedAt(
        self, *, capability_token_id: uuid.UUID
    ) -> datetime.datetime:
        from sqlalchemy import select

        from lumecode.crdb.schemas.security_controller.db_orm_models import (
            TabTokenIdentityReferences,
        )

        async with self.harness.sessionMaker() as session:
            createdAt = (
                await session.execute(
                    select(TabTokenIdentityReferences.created_at).where(
                        TabTokenIdentityReferences.token_id == capability_token_id
                    )
                )
            ).scalar_one()
        if createdAt.tzinfo is None:
            createdAt = createdAt.replace(tzinfo=datetime.timezone.utc)
        return createdAt


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
