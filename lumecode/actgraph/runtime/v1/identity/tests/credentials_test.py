"""`Credentials` against a real Security Controller, over a real UNIX socket.

Nothing between the public `Credentials` and a minted Lumesof token is stubbed.
`SecurityControllerHarness` runs the real `SecurityControllerApiService` and the
real `TokenExchange` on a UDS, over the security schema's own in-memory
PostgreSQL with the generated ORM, real Ed25519 keys, real PKCS#10 CSRs, a real
`Enroller` run, real admission through a real capability token, and the real
issuance pass. The two allowed fakes are `FakeSimApi`, which enforces the
Service Identity Manager's state machine, and `FakeKubernetesApi`, which is the
only thing in this suite that can bring a projected ServiceAccount token into
existence -- a test cannot assert one into being reviewable. Every minted token
is read back with the real `verifyServiceAccessToken` against the fake SIM's
issuer anchor. The clock and the sleep are injected. There is no
`unittest.mock` here.

The properties this file exists to hold, each of which is a way the library
could be wrong while every isolated unit test still passed:

- the token file is re-read on every mint, because the kubelet rotates it in
  place. The proof is not that a second mint succeeds -- it would succeed with
  a stale token too -- but that the *server's* success record names the Pod the
  rotated token was issued for;
- the cached token is returned until the refresh point and not one second past
  it, measured against the expiry the exchange reported;
- `FAILED_PRECONDITION` is the cold-identity case and is waited out with the
  documented backoff, while `PERMISSION_DENIED` is a permanent mapping refusal
  and must not cost a single sleep. A library that collapsed the two would pass
  a happy-path suite and either hang an operator forever or fail the first Pod
  of every new identity;
- the default target is built from the names the cluster framework renders the
  Service under, which this module duplicates rather than imports so the SDK
  wheel does not carry the manifest builder;
- a projected token file that is missing, momentarily empty, or half-written
  (so not decodable as ASCII) is waited out on that same bounded backoff rather
  than raised on immediately. The kubelet populates and rotates that file on its
  own schedule, so the first read of a perfectly configured Pod can find
  nothing, or half of something.
"""

from __future__ import annotations

import datetime
import logging
import os
import tempfile
import unittest
import uuid

from grpclib import GRPCError
from grpclib.const import Cardinality, Handler, Status
from grpclib.server import Server

from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.service_identity_tokens.contract import (
    InvalidServiceTokenError,
    AudiencePolicy,
    ServiceTokenVerifierConfig,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster import namespace_posture
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_IDENTITY_AUDIENCE,
    FAKE_TOKEN_ENV,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    CONTROL_NAMESPACE,
    SecurityControllerHarness,
)
from lumecode.actgraph.runtime.v1.identity.credentials import (
    DEFAULT_CONTROL_NAMESPACE,
    IDENTITY_TOKEN_PATH_DEFAULT,
    SECURITY_CONTROLLER_API_PORT,
    SECURITY_CONTROLLER_SERVICE_NAME,
    SECURITY_CONTROLLER_TARGET_DEFAULT,
    Credentials,
    CredentialsRejected,
    CredentialsUnavailable,
)
from lumecode.actgraph.security_controller import security_controller_api_pb2
from lumecode.actgraph.security_controller.workload.certification import (
    CertificationOutcome,
)
from lumecode.actgraph.security_controller.workload.token_exchange import (
    TOKEN_EXCHANGED_EVENT,
)

logger = logging.getLogger(__name__)

_ONE_HOUR = datetime.timedelta(hours=1)
_REFRESH_MARGIN = datetime.timedelta(seconds=60)


class _CollectingHandler(logging.Handler):
    """A handler that keeps every record it is given, formatted."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.records: list[logging.LogRecord] = []
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)
        self.lines.append(f"{self.format(record)} {record.__dict__}")

    def podNamesForEvent(self, event: str) -> list[str]:
        return [
            str(record.__dict__.get("pod_name"))
            for record in self.records
            if record.__dict__.get("event") == event
        ]


class _RecordingSleep:
    """The injected sleep, which spends no time and remembers every wait."""

    def __init__(self) -> None:
        self.waits: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)


class _WritingSleep(_RecordingSleep):
    """A sleep that also lets the world change while it is "waiting".

    The kubelet populates the projected volume some time after the container
    starts. Nothing in a test can wait for that without spending real seconds,
    so the injected sleep is where it happens: on its `write_on`-th call it
    runs `write`, which projects a real ServiceAccount token from the fake API
    server and mounts it at the path the client is reading.
    """

    def __init__(self, *, write_on: int, write) -> None:
        super().__init__()
        self._writeOn = write_on
        self._write = write

    async def __call__(self, seconds: float) -> None:
        await super().__call__(seconds)
        if len(self.waits) == self._writeOn:
            self._write()


class _ScriptedSecurityController:
    """The `MintAccessToken` answer of a Security Controller whose
    `ordinary_audience` the test sets, on the real route over a real grpclib
    server. Left empty it is a Security Controller older than the field: a
    token and its expiry, nothing else. Expiry is measured on the test's clock
    so the client's refresh point is the test's to cross."""

    def __init__(self, *, clock) -> None:
        self._clock = clock
        self.ordinaryAudience = ""
        self.requests: list[security_controller_api_pb2.MintAccessTokenRequest] = []

    async def _async_mintAccessToken(self, stream) -> None:
        self.requests.append(await stream.recv_message())
        await stream.send_message(
            security_controller_api_pb2.MintAccessTokenResponse(
                token=f"scripted-sc-token-{len(self.requests)}",
                expires_at_unix=int((self._clock() + _ONE_HOUR).timestamp()),
                ordinary_audience=self.ordinaryAudience,
            )
        )

    def __mapping__(self) -> dict[str, Handler]:
        return {
            "/lumecode.lumeflow.security_controller.v1.SecurityControllerService/MintAccessToken": Handler(
                self._async_mintAccessToken,
                Cardinality.UNARY_UNARY,
                security_controller_api_pb2.MintAccessTokenRequest,
                security_controller_api_pb2.MintAccessTokenResponse,
            )
        }


class CredentialsNamesTest(unittest.TestCase):
    """The constants the default target is built from, pinned to their source.

    `credentials.py` ships inside the `lumesof-actgraph` wheel, so it cannot
    import `//lumecode/actgraph/cluster` to read a service name: that would put
    the whole manifest builder and its PyPI requirements into every SDK
    install. It duplicates four strings instead, and this is the test that
    makes the duplication safe -- a rename on the rendering side that did not
    reach the client would otherwise ship a default target pointing at a
    Service that does not exist.
    """

    def test_theDefaultTargetIsBuiltFromTheClusterFrameworksNames(self) -> None:
        self.assertEqual(
            SECURITY_CONTROLLER_SERVICE_NAME,
            namespace_posture.SECURITY_CONTROLLER_SERVICE_NAME,
        )
        self.assertEqual(
            SECURITY_CONTROLLER_API_PORT,
            namespace_posture.SECURITY_CONTROLLER_API_PORT,
        )
        # Duplicate-and-pin, the same way the three names beside it are
        # handled: `credentials.py` cannot import the cluster framework, so the
        # test reads the cluster module's constant and asserts equality.
        self.assertEqual(
            DEFAULT_CONTROL_NAMESPACE,
            namespace_posture.DEFAULT_CONTROL_NAMESPACE,
        )
        self.assertEqual(
            SECURITY_CONTROLLER_TARGET_DEFAULT,
            f"tcp://{namespace_posture.SECURITY_CONTROLLER_SERVICE_NAME}"
            f".{namespace_posture.DEFAULT_CONTROL_NAMESPACE}"
            f":{namespace_posture.SECURITY_CONTROLLER_API_PORT}",
        )

    def test_theDefaultTargetIsTheActgraphControlNamespace(self) -> None:
        """Equality with the cluster framework holds just as well when both
        sides name a namespace no cluster runs in, which is how the SDK shipped
        a target in `lumeflow` while clusters ran in `lumeflow-demo` and
        `lumeflow-local`. Every cluster's control namespace is `actgraph`, so
        the target is pinned literally."""
        self.assertEqual("actgraph", DEFAULT_CONTROL_NAMESPACE)
        self.assertEqual(
            "tcp://security-controller.actgraph:50076",
            SECURITY_CONTROLLER_TARGET_DEFAULT,
        )

    def test_theDefaultTokenPathIsTheProjectedVolumeTheClusterMounts(self) -> None:
        self.assertEqual(
            IDENTITY_TOKEN_PATH_DEFAULT,
            (
                kubernetes_identity.IDENTITY_TOKEN_MOUNT_PATH
                + kubernetes_identity.IDENTITY_TOKEN_FILE_NAME
            ),
        )

    def test_theDefaultTargetParsesAtConstruction(self) -> None:
        # A typo in the default would otherwise surface as a dial failure on
        # the first mint rather than as a startup error.
        Credentials()

    def test_anUnparseableTargetIsRejectedAtConstruction(self) -> None:
        with self.assertRaises(ValueError):
            Credentials(target="security-controller:50076")


class CredentialsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self.harness = SecurityControllerHarness()
        await self.harness.async_start()
        self.addAsyncCleanup(self.harness.async_close)

        self.tokenDir = tempfile.TemporaryDirectory(prefix="operator_identity_")
        self.addCleanup(self.tokenDir.cleanup)
        self.tokenPath = os.path.join(self.tokenDir.name, "token")
        self.sleep = _RecordingSleep()

        self.logHandler = _CollectingHandler()
        packageLogger = logging.getLogger("lumecode.actgraph.security_controller")
        packageLogger.addHandler(self.logHandler)
        packageLogger.setLevel(logging.INFO)
        self.addCleanup(packageLogger.removeHandler, self.logHandler)

    # ------------------------------------------------------------- the happy path

    async def test_theFirstCallMintsATokenForThisPodsIdentity(self) -> None:
        principal, namespace = await self.async_admitAndCertify("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")
        credentials = self.buildCredentials()

        token = await credentials.async_accessToken()

        verified = self.verify(token)
        self.assertEqual(str(verified.principal), principal)
        self.assertEqual(self.sleep.waits, [])

    async def test_theTokenIsCachedInsideTheMarginAndReMintedPastIt(self) -> None:
        _, namespace = await self.async_admitAndCertify("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")
        credentials = self.buildCredentials()

        first = await credentials.async_accessToken()
        self.assertEqual(await credentials.async_accessToken(), first)

        # One second short of the refresh point: still the same string, so a
        # graph of twenty operators makes one TokenReview and not twenty.
        self.harness.clock.advance(_ONE_HOUR - _REFRESH_MARGIN - datetime.timedelta(seconds=1))
        self.assertEqual(await credentials.async_accessToken(), first)

        # Two seconds later, past it: a new token.
        self.harness.clock.advance(datetime.timedelta(seconds=2))
        refreshed = await credentials.async_accessToken()
        self.assertNotEqual(refreshed, first)
        self.assertEqual(str(self.verify(refreshed).principal), str(self.verify(first).principal))

    async def test_aRotatedTokenFileIsPickedUpOnTheNextMint(self) -> None:
        """The kubelet rewrites the file in place; a cached copy goes stale.

        The assertion is on the *server's* record of which Pod's token it
        reviewed, not merely on the second mint succeeding -- the stale token
        is still perfectly valid in this fake, so a library that never re-read
        the file would mint successfully and be wrong.
        """
        _, namespace = await self.async_admitAndCertify("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")
        credentials = self.buildCredentials()
        await credentials.async_accessToken()

        # The rotated file: a second projected token, for a second Pod of the
        # same identity, which the exchange maps to the same principal and logs
        # by Pod name.
        self.writeProjectedToken(namespace=namespace, podName="payments-op-1")
        self.harness.clock.advance(_ONE_HOUR)
        await credentials.async_accessToken()

        self.assertEqual(
            self.logHandler.podNamesForEvent(TOKEN_EXCHANGED_EVENT),
            ["payments-op-0", "payments-op-1"],
        )

    # ---------------------------------------------------------------- audience

    async def test_theDefaultAudienceIsTheFleetAudience(self) -> None:
        # No argument sends an empty `audience`, which is what this library
        # sent before the field existed, so the token is `lumesof.dev` only.
        _, namespace = await self.async_admitAndCertify("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")

        token = await self.buildCredentials().async_accessToken()

        self.assertEqual(self.verify(token).audience, frozenset({FAKE_TOKEN_ENV.ordinaryAudience}))
        with self.assertRaises(InvalidServiceTokenError):
            self.verify(token, audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE)

    async def test_theIdentityAudienceIsSentAndCachedApartFromTheFleetOne(
        self,
    ) -> None:
        # The audience reaches the real exchange: the token comes back with
        # the identity audience in `aud` and verifies only against it. The two
        # audiences are cached apart -- a fleet token handed back for an
        # identity-audience request would be refused by oidc-grpc, and the
        # reverse by every ordinary Lumesof service.
        principal, namespace = await self.async_admitAndCertify("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")
        credentials = self.buildCredentials()

        fleet = await credentials.async_accessToken()
        federated = await credentials.async_accessToken(
            audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE
        )

        verified = self.verify(federated, audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE)
        self.assertEqual(str(verified.principal), principal)
        self.assertEqual(
            verified.audience, frozenset({FAKE_AUTHORITY_IDENTITY_AUDIENCE})
        )
        with self.assertRaises(InvalidServiceTokenError):
            self.verify(federated)
        # Each is still cached for its own audience.
        self.assertEqual(await credentials.async_accessToken(), fleet)
        self.assertEqual(
            await credentials.async_accessToken(
                audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE
            ),
            federated,
        )
        self.assertEqual(
            len(self.logHandler.podNamesForEvent(TOKEN_EXCHANGED_EVENT)), 2
        )

    async def test_theOrdinaryAudienceIsTheOneTheSecurityControllerReturns(
        self,
    ) -> None:
        # With nothing minted yet, asking for the ordinary audience mints the
        # ordinary-audience token (and caches it) to learn the value.
        _, namespace = await self.async_admitAndCertify("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")
        credentials = self.buildCredentials()

        self.assertEqual(
            await credentials.async_ordinaryAudience(),
            FAKE_TOKEN_ENV.ordinaryAudience,
        )
        token = await credentials.async_accessToken()
        self.assertEqual(
            self.verify(token).audience,
            frozenset({FAKE_TOKEN_ENV.ordinaryAudience}),
        )
        self.assertEqual(
            len(self.logHandler.podNamesForEvent(TOKEN_EXCHANGED_EVENT)), 1
        )

    async def test_theOrdinaryAudienceComesBackWithAnIdentityAudienceMint(
        self,
    ) -> None:
        # The value rides on every mint: after only an identity-audience mint
        # it is known without a second exchange.
        _, namespace = await self.async_admitAndCertify("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")
        credentials = self.buildCredentials()

        await credentials.async_accessToken(audience=FAKE_AUTHORITY_IDENTITY_AUDIENCE)

        self.assertEqual(
            await credentials.async_ordinaryAudience(),
            FAKE_TOKEN_ENV.ordinaryAudience,
        )
        self.assertEqual(
            len(self.logHandler.podNamesForEvent(TOKEN_EXCHANGED_EVENT)), 1
        )

    async def test_aSecurityControllerWithoutTheFieldIsARuntimeError(self) -> None:
        # A Security Controller older than `ordinary_audience` answers the mint
        # without it. The library refuses to guess the domain.
        controller, credentials = await self.async_startScriptedSecurityController()

        with self.assertRaisesRegex(RuntimeError, "predates ordinary_audience"):
            await credentials.async_ordinaryAudience()
        # The token itself is still usable; only the domain is unknown.
        self.assertEqual(await credentials.async_accessToken(), "scripted-sc-token-1")
        self.assertEqual(self.sleep.waits, [])
        # One mint, for the ordinary audience, and the token cached from it.
        self.assertEqual([request.audience for request in controller.requests], [""])

    async def test_anEmptyOrdinaryAudienceIsAskedAgainOnceTheTokenIsStale(
        self,
    ) -> None:
        # An empty answer is "unknown", not a value: once the Security
        # Controller is upgraded, the workload learns the domain at its next
        # mint instead of raising until it restarts.
        controller, credentials = await self.async_startScriptedSecurityController()
        with self.assertRaisesRegex(RuntimeError, "predates ordinary_audience"):
            await credentials.async_ordinaryAudience()

        controller.ordinaryAudience = FAKE_TOKEN_ENV.ordinaryAudience
        # Inside the refresh margin the cached token is still fresh, so no
        # second exchange is made and the value is still unknown.
        with self.assertRaisesRegex(RuntimeError, "predates ordinary_audience"):
            await credentials.async_ordinaryAudience()
        self.assertEqual(len(controller.requests), 1)

        self.harness.clock.advance(_ONE_HOUR - _REFRESH_MARGIN)
        self.assertEqual(
            await credentials.async_ordinaryAudience(),
            FAKE_TOKEN_ENV.ordinaryAudience,
        )
        self.assertEqual([request.audience for request in controller.requests], ["", ""])

    async def test_aKnownOrdinaryAudienceSurvivesAMintAnsweringEmpty(self) -> None:
        controller, credentials = await self.async_startScriptedSecurityController()
        controller.ordinaryAudience = FAKE_TOKEN_ENV.ordinaryAudience
        self.assertEqual(
            await credentials.async_ordinaryAudience(),
            FAKE_TOKEN_ENV.ordinaryAudience,
        )

        # A rollback to an older Security Controller answers the next mint
        # without the field; the value already learned stands.
        controller.ordinaryAudience = ""
        self.harness.clock.advance(_ONE_HOUR)
        self.assertEqual(await credentials.async_accessToken(), "scripted-sc-token-2")
        self.assertEqual(
            await credentials.async_ordinaryAudience(),
            FAKE_TOKEN_ENV.ordinaryAudience,
        )
        self.assertEqual(len(controller.requests), 2)

    async def test_aThirdAudienceIsInvalidArgumentWithoutSleeping(self) -> None:
        _, namespace = await self.async_admitAndCertify("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")

        with self.assertRaises(GRPCError) as caught:
            await self.buildCredentials().async_accessToken(audience="example.com")

        self.assertEqual(caught.exception.status, Status.INVALID_ARGUMENT)
        self.assertEqual(self.sleep.waits, [])

    # ---------------------------------------------------------------- refusals

    async def test_anIdentityWithoutACertificateIsWaitedOutThenUnavailable(
        self,
    ) -> None:
        """The first Pod of a cold identity outruns the issuance loop.

        `FAILED_PRECONDITION` is the retryable refusal of design §8.3, so it is
        waited out with doubling backoff and only then becomes a typed error.
        """
        _, namespace = await self.async_admitJobFor("payments")
        self.writeProjectedToken(namespace=namespace, podName="payments-op-0")
        credentials = self.buildCredentials()

        with self.assertRaises(CredentialsUnavailable) as caught:
            await credentials.async_accessToken()

        self.assertIn(self.harness.target(), str(caught.exception))
        self.assertEqual(self.sleep.waits, [1.0, 2.0, 4.0, 8.0, 16.0, 32.0])

    async def test_anUnknownServiceAccountIsRejectedWithoutSleeping(self) -> None:
        """A ServiceAccount that maps to no principal. Permanent, so no waiting.

        The Security Controller's own account, in the control namespace beside
        Flow Server's. It is a real ServiceAccount with a real projected token,
        and it maps to nothing at all.
        """
        self.writeProjectedToken(
            namespace=CONTROL_NAMESPACE,
            podName="security-controller-0",
            serviceAccount="security-controller",
        )
        credentials = self.buildCredentials()

        with self.assertRaises(CredentialsRejected):
            await credentials.async_accessToken()

        self.assertEqual(self.sleep.waits, [])

    async def test_aTokenFileMountedLateIsWaitedForAndThenMinted(self) -> None:
        """The projected volume is not populated the instant the container is.

        A Pod can call `async_accessToken()` before the kubelet has written
        `/var/run/lumesof/identity/token`, and the kubelet replaces the file in
        place on rotation, so a read can find nothing through no fault of the
        configuration. That is transient and belongs inside the same bounded
        backoff as a cold identity -- a client that raised on the first missing
        read would fail a correctly configured operator on a startup race.

        The file appears during the second wait, so the mint lands on the third
        attempt after exactly two doubling waits.
        """
        principal, namespace = await self.async_admitAndCertify("payments")
        self.assertFalse(os.path.exists(self.tokenPath))
        sleep = _WritingSleep(
            write_on=2,
            write=lambda: self.writeProjectedToken(
                namespace=namespace, podName="payments-op-0"
            ),
        )
        credentials = Credentials(
            token_path=self.tokenPath,
            target=self.harness.target(),
            clock=self.harness.clock,
            sleep=sleep,
        )
        self.addAsyncCleanup(credentials.async_close)

        token = await credentials.async_accessToken()

        self.assertEqual(str(self.verify(token).principal), principal)
        self.assertEqual(sleep.waits, [1.0, 2.0])

    async def test_aMissingTokenFileIsUnavailableNamingThePathNotTheFile(
        self,
    ) -> None:
        """Permanently absent: the same bounded sequence, then a typed error.

        This used to assert "no sleep", which is what an immediate raise looks
        like. A file that never appears is indistinguishable, on the first
        read, from one the kubelet is about to write, so the client cannot tell
        them apart and must spend the same budget on both; only the verdict at
        the end of it differs. The message names the path so an operator can
        fix the mount, and carries nothing from inside the file.
        """
        absentPath = os.path.join(self.tokenDir.name, "absent")
        credentials = Credentials(
            token_path=absentPath,
            target=self.harness.target(),
            clock=self.harness.clock,
            sleep=self.sleep,
        )
        self.addAsyncCleanup(credentials.async_close)

        with self.assertRaises(CredentialsUnavailable) as caught:
            await credentials.async_accessToken()

        self.assertIn(absentPath, str(caught.exception))
        self.assertEqual(self.sleep.waits, [1.0, 2.0, 4.0, 8.0, 16.0, 32.0])

    async def test_anEmptyTokenFileIsWaitedOutAndNeverQuoted(self) -> None:
        """A half-written file reads as empty; that is a race, not a verdict.

        The empty read is retried on the same budget, and the message that ends
        it names the path only -- if the client ever grew a habit of quoting
        what it read, this is the test that would catch it, since a token is
        exactly what would be quoted.
        """
        _, namespace = await self.async_admitAndCertify("payments")
        projected = self.writeProjectedToken(
            namespace=namespace, podName="payments-op-0"
        )
        with open(self.tokenPath, "w", encoding="ascii") as handle:
            handle.write("")
        credentials = self.buildCredentials()

        with self.assertRaises(CredentialsUnavailable) as caught:
            await credentials.async_accessToken()

        self.assertIn(self.tokenPath, str(caught.exception))
        self.assertNotIn(projected, str(caught.exception))
        self.assertEqual(self.sleep.waits, [1.0, 2.0, 4.0, 8.0, 16.0, 32.0])

    async def test_aNonAsciiTokenFileIsWaitedOutAndNeverQuoted(self) -> None:
        """A byte >= 0x80 in the file is a truncated read, not a crash.

        The file is decoded as ASCII, so a partially written token whose tail
        lands mid-byte raises `UnicodeDecodeError` -- a `ValueError`, not an
        `OSError`. Untyped it escapes `async_accessToken` unretried and
        unwrapped; worse, its own message quotes the offending byte, which is a
        byte of a real token, so it must not reach the raised message either.
        """
        _, namespace = await self.async_admitAndCertify("payments")
        projected = self.writeProjectedToken(
            namespace=namespace, podName="payments-op-0"
        )
        # A real projected token is base64url ASCII; this is what a truncated
        # or corrupted read of one looks like on disk.
        with open(self.tokenPath, "wb") as handle:
            handle.write(projected.encode("ascii")[:24] + b"\xc3\x28\xff")
        credentials = self.buildCredentials()

        with self.assertRaises(CredentialsUnavailable) as caught:
            await credentials.async_accessToken()

        message = str(caught.exception)
        self.assertIn(self.tokenPath, message)
        self.assertNotIn(projected, message)
        # The decode error's own text ("can't decode byte 0xc3 ...") must not
        # be carried through, directly or as a chained cause.
        self.assertNotIn("0xc3", message)
        self.assertNotIn("byte", message)
        self.assertEqual(self.sleep.waits, [1.0, 2.0, 4.0, 8.0, 16.0, 32.0])

    # -------------------------------------------------------------------- logs

    async def test_neitherTokenReachesALogRecord(self) -> None:
        _, namespace = await self.async_admitAndCertify("payments")
        projected = self.writeProjectedToken(
            namespace=namespace, podName="payments-op-0"
        )
        clientHandler = _CollectingHandler()
        clientLogger = logging.getLogger("lumecode.actgraph.runtime.v1.identity")
        clientLogger.addHandler(clientHandler)
        clientLogger.setLevel(logging.INFO)
        self.addCleanup(clientLogger.removeHandler, clientHandler)

        minted = await self.buildCredentials().async_accessToken()

        haystack = "\n".join(self.logHandler.lines + clientHandler.lines)
        for secret in (projected, minted, *minted.split(".")):
            self.assertNotIn(secret, haystack)

    # -------------------------------------------------------- fixture helpers

    def buildCredentials(self) -> Credentials:
        credentials = Credentials(
            token_path=self.tokenPath,
            target=self.harness.target(),
            clock=self.harness.clock,
            sleep=self.sleep,
        )
        self.addAsyncCleanup(credentials.async_close)
        return credentials

    def writeProjectedToken(
        self,
        *,
        namespace: str,
        podName: str,
        serviceAccount: str | None = None,
    ) -> str:
        """Project a token from the fake API server and mount it as a file.

        Written the way the real one arrives -- a file in a projected volume,
        replaced in place when the kubelet rotates it.
        """
        if serviceAccount is None:
            token = self.harness.issueOperatorProjectedToken(
                namespace=namespace, podName=podName
            )
        else:
            token = self.harness.kubernetes.issueProjectedToken(
                namespace=namespace,
                serviceAccount=serviceAccount,
                podName=podName,
                podUid=str(uuid.uuid4()),
                audiences=(kubernetes_identity.IDENTITY_TOKEN_AUDIENCE,),
            )
        with open(self.tokenPath, "w", encoding="ascii") as handle:
            handle.write(token)
        return token

    async def async_admitJobFor(self, name: str) -> tuple[str, str]:
        """Admit a job for one identity through the real admission path.

        No job id anywhere: the job does not exist when it is admitted, and the
        capability token is bound to the submission instead. This helper only
        needs an identity admitted, so it mints over a placeholder submission
        the way any submitter would over its own DAG bytes.
        """
        principal = self.harness.principal(name)
        result = await self.harness.admitter.async_admit(
            requested_principals=[principal],
            capability_token=self.harness.mintCapabilityToken(
                submission_hash=jobSubmissionHashHex(
                    serialized_dag=(
                        f"credentials-test-graph-for-{name}".encode("utf-8")
                    )
                ),
                service_principals=[principal],
            ),
        )
        self.assertEqual(len(result.identities), 1)
        self.assertTrue(result.identities[0].kubernetes_objects_ready)
        return principal, result.identities[0].namespace_name

    async def async_admitAndCertify(self, name: str) -> tuple[str, str]:
        """Admit, then run one real issuance pass so the identity is usable."""
        principal, namespace = await self.async_admitJobFor(name)
        self.assertEqual(
            await self.harness.certifier.async_certifyOnce(principal),
            CertificationOutcome.CERTIFIED,
        )
        return principal, namespace

    async def async_startScriptedSecurityController(
        self,
    ) -> tuple[_ScriptedSecurityController, Credentials]:
        """A `_ScriptedSecurityController` on a real UDS, and a `Credentials`
        pointed at it with this test's clock and sleep."""
        socketDir = tempfile.TemporaryDirectory(prefix="scripted_sc_")
        self.addCleanup(socketDir.cleanup)
        socketPath = os.path.join(socketDir.name, "sc.sock")
        controller = _ScriptedSecurityController(clock=self.harness.clock)
        server = Server([controller])
        await server.start(path=socketPath)

        async def _async_stop() -> None:
            server.close()
            await server.wait_closed()

        self.addAsyncCleanup(_async_stop)
        with open(self.tokenPath, "w", encoding="ascii") as handle:
            handle.write("projected-token")
        credentials = Credentials(
            token_path=self.tokenPath,
            target=f"unix://{socketPath}",
            refresh_margin_seconds=int(_REFRESH_MARGIN.total_seconds()),
            clock=self.harness.clock,
            sleep=self.sleep,
        )
        self.addAsyncCleanup(credentials.async_close)
        return controller, credentials

    def verify(self, token: str, *, audience: str = FAKE_TOKEN_ENV.ordinaryAudience):
        """The real verifier, anchored on the fake SIM's issuer key."""
        return verifyServiceAccessToken(
            token,
            trust_anchors=[self.harness.sim.issuerPublicKey],
            nowUnix=int(self.harness.clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=audience,
                audience_policy=(
                    AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience)
                    if audience == FAKE_TOKEN_ENV.ordinaryAudience
                    else AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience, identity=audience)
                ),
                issuer=FAKE_TOKEN_ENV.simIssuer,
            ),
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
