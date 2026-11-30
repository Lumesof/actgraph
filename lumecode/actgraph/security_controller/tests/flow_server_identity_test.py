"""Tests for `FlowServerIdentityManager` against a real database and the fake.

Every test starts by enrolling the Security Controller for real through
`Enroller`, because the credential Flow Server certification presents is the
Security Controller's own operational token: without a genuine key and a
genuine certificate there is nothing to authenticate the certify call with.
From there everything on the path is real -- the security schema's own
in-memory PostgreSQL reached over a UNIX domain socket, the generated ORM,
`SecurityStore`, real Ed25519 key generation, real PKCS#10 CSRs, real AES-GCM
wrapping, and the real `ServiceIdentityTokenMinter`. `FakeSimApi` verifies the
bearer token exactly as the real frontend would -- signature, issuer, audience,
expiry and subject -- so a certification authenticated with the wrong key or
the wrong principal is rejected here rather than passing a test the real
backend would fail.

Three things are injected, and all three are genuinely external: the Service
Identity Manager (the fake, or a thin `SimApi` that delegates to it), the
clock, and `sleep`. There is no `unittest.mock` here.
"""

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import hashlib
import logging
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid

from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import ed25519
from python.runfiles import Runfiles
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.logging import lumesof_logging
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabSecurityControllerIdentity,
)
from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    CertifyInfrastructureKeyRequest,
    IssuedCertificate,
    KeyAlreadyCertified,
    NotEnrolled,
    SimApiError,
    TransientSimApiError,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import (
    AudiencePolicy,
    ServiceTokenVerifierConfig,
    parseServicePrincipal,
)
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_IDENTITY_AUDIENCE,
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
    FAKE_TOKEN_ENV,
)
from lumecode.actgraph.security_controller import flow_server_identity
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
    certificateMatchesKey,
    flowServerPrincipal,
    generateOperationalKey,
    imagePullerPrincipal,
    securityControllerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import SecurityStore
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentConfig,
    EnrollmentOutcome,
    Enroller,
)
from lumecode.actgraph.security_controller.flow_server_identity import (
    FlowServerIdentityConfig,
    FlowServerIdentityManager,
    FlowServerIntegrityError,
    ImagePullerNotCertified,
    InfrastructureOutcome,
    infrastructureIdempotencyKey,
)
from lumecode.actgraph.security_controller.health_report import (
    ServiceIdentityTokenMinter,
)

logger = logging.getLogger(__name__)

_START = datetime.datetime(2026, 9, 6, 12, 0, 0, tzinfo=datetime.timezone.utc)
_CERTIFICATE_LIFETIME = datetime.timedelta(hours=72)
_BEFORE_MIDPOINT = datetime.timedelta(hours=35)
_MIDPOINT = datetime.timedelta(hours=36)
_PAST_EXPIRY = datetime.timedelta(hours=73)


class _MutableClock:
    """A clock a test moves by hand."""

    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, delta: datetime.timedelta) -> None:
        self.now = self.now + delta


class _ProcessKilled(Exception):
    """Stands in for the pod being killed before the certify call is sent."""


class _StopTheLoop(Exception):
    """Ends a `async_runForever` that is deliberately designed not to end."""


class _RecordingSleep:
    """An injected `sleep` that records what it was asked to wait for."""

    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


class _EventCapturingHandler(logging.Handler):
    """Keeps every record the package logs, for the no-secrets assertion."""

    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def eventNames(self) -> list[str]:
        return [
            str(record.__dict__.get(lumesof_logging.EVENT, ""))
            for record in list(self.records)
        ]

    def recordForEvent(self, event: str) -> logging.LogRecord | None:
        for record in list(self.records):
            if record.__dict__.get(lumesof_logging.EVENT) == event:
                return record
        return None


class _CrashingCertifySimApi:
    """A `SimApi` whose first certification kills the process before it is sent."""

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.attempts = 0

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        if self.attempts == 1:
            raise _ProcessKilled("the pod was killed before the request was sent")
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )


class _FlakyCertifySimApi:
    """A `SimApi` that fails transiently, then delegates, then goes NotEnrolled.

    One class rather than three because the run-loop test needs a single fake
    to walk the whole outcome sequence in order.
    """

    def __init__(
        self,
        *,
        delegate: FakeSimApi,
        transient_failures: int = 0,
        not_enrolled_after: int | None = None,
    ) -> None:
        self._delegate = delegate
        self._remainingFailures = transient_failures
        self._notEnrolledAfter = not_enrolled_after
        self.attempts = 0
        self.requests: list[CertifyInfrastructureKeyRequest] = []

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        self.requests.append(request)
        if self._remainingFailures > 0:
            self._remainingFailures -= 1
            raise TransientSimApiError("the frontend is briefly unreachable")
        if (
            self._notEnrolledAfter is not None
            and self.attempts > self._notEnrolledAfter
        ):
            raise NotEnrolled("the cluster is no longer enrolled")
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )


class _DifferentKeyCertifySimApi:
    """A `SimApi` that certifies a key the caller never asked about.

    It swaps the CSR for one built over a key of its own before delegating,
    which is what a compromised or buggy frontend looks like from here.
    """

    def __init__(self, *, delegate: FakeSimApi, principal: str) -> None:
        self._delegate = delegate
        self._principal = principal
        self.substituted_key = generateOperationalKey()

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token,
            request=CertifyInfrastructureKeyRequest(
                target_principal=request.target_principal,
                csr_der=buildCsr(
                    private_key=self.substituted_key,
                    subject_principal=self._principal,
                ),
                idempotency_key=request.idempotency_key,
            ),
        )


class _ConflictingCertifySimApi:
    """A `SimApi` that answers `AlreadyCertifiedDifferentCsr` for a CSR.

    This is what a frontend looks like when it committed a generation to a key
    this cluster does not hold: the bytes it was given are refused, and only
    bytes it has never seen can get through. `conflicts` bounds how many
    distinct CSRs are refused, so one conflict models "regenerate and succeed"
    and two model "regenerate and be refused again".
    """

    def __init__(self, *, delegate: FakeSimApi, conflicts: int) -> None:
        self._delegate = delegate
        self._remainingConflicts = conflicts
        self.attempts = 0
        self.requests: list[CertifyInfrastructureKeyRequest] = []

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        self.requests.append(request)
        if self._remainingConflicts > 0:
            self._remainingConflicts -= 1
            raise AlreadyCertifiedDifferentCsr(
                f"{request.target_principal} is already certified under another key"
            )
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )


class _KeyAlreadyCertifiedSimApi:
    """A `SimApi` that answers `KeyAlreadyCertified` for the first requests."""

    def __init__(self, *, delegate: FakeSimApi, refusals: int) -> None:
        self._delegate = delegate
        self._remainingRefusals = refusals
        self.requests: list[CertifyInfrastructureKeyRequest] = []

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        self.requests.append(request)
        if self._remainingRefusals > 0:
            self._remainingRefusals -= 1
            raise KeyAlreadyCertified("this key has been certified before")
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )


class _LostResponseSimApi:
    """A `SimApi` whose first answer is committed by the fake and then lost.

    It delegates to the real `FakeSimApi` -- so the certificate is issued and
    recorded under the request's idempotency key -- and then raises the
    transient error a dropped connection produces. Every later call is
    delegated and answered. `answers` holds what the fake returned each time.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.answers: list[IssuedCertificate] = []

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        issued = await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )
        self.answers.append(issued)
        if len(self.answers) == 1:
            raise TransientSimApiError("the response was lost after the commit")
        return issued


class _ConflictAfterPeerRegeneratesSimApi:
    """A `SimApi` that, on its first call, lets a peer regenerate the slot and
    then answers `AlreadyCertifiedDifferentCsr`, so the manager's own
    regeneration finds the slot already moved."""

    def __init__(self, *, delegate: FakeSimApi, store: SecurityStore, wrapper) -> None:
        self._delegate = delegate
        self._store = store
        self._wrapper = wrapper
        self.peerCsr: bytes | None = None

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        if self.peerCsr is None:
            peerKey = generateOperationalKey()
            self.peerCsr = buildCsr(
                private_key=peerKey, subject_principal=request.target_principal
            )
            assert await self._store.async_replaceInfrastructurePendingKey(
                principal=request.target_principal,
                previous_csr_der=request.csr_der,
                wrapped_private_key=self._wrapper.wrap(peerKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=self.peerCsr,
            )
            raise AlreadyCertifiedDifferentCsr("committed to another key")
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )


class _SlotMovingSimApi:
    """A `SimApi` during whose call a peer regenerates the pending slot.

    The peer's write goes through the real store, predicated on the CSR in
    flight, exactly as a second Security Controller's regeneration would.
    """

    def __init__(self, *, delegate: FakeSimApi, store: SecurityStore, wrapper) -> None:
        self._delegate = delegate
        self._store = store
        self._wrapper = wrapper
        self.peerCsr: bytes | None = None

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        if self.peerCsr is None:
            peerKey = generateOperationalKey()
            self.peerCsr = buildCsr(
                private_key=peerKey, subject_principal=request.target_principal
            )
            assert await self._store.async_replaceInfrastructurePendingKey(
                principal=request.target_principal,
                previous_csr_der=request.csr_der,
                wrapped_private_key=self._wrapper.wrap(peerKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=self.peerCsr,
            )
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )


class _NotEnrolledCertifySimApi:
    """A `SimApi` that disowns the cluster on the certify route only."""

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.attempts = 0

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        raise NotEnrolled("the cluster is not enrolled")


class _TokenRecordingSimApi:
    """A `SimApi` that keeps the bearer token it was handed, then delegates."""

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.tokens: list[str] = []

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        self.tokens.append(bearer_token)
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )


def certificatePublicKeyRaw(certificate_der: bytes) -> bytes:
    """The raw Ed25519 public key a certificate certifies."""
    publicKey = x509.load_der_x509_certificate(certificate_der).public_key()
    assert isinstance(publicKey, ed25519.Ed25519PublicKey)
    return publicKey.public_bytes_raw()


class _NextSchemeIdentityStore(SecurityStore):
    """The real store, reporting the *Security Controller's own* row as v2.

    The Flow Server key and the Security Controller identity live in different
    tables, written at different times: the identity at enrollment, the Flow
    Server key whenever certification first ran. A re-wrap migration moves them
    one at a time, so a binary can perfectly well be able to read the key it is
    certifying and unable to read the credential it must sign the request with.

    Only the name reported for the identity row is changed, and for the reason
    the wrapper substitution gives: the schema's one-value CHECK constraint is
    what the migration widens, so the row cannot yet be written this way. Every
    byte and every write are the real store's, and the infrastructure row is
    untouched.
    """

    def __init__(self, *, session_maker, scheme: str) -> None:
        super().__init__(session_maker=session_maker)
        self._scheme = scheme

    async def async_loadIdentity(self, *, cluster_id: uuid.UUID):
        record = await super().async_loadIdentity(cluster_id=cluster_id)
        if record is None:
            return None
        return dataclasses.replace(record, wrap_scheme=self._scheme)


class _NextSchemeLiveInfrastructureStore(SecurityStore):
    """The real store, reporting infrastructure rows' *live* key as `scheme`.

    Only `wrap_scheme` is relabelled; the pending slot keeps the scheme it was
    written under. With `_NextSchemeKeyWrapper` that makes the live key
    readable and the slot not, which the schema's CHECK constraints otherwise
    forbid writing.
    """

    def __init__(self, *, session_maker, scheme: str) -> None:
        super().__init__(session_maker=session_maker)
        self._scheme = scheme

    async def async_loadInfrastructureIdentity(self, *, principal: str):
        record = await super().async_loadInfrastructureIdentity(principal=principal)
        if record is None:
            return None
        return dataclasses.replace(record, wrap_scheme=self._scheme)


class _NextSchemeKeyWrapper:
    """A real wrapper announcing a scheme the rows on disk were not written under.

    Both methods delegate to the real `ClusterSecretKeyWrapper`, so the crypto
    is untouched and the only difference is the name in `scheme`. That is
    exactly what a Security Controller rolled forward onto a second wrap scheme
    is to rows an older one wrote, and it is the only honest way to produce the
    mismatch: the schema's CHECK constraint permits one scheme name, so no row
    carrying another can be written.
    """

    scheme = "cluster-secret-aes256gcm-v2"

    def __init__(self, *, delegate) -> None:
        self._delegate = delegate

    def wrap(self, private_key) -> bytes:
        return self._delegate.wrap(private_key)

    def unwrap(self, wrapped: bytes):
        return self._delegate.unwrap(wrapped)


class FlowServerIdentityTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="flow_server_identity_test_")
        self._socketDir = os.path.join(self._tmpDir.name, "sock")
        os.makedirs(self._socketDir, exist_ok=True)
        self._sqlPort = self._allocateFreePort()
        self._serverOutput: list[str] = []
        self._serverProcess = self._startDbServer()

        # PostgreSQL: the dialect is postgresql+asyncpg and initdb creates the
        # superuser as "postgres". The host is the public proxy socket
        # directory this test owns, not the server's internal one.
        self._dbUrl = (
            f"postgresql+asyncpg://postgres@/security_controller?"
            f"host={self._socketDir}&port={self._sqlPort}"
        )
        self._engine = create_async_engine(
            self._dbUrl,
            pool_pre_ping=True,
            poolclass=NullPool,
            connect_args={"ssl": False},
        )
        self._sessionMaker = async_sessionmaker(
            self._engine, expire_on_commit=False, class_=AsyncSession
        )
        self._store = SecurityStore(session_maker=self._sessionMaker)
        # A real 32-byte cluster secret, as Cluster Manager provisions.
        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))

        self._clock = _MutableClock(_START)
        # A root key the test holds, so `_twinSim` can stand up a second fake
        # authority over the same anchors that differs only in its audience.
        self._rootKey = ed25519.Ed25519PrivateKey.generate()
        self._sim = FakeSimApi(
            clock=self._clock,
            issuer_key=self._rootKey,
            token_env=FAKE_TOKEN_ENV,
        )
        self._clusterId = uuid.uuid4()
        self._organizationId = uuid.uuid4()
        self._sim.registerCluster(self._clusterId, self._organizationId)
        self._principal = securityControllerPrincipal(self._clusterId)
        self._flowServerPrincipal = flowServerPrincipal(self._clusterId)
        self._imagePullerPrincipal = imagePullerPrincipal(self._clusterId)
        self._minter = ServiceIdentityTokenMinter(self._clock, issuer=FAKE_TOKEN_ENV.simIssuer)

        self._tokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        with open(self._tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self._sim.mintBootstrapToken(self._clusterId)}\n")

        self._logHandler = _EventCapturingHandler()
        packageLogger = logging.getLogger(
            flow_server_identity.__name__.rsplit(".", 1)[0]
        )
        packageLogger.addHandler(self._logHandler)
        packageLogger.setLevel(logging.INFO)
        self.addCleanup(packageLogger.removeHandler, self._logHandler)

        await self.async_waitForDbReady()
        await self.async_enrollForReal()

    async def asyncTearDown(self) -> None:
        if hasattr(self, "_engine"):
            await self._engine.dispose()
        if hasattr(self, "_serverProcess"):
            self._stopDbServer()
        if hasattr(self, "_tmpDir"):
            self._tmpDir.cleanup()

    # ------------------------------------------------------ certification setup

    async def async_enrollForReal(self) -> None:
        """Reach the state certification starts from, through the enroller."""
        outcome = await Enroller(
            config=EnrollmentConfig(
                cluster_id=self._clusterId,
                bootstrap_token_path=pathlib.Path(self._tokenPath),
            ),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            clock=self._clock,
            sleep=_RecordingSleep(),
        ).async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)

    def _manager(
        self,
        *,
        sim_api=None,
        sleep=None,
        minter=None,
        config=None,
        cluster_id=None,
        wrapper=None,
        store=None,
        principal: str | None = None,
    ) -> FlowServerIdentityManager:
        # The default follows `cluster_id`, so a manager pointed at another
        # cluster certifies that cluster's Flow Server, as production's does.
        if principal is None:
            principal = (
                self._flowServerPrincipal
                if cluster_id is None
                else flowServerPrincipal(cluster_id)
            )
        return FlowServerIdentityManager(
            config=config if config is not None else FlowServerIdentityConfig(),
            store=store if store is not None else self._store,
            wrapper=wrapper if wrapper is not None else self._wrapper,
            sim_api=sim_api if sim_api is not None else self._sim,
            minter=minter if minter is not None else self._minter,
            cluster_id=cluster_id if cluster_id is not None else self._clusterId,
            principal=principal,
            clock=self._clock,
            sleep=sleep if sleep is not None else _RecordingSleep(),
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            ordinary_audience=FAKE_TOKEN_ENV.ordinaryAudience,
        )

    def _twinSim(self, *, audience: str) -> FakeSimApi:
        """A second fake authority over this one's root that verifies `audience`.

        It has never seen this cluster enroll, and recovers the enrollment from
        the first operational token it verifies -- the served fake authority's
        restart behaviour. So it accepts exactly what `self._sim` accepts, save
        that its cluster routes verify `audience`: two twins that differ only
        there isolate the `aud` of the token the manager presents.
        """
        twin = FakeSimApi(
            clock=self._clock,
            issuer_key=self._rootKey,
            token_env=dataclasses.replace(FAKE_TOKEN_ENV, servicesAudience=audience),
            recover_enrollment_from_operational_tokens=True,
        )
        twin.registerCluster(self._clusterId, self._organizationId)
        return twin

    async def _async_identity(self):
        record = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert record is not None
        return record

    async def _async_infrastructure(self, principal: str | None = None):
        return await self._store.async_loadInfrastructureIdentity(
            principal=principal if principal is not None else self._flowServerPrincipal
        )

    # --------------------------------------------------- first certification

    async def test_theKeyIsPersistedBeforeAnyCertifyRequestIsSent(self) -> None:
        crashing = _CrashingCertifySimApi(delegate=self._sim)
        securityControllerBefore = await self._async_identity()

        with self.assertRaises(_ProcessKilled):
            await self._manager(sim_api=crashing).async_ensureCertified()

        # The invariant: the key was durable before the network call, and the
        # backend never saw a request for it.
        persisted = await self._async_infrastructure()
        assert persisted is not None
        self.assertEqual(persisted.wrap_scheme, self._wrapper.scheme)
        self.assertIsNone(persisted.certificate_der)
        self.assertEqual(self._sim.certified_infrastructure_keys, [])

        # A new process: new manager, same store, same fake, honest this time.
        outcome = await self._manager().async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.CERTIFIED)
        certified = await self._async_infrastructure()
        assert certified is not None
        assert certified.certificate_der is not None
        # The same key, not a second one: the persisted bytes are unchanged.
        self.assertEqual(
            certified.wrapped_private_key, persisted.wrapped_private_key
        )
        flowServerKey = self._wrapper.unwrap(certified.wrapped_private_key)
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=certified.certificate_der, private_key=flowServerKey
            )
        )
        self.assertEqual(
            certificatePublicKeyRaw(certified.certificate_der),
            flowServerKey.public_key().public_bytes_raw(),
        )
        self.assertEqual(certified.certificate_issued_at, self._clock())
        self.assertEqual(
            certified.certificate_expires_at, self._clock() + _CERTIFICATE_LIFETIME
        )
        # The Security Controller's own identity is untouched by all of this.
        self.assertEqual(await self._async_identity(), securityControllerBefore)

    async def test_theCertifyRequestNamesTheFlowServerPrincipalOfThisCluster(
        self,
    ) -> None:
        outcome = await self._manager().async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.CERTIFIED)
        self.assertEqual(len(self._sim.certified_infrastructure_keys), 1)
        request = self._sim.certified_infrastructure_keys[0]
        self.assertEqual(request.target_principal, self._flowServerPrincipal)
        self.assertTrue(
            request.target_principal.endswith(
                f"@{self._clusterId}-cluster.lumesof.dev"
            ),
            request.target_principal,
        )
        # The first generation has no previous expiry to mix in.
        self.assertEqual(
            request.idempotency_key,
            infrastructureIdempotencyKey(
                csr_der=request.csr_der, previous_certificate_expires_at=None
            ),
        )

    async def test_theCertifyTokenIsTheSecurityControllersOwnIdentity(self) -> None:
        recording = _TokenRecordingSimApi(delegate=self._sim)

        outcome = await self._manager(sim_api=recording).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.CERTIFIED)
        self.assertEqual(len(recording.tokens), 1)
        # Verified the way the frontend verifies it, against the trust anchor.
        verified = verifyServiceAccessToken(
            recording.tokens[0],
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=FAKE_TOKEN_ENV.ordinaryAudience,
                    services=FAKE_AUTHORITY_SERVICES_AUDIENCE,
                ),
                issuer=FAKE_TOKEN_ENV.simIssuer,
            ),
        )
        self.assertEqual(verified.principal, parseServicePrincipal(self._principal))
        self.assertNotEqual(
            verified.principal, parseServicePrincipal(self._flowServerPrincipal)
        )
        # The services audience: `CertifyInfrastructureKey` is a cluster route
        # (SIM design §5; unified design §4.4), and the fleet and identity
        # audiences are refused there.
        self.assertEqual(verified.audience, {FAKE_AUTHORITY_SERVICES_AUDIENCE})

    async def test_theCertifyTokenIsAcceptedOnlyByTheServicesAudience(self) -> None:
        """A fake verifying `lumesof.dev` or the identity audience refuses the
        certify call; its services twin, otherwise identical, accepts it (SIM
        design §5, §8; unified design §4.4)."""
        for audience in (FAKE_TOKEN_ENV.ordinaryAudience, FAKE_AUTHORITY_IDENTITY_AUDIENCE):
            with self.subTest(audience=audience):
                otherSim = self._twinSim(audience=audience)

                refused = await self._manager(sim_api=otherSim).async_ensureCertified()

                self.assertEqual(refused, InfrastructureOutcome.RETRY_LATER)
                self.assertEqual(otherSim.certified_infrastructure_keys, [])

        servicesSim = self._twinSim(audience=FAKE_AUTHORITY_SERVICES_AUDIENCE)
        accepted = await self._manager(sim_api=servicesSim).async_ensureCertified()

        self.assertEqual(accepted, InfrastructureOutcome.CERTIFIED)
        self.assertEqual(len(servicesSim.certified_infrastructure_keys), 1)

    # ------------------------------------------------------------- due window

    async def test_certificationIsNotDueBeforeTheMidpoint(self) -> None:
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        before = await self._async_infrastructure()
        assert before is not None
        self._clock.advance(_BEFORE_MIDPOINT)

        outcome = await self._manager().async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.NOT_DUE)
        self.assertEqual(len(self._sim.certified_infrastructure_keys), 1)
        self.assertEqual(await self._async_infrastructure(), before)

    async def test_renewalAtTheMidpointCertifiesAFreshKeyAndSwapsItIn(
        self,
    ) -> None:
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        before = await self._async_infrastructure()
        assert before is not None
        assert before.certificate_der is not None
        assert before.certificate_expires_at is not None
        self._clock.advance(_MIDPOINT)

        outcome = await self._manager().async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.RENEWED)
        after = await self._async_infrastructure()
        assert after is not None
        assert after.certificate_der is not None
        self.assertNotEqual(after.certificate_der, before.certificate_der)
        self.assertEqual(after.certificate_issued_at, self._clock())
        self.assertEqual(
            after.certificate_expires_at, self._clock() + _CERTIFICATE_LIFETIME
        )
        # A fresh key, swapped in with its certificate; the slot is empty again
        # and the old private key is gone from the row (design section 6).
        self.assertNotEqual(after.wrapped_private_key, before.wrapped_private_key)
        self.assertNotEqual(
            certificatePublicKeyRaw(after.certificate_der),
            certificatePublicKeyRaw(before.certificate_der),
        )
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=after.certificate_der,
                private_key=self._wrapper.unwrap(after.wrapped_private_key),
            )
        )
        self.assertIsNone(after.pending_wrapped_private_key)
        self.assertIsNone(after.pending_wrap_scheme)
        self.assertIsNone(after.pending_csr_der)

        self.assertEqual(len(self._sim.certified_infrastructure_keys), 2)
        first, second = self._sim.certified_infrastructure_keys
        self.assertNotEqual(second.csr_der, first.csr_der)
        self.assertEqual(
            second.idempotency_key,
            infrastructureIdempotencyKey(
                csr_der=second.csr_der,
                previous_certificate_expires_at=before.certificate_expires_at,
            ),
        )

    async def test_issuanceAndTwoRenewalsCertifyThreeKeysAndTokensFollowTheSwap(
        self,
    ) -> None:
        """For Flow Server and image-puller: three certificates, three keys.

        A quarter-life renewal fraction, so two renewals fit inside the Security
        Controller's own 72-hour certificate without driving `renewal.py`.
        Each token is minted by the manager itself after each swap and verified
        against the anchor: its key id is the new certificate's, and a token
        minted just before the swap still verifies after it, because it carries
        its certificate inline.
        """
        config = FlowServerIdentityConfig(renew_at_fraction=0.25)
        quarter = _CERTIFICATE_LIFETIME / 4
        for principal in (self._flowServerPrincipal, self._imagePullerPrincipal):
            with self.subTest(principal=principal):
                manager = self._manager(config=config, principal=principal)
                publicKeys: list[bytes] = []
                keyIds: list[str] = []
                for expected in (
                    InfrastructureOutcome.CERTIFIED,
                    InfrastructureOutcome.RENEWED,
                    InfrastructureOutcome.RENEWED,
                ):
                    beforeSwap = (
                        None
                        if not keyIds
                        else await manager.async_mintAccessToken()
                    )
                    self.assertEqual(await manager.async_ensureCertified(), expected)
                    if beforeSwap is not None:
                        # Minted under the discarded key, and still verifiable.
                        self.assertEqual(
                            verifyServiceAccessToken(
                                beforeSwap.token,
                                trust_anchors=[self._sim.issuerPublicKey],
                                nowUnix=int(self._clock().timestamp()),
                                config=ServiceTokenVerifierConfig(
                                    issuer=FAKE_TOKEN_ENV.simIssuer,
                                    audience=FAKE_TOKEN_ENV.ordinaryAudience,
                                    audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
                                ),
                            ).keyId,
                            keyIds[-1],
                        )
                    record = await self._async_infrastructure(principal)
                    assert record is not None
                    assert record.certificate_der is not None
                    self.assertIsNone(record.pending_csr_der)
                    publicKeys.append(certificatePublicKeyRaw(record.certificate_der))

                    minted = await manager.async_mintAccessToken()
                    verified = verifyServiceAccessToken(
                        minted.token,
                        trust_anchors=[self._sim.issuerPublicKey],
                        nowUnix=int(self._clock().timestamp()),
                        config=ServiceTokenVerifierConfig(
                            issuer=FAKE_TOKEN_ENV.simIssuer,
                            audience=FAKE_TOKEN_ENV.ordinaryAudience,
                            audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
                        ),
                    )
                    self.assertEqual(
                        verified.principal, parseServicePrincipal(principal)
                    )
                    self.assertEqual(
                        verified.keyId,
                        parseDelegationCertificate(record.certificate_der).keyId,
                    )
                    keyIds.append(verified.keyId)
                    self._clock.advance(datetime.timedelta(minutes=1))
                    # Not yet due: the swap is not repeated on the next tick.
                    self.assertEqual(
                        await manager.async_ensureCertified(),
                        InfrastructureOutcome.NOT_DUE,
                    )
                    self._clock.advance(quarter)
                self.assertEqual(len(set(publicKeys)), 3)
                self._clock.now = _START

    async def test_aCrashAfterThePendingKeyIsPersistedCertifiesThatSameKey(
        self,
    ) -> None:
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        live = await self._async_infrastructure()
        assert live is not None
        self._clock.advance(_MIDPOINT)
        crashing = _CrashingCertifySimApi(delegate=self._sim)

        with self.assertRaises(_ProcessKilled):
            await self._manager(sim_api=crashing).async_ensureCertified()

        # The fresh key and its CSR were durable before the call; the live key
        # and certificate are untouched and still mint.
        pending = await self._async_infrastructure()
        assert pending is not None
        assert pending.pending_wrapped_private_key is not None
        assert pending.pending_csr_der is not None
        self.assertEqual(pending.pending_wrap_scheme, self._wrapper.scheme)
        self.assertEqual(pending.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(pending.certificate_der, live.certificate_der)
        self.assertEqual(len(self._sim.certified_infrastructure_keys), 1)
        await self._manager().async_mintAccessToken()

        # A new process certifies the persisted pending key, not a second one.
        outcome = await self._manager().async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.RENEWED)
        self.assertEqual(
            self._sim.certified_infrastructure_keys[-1].csr_der,
            pending.pending_csr_der,
        )
        renewed = await self._async_infrastructure()
        assert renewed is not None
        assert renewed.certificate_der is not None
        self.assertEqual(
            renewed.wrapped_private_key, pending.pending_wrapped_private_key
        )
        self.assertEqual(
            certificatePublicKeyRaw(renewed.certificate_der),
            self._wrapper.unwrap(pending.pending_wrapped_private_key)
            .public_key()
            .public_bytes_raw(),
        )
        self.assertIsNone(renewed.pending_csr_der)

    async def test_thePendingSlotIsReadUnderItsOwnSchemeAndNeverRegenerated(
        self,
    ) -> None:
        """Design section 5: a slot this binary cannot read blocks, untouched.

        The schema's CHECK constraint admits one scheme for the slot as for the
        live key, so no slot under another scheme can be written. The binary
        is moved instead, as the live-scheme mismatch tests do: it wraps under
        the next scheme, and the live row is relabelled to that scheme on the
        way out of the real store, so the live key is readable and the only
        thing refusing is the slot's own `pending_wrap_scheme`.
        """
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        slotKey = generateOperationalKey()
        self.assertTrue(
            await self._store.async_fillInfrastructurePendingKey(
                principal=self._flowServerPrincipal,
                wrapped_private_key=self._wrapper.wrap(slotKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=buildCsr(
                    private_key=slotKey, subject_principal=self._flowServerPrincipal
                ),
            )
        )
        before = await self._async_infrastructure()
        self._clock.advance(_MIDPOINT)
        nextScheme = _NextSchemeKeyWrapper(delegate=self._wrapper)

        outcome = await self._manager(
            wrapper=nextScheme,
            store=_NextSchemeLiveInfrastructureStore(
                session_maker=self._sessionMaker, scheme=nextScheme.scheme
            ),
        ).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.CERTIFICATION_BLOCKED)
        self.assertEqual(await self._async_infrastructure(), before)
        self.assertEqual(len(self._sim.certified_infrastructure_keys), 1)
        blocked = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.__dict__["reason"], "pending_wrap_scheme_mismatch")
        self.assertIn(self._wrapper.scheme, blocked.getMessage())
        self.assertIn(nextScheme.scheme, blocked.getMessage())

    async def test_aLostRenewalResponseIsReplayedAndSwappedByTheNextProcess(
        self,
    ) -> None:
        """SIM committed the certificate, the response was lost: one key, one
        certificate, and the next process's identical request is answered by
        the replay and swapped in."""
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        self._clock.advance(_MIDPOINT)
        lost = _LostResponseSimApi(delegate=self._sim)

        self.assertEqual(
            await self._manager(sim_api=lost).async_ensureCertified(),
            InfrastructureOutcome.RETRY_LATER,
        )
        pending = await self._async_infrastructure()
        assert pending is not None and pending.pending_csr_der is not None

        self.assertEqual(
            await self._manager(sim_api=lost).async_ensureCertified(),
            InfrastructureOutcome.RENEWED,
        )

        first, second = self._sim.certified_infrastructure_keys[-2:]
        self.assertEqual(second.csr_der, first.csr_der)
        self.assertEqual(second.idempotency_key, first.idempotency_key)
        self.assertEqual(first.csr_der, pending.pending_csr_der)
        # One certificate for that key: the second answer is the replay of the
        # first, byte for byte.
        self.assertEqual(lost.answers[1].certificate_der, lost.answers[0].certificate_der)
        renewed = await self._async_infrastructure()
        assert renewed is not None
        self.assertEqual(renewed.certificate_der, lost.answers[0].certificate_der)
        self.assertEqual(renewed.wrapped_private_key, pending.pending_wrapped_private_key)
        self.assertIsNone(renewed.pending_csr_der)
        self.assertIsNone(renewed.pending_wrapped_private_key)

    async def test_aSlotMovedBeforeTheSwapIsDroppedAndRetried(self) -> None:
        """A peer rewrites the slot while the certify call is in flight: the
        returned certificate is not swapped in, the tick ends `RETRY_LATER` with
        one WARNING, and the live key and certificate are untouched."""
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        live = await self._async_infrastructure()
        assert live is not None
        self._clock.advance(_MIDPOINT)
        moving = _SlotMovingSimApi(
            delegate=self._sim, store=self._store, wrapper=self._wrapper
        )

        outcome = await self._manager(sim_api=moving).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.RETRY_LATER)
        after = await self._async_infrastructure()
        assert after is not None
        self.assertEqual(after.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(after.certificate_der, live.certificate_der)
        self.assertEqual(after.pending_csr_der, moving.peerCsr)
        moved = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_PENDING_KEY_MOVED_EVENT
        )
        assert moved is not None
        self.assertEqual(moved.levelno, logging.WARNING)
        self.assertEqual(moved.__dict__["principal"], self._flowServerPrincipal)

        # The next tick certifies the peer's slot -- a new CSR, so a new
        # idempotency key -- and swaps it in; nothing raises.
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.RENEWED,
        )
        self.assertEqual(
            self._sim.certified_infrastructure_keys[-1].csr_der, moving.peerCsr
        )
        renewed = await self._async_infrastructure()
        assert renewed is not None and renewed.certificate_der is not None
        self.assertIsNone(renewed.pending_csr_der)
        self.assertEqual(
            certificatePublicKeyRaw(renewed.certificate_der),
            x509.load_der_x509_csr(moving.peerCsr).public_key().public_bytes_raw(),
        )

    async def test_aSlotMovedBeforeItIsRegeneratedEndsTheTickRetryLater(
        self,
    ) -> None:
        """A peer replaces the slot between the conflict and the regeneration:
        the predicated replace finds nothing, the tick ends `RETRY_LATER` with
        one WARNING, and the next tick certifies the peer's slot."""
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        live = await self._async_infrastructure()
        assert live is not None
        self._clock.advance(_MIDPOINT)
        racing = _ConflictAfterPeerRegeneratesSimApi(
            delegate=self._sim, store=self._store, wrapper=self._wrapper
        )

        self.assertEqual(
            await self._manager(sim_api=racing).async_ensureCertified(),
            InfrastructureOutcome.RETRY_LATER,
        )
        after = await self._async_infrastructure()
        assert after is not None
        self.assertEqual(after.pending_csr_der, racing.peerCsr)
        self.assertEqual(after.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(after.certificate_der, live.certificate_der)
        moved = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_PENDING_KEY_MOVED_EVENT
        )
        assert moved is not None
        self.assertEqual(moved.levelno, logging.WARNING)
        self.assertIsNone(
            self._logHandler.recordForEvent(
                flow_server_identity.FLOW_SERVER_KEY_REGENERATED_EVENT
            )
        )

        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.RENEWED,
        )
        self.assertEqual(
            self._sim.certified_infrastructure_keys[-1].csr_der, racing.peerCsr
        )

    async def test_theFakeAuthorityRefusesToReCertifyTheLiveKey(self) -> None:
        """The fixture every test here runs against enforces SIM section 11.

        Re-certifying the key on file under the next generation -- what renewal
        did before fresh-key renewal -- is refused with `KeyAlreadyCertified`,
        so a renewal that regressed to re-certification cannot pass here.
        """
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        record = await self._async_infrastructure()
        assert record is not None
        identity = await self._async_identity()
        csrDer = buildCsr(
            private_key=self._wrapper.unwrap(record.wrapped_private_key),
            subject_principal=self._flowServerPrincipal,
        )
        token = self._minter.mintAccessToken(
            private_key=self._wrapper.unwrap(identity.wrapped_private_key),
            certificate_der=identity.certificate_der,
            subject=self._principal,
            audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            lifetime=datetime.timedelta(hours=1),
        ).token

        with self.assertRaises(KeyAlreadyCertified):
            await self._sim.async_certifyInfrastructureKey(
                bearer_token=token,
                request=CertifyInfrastructureKeyRequest(
                    target_principal=self._flowServerPrincipal,
                    csr_der=csrDer,
                    idempotency_key=infrastructureIdempotencyKey(
                        csr_der=csrDer,
                        previous_certificate_expires_at=record.certificate_expires_at,
                    ),
                ),
            )

    async def test_aTransientFailureRetriesWithTheSameIdempotencyKey(self) -> None:
        flaky = _FlakyCertifySimApi(delegate=self._sim, transient_failures=1)

        outcome = await self._manager(sim_api=flaky).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.RETRY_LATER)
        pending = await self._async_infrastructure()
        assert pending is not None
        self.assertIsNone(pending.certificate_der)
        self.assertEqual(self._sim.certified_infrastructure_keys, [])
        retryRecord = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_RETRY_EVENT
        )
        assert retryRecord is not None
        self.assertEqual(retryRecord.__dict__["reason"], "TransientSimApiError")

        outcome = await self._manager(sim_api=flaky).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.CERTIFIED)
        self.assertEqual(flaky.attempts, 2)
        # One generation, one idempotency key: a retry is the same request.
        self.assertEqual(
            flaky.requests[0].idempotency_key, flaky.requests[1].idempotency_key
        )
        self.assertEqual(flaky.requests[0].csr_der, flaky.requests[1].csr_der)

    # --------------------------------------------------- integrity of the store

    async def test_aCertificateForADifferentKeyIsRefusedAndTheRecordUnchanged(
        self,
    ) -> None:
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        before = await self._async_infrastructure()
        assert before is not None
        self._clock.advance(_MIDPOINT)
        substituting = _DifferentKeyCertifySimApi(
            delegate=self._sim, principal=self._flowServerPrincipal
        )

        with self.assertRaises(FlowServerIntegrityError):
            await self._manager(sim_api=substituting).async_ensureCertified()

        # The live key and certificate are untouched; only the renewal's
        # pending slot was written, before the call.
        afterSubstitution = await self._async_infrastructure()
        assert afterSubstitution is not None
        self.assertIsNotNone(afterSubstitution.pending_csr_der)
        self.assertEqual(
            dataclasses.replace(
                afterSubstitution,
                pending_wrapped_private_key=None,
                pending_wrap_scheme=None,
                pending_csr_der=None,
                updated_at=before.updated_at,
            ),
            before,
        )

        # An honest frontend cannot repair this generation, and that is the
        # frontend behaving correctly: the substituted request reached it under
        # this generation's idempotency key with another CSR, so the honest
        # request under that key is `IDEMPOTENCY_KEY_REUSED` (SIM design §12),
        # the base `SimApiError` -- never a certificate. Recovery is the next
        # generation, or a human. The previous certificate keeps working.
        with self.assertRaises(SimApiError) as reused:
            await self._manager().async_ensureCertified()
        self.assertIn("IDEMPOTENCY_KEY_REUSED", str(reused.exception))
        self.assertEqual(await self._async_infrastructure(), afterSubstitution)

    # --------------------------------------------------------- not enrolled

    async def test_certificationBeforeEnrollmentIsNotEnrolledAndCreatesNoRow(
        self,
    ) -> None:
        # A cluster the fake knows about but that never enrolled: there is no
        # credential to authenticate the certify call with.
        unenrolledClusterId = uuid.uuid4()
        self._sim.registerCluster(unenrolledClusterId, uuid.uuid4())
        principal = flowServerPrincipal(unenrolledClusterId)

        outcome = await self._manager(
            cluster_id=unenrolledClusterId
        ).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.NOT_ENROLLED)
        self.assertIsNone(await self._async_infrastructure(principal))
        self.assertEqual(self._sim.certified_infrastructure_keys, [])
        record = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_NOT_ENROLLED_EVENT
        )
        assert record is not None
        self.assertEqual(record.levelno, logging.ERROR)

    async def test_anExpiredSecurityControllerCertificateIsTerminal(self) -> None:
        # `renewal.py` calls this state unrecoverable, and it is unrecoverable
        # here for the same reason: the expired certificate is the credential
        # the certify call would present, and minting with it raises.
        self._clock.advance(_PAST_EXPIRY)

        outcome = await self._manager().async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.NOT_ENROLLED)
        self.assertIsNone(await self._async_infrastructure())
        self.assertEqual(self._sim.certified_infrastructure_keys, [])
        record = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_NOT_ENROLLED_EVENT
        )
        assert record is not None
        self.assertEqual(record.__dict__["reason"], "certificate_expired")

    # ------------------------------------------------------------- minting

    async def test_mintFlowServerAccessTokenMintsAsTheFlowServer(self) -> None:
        securityControllerIdentity = await self._async_identity()
        assert securityControllerIdentity.certificate_der is not None
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        certified = await self._async_infrastructure()
        assert certified is not None
        assert certified.certificate_der is not None

        minted = await self._manager().async_mintFlowServerAccessToken()

        verified = verifyServiceAccessToken(
            minted.token,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                issuer=FAKE_TOKEN_ENV.simIssuer,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
            ),
        )
        self.assertEqual(
            verified.principal, parseServicePrincipal(self._flowServerPrincipal)
        )
        # Still the fleet audience, unlike the Security Controller's own calls
        # to SIM: the Flow Server token is presented to fleet services.
        self.assertEqual(verified.audience, {FAKE_TOKEN_ENV.ordinaryAudience})
        self.assertEqual(verified.expiresAtUnix - verified.issuedAtUnix, 3600)
        # The token is signed under the Flow Server's delegation certificate,
        # not the Security Controller's.
        self.assertEqual(
            verified.keyId,
            parseDelegationCertificate(certified.certificate_der).keyId,
        )
        self.assertNotEqual(
            verified.keyId,
            parseDelegationCertificate(
                securityControllerIdentity.certificate_der
            ).keyId,
        )

    async def test_mintingBeforeCertificationRefusesToMint(self) -> None:
        # The key exists, the certificate does not: exactly the window a crash
        # between persisting and certifying leaves behind.
        await self._store.async_upsertInfrastructureKey(
            principal=self._flowServerPrincipal,
            wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
            wrap_scheme=self._wrapper.scheme,
        )

        # Its own type, a `ValueError` still: the pull-credential composer
        # reports this one as "not yet certified" and any other failure as one.
        with self.assertRaises(ImagePullerNotCertified):
            await self._manager().async_mintFlowServerAccessToken()

    # ------------------------------------------------- blocked certification

    async def test_aSimThatDisownsTheClusterBlocksWithoutFurtherCalls(self) -> None:
        # Design §6: the Security Controller's own identity is fine -- the fake
        # verified the token it presented -- so the cluster keeps serving and
        # only this route stops. What must stop is the calling: a blocked tick
        # is a no-op, not a retry at a slower rate.
        simApi = _NotEnrolledCertifySimApi(delegate=self._sim)
        manager = self._manager(sim_api=simApi)

        first = await manager.async_ensureCertified()

        self.assertEqual(first, InfrastructureOutcome.CERTIFICATION_BLOCKED)
        self.assertEqual(simApi.attempts, 1)
        blocked = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["reason"], "not_enrolled")
        self.assertEqual(blocked.__dict__["cluster_id"], str(self._clusterId))
        # Nothing was certified, so there is no expiry to name.
        self.assertIsNone(
            blocked.__dict__["flow_server_certificate_expires_at"]
        )

        for _ in range(3):
            self.assertEqual(
                await manager.async_ensureCertified(),
                InfrastructureOutcome.CERTIFICATION_BLOCKED,
            )

        # The whole point: no more calls, and the reason said once.
        self.assertEqual(simApi.attempts, 1)
        self.assertEqual(
            self._logHandler.eventNames().count(
                flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
            ),
            1,
        )

    async def test_aCertificateWithoutTheLeafProfileBlocksAndStoresNothing(
        self,
    ) -> None:
        """SIM certifies the right key with something that is not a leaf.

        Blocked rather than retried, and that is the difference from renewal:
        this loop re-certifies the *same* key with the same CSR under the same
        idempotency key, so the Service Identity Manager replays the answer it
        already gave and every further attempt gets the same unusable bytes.
        Retrying would be one call and one ERROR per tick for a state no tick
        can change.

        Nothing is stored, which is the half that matters to everything else:
        Flow Server's certificate column is what the token exchange mints under,
        and a non-leaf certificate there is `UNKNOWN` to every pod that asks.
        """
        self._sim.issueWithoutLeafProfile = True
        manager = self._manager()

        outcome = await manager.async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.CERTIFICATION_BLOCKED)
        record = await self._async_infrastructure()
        assert record is not None
        self.assertIsNone(record.certificate_der)
        self.assertIsNone(record.certificate_expires_at)
        blocked = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["reason"], "certificate_profile")

        # Said once, and no further certify call is made.
        certifiedBefore = len(self._sim.certified_infrastructure_keys)
        for _ in range(3):
            self.assertEqual(
                await manager.async_ensureCertified(),
                InfrastructureOutcome.CERTIFICATION_BLOCKED,
            )
        self.assertEqual(
            len(self._sim.certified_infrastructure_keys), certifiedBefore
        )
        self.assertEqual(
            self._logHandler.eventNames().count(
                flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
            ),
            1,
        )

    async def test_aFlowServerKeyUnderAnUnknownSchemeBlocksRatherThanRaising(
        self,
    ) -> None:
        """A restart cannot fix this, so it must not turn into a restart loop.

        The unwrap had no handler for a scheme mismatch, so the exception left
        this method, left the loop, and reached the supervisor -- which
        restarts the loop, which reaches the same row, which raises again. That
        is a permanent restart loop with an ERROR on every pass, over a
        condition no restart can change: the row is wrapped under a scheme this
        binary does not implement, and only a re-wrap migration or the peer
        binary that does implement it can move it.

        Blocking is the same mechanism the two backend refusals already use.
        The loop stays alive, so the Security Controller's own identity is
        still checked every tick; the two scheme names are logged once; and the
        Flow Server certificate already on file keeps working until it expires,
        which is the window an operator has and is named in the log.
        """
        # Certified once under the real wrapper, so there is a row on disk and
        # a certificate with an expiry -- which is what the blocked log must
        # name. The schema admits one scheme name, so the row can only be
        # written this way.
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        record = await self._async_infrastructure()
        self.assertEqual(record.wrap_scheme, "cluster-secret-aes256gcm-v1")
        assert record.certificate_expires_at is not None
        self._logHandler.records.clear()

        # Past the midpoint, so renewal is actually due: before it, the tick
        # answers NOT_DUE without ever reaching the key, and the test would
        # pass against a binary with no handling at all.
        self._clock.advance(_MIDPOINT)

        # Now the binary moves to the next scheme, as a rolling update does.
        manager = self._manager(
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper)
        )

        outcome = await manager.async_ensureCertified()
        self.assertEqual(outcome, InfrastructureOutcome.CERTIFICATION_BLOCKED)

        blocked = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["reason"], "wrap_scheme_mismatch")
        self.assertEqual(blocked.__dict__["cluster_id"], str(self._clusterId))
        # The window an operator has, named rather than left to be guessed.
        self.assertEqual(
            blocked.__dict__["flow_server_certificate_expires_at"],
            record.certificate_expires_at.isoformat(),
        )
        self.assertIn("cluster-secret-aes256gcm-v1", blocked.getMessage())
        self.assertIn("cluster-secret-aes256gcm-v2", blocked.getMessage())

        # Three more ticks: blocked every time, and still one record. This is
        # what a raise would have made a restart loop out of.
        for _ in range(3):
            self.assertEqual(
                await manager.async_ensureCertified(),
                InfrastructureOutcome.CERTIFICATION_BLOCKED,
            )
        self.assertEqual(
            self._logHandler.eventNames().count(
                flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
            ),
            1,
        )

        # The row was not touched, so the binary that can read it still works.
        after = await self._async_infrastructure()
        self.assertEqual(after.wrapped_private_key, record.wrapped_private_key)
        self.assertEqual(after.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self.assertEqual(after.certificate_der, record.certificate_der)

    async def test_anUnreadableSecurityControllerKeyBlocksRatherThanRaises(
        self,
    ) -> None:
        """The credential is a row in another table, and it can be the bad one.

        Every `CertifyInfrastructureKey` request is signed with the *Security
        Controller's* key, read out of `tab_security_controller_identity` --
        written at enrollment, quite possibly by the previous binary -- while
        the key being certified lives in `tab_infrastructure_identities`. A
        re-wrap migration moves them one at a time, so "can read the Flow
        Server key, cannot read the credential" is a state the cluster really
        passes through.

        Unwrapping the credential used to raise straight out of
        `mintAccessToken`, which escapes into the supervisor and makes a
        restart loop out of a condition no restart changes. It blocks now, like
        every other unreadable row on this path.
        """
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        record = await self._async_infrastructure()
        assert record.certificate_expires_at is not None
        self._logHandler.records.clear()

        # Past the midpoint, so renewal is due and the tick really reaches the
        # minting rather than answering NOT_DUE.
        self._clock.advance(_MIDPOINT)

        # This binary's own wrapper, unchanged: the Flow Server key is readable
        # and the credential is the only thing that is not.
        store = _NextSchemeIdentityStore(
            session_maker=self._sessionMaker, scheme="cluster-secret-aes256gcm-v2"
        )
        manager = self._manager(store=store)

        outcome = await manager.async_ensureCertified()
        self.assertEqual(outcome, InfrastructureOutcome.CERTIFICATION_BLOCKED)

        blocked = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(
            blocked.__dict__["reason"], "identity_wrap_scheme_mismatch"
        )
        self.assertEqual(
            blocked.__dict__["flow_server_certificate_expires_at"],
            record.certificate_expires_at.isoformat(),
        )
        self.assertIn("cluster-secret-aes256gcm-v1", blocked.getMessage())
        self.assertIn("cluster-secret-aes256gcm-v2", blocked.getMessage())

        # Three more ticks, one record, and nothing ever reached the frontend.
        certifiedBefore = len(self._sim.certified_infrastructure_keys)
        for _ in range(3):
            self.assertEqual(
                await manager.async_ensureCertified(),
                InfrastructureOutcome.CERTIFICATION_BLOCKED,
            )
        self.assertEqual(
            self._logHandler.eventNames().count(
                flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
            ),
            1,
        )
        self.assertEqual(
            len(self._sim.certified_infrastructure_keys), certifiedBefore
        )

        # The Flow Server row is untouched, so the binary that can read the
        # credential still renews it.
        after = await self._async_infrastructure()
        self.assertEqual(after.wrapped_private_key, record.wrapped_private_key)
        self.assertEqual(after.certificate_der, record.certificate_der)

    async def test_aBlockedManagerStillEndsTheLoopIfItsOwnIdentityExpires(
        self,
    ) -> None:
        # The identity check runs at the top of every tick, before the blocked
        # short-circuit, which is what keeps `NOT_ENROLLED` reachable from a
        # blocked manager: readiness's owner must still be able to end this.
        simApi = _NotEnrolledCertifySimApi(delegate=self._sim)
        manager = self._manager(sim_api=simApi)
        self.assertEqual(
            await manager.async_ensureCertified(),
            InfrastructureOutcome.CERTIFICATION_BLOCKED,
        )

        self._clock.advance(_PAST_EXPIRY)

        self.assertEqual(
            await manager.async_ensureCertified(),
            InfrastructureOutcome.NOT_ENROLLED,
        )
        self.assertEqual(simApi.attempts, 1)

    async def test_aConflictDuringRenewalRegeneratesOnlyThePendingSlot(
        self,
    ) -> None:
        # Design section 6: the certified-different-CSR answer is recovered
        # from, not retried, and during a renewal only the pending slot is
        # regenerated: the live key and certificate stay in use until a
        # successful swap.
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        beforeConflict = await self._async_infrastructure()
        assert beforeConflict is not None
        assert beforeConflict.certificate_expires_at is not None
        self._clock.advance(_MIDPOINT)

        simApi = _ConflictingCertifySimApi(delegate=self._sim, conflicts=1)
        outcome = await self._manager(sim_api=simApi).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.RENEWED)
        self.assertEqual(simApi.attempts, 2)
        self.assertNotEqual(simApi.requests[0].csr_der, simApi.requests[1].csr_der)
        self.assertNotEqual(
            simApi.requests[0].idempotency_key, simApi.requests[1].idempotency_key
        )

        after = await self._async_infrastructure()
        assert after is not None
        assert after.certificate_der is not None
        self.assertNotEqual(
            after.wrapped_private_key, beforeConflict.wrapped_private_key
        )
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=after.certificate_der,
                private_key=self._wrapper.unwrap(after.wrapped_private_key),
            )
        )
        # The certified key is the regenerated slot's, whose CSR was the second
        # request; the refused first slot was never swapped in.
        self.assertEqual(
            buildCsr(
                private_key=self._wrapper.unwrap(after.wrapped_private_key),
                subject_principal=self._flowServerPrincipal,
            ),
            simApi.requests[1].csr_der,
        )
        self.assertIsNone(after.pending_csr_der)
        regenerated = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_KEY_REGENERATED_EVENT
        )
        assert regenerated is not None
        self.assertEqual(regenerated.levelno, logging.ERROR)
        self.assertEqual(regenerated.__dict__["reason"], "certified_different_csr")
        self.assertEqual(
            regenerated.__dict__["current_certificate_expires_at"],
            beforeConflict.certificate_expires_at.isoformat(),
        )
        self.assertIsNone(
            self._logHandler.recordForEvent(
                flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
            )
        )

    async def test_aBlockedRenewalConflictKeepsTheLiveCertificateMinting(
        self,
    ) -> None:
        """Two conflicts during a renewal: the slot is regenerated once, the
        manager blocks, and the certificate on file is still there and still
        mints tokens that verify."""
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        live = await self._async_infrastructure()
        assert live is not None
        assert live.certificate_der is not None
        self._clock.advance(_MIDPOINT)
        simApi = _ConflictingCertifySimApi(delegate=self._sim, conflicts=2)
        manager = self._manager(sim_api=simApi)

        self.assertEqual(
            await manager.async_ensureCertified(),
            InfrastructureOutcome.CERTIFICATION_BLOCKED,
        )

        after = await self._async_infrastructure()
        assert after is not None
        self.assertEqual(after.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(after.certificate_der, live.certificate_der)
        # The slot holds the regenerated key, the one the second request named.
        self.assertEqual(after.pending_csr_der, simApi.requests[1].csr_der)
        self.assertNotEqual(simApi.requests[0].csr_der, simApi.requests[1].csr_der)
        minted = await manager.async_mintAccessToken()
        verified = verifyServiceAccessToken(
            minted.token,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                issuer=FAKE_TOKEN_ENV.simIssuer,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
            ),
        )
        self.assertEqual(
            verified.keyId, parseDelegationCertificate(live.certificate_der).keyId
        )

    async def test_aKeyAlreadyCertifiedAnswerRegeneratesThePendingSlot(
        self,
    ) -> None:
        """A slot SIM says it certified before is burnt; one fresh slot follows."""
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        self._clock.advance(_MIDPOINT)
        simApi = _KeyAlreadyCertifiedSimApi(delegate=self._sim, refusals=1)

        outcome = await self._manager(sim_api=simApi).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.RENEWED)
        self.assertEqual(len(simApi.requests), 2)
        self.assertNotEqual(simApi.requests[0].csr_der, simApi.requests[1].csr_der)
        regenerated = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_KEY_REGENERATED_EVENT
        )
        assert regenerated is not None
        self.assertEqual(regenerated.__dict__["reason"], "key_already_certified")

    async def test_aConflictOnTheRegeneratedKeyBlocksCertification(self) -> None:
        # One regeneration per generation, and no more: a frontend that refuses
        # a key it has never seen is not a state this process can walk out of
        # by generating keys forever.
        simApi = _ConflictingCertifySimApi(delegate=self._sim, conflicts=2)
        manager = self._manager(sim_api=simApi)

        outcome = await manager.async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.CERTIFICATION_BLOCKED)
        self.assertEqual(simApi.attempts, 2)
        self.assertEqual(
            self._logHandler.eventNames().count(
                flow_server_identity.FLOW_SERVER_KEY_REGENERATED_EVENT
            ),
            1,
        )
        blocked = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.__dict__["reason"], "certified_different_csr")

        self.assertEqual(
            await manager.async_ensureCertified(),
            InfrastructureOutcome.CERTIFICATION_BLOCKED,
        )
        self.assertEqual(simApi.attempts, 2)

    # ---------------------------------------------------------------- run loop

    async def test_theRunLoopPollsBacksOffAndKeepsPollingOnceBlocked(
        self,
    ) -> None:
        flaky = _FlakyCertifySimApi(
            delegate=self._sim, transient_failures=2, not_enrolled_after=3
        )
        sleeps: list[float] = []

        async def _sleep(seconds: float) -> None:
            sleeps.append(seconds)
            if len(sleeps) == 4:
                # The poll after NOT_DUE: time passes and renewal comes due.
                self._clock.advance(_MIDPOINT)
            if len(sleeps) == 6:
                # The loop no longer ends by itself once it is blocked, so the
                # test is what ends it -- two polls after the block is enough
                # to show the ticks are silent.
                raise _StopTheLoop()

        with self.assertRaises(_StopTheLoop):
            await self._manager(
                sim_api=flaky,
                sleep=_sleep,
                config=FlowServerIdentityConfig(
                    poll_interval_seconds=300.0,
                    initial_backoff_seconds=5.0,
                    max_backoff_seconds=600.0,
                ),
            ).async_runForever()

        # RETRY_LATER x2 -> 5, 10; CERTIFIED -> poll; NOT_DUE -> poll; then the
        # backend reports NotEnrolled, which blocks and polls on at the normal
        # interval rather than backing off or stopping.
        self.assertEqual(sleeps, [5.0, 10.0, 300.0, 300.0, 300.0, 300.0])
        # Frozen at the attempt that blocked: the two blocked ticks called
        # nothing.
        self.assertEqual(flaky.attempts, 4)
        self.assertEqual(len(self._sim.certified_infrastructure_keys), 1)
        self.assertEqual(
            self._logHandler.eventNames().count(
                flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
            ),
            1,
        )

    async def test_theRunLoopStopsWhenTheSecurityControllerIdentityExpires(
        self,
    ) -> None:
        # The one thing that does end this loop, and the reason it does:
        # `renewal.py` owns that state and drops readiness for it.
        sleeps: list[float] = []

        async def _sleep(seconds: float) -> None:
            sleeps.append(seconds)
            self._clock.advance(_PAST_EXPIRY)

        await self._manager(
            sim_api=self._sim,
            sleep=_sleep,
            config=FlowServerIdentityConfig(poll_interval_seconds=300.0),
        ).async_runForever()

        # CERTIFIED -> one poll, during which the certificate expires.
        self.assertEqual(sleeps, [300.0])
        self.assertEqual(len(self._sim.certified_infrastructure_keys), 1)
        record = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_NOT_ENROLLED_EVENT
        )
        assert record is not None
        self.assertEqual(record.__dict__["reason"], "certificate_expired")

    # ------------------------------------------------------------------- logs

    async def test_noKeyOrTokenMaterialReachesTheLogs(self) -> None:
        recording = _TokenRecordingSimApi(delegate=self._sim)

        outcome = await self._manager(sim_api=recording).async_ensureCertified()
        self.assertEqual(outcome, InfrastructureOutcome.CERTIFIED)
        imagePuller = self._manager(
            sim_api=recording, principal=self._imagePullerPrincipal
        )
        self.assertEqual(
            await imagePuller.async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        imagePullerToken = (await imagePuller.async_mintAccessToken()).token

        secrets: list[str] = []
        for token in [*recording.tokens, imagePullerToken]:
            secrets.append(token)
            secrets.extend(token.split("."))
        for principal in (self._flowServerPrincipal, self._imagePullerPrincipal):
            certified = await self._async_infrastructure(principal)
            assert certified is not None
            assert certified.certificate_der is not None
            infrastructureKey = self._wrapper.unwrap(certified.wrapped_private_key)
            csrDer = buildCsr(
                private_key=infrastructureKey, subject_principal=principal
            )
            for blob in (
                infrastructureKey.private_bytes_raw(),
                certified.wrapped_private_key,
                csrDer,
            ):
                secrets.extend([blob.hex(), str(blob), repr(blob)])

        self.assertIn(
            flow_server_identity.FLOW_SERVER_CERTIFIED_EVENT,
            self._logHandler.eventNames(),
        )
        for record in self._logHandler.records:
            haystack = " ".join(
                [str(record.getMessage())]
                + [str(value) for value in record.__dict__.values()]
            )
            for secret in secrets:
                self.assertNotIn(secret, haystack)

    # ------------------------------------------------------ image-puller

    def _eventRecords(self, event: str) -> list[logging.LogRecord]:
        return [
            record
            for record in list(self._logHandler.records)
            if record.__dict__.get(lumesof_logging.EVENT) == event
        ]

    async def test_theImagePullerKeyIsCertifiedAsItsOwnPrincipal(self) -> None:
        outcome = await self._manager(
            principal=self._imagePullerPrincipal
        ).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.CERTIFIED)
        self.assertEqual(
            self._imagePullerPrincipal,
            f"service:image-puller@{self._clusterId}-cluster.lumesof.dev",
        )
        self.assertEqual(
            self._sim.certified_infrastructure_keys[-1].target_principal,
            self._imagePullerPrincipal,
        )
        imagePuller = await self._async_infrastructure(self._imagePullerPrincipal)
        assert imagePuller is not None
        assert imagePuller.certificate_der is not None
        self.assertEqual(
            certificatePublicKeyRaw(imagePuller.certificate_der),
            self._wrapper.unwrap(imagePuller.wrapped_private_key)
            .public_key()
            .public_bytes_raw(),
        )
        # No Flow Server manager ran, so nothing was written for it.
        self.assertIsNone(await self._async_infrastructure(self._flowServerPrincipal))
        certified = self._logHandler.recordForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFIED_EVENT
        )
        assert certified is not None
        self.assertEqual(certified.__dict__["principal"], self._imagePullerPrincipal)

    async def test_twoManagersCertifyTwoRowsAgainstOneStore(self) -> None:
        flowServer = self._manager()
        imagePuller = self._manager(principal=self._imagePullerPrincipal)

        self.assertEqual(
            await flowServer.async_ensureCertified(), InfrastructureOutcome.CERTIFIED
        )
        self.assertEqual(
            await imagePuller.async_ensureCertified(), InfrastructureOutcome.CERTIFIED
        )

        requests = self._sim.certified_infrastructure_keys
        self.assertEqual(len(requests), 2)
        self.assertEqual(
            {request.target_principal for request in requests},
            {self._flowServerPrincipal, self._imagePullerPrincipal},
        )
        self.assertNotEqual(requests[0].idempotency_key, requests[1].idempotency_key)

        rows = {}
        for principal in (self._flowServerPrincipal, self._imagePullerPrincipal):
            row = await self._async_infrastructure(principal)
            assert row is not None
            assert row.certificate_der is not None
            # Each certificate certifies its own row's key, not the other's.
            self.assertEqual(
                certificatePublicKeyRaw(row.certificate_der),
                self._wrapper.unwrap(row.wrapped_private_key)
                .public_key()
                .public_bytes_raw(),
            )
            rows[principal] = row
        self.assertNotEqual(
            certificatePublicKeyRaw(rows[self._flowServerPrincipal].certificate_der),
            certificatePublicKeyRaw(rows[self._imagePullerPrincipal].certificate_der),
        )

    async def test_mintImagePullerAccessTokenVerifiesWithTheDefaultAudience(
        self,
    ) -> None:
        imagePuller = self._manager(principal=self._imagePullerPrincipal)
        self.assertEqual(
            await imagePuller.async_ensureCertified(), InfrastructureOutcome.CERTIFIED
        )
        certified = await self._async_infrastructure(self._imagePullerPrincipal)
        assert certified is not None
        assert certified.certificate_der is not None

        minted = await imagePuller.async_mintAccessToken()

        verified = verifyServiceAccessToken(
            minted.token,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                issuer=FAKE_TOKEN_ENV.simIssuer,
                audience=FAKE_TOKEN_ENV.ordinaryAudience,
                audience_policy=AudiencePolicy(ordinary=FAKE_TOKEN_ENV.ordinaryAudience),
            ),
        )
        self.assertEqual(
            verified.principal, parseServicePrincipal(self._imagePullerPrincipal)
        )
        self.assertEqual(verified.audience, {FAKE_TOKEN_ENV.ordinaryAudience})
        self.assertEqual(verified.expiresAtUnix - verified.issuedAtUnix, 3600)
        self.assertEqual(
            verified.keyId,
            parseDelegationCertificate(certified.certificate_der).keyId,
        )

    async def test_aConflictOnTheImagePullerKeyRegeneratesOnlyThatKey(self) -> None:
        self.assertEqual(
            await self._manager().async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        self.assertEqual(
            await self._manager(
                principal=self._imagePullerPrincipal
            ).async_ensureCertified(),
            InfrastructureOutcome.CERTIFIED,
        )
        flowServerBefore = await self._async_infrastructure(self._flowServerPrincipal)
        imagePullerBefore = await self._async_infrastructure(
            self._imagePullerPrincipal
        )
        assert imagePullerBefore is not None
        assert imagePullerBefore.certificate_der is not None
        self._clock.advance(_MIDPOINT)

        simApi = _ConflictingCertifySimApi(delegate=self._sim, conflicts=1)
        outcome = await self._manager(
            sim_api=simApi, principal=self._imagePullerPrincipal
        ).async_ensureCertified()

        self.assertEqual(outcome, InfrastructureOutcome.RENEWED)
        self.assertEqual(
            [request.target_principal for request in simApi.requests],
            [self._imagePullerPrincipal, self._imagePullerPrincipal],
        )
        imagePullerAfter = await self._async_infrastructure(
            self._imagePullerPrincipal
        )
        assert imagePullerAfter is not None
        assert imagePullerAfter.certificate_der is not None
        self.assertNotEqual(
            certificatePublicKeyRaw(imagePullerAfter.certificate_der),
            certificatePublicKeyRaw(imagePullerBefore.certificate_der),
        )
        self.assertEqual(
            certificatePublicKeyRaw(imagePullerAfter.certificate_der),
            self._wrapper.unwrap(imagePullerAfter.wrapped_private_key)
            .public_key()
            .public_bytes_raw(),
        )
        regenerated = self._eventRecords(
            flow_server_identity.FLOW_SERVER_KEY_REGENERATED_EVENT
        )
        self.assertEqual(len(regenerated), 1)
        self.assertEqual(
            regenerated[0].__dict__["principal"], self._imagePullerPrincipal
        )
        # The Flow Server row is byte-identical: same key, same certificate.
        self.assertEqual(
            await self._async_infrastructure(self._flowServerPrincipal),
            flowServerBefore,
        )

    async def test_aBlockedImagePullerDoesNotBlockTheFlowServerManager(self) -> None:
        disowning = _NotEnrolledCertifySimApi(delegate=self._sim)
        imagePuller = self._manager(
            sim_api=disowning, principal=self._imagePullerPrincipal
        )
        flowServer = self._manager()

        self.assertEqual(
            await imagePuller.async_ensureCertified(),
            InfrastructureOutcome.CERTIFICATION_BLOCKED,
        )
        self.assertEqual(
            await flowServer.async_ensureCertified(), InfrastructureOutcome.CERTIFIED
        )
        # And again: the block is the image-puller manager's alone.
        self.assertEqual(
            await imagePuller.async_ensureCertified(),
            InfrastructureOutcome.CERTIFICATION_BLOCKED,
        )
        self.assertEqual(disowning.attempts, 1)

        blocked = self._eventRecords(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT
        )
        self.assertEqual(len(blocked), 1)
        self.assertEqual(blocked[0].__dict__["principal"], self._imagePullerPrincipal)
        certified = self._eventRecords(
            flow_server_identity.FLOW_SERVER_CERTIFIED_EVENT
        )
        self.assertEqual(
            [record.__dict__["principal"] for record in certified],
            [self._flowServerPrincipal],
        )
        flowServerRow = await self._async_infrastructure(self._flowServerPrincipal)
        assert flowServerRow is not None
        self.assertIsNotNone(flowServerRow.certificate_der)

    # ------------------------------------------------------- fixture plumbing

    def _allocateFreePort(self) -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    def _resolveDbServerBinary(self) -> str:
        relpath = (
            "_main/lumecode/crdb/schemas/security_controller/"
            "security_controller_inmemory_db_server"
        )
        r = Runfiles.Create()
        if r is not None:
            resolved = r.Rlocation(relpath)
            if resolved and os.path.exists(resolved):
                return resolved

        testSrcDir = os.environ.get("TEST_SRCDIR")
        testWorkspace = os.environ.get("TEST_WORKSPACE", "_main")
        if testSrcDir:
            candidate = os.path.join(
                testSrcDir,
                testWorkspace,
                "lumecode/crdb/schemas/security_controller/"
                "security_controller_inmemory_db_server",
            )
            if os.path.exists(candidate):
                return candidate

        raise RuntimeError(
            "could not resolve security_controller_inmemory_db_server from runfiles"
        )

    def _startDbServer(self) -> "subprocess.Popen[str]":
        binaryPath = self._resolveDbServerBinary()
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"

        command = [
            binaryPath,
            f"--bind=unix://{self._socketDir}",
            "--database",
            "security_controller",
            "--sql-port",
            str(self._sqlPort),
            "--store-size",
            "1GiB",
        ]
        logger.info(
            "starting security_controller_inmemory_db_server: %s", " ".join(command)
        )

        proc = subprocess.Popen(
            command,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )

        def _readOutput() -> None:
            if proc.stdout is None:
                return
            for line in proc.stdout:
                self._serverOutput.append(line)
                logger.info(
                    "security_controller_inmemory_db_server: %s", line.rstrip()
                )

        threading.Thread(target=_readOutput, daemon=True).start()
        return proc

    def _stopDbServer(self) -> None:
        if self._serverProcess.poll() is None:
            self._serverProcess.terminate()
            try:
                self._serverProcess.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._serverProcess.kill()
                self._serverProcess.wait(timeout=5)

    async def async_waitForDbReady(self) -> None:
        deadline = time.monotonic() + self._startupTimeoutS
        socketPath = os.path.join(self._socketDir, f".s.PGSQL.{self._sqlPort}")
        lastError: Exception | None = None

        while time.monotonic() < deadline:
            if self._serverProcess.poll() is not None:
                outputTail = "".join(self._serverOutput[-120:])
                raise RuntimeError(
                    f"security_controller_inmemory_db_server exited early with code "
                    f"{self._serverProcess.returncode}\nRecent output:\n{outputTail}"
                )

            if not os.path.exists(socketPath):
                await asyncio.sleep(self._startupPollS)
                continue

            try:
                async with self._sessionMaker() as session:
                    # Wait for migrations to finish before CRUD begins.
                    await session.execute(
                        select(TabSecurityControllerIdentity.cluster_id).limit(1)
                    )
                return
            except Exception as exc:
                lastError = exc

            await asyncio.sleep(self._startupPollS)

        outputTail = "".join(self._serverOutput[-120:])
        raise RuntimeError(
            f"timed out waiting for the security_controller in-memory DB over UDS. "
            f"Last error: {lastError}\nRecent output:\n{outputTail}"
        )


class InfrastructureIdempotencyKeyTest(unittest.TestCase):
    """The pure keying rule, checked byte for byte rather than against itself."""

    def test_theIdempotencyKeyIsUnchangedWhenNothingWasRefused(self) -> None:
        """`refusal_bucket=None` is exactly the key that existed before it.

        The bucket exists so a refused generation can be re-asked under a key
        the frontend has never answered. It must not move any *other* key: a
        Security Controller that restarted mid-generation, or one built from a
        newer binary, has to send the same key for the same CSR and the same
        previous expiry, or the frontend issues a second certificate where it
        should have replayed the first.

        The expected values are computed here rather than by calling the
        function a second time, which would only assert that it agrees with
        itself.
        """
        csrDer = b"a-deterministic-ed25519-csr"
        expiresAt = datetime.datetime(
            2026, 9, 8, 15, 30, tzinfo=datetime.timezone.utc
        )

        self.assertEqual(
            infrastructureIdempotencyKey(
                csr_der=csrDer, previous_certificate_expires_at=None
            ),
            hashlib.sha256(csrDer + b"\n" + b"initial").hexdigest(),
        )
        self.assertEqual(
            infrastructureIdempotencyKey(
                csr_der=csrDer,
                previous_certificate_expires_at=expiresAt,
                refusal_bucket=None,
            ),
            hashlib.sha256(
                csrDer + b"\n" + expiresAt.isoformat().encode("utf-8")
            ).hexdigest(),
        )

    def test_aRefusalBucketMovesTheKey(self) -> None:
        """Every distinct bucket is a distinct key, and `None` is the base key.

        The bucket is the wall-clock hour of the ask rather than a count of
        refusals, so the keys a restarted process sends are decided by the
        clock and cannot walk back over hours the frontend has already
        answered. What this asserts is the part that makes that work: distinct
        buckets never collide, and no bucket collides with the un-suffixed key.
        """
        csrDer = b"a-deterministic-ed25519-csr"
        baseKey = infrastructureIdempotencyKey(
            csr_der=csrDer, previous_certificate_expires_at=None
        )

        keys = [
            infrastructureIdempotencyKey(
                csr_der=csrDer,
                previous_certificate_expires_at=None,
                refusal_bucket=bucket,
            )
            for bucket in (487_890, 487_891, 487_892)
        ]

        self.assertEqual(len(set(keys)), 3, keys)
        self.assertNotIn(baseKey, keys)
        self.assertEqual(
            keys[0],
            hashlib.sha256(csrDer + b"\n" + b"initial#refused-487890").hexdigest(),
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
