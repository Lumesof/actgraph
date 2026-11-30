"""Tests for `Renewer` against a real database and the real SIM API fake.

Every test starts by enrolling for real through `Enroller`, so the identity row
holds a genuine Ed25519 key, a genuine PKCS#10 CSR and a genuine X.509
certificate issued by `FakeSimApi` over the security schema's own in-memory
PostgreSQL, reached over a UNIX domain socket. Renewal then runs against that
state: real key generation, real CSR construction, real AES-GCM wrapping, the
real `SecurityStore` transaction that promotes a replacement, and the real
`ServiceIdentityTokenMinter` minting the token the rotation is authenticated
with. The fake verifies that token exactly as the real frontend would --
signature, issuer, audience, expiry and subject -- so a rotation authenticated
with the wrong key or the wrong principal is rejected here rather than passing
a test the real backend would fail.

Three things are injected, and all three are genuinely external: the Service
Identity Manager (the fake, or a thin `SimApi` that delegates to it), the
clock, and `sleep`. There is no `unittest.mock` here.
"""

from __future__ import annotations

import dataclasses
import asyncio
import datetime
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
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.logging import lumesof_logging
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabSecurityControllerIdentity,
    TabSecurityControllerReplacement,
)
from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    EnrollSecurityControllerRequest,
    IssuedCertificate,
    NotEnrolled,
    RotateSecurityControllerRequest,
    TransientSimApiError,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import (
    AudiencePolicy,
    ServiceTokenVerifierConfig,
    parseServicePrincipal,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_IDENTITY_AUDIENCE,
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
    FAKE_TOKEN_ENV,
)
from lumecode.actgraph.security_controller import renewal
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
    certificateMatchesKey,
    csrMatchesKey,
    generateOperationalKey,
    securityControllerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import (
    ReplacementAlreadyExists,
    ReplacementRecord,
    SecurityStore,
)
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentConfig,
    EnrollmentOutcome,
    Enroller,
)
from lumecode.actgraph.security_controller.health_report import (
    MintedAccessToken,
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.security_controller.renewal import (
    RenewalConfig,
    RenewalIntegrityError,
    RenewalOutcome,
    Renewer,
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


class _NextSchemeKeyWrapper:
    """A real wrapper announcing a scheme the row on disk was not written under.

    Both methods delegate to the real `ClusterSecretKeyWrapper`, so the only
    thing that differs is the name in `scheme`: a Security Controller rolled
    forward onto a second wrap scheme, reading a row an older one wrote. It is
    the only honest way to produce the mismatch, because the schema's CHECK
    constraint permits exactly one scheme name and no row carrying another can
    be written.
    """

    scheme = "cluster-secret-aes256gcm-v2"

    def __init__(self, *, delegate: ClusterSecretKeyWrapper) -> None:
        self._delegate = delegate

    def wrap(self, private_key: ed25519.Ed25519PrivateKey) -> bytes:
        return self._delegate.wrap(private_key)

    def unwrap(self, wrapped: bytes) -> ed25519.Ed25519PrivateKey:
        return self._delegate.unwrap(wrapped)


class _StoppedAfterDiscard(Exception):
    """Raised by `_CreateRefusingStore` once the discard has happened."""


class _CreateRefusingStore(SecurityStore):
    """The real store, stopped at the moment it would write the fresh row.

    Every read and the discarding delete are the real store against the real
    database; only `async_createReplacement` is intercepted, and it raises
    rather than writing. That is not a convenience -- the row a Security
    Controller on a second wrap scheme would generate carries that scheme's
    name, which the schema's one-value CHECK constraint cannot hold until it is
    widened. Stopping here keeps the assertion on the branch under test: the
    mismatch was diagnosed, logged, and the unusable row deleted.
    """

    def __init__(self, *, session_maker) -> None:
        super().__init__(session_maker=session_maker)
        self.create_calls = 0

    async def async_createReplacement(
        self,
        *,
        cluster_id: uuid.UUID,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        csr_der: bytes,
    ) -> None:
        self.create_calls += 1
        raise _StoppedAfterDiscard(
            f"the fresh replacement for cluster {cluster_id} would be written "
            f"under scheme {wrap_scheme}"
        )


class _ReplacementSwappingRotateSimApi:
    """Swaps the replacement row for a fresh one while the rotation is in flight.

    This is a peer Security Controller for the same cluster reaching
    `_replacementIsUsable`, deciding the row in flight is unusable, discarding
    it and generating its own -- which is what the new discard trigger makes
    possible at any moment. Both halves are the real store against the real
    database; the only thing this class adds is the interleaving, which is
    otherwise a matter of timing no test can pin down.

    The rotation itself is delegated untouched, so the certificate that comes
    back really is the one the Service Identity Manager issued for the CSR the
    caller sent -- the caller's own replacement key, not the row's.
    """

    def __init__(self, *, delegate: FakeSimApi, store: SecurityStore, wrapper) -> None:
        self._delegate = delegate
        self._store = store
        self._wrapper = wrapper
        self.swapped_csr: bytes | None = None

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        issued = await self._delegate.async_rotateSecurityController(
            bearer_token=bearer_token, request=request
        )
        if self.swapped_csr is None:
            privateKey = generateOperationalKey()
            csrDer = buildCsr(
                private_key=privateKey,
                subject_principal=securityControllerPrincipal(request.cluster_id),
            )
            await self._store.async_deleteReplacement(cluster_id=request.cluster_id)
            await self._store.async_createReplacement(
                cluster_id=request.cluster_id,
                wrapped_private_key=self._wrapper.wrap(privateKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=csrDer,
            )
            self.swapped_csr = csrDer
        return issued


class _NextSchemeReplacementStore(SecurityStore):
    """The real store, reporting the replacement row under the next scheme.

    A re-wrap migration moves rows one at a time, so the state it passes
    through is exactly this one: a replacement row already carried forward to
    the new scheme beside an identity row still on the old. The schema's
    one-value CHECK constraint -- which that migration is what widens -- is why
    the row cannot simply be written that way, and why only the name reported
    for it is changed here. Every byte, every other column, and every write are
    the real store's.
    """

    def __init__(self, *, session_maker, scheme: str) -> None:
        super().__init__(session_maker=session_maker)
        self._scheme = scheme

    async def async_loadReplacement(self, *, cluster_id: uuid.UUID):
        record = await super().async_loadReplacement(cluster_id=cluster_id)
        if record is None:
            return None
        return ReplacementRecord(
            cluster_id=record.cluster_id,
            wrapped_private_key=record.wrapped_private_key,
            wrap_scheme=self._scheme,
            csr_der=record.csr_der,
            created_at=record.created_at,
        )


class _PeerWinsReplacementStore(SecurityStore):
    """A peer Security Controller under the next wrap scheme wins the create race.

    `_replacementIsUsable` screens a replacement this process *loaded*. The row
    that comes back after `ReplacementAlreadyExists` never went through it: it
    is a peer's, written between this process's load and its insert, and until
    the guard was added nothing compared its scheme with this binary's before
    handing its bytes to `unwrap`.

    Everything the peer does here is the real store: a real Ed25519 key, a real
    CSR over the real Security Controller principal, wrapped by the real
    wrapper and inserted through the real `async_createReplacement`. Only the
    scheme *reported* for the row is the next one, for the reason
    `_NextSchemeReplacementStore` gives -- the schema's one-value CHECK
    constraint cannot hold a second name until the re-wrap migration widens it.
    """

    def __init__(self, *, session_maker, wrapper, scheme: str) -> None:
        super().__init__(session_maker=session_maker)
        self._wrapper = wrapper
        self._scheme = scheme
        self.peer_csr_der: bytes | None = None

    async def async_createReplacement(
        self, *, cluster_id: uuid.UUID, wrapped_private_key: bytes,
        wrap_scheme: str, csr_der: bytes,
    ) -> None:
        if self.peer_csr_der is None:
            peerKey = generateOperationalKey()
            self.peer_csr_der = buildCsr(
                private_key=peerKey,
                subject_principal=securityControllerPrincipal(cluster_id),
            )
            await super().async_createReplacement(
                cluster_id=cluster_id,
                wrapped_private_key=self._wrapper.wrap(peerKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=self.peer_csr_der,
            )
        raise ReplacementAlreadyExists(
            f"cluster {cluster_id} already has a replacement in flight"
        )

    async def async_loadReplacement(self, *, cluster_id: uuid.UUID):
        record = await super().async_loadReplacement(cluster_id=cluster_id)
        if record is None:
            return None
        return ReplacementRecord(
            cluster_id=record.cluster_id,
            wrapped_private_key=record.wrapped_private_key,
            wrap_scheme=self._scheme,
            csr_der=record.csr_der,
            created_at=record.created_at,
        )


class _ProcessKilled(Exception):
    """Stands in for the pod being killed mid-rotation."""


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

    def recordsForEvent(self, event: str) -> list[logging.LogRecord]:
        return [
            record
            for record in list(self.records)
            if record.__dict__.get(lumesof_logging.EVENT) == event
        ]


class _TransientRotateSimApi:
    """A `SimApi` whose first `n` rotations fail transiently, then delegates."""

    def __init__(self, *, delegate: FakeSimApi, transient_failures: int = 0) -> None:
        self._delegate = delegate
        self._remainingFailures = transient_failures
        self.attempts = 0

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        if self._remainingFailures > 0:
            self._remainingFailures -= 1
            raise TransientSimApiError("the frontend is briefly unreachable")
        return await self._delegate.async_rotateSecurityController(
            bearer_token=bearer_token, request=request
        )


class _CrashingRotateSimApi:
    """A `SimApi` whose first rotation kills the process before it is sent."""

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.attempts = 0

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        if self.attempts == 1:
            raise _ProcessKilled("the pod was killed before the rotation was sent")
        return await self._delegate.async_rotateSecurityController(
            bearer_token=bearer_token, request=request
        )


class _DifferentKeyRotateSimApi:
    """A `SimApi` that certifies a key the caller never asked about.

    It swaps the CSR for one built over a key of its own before delegating,
    which is what a compromised or buggy frontend looks like from here.
    """

    def __init__(self, *, delegate: FakeSimApi, principal: str) -> None:
        self._delegate = delegate
        self._principal = principal
        self.substituted_key = generateOperationalKey()

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_rotateSecurityController(
            bearer_token=bearer_token,
            request=RotateSecurityControllerRequest(
                cluster_id=request.cluster_id,
                csr_der=buildCsr(
                    private_key=self.substituted_key,
                    subject_principal=self._principal,
                ),
            ),
        )


class _NotEnrolledRotateSimApi:
    """A `SimApi` that answers every rotation with `NotEnrolled`.

    The fake raises this only for a cluster with no initial certificate, and
    the state under test is the inconsistent one the fake cannot represent: a
    Security Controller holding a certificate the backend has no record of. The
    bearer of every attempt is kept, so a test can prove no second token was
    ever minted and presented.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.attempts = 0
        self.bearers: list[str] = []

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        self.bearers.append(bearer_token)
        raise NotEnrolled(
            f"cluster {request.cluster_id} has no initial certificate"
        )


class _CommitThenLoseRotateSimApi:
    """The backend's rotation idempotency, with the first response lost.

    The first rotation is delegated to the fake, so the certificate really is
    committed there, and only then does the call fail transiently -- the
    "committed but never delivered" case. Afterwards the committed CSR is the
    only one that can be replayed: different bytes get
    `AlreadyCertifiedDifferentCsr`, exactly as the real frontend keys
    idempotency on the canonical CSR hash.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self._committedCsr: bytes | None = None
        self.attempts = 0

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        if self._committedCsr is None:
            issued = await self._delegate.async_rotateSecurityController(
                bearer_token=bearer_token, request=request
            )
            self._committedCsr = request.csr_der
            del issued  # the response never reached the caller
            raise TransientSimApiError(
                "the rotation was committed but the response was never delivered"
            )
        if request.csr_der != self._committedCsr:
            raise AlreadyCertifiedDifferentCsr(
                f"cluster {request.cluster_id} is already committed to another key"
            )
        return await self._delegate.async_rotateSecurityController(
            bearer_token=bearer_token, request=request
        )


class _RecordingMinter:
    """Mints for real and counts it, so "no token minted" is checkable."""

    def __init__(self, delegate: ServiceIdentityTokenMinter) -> None:
        self._delegate = delegate
        self.minted: list[MintedAccessToken] = []

    def mintAccessToken(self, **kwargs) -> MintedAccessToken:
        minted = self._delegate.mintAccessToken(**kwargs)
        self.minted.append(minted)
        return minted


class _GarbageTokenMinter:
    """Mints for real, then presents a token that is not the minted one.

    This is how a rejected credential is produced without stubbing the minter:
    the key, the certificate and the minting are real, and only the bytes on
    the wire are wrong, which is exactly what the frontend rejects.
    """

    def __init__(self, delegate: ServiceIdentityTokenMinter) -> None:
        self._delegate = delegate
        self.minted: list[MintedAccessToken] = []

    def mintAccessToken(self, **kwargs) -> MintedAccessToken:
        minted = self._delegate.mintAccessToken(**kwargs)
        self.minted.append(minted)
        return MintedAccessToken(
            token="not.a.token",
            token_id=minted.token_id,
            issued_at_unix=minted.issued_at_unix,
            expires_at_unix=minted.expires_at_unix,
        )


class _OtherClusterMinter:
    """Mints a real, valid token belonging to a different cluster.

    The minter refuses to put a subject on a token that the certificate does
    not certify, so "a token for the wrong principal" cannot be produced by
    lying about the subject alone -- it takes another cluster's real key and
    real certificate, which is what a neighbouring Security Controller holds.
    That token is valid; it is simply not ours, and the frontend must refuse it.
    """

    def __init__(
        self,
        delegate: ServiceIdentityTokenMinter,
        *,
        private_key: ed25519.Ed25519PrivateKey,
        certificate_der: bytes,
        subject: str,
    ) -> None:
        self._delegate = delegate
        self._privateKey = private_key
        self._certificateDer = certificate_der
        self._subject = subject

    def mintAccessToken(self, **kwargs) -> MintedAccessToken:
        kwargs["private_key"] = self._privateKey
        kwargs["certificate_der"] = self._certificateDer
        kwargs["subject"] = self._subject
        return self._delegate.mintAccessToken(**kwargs)


def certificatePublicKeyRaw(certificate_der: bytes) -> bytes:
    """The raw Ed25519 public key a certificate certifies."""
    publicKey = x509.load_der_x509_certificate(certificate_der).public_key()
    assert isinstance(publicKey, ed25519.Ed25519PublicKey)
    return publicKey.public_bytes_raw()


class RenewalTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="renewal_test_")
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
        self._minter = ServiceIdentityTokenMinter(self._clock, issuer=FAKE_TOKEN_ENV.simIssuer)

        self._tokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        with open(self._tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self._sim.mintBootstrapToken(self._clusterId)}\n")

        self._logHandler = _EventCapturingHandler()
        packageLogger = logging.getLogger(renewal.__name__.rsplit(".", 1)[0])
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

    # ---------------------------------------------------------- renewal setup

    async def async_enrollForReal(self) -> None:
        """Reach the state renewal starts from, through the real enroller."""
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

    async def async_enrollAnotherCluster(
        self,
    ) -> tuple[ed25519.Ed25519PrivateKey, bytes, str]:
        """Enroll a second cluster in the fake and return its real credential."""
        otherClusterId = uuid.uuid4()
        self._sim.registerCluster(otherClusterId, uuid.uuid4())
        principal = securityControllerPrincipal(otherClusterId)
        privateKey = generateOperationalKey()
        issued = await self._sim.async_enrollSecurityController(
            bearer_token=self._sim.mintBootstrapToken(otherClusterId),
            request=EnrollSecurityControllerRequest(
                cluster_id=otherClusterId,
                csr_der=buildCsr(
                    private_key=privateKey, subject_principal=principal
                ),
            ),
        )
        return privateKey, issued.certificate_der, principal

    def _renewer(
        self,
        *,
        sim_api=None,
        sleep=None,
        minter=None,
        config=None,
        on_unrecoverable=None,
        store=None,
        wrapper=None,
    ) -> Renewer:
        return Renewer(
            config=config if config is not None else RenewalConfig(),
            store=store if store is not None else self._store,
            wrapper=wrapper if wrapper is not None else self._wrapper,
            sim_api=sim_api if sim_api is not None else self._sim,
            minter=minter if minter is not None else self._minter,
            cluster_id=self._clusterId,
            clock=self._clock,
            sleep=sleep if sleep is not None else _RecordingSleep(),
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            on_unrecoverable=on_unrecoverable,
        )

    def _twinSim(self, *, audience: str) -> FakeSimApi:
        """A second fake authority over this one's root that verifies `audience`.

        It has never seen this cluster enroll, and recovers the enrollment from
        the first operational token it verifies -- the served fake authority's
        restart behaviour. So it accepts exactly what `self._sim` accepts, save
        that its cluster routes verify `audience`: two twins that differ only
        there isolate the `aud` of the token renewal presents.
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

    async def _async_replacement(self):
        return await self._store.async_loadReplacement(cluster_id=self._clusterId)

    async def _async_flipAReplacementByte(self, column: str) -> None:
        """Corrupt one byte of a replacement bytea column through the ORM."""
        replacement = await self._async_replacement()
        assert replacement is not None
        original: bytes = getattr(replacement, column)
        self.assertTrue(original, f"{column} is empty; nothing to corrupt")
        mutated = bytearray(original)
        mutated[len(mutated) // 2] ^= 0xFF
        async with self._sessionMaker() as session:
            await session.execute(
                update(TabSecurityControllerReplacement)
                .where(
                    TabSecurityControllerReplacement.cluster_id == self._clusterId
                )
                .values(**{column: bytes(mutated)})
            )
            await session.commit()

    # ------------------------------------------------------------- due window

    async def test_renewalIsNotDueBeforeTheMidpoint(self) -> None:
        self._clock.advance(_BEFORE_MIDPOINT)
        before = await self._async_identity()

        outcome = await self._renewer().async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.NOT_DUE)
        self.assertEqual(self._sim.rotate_requests, [])
        self.assertIsNone(await self._async_replacement())
        after = await self._async_identity()
        self.assertEqual(after.certificate_der, before.certificate_der)
        self.assertEqual(after.wrapped_private_key, before.wrapped_private_key)

    async def test_aCertificateWithoutTheLeafProfileBlocksAndIsNotPromoted(
        self,
    ) -> None:
        """SIM answers the rotation with a certificate that is not a leaf.

        The whole point of the gate: `certificateMatchesKey` alone says yes to
        this certificate -- it really does certify the replacement key -- so
        before the gate it was promoted, and the very next mint raised a bare
        `ValueError` out of the minter, inside the supervised renewal loop.

        Blocked rather than retried, which is the same answer
        `flow_server_identity.py` gives to the same bytes. Retrying was tried
        and withdrawn: it rested on a rotation being a fresh certificate every
        time, and nothing says so. The identity design specifies CSR replay for
        *enrollment*; `FakeSimApi.rotate` issuing anew on every call is the fake
        being generous, not a contract SIM owes. Asking again therefore buys a
        chance of recovery that is not promised, and pays one rotate call and
        one mint per poll for it, against a backend already misbehaving.

        Asserted on the store and on the call count, not on the outcome alone:
        the identity row still holds the certificate and the key it held before,
        the replacement row is still there because a rotation SIM has committed
        must not be regenerated, and across three ticks exactly one rotate
        request was ever sent.
        """
        before = await self._async_identity()
        self._sim.issueWithoutLeafProfile = True
        self._clock.advance(_MIDPOINT)
        renewer = self._renewer()

        with self.assertLogs(level=logging.ERROR) as captured:
            outcome = await renewer.async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWAL_BLOCKED)
        self.assertEqual(len(self._sim.rotate_requests), 1)
        after = await self._async_identity()
        self.assertEqual(after.certificate_der, before.certificate_der)
        self.assertEqual(after.wrapped_private_key, before.wrapped_private_key)
        replacement = await self._async_replacement()
        self.assertIsNotNone(replacement)
        blocked = [
            record
            for record in captured.records
            if getattr(record, "event", None) == renewal.RENEWAL_BLOCKED_EVENT
        ]
        self.assertEqual(len(blocked), 1)
        self.assertEqual(blocked[0].__dict__.get("reason"), "certificate_profile")
        self.assertIn("INVALID_HEADER", blocked[0].getMessage())

        # Said once, and nothing is sent again. Two more ticks, still one
        # rotate request in total, and no second ERROR.
        with self.assertNoLogs(level=logging.ERROR):
            for _ in range(2):
                self.assertEqual(
                    await renewer.async_renewOnce(),
                    RenewalOutcome.RENEWAL_BLOCKED,
                )
        self.assertEqual(len(self._sim.rotate_requests), 1)

        # And a Service Identity Manager that starts meeting SIM design §8 is
        # *not* re-asked by this process: the block is permanent, and the
        # cluster idles until the certificate expires. That is deliberate --
        # `RotateSecurityController` is not obliged to reissue for a CSR it has
        # already answered, so a tick that asked again would usually get the
        # same unusable bytes back.
        self._sim.issueWithoutLeafProfile = False
        self.assertEqual(
            await renewer.async_renewOnce(), RenewalOutcome.RENEWAL_BLOCKED
        )
        self.assertEqual(len(self._sim.rotate_requests), 1)
        stillBlocked = await self._async_identity()
        self.assertEqual(stillBlocked.certificate_der, before.certificate_der)

    async def test_renewalAtTheMidpointRotatesTheKeyAndCertificate(self) -> None:
        before = await self._async_identity()
        self._clock.advance(_MIDPOINT)

        outcome = await self._renewer().async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWED)
        after = await self._async_identity()
        assert after.certificate_der is not None
        self.assertNotEqual(after.wrapped_private_key, before.wrapped_private_key)
        self.assertNotEqual(after.certificate_der, before.certificate_der)
        newKey = self._wrapper.unwrap(after.wrapped_private_key)
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=after.certificate_der, private_key=newKey
            )
        )
        self.assertEqual(
            certificatePublicKeyRaw(after.certificate_der),
            newKey.public_key().public_bytes_raw(),
        )
        # The replacement row is gone: promotion is one transaction.
        self.assertIsNone(await self._async_replacement())
        self.assertEqual(after.certificate_issued_at, self._clock())
        self.assertEqual(
            after.certificate_expires_at, self._clock() + _CERTIFICATE_LIFETIME
        )
        # Design §4 and identity design §10.4: the rotation carries the cluster
        # and the CSR, and nothing else. No OTP, no recovery credential.
        self.assertEqual(
            self._sim.rotate_requests,
            [
                RotateSecurityControllerRequest(
                    cluster_id=self._clusterId, csr_der=after.enrollment_csr_der
                )
            ],
        )

    async def test_theRotationTokenIsMintedWithTheCurrentIdentity(self) -> None:
        before = await self._async_identity()
        assert before.certificate_der is not None
        self._clock.advance(_MIDPOINT)
        recordedTokens: list[str] = []

        class _TokenRecordingSimApi:
            def __init__(self, delegate: FakeSimApi) -> None:
                self._delegate = delegate

            async def async_rotateSecurityController(
                self, *, bearer_token: str, request
            ) -> IssuedCertificate:
                recordedTokens.append(bearer_token)
                return await self._delegate.async_rotateSecurityController(
                    bearer_token=bearer_token, request=request
                )

        outcome = await self._renewer(
            sim_api=_TokenRecordingSimApi(self._sim)
        ).async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWED)
        self.assertEqual(len(recordedTokens), 1)
        # Verified the way the frontend verifies it, against the trust anchor.
        verified = verifyServiceAccessToken(
            recordedTokens[0],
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
        # The services audience `sim.api` verifies on its cluster routes (SIM
        # design §5; unified design §4.4), not the fleet audience every service
        # accepts, nor the identity audience, which is for federation only.
        self.assertEqual(verified.audience, {FAKE_AUTHORITY_SERVICES_AUDIENCE})
        self.assertEqual(verified.expiresAtUnix - verified.issuedAtUnix, 3600)
        # It was signed by the key the *old* certificate certifies: the
        # credential is the identity being replaced, not the replacement.
        oldKey = self._wrapper.unwrap(before.wrapped_private_key)
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=before.certificate_der, private_key=oldKey
            )
        )

    async def test_theRotationTokenIsAcceptedOnlyByTheServicesAudience(
        self,
    ) -> None:
        """A fake verifying `lumesof.dev` or the identity audience refuses the
        rotation; its services twin, otherwise identical, accepts it (SIM
        design §5, §8; unified design §4.4)."""
        self._clock.advance(_MIDPOINT)
        for audience in (FAKE_TOKEN_ENV.ordinaryAudience, FAKE_AUTHORITY_IDENTITY_AUDIENCE):
            with self.subTest(audience=audience):
                otherSim = self._twinSim(audience=audience)

                refused = await self._renewer(sim_api=otherSim).async_renewOnce()

                self.assertEqual(refused, RenewalOutcome.RETRY_LATER)
                self.assertEqual(otherSim.rotate_requests, [])
                retryRecord = self._logHandler.recordForEvent(renewal.RENEWAL_RETRY_EVENT)
                assert retryRecord is not None
                self.assertEqual(retryRecord.__dict__["reason"], "Unauthorized")

        servicesSim = self._twinSim(audience=FAKE_AUTHORITY_SERVICES_AUDIENCE)
        accepted = await self._renewer(sim_api=servicesSim).async_renewOnce()

        self.assertEqual(accepted, RenewalOutcome.RENEWED)
        self.assertEqual(len(servicesSim.rotate_requests), 1)

    # ------------------------------------------------ crash before the rotate

    async def test_aCrashBeforeTheRotationReplaysThePersistedCsr(self) -> None:
        self._clock.advance(_MIDPOINT)
        crashing = _CrashingRotateSimApi(delegate=self._sim)

        with self.assertRaises(_ProcessKilled):
            await self._renewer(sim_api=crashing).async_renewOnce()

        # Invariant: the replacement key and CSR were durable before the call.
        persisted = await self._async_replacement()
        assert persisted is not None
        beforeRestart = await self._async_identity()

        # A new process: new Renewer, same store, same fake.
        outcome = await self._renewer().async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWED)
        self.assertEqual(len(self._sim.rotate_requests), 1)
        self.assertEqual(self._sim.rotate_requests[0].csr_der, persisted.csr_der)
        after = await self._async_identity()
        self.assertEqual(after.enrollment_csr_der, persisted.csr_der)
        self.assertEqual(after.wrapped_private_key, persisted.wrapped_private_key)
        self.assertNotEqual(
            after.wrapped_private_key, beforeRestart.wrapped_private_key
        )
        self.assertIsNone(await self._async_replacement())

    # ---------------------------------------------------- integrity of the swap

    async def test_aCertificateForADifferentKeyIsRefusedAndTheReplacementKept(
        self,
    ) -> None:
        self._clock.advance(_MIDPOINT)
        before = await self._async_identity()
        substituting = _DifferentKeyRotateSimApi(
            delegate=self._sim, principal=self._principal
        )

        with self.assertRaises(RenewalIntegrityError):
            await self._renewer(sim_api=substituting).async_renewOnce()

        after = await self._async_identity()
        self.assertEqual(after.wrapped_private_key, before.wrapped_private_key)
        self.assertEqual(after.certificate_der, before.certificate_der)
        self.assertEqual(after.certificate_issued_at, before.certificate_issued_at)
        self.assertEqual(after.certificate_expires_at, before.certificate_expires_at)
        self.assertEqual(after.enrollment_csr_der, before.enrollment_csr_der)
        retained = await self._async_replacement()
        assert retained is not None

        # An honest frontend completes the same rotation, same CSR bytes.
        outcome = await self._renewer().async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWED)
        self.assertEqual(self._sim.rotate_requests[-1].csr_der, retained.csr_der)
        renewed = await self._async_identity()
        self.assertEqual(renewed.wrapped_private_key, retained.wrapped_private_key)

    # ------------------------------------ integrity of the persisted replacement

    async def test_aCorruptReplacementIsDiscardedAndRegenerated(self) -> None:
        """A damaged in-flight replacement must not be replayed forever.

        Rotation is not one-shot: nothing was committed to those CSR bytes, so
        the only thing replaying them buys is a rejection every 36 hours. The
        row is deleted, a fresh replacement is generated, and the rotation this
        tick completes with the new bytes.
        """
        self._clock.advance(_MIDPOINT)
        before = await self._async_identity()

        # Reach the state a crash leaves: a persisted replacement, unsent.
        crashing = _CrashingRotateSimApi(delegate=self._sim)
        with self.assertRaises(_ProcessKilled):
            await self._renewer(sim_api=crashing).async_renewOnce()
        persisted = await self._async_replacement()
        assert persisted is not None
        self.assertEqual(self._sim.rotate_requests, [])

        await self._async_flipAReplacementByte("csr_der")
        corrupted = await self._async_replacement()
        assert corrupted is not None
        self.assertNotEqual(corrupted.csr_der, persisted.csr_der)

        outcome = await self._renewer().async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWED)
        discarded = self._logHandler.recordForEvent(
            renewal.REPLACEMENT_DISCARDED_EVENT
        )
        self.assertIsNotNone(discarded)
        assert discarded is not None
        self.assertEqual(discarded.levelno, logging.ERROR)
        self.assertEqual(discarded.__dict__["column"], "csr_der")

        # Exactly one rotation, and with neither the crashed nor the corrupt
        # bytes: a freshly generated CSR the new identity row now carries.
        self.assertEqual(len(self._sim.rotate_requests), 1)
        after = await self._async_identity()
        rotatedCsr = self._sim.rotate_requests[0].csr_der
        self.assertEqual(rotatedCsr, after.enrollment_csr_der)
        self.assertNotEqual(rotatedCsr, persisted.csr_der)
        self.assertNotEqual(rotatedCsr, corrupted.csr_der)

        assert after.certificate_der is not None
        newKey = self._wrapper.unwrap(after.wrapped_private_key)
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=after.certificate_der, private_key=newKey
            )
        )
        self.assertTrue(csrMatchesKey(csr_der=rotatedCsr, private_key=newKey))
        self.assertNotEqual(after.wrapped_private_key, before.wrapped_private_key)
        self.assertNotEqual(
            after.wrapped_private_key, corrupted.wrapped_private_key
        )
        # Promotion is still one transaction: no replacement row survives.
        self.assertIsNone(await self._async_replacement())

    async def test_aReplacementWithAnUnwrappableKeyIsDiscardedAndRegenerated(
        self,
    ) -> None:
        self._clock.advance(_MIDPOINT)
        crashing = _CrashingRotateSimApi(delegate=self._sim)
        with self.assertRaises(_ProcessKilled):
            await self._renewer(sim_api=crashing).async_renewOnce()
        persisted = await self._async_replacement()
        assert persisted is not None

        await self._async_flipAReplacementByte("wrapped_private_key")

        outcome = await self._renewer().async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWED)
        discarded = self._logHandler.recordForEvent(
            renewal.REPLACEMENT_DISCARDED_EVENT
        )
        assert discarded is not None
        self.assertEqual(discarded.levelno, logging.ERROR)
        self.assertEqual(discarded.__dict__["column"], "wrapped_private_key")
        self.assertEqual(len(self._sim.rotate_requests), 1)
        self.assertNotEqual(self._sim.rotate_requests[0].csr_der, persisted.csr_der)
        self.assertIsNone(await self._async_replacement())

    async def test_aReplacementWrappedUnderAnUnknownSchemeIsDiscardedNotReplayed(
        self,
    ) -> None:
        """The renewal half of the guard: an unreadable scheme is thrown away.

        Nothing is committed to a replacement CSR until it is promoted, so a
        replacement this binary cannot read costs nothing to discard and would
        block renewal forever if it were kept. The store refuses the write that
        would follow, which is where the test stops -- see
        `_CreateRefusingStore` -- because generating the fresh row is the part
        the schema cannot express yet, and it is not the part under test.
        """
        self._clock.advance(_MIDPOINT)
        crashing = _CrashingRotateSimApi(delegate=self._sim)
        with self.assertRaises(_ProcessKilled):
            await self._renewer(sim_api=crashing).async_renewOnce()
        persisted = await self._async_replacement()
        assert persisted is not None
        self.assertEqual(persisted.wrap_scheme, "cluster-secret-aes256gcm-v1")
        refusingStore = _CreateRefusingStore(session_maker=self._sessionMaker)

        with self.assertRaises(_StoppedAfterDiscard):
            await self._renewer(
                store=refusingStore,
                wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper),
            ).async_renewOnce()

        discarded = self._logHandler.recordForEvent(
            renewal.REPLACEMENT_DISCARDED_EVENT
        )
        assert discarded is not None
        self.assertEqual(discarded.levelno, logging.ERROR)
        self.assertEqual(discarded.__dict__["column"], "wrap_scheme")
        self.assertEqual(
            discarded.__dict__["found_wrap_scheme"], "cluster-secret-aes256gcm-v1"
        )
        self.assertEqual(
            discarded.__dict__["expected_wrap_scheme"], "cluster-secret-aes256gcm-v2"
        )
        # The unusable row is gone and the bytes were never rotated with.
        self.assertIsNone(await self._async_replacement())
        self.assertEqual(refusingStore.create_calls, 1)
        self.assertEqual(self._sim.rotate_requests, [])
        # The identity itself is untouched: its certificate still works.
        identity = await self._async_identity()
        self.assertIsNotNone(identity.certificate_der)

    async def test_aSwappedReplacementRowIsNotPromotedOver(self) -> None:
        """The rotation was issued for a row that is no longer the row in flight.

        Promotion used to copy whatever replacement row existed onto the
        identity, so a peer that discarded this rotation's replacement and
        created its own between the request and the response would have its key
        installed under a certificate issued over a different one: an identity
        row that looks renewed and can prove possession of nothing. The
        promotion now names the CSR the rotation was issued for, the store
        refuses to write against any other, and this renewer drops the response
        instead.
        """
        self._clock.advance(_MIDPOINT)
        before = await self._async_identity()
        assert before.certificate_der is not None
        swapping = _ReplacementSwappingRotateSimApi(
            delegate=self._sim, store=self._store, wrapper=self._wrapper
        )

        outcome = await self._renewer(sim_api=swapping).async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RETRY_LATER)
        dropped = self._logHandler.recordForEvent(renewal.ROTATION_DROPPED_EVENT)
        assert dropped is not None
        self.assertEqual(dropped.levelno, logging.INFO)
        self.assertEqual(dropped.__dict__["cluster_id"], str(self._clusterId))
        self.assertEqual(dropped.__dict__["reason"], "ReplacementRowReplaced")

        # The identity is exactly as it was: same key, same CSR, same
        # certificate. Nothing of the peer's row reached it.
        after = await self._async_identity()
        self.assertEqual(after.wrapped_private_key, before.wrapped_private_key)
        self.assertEqual(after.enrollment_csr_der, before.enrollment_csr_der)
        self.assertEqual(after.certificate_der, before.certificate_der)
        self.assertEqual(after.certificate_expires_at, before.certificate_expires_at)

        # The peer's replacement row survives untouched -- it is the rotation
        # in flight now, and the next tick is the one that rotates to it.
        assert swapping.swapped_csr is not None
        replacement = await self._async_replacement()
        assert replacement is not None
        self.assertEqual(replacement.csr_der, swapping.swapped_csr)
        peerKey = self._wrapper.unwrap(replacement.wrapped_private_key)
        self.assertFalse(
            certificateMatchesKey(
                certificate_der=after.certificate_der, private_key=peerKey
            ),
            "the peer's key must not have been certified by this rotation",
        )

    async def test_anIdentityKeyUnderAnUnknownSchemeBlocksRatherThanRaising(
        self,
    ) -> None:
        """A restart cannot fix this either, so it must not become a restart loop.

        The unwrap of the Security Controller's *own* key had no handler for a
        scheme mismatch, so the exception left `async_renewOnce`, left
        `async_runForever`, and reached the supervisor -- which restarts the
        loop, which reads the same row, which raises again, every 60 seconds
        for the life of the pod. Nothing a restart does changes the answer.

        Blocking is what Flow Server certification already does on the same
        failure: the two scheme names are logged once, the tick survives as an
        expiry check, and the certificate on file keeps working until it
        expires -- which is the window an operator has, and is named in the log.
        """
        self._clock.advance(_MIDPOINT)
        before = await self._async_identity()
        assert before.certificate_expires_at is not None
        # A replacement row has to exist already, written by this binary under
        # the scheme the schema admits: a tick that generated one would write
        # the *new* scheme's name, which the one-value CHECK constraint cannot
        # hold until the migration widens it. The crash before the rotation is
        # the shortest real way to leave one behind.
        crashing = _CrashingRotateSimApi(delegate=self._sim)
        with self.assertRaises(_ProcessKilled):
            await self._renewer(sim_api=crashing).async_renewOnce()
        persisted = await self._async_replacement()
        assert persisted is not None
        self.assertEqual(persisted.wrap_scheme, "cluster-secret-aes256gcm-v1")
        self._logHandler.records.clear()

        # The state a re-wrap migration passes through: the replacement row is
        # already on the new scheme, the identity row is not.
        store = _NextSchemeReplacementStore(
            session_maker=self._sessionMaker, scheme="cluster-secret-aes256gcm-v2"
        )
        minter = _RecordingMinter(self._minter)
        renewer = self._renewer(
            store=store,
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper),
            minter=minter,
        )

        outcome = await renewer.async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWAL_BLOCKED)
        blocked = self._logHandler.recordForEvent(renewal.RENEWAL_BLOCKED_EVENT)
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["reason"], "wrap_scheme_mismatch")
        self.assertEqual(blocked.__dict__["cluster_id"], str(self._clusterId))
        self.assertEqual(
            blocked.__dict__["certificate_expires_at"],
            before.certificate_expires_at.isoformat(),
        )
        self.assertIn("cluster-secret-aes256gcm-v1", blocked.getMessage())
        self.assertIn("cluster-secret-aes256gcm-v2", blocked.getMessage())

        # No token was minted with a key that cannot be unwrapped, and no
        # rotation was attempted with one.
        self.assertEqual(minter.minted, [])
        self.assertEqual(self._sim.rotate_requests, [])

        # The loop keeps polling and says it once: ten more ticks, one ERROR.
        for _ in range(10):
            self.assertEqual(
                await renewer.async_renewOnce(), RenewalOutcome.RENEWAL_BLOCKED
            )
        self.assertEqual(
            len(self._logHandler.recordsForEvent(renewal.RENEWAL_BLOCKED_EVENT)), 1
        )
        self.assertEqual(self._sim.rotate_requests, [])

        # And expiry is still observed on time, which is the reason the tick
        # was kept alive at all.
        unrecoverable: list[int] = []

        async def _onUnrecoverable() -> None:
            unrecoverable.append(1)

        expiring = self._renewer(
            store=store,
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper),
            on_unrecoverable=_onUnrecoverable,
        )
        self._clock.advance(_PAST_EXPIRY)
        self.assertEqual(
            await expiring.async_renewOnce(), RenewalOutcome.EXPIRED_UNRECOVERABLE
        )
        self.assertEqual(unrecoverable, [1])

    async def test_aPeersReplacementUnderAnotherSchemeBlocksRatherThanRaises(
        self,
    ) -> None:
        """The replacement row this tick did not write is the unscreened one.

        `_replacementIsUsable` only ever sees a row this process loaded. The
        row returned after `ReplacementAlreadyExists` -- a peer's, written in
        the gap between this tick's load and its insert -- goes straight to
        `unwrap`, and if the peer wraps under another scheme that used to raise
        out of `async_renewOnce` into the supervisor. The supervisor restarts
        the loop, the loop loses the same race, and the pod does that forever
        with an ERROR every time.

        Blocking is the same answer the identity key gets: one ERROR naming
        both schemes, the tick alive as an expiry check, and the certificate on
        file still valid for the peer that *can* read the key to keep renewing.
        """
        self._clock.advance(_MIDPOINT)
        before = await self._async_identity()
        assert before.certificate_expires_at is not None
        self.assertIsNone(await self._async_replacement())

        store = _PeerWinsReplacementStore(
            session_maker=self._sessionMaker,
            wrapper=self._wrapper,
            scheme="cluster-secret-aes256gcm-v2",
        )
        minter = _RecordingMinter(self._minter)
        # This binary's own wrapper, unchanged: the identity row is perfectly
        # readable here, and the replacement is the only thing that is not.
        renewer = self._renewer(store=store, minter=minter)

        outcome = await renewer.async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWAL_BLOCKED)
        # The peer's row is what is on file, and it was left alone: discarding
        # it would destroy the only local record of the key the peer is
        # rotating to.
        persisted = await self._async_replacement()
        assert persisted is not None
        self.assertEqual(persisted.csr_der, store.peer_csr_der)

        blocked = self._logHandler.recordForEvent(renewal.RENEWAL_BLOCKED_EVENT)
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(
            blocked.__dict__["reason"], "replacement_wrap_scheme_mismatch"
        )
        self.assertEqual(
            blocked.__dict__["certificate_expires_at"],
            before.certificate_expires_at.isoformat(),
        )
        self.assertIn("cluster-secret-aes256gcm-v1", blocked.getMessage())
        self.assertIn("cluster-secret-aes256gcm-v2", blocked.getMessage())

        # Nothing was minted with a key that cannot be unwrapped, and nothing
        # was rotated with one.
        self.assertEqual(minter.minted, [])
        self.assertEqual(self._sim.rotate_requests, [])

        # Ten more ticks, one ERROR, and the identity row untouched throughout.
        for _ in range(10):
            self.assertEqual(
                await renewer.async_renewOnce(), RenewalOutcome.RENEWAL_BLOCKED
            )
        self.assertEqual(
            len(self._logHandler.recordsForEvent(renewal.RENEWAL_BLOCKED_EVENT)), 1
        )
        self.assertEqual(self._sim.rotate_requests, [])
        self.assertEqual(await self._async_identity(), before)

    # ------------------------------------------------------------- retry paths

    async def test_aTransientFailureRetriesLaterAndKeepsTheReplacement(self) -> None:
        self._clock.advance(_MIDPOINT)
        before = await self._async_identity()
        flaky = _TransientRotateSimApi(delegate=self._sim, transient_failures=1)

        outcome = await self._renewer(sim_api=flaky).async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RETRY_LATER)
        after = await self._async_identity()
        self.assertEqual(after.certificate_der, before.certificate_der)
        self.assertEqual(after.wrapped_private_key, before.wrapped_private_key)
        retained = await self._async_replacement()
        assert retained is not None
        self.assertEqual(self._sim.rotate_requests, [])

        outcome = await self._renewer(sim_api=flaky).async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RENEWED)
        self.assertEqual(flaky.attempts, 2)
        self.assertEqual(self._sim.rotate_requests[-1].csr_der, retained.csr_der)

    async def test_aRejectedTokenRetriesLater(self) -> None:
        self._clock.advance(_MIDPOINT)
        before = await self._async_identity()
        minter = _GarbageTokenMinter(self._minter)

        outcome = await self._renewer(minter=minter).async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RETRY_LATER)
        # Minting itself succeeded; only the presented bytes were wrong.
        self.assertEqual(len(minter.minted), 1)
        self.assertEqual(self._sim.rotate_requests, [])
        after = await self._async_identity()
        self.assertEqual(after.certificate_der, before.certificate_der)
        retryRecord = self._logHandler.recordForEvent(renewal.RENEWAL_RETRY_EVENT)
        self.assertIsNotNone(retryRecord)
        assert retryRecord is not None
        self.assertEqual(retryRecord.__dict__["reason"], "Unauthorized")

    async def test_aTokenForAnotherClusterIsRejected(self) -> None:
        # The frontend authenticates on the token's verified subject, so a
        # neighbouring cluster's perfectly valid operational token cannot
        # rotate this cluster's identity.
        self._clock.advance(_MIDPOINT)
        neighbourKey, neighbourCertificate, neighbourPrincipal = (
            await self.async_enrollAnotherCluster()
        )
        minter = _OtherClusterMinter(
            self._minter,
            private_key=neighbourKey,
            certificate_der=neighbourCertificate,
            subject=neighbourPrincipal,
        )

        outcome = await self._renewer(minter=minter).async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.RETRY_LATER)
        self.assertEqual(self._sim.rotate_requests, [])
        retryRecord = self._logHandler.recordForEvent(renewal.RENEWAL_RETRY_EVENT)
        assert retryRecord is not None
        self.assertEqual(retryRecord.__dict__["reason"], "Unauthorized")

    # ------------------------------------------------------------ unrecoverable

    async def test_anExpiredCertificateIsUnrecoverable(self) -> None:
        self._clock.advance(_PAST_EXPIRY)
        calls: list[int] = []

        async def _onUnrecoverable() -> None:
            calls.append(1)

        outcome = await self._renewer(
            on_unrecoverable=_onUnrecoverable
        ).async_renewOnce()

        self.assertEqual(outcome, RenewalOutcome.EXPIRED_UNRECOVERABLE)
        self.assertEqual(calls, [1])
        self.assertEqual(self._sim.rotate_requests, [])
        self.assertIsNone(await self._async_replacement())
        expiredRecord = self._logHandler.recordForEvent(
            renewal.CERTIFICATE_EXPIRED_EVENT
        )
        self.assertIsNotNone(expiredRecord)
        assert expiredRecord is not None
        self.assertEqual(expiredRecord.levelno, logging.ERROR)

    # --------------------------------------------------------- blocked renewal

    async def test_notEnrolledBlocksRenewalWithoutTakingTheClusterOutOfService(
        self,
    ) -> None:
        """The backend disowns a cluster whose certificate is still valid.

        Nothing the Security Controller can send will change that answer, so it
        stops asking -- but the certificate it holds still works, so it stays
        serving and keeps polling for the one deadline that is left.
        """
        self._clock.advance(_MIDPOINT)
        simApi = _NotEnrolledRotateSimApi(delegate=self._sim)
        minter = _RecordingMinter(self._minter)
        unrecoverable: list[int] = []

        async def _onUnrecoverable() -> None:
            unrecoverable.append(1)

        # The loop phase at the end of this test is the only thing that
        # sleeps; the ticks driven by hand above never reach it.
        sleeps: list[float] = []

        async def _sleep(seconds: float) -> None:
            sleeps.append(seconds)
            if len(sleeps) == 2:
                self._clock.advance(_PAST_EXPIRY)

        renewer = self._renewer(
            sim_api=simApi,
            minter=minter,
            sleep=_sleep,
            on_unrecoverable=_onUnrecoverable,
        )

        self.assertEqual(
            await renewer.async_renewOnce(), RenewalOutcome.RENEWAL_BLOCKED
        )
        self.assertEqual(simApi.attempts, 1)
        self.assertEqual(len(simApi.bearers), 1)
        self.assertEqual(len(minter.minted), 1)
        blocked = self._logHandler.recordForEvent(renewal.RENEWAL_BLOCKED_EVENT)
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["cluster_id"], str(self._clusterId))
        self.assertEqual(blocked.__dict__["reason"], "not_enrolled")
        identity = await self._async_identity()
        assert identity.certificate_expires_at is not None
        self.assertEqual(
            blocked.__dict__["certificate_expires_at"],
            identity.certificate_expires_at.isoformat(),
        )

        # Ten more ticks reach neither the Service Identity Manager nor the
        # minter, and say so once rather than ten more times.
        for _ in range(10):
            self.assertEqual(
                await renewer.async_renewOnce(), RenewalOutcome.RENEWAL_BLOCKED
            )
        self.assertEqual(simApi.attempts, 1)
        self.assertEqual(len(simApi.bearers), 1)
        self.assertEqual(len(minter.minted), 1)
        self.assertEqual(
            len(self._logHandler.recordsForEvent(renewal.RENEWAL_BLOCKED_EVENT)), 1
        )
        # Readiness is untouched: the cluster is still working.
        self.assertEqual(unrecoverable, [])

        # The blocked loop polls at the poll interval, and the expiry check it
        # is still running is what ends it.
        await renewer.async_runForever()

        self.assertEqual(sleeps, [300.0, 300.0])
        self.assertEqual(unrecoverable, [1])
        self.assertEqual(simApi.attempts, 1)
        self.assertIsNotNone(
            self._logHandler.recordForEvent(renewal.CERTIFICATE_EXPIRED_EVENT)
        )

    async def test_anExpiredCertificateEndsABlockedRenewalWithTheUsualOutcome(
        self,
    ) -> None:
        self._clock.advance(_MIDPOINT)
        simApi = _NotEnrolledRotateSimApi(delegate=self._sim)
        unrecoverable: list[int] = []

        async def _onUnrecoverable() -> None:
            unrecoverable.append(1)

        renewer = self._renewer(sim_api=simApi, on_unrecoverable=_onUnrecoverable)
        self.assertEqual(
            await renewer.async_renewOnce(), RenewalOutcome.RENEWAL_BLOCKED
        )

        self._clock.advance(_PAST_EXPIRY)

        self.assertEqual(
            await renewer.async_renewOnce(), RenewalOutcome.EXPIRED_UNRECOVERABLE
        )
        self.assertEqual(unrecoverable, [1])
        self.assertEqual(simApi.attempts, 1)

    async def test_aRotationConflictBlocksRenewalAndKeepsTheReplacementRow(
        self,
    ) -> None:
        """The backend certified a key this cluster threw away.

        Reachable only through this module's own recovery path: a rotation
        commits, its response is lost, the replacement row is then found
        corrupt and regenerated, and the fresh CSR collides with the committed
        one. Waiting cannot fix it, so renewal blocks -- and the row is kept,
        because it is the evidence of what was sent.
        """
        self._clock.advance(_MIDPOINT)
        simApi = _CommitThenLoseRotateSimApi(delegate=self._sim)
        minter = _RecordingMinter(self._minter)
        unrecoverable: list[int] = []

        async def _onUnrecoverable() -> None:
            unrecoverable.append(1)

        renewer = self._renewer(
            sim_api=simApi, minter=minter, on_unrecoverable=_onUnrecoverable
        )

        # The rotation commits at the backend; the response never arrives.
        self.assertEqual(
            await renewer.async_renewOnce(), RenewalOutcome.RETRY_LATER
        )
        self.assertEqual(len(self._sim.rotate_requests), 1)
        committed = await self._async_replacement()
        assert committed is not None

        # The replacement row is then corrupted, so the next tick discards it
        # and regenerates -- new bytes for a rotation already committed.
        await self._async_flipAReplacementByte("csr_der")

        self.assertEqual(
            await renewer.async_renewOnce(), RenewalOutcome.RENEWAL_BLOCKED
        )
        blocked = self._logHandler.recordForEvent(renewal.RENEWAL_BLOCKED_EVENT)
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["reason"], "rotation_conflict")

        # Kept for diagnosis: these are the bytes that were refused.
        retained = await self._async_replacement()
        self.assertIsNotNone(retained)
        assert retained is not None
        self.assertNotEqual(retained.csr_der, committed.csr_der)

        attemptsWhenBlocked = simApi.attempts
        mintedWhenBlocked = len(minter.minted)
        for _ in range(10):
            self.assertEqual(
                await renewer.async_renewOnce(), RenewalOutcome.RENEWAL_BLOCKED
            )
        self.assertEqual(simApi.attempts, attemptsWhenBlocked)
        self.assertEqual(len(minter.minted), mintedWhenBlocked)
        self.assertEqual(
            len(self._logHandler.recordsForEvent(renewal.RENEWAL_BLOCKED_EVENT)), 1
        )
        self.assertEqual(unrecoverable, [])
        self.assertIsNotNone(await self._async_replacement())

        self._clock.advance(_PAST_EXPIRY)

        self.assertEqual(
            await renewer.async_renewOnce(), RenewalOutcome.EXPIRED_UNRECOVERABLE
        )
        self.assertEqual(unrecoverable, [1])
        self.assertEqual(simApi.attempts, attemptsWhenBlocked)

    async def test_renewalWithNoCertificateIsImmediatelyUnrecoverable(self) -> None:
        # The one dead end with no credential to keep serving with: renewal ran
        # before enrollment persisted a certificate, so there is nothing to
        # wait for and readiness must drop at once.
        async with self._sessionMaker() as session:
            await session.execute(
                update(TabSecurityControllerIdentity)
                .where(TabSecurityControllerIdentity.cluster_id == self._clusterId)
                .values(certificate_der=None)
            )
            await session.commit()

        unrecoverable: list[int] = []

        async def _onUnrecoverable() -> None:
            unrecoverable.append(1)

        sleeper = _RecordingSleep()
        renewer = self._renewer(sleep=sleeper, on_unrecoverable=_onUnrecoverable)

        self.assertEqual(
            await renewer.async_renewOnce(), RenewalOutcome.NOT_ENROLLED
        )
        self.assertEqual(unrecoverable, [1])
        notEnrolled = self._logHandler.recordForEvent(renewal.NOT_ENROLLED_EVENT)
        assert notEnrolled is not None
        self.assertEqual(notEnrolled.levelno, logging.ERROR)
        self.assertEqual(notEnrolled.__dict__["reason"], "no_certificate")

        # The loop stops on it, without ever sleeping or reaching the backend.
        await renewer.async_runForever()
        self.assertEqual(sleeper.calls, [])
        self.assertEqual(self._sim.rotate_requests, [])

    # ---------------------------------------------------------------- run loop

    async def test_theRunLoopPollsBacksOffAndStopsWhenRenewalIsImpossible(
        self,
    ) -> None:
        flaky = _TransientRotateSimApi(delegate=self._sim, transient_failures=2)
        sleeps: list[float] = []

        async def _sleep(seconds: float) -> None:
            sleeps.append(seconds)
            if len(sleeps) == 1:
                # The poll after NOT_DUE: time passes and renewal comes due.
                self._clock.advance(_MIDPOINT)
            elif len(sleeps) == 4:
                # The poll after RENEWED: the new certificate outlives the
                # process's ability to renew it only if time jumps past it.
                self._clock.advance(_PAST_EXPIRY + _CERTIFICATE_LIFETIME)

        await self._renewer(
            sim_api=flaky,
            sleep=_sleep,
            config=RenewalConfig(
                poll_interval_seconds=300.0,
                initial_backoff_seconds=5.0,
                max_backoff_seconds=600.0,
            ),
        ).async_runForever()

        # NOT_DUE -> poll; RETRY_LATER x2 -> 5, 10; RENEWED -> poll; then the
        # certificate is expired and the loop returns without sleeping again.
        self.assertEqual(sleeps, [300.0, 5.0, 10.0, 300.0])
        self.assertEqual(flaky.attempts, 3)
        self.assertEqual(len(self._sim.rotate_requests), 1)
        self.assertIsNotNone(
            self._logHandler.recordForEvent(renewal.CERTIFICATE_EXPIRED_EVENT)
        )

    async def test_theRunLoopStopsWithoutRenewingWhenTheCertificateHasExpired(
        self,
    ) -> None:
        self._clock.advance(_PAST_EXPIRY)
        sleeper = _RecordingSleep()

        await self._renewer(sleep=sleeper).async_runForever()

        self.assertEqual(sleeper.calls, [])
        self.assertEqual(self._sim.rotate_requests, [])

    # ------------------------------------------------------------------- logs

    async def test_noKeyOrTokenMaterialReachesTheLogs(self) -> None:
        self._clock.advance(_MIDPOINT)
        recordedTokens: list[str] = []

        class _TokenRecordingSimApi:
            def __init__(self, delegate: FakeSimApi) -> None:
                self._delegate = delegate

            async def async_rotateSecurityController(
                self, *, bearer_token: str, request
            ) -> IssuedCertificate:
                recordedTokens.append(bearer_token)
                return await self._delegate.async_rotateSecurityController(
                    bearer_token=bearer_token, request=request
                )

        outcome = await self._renewer(
            sim_api=_TokenRecordingSimApi(self._sim)
        ).async_renewOnce()
        self.assertEqual(outcome, RenewalOutcome.RENEWED)

        after = await self._async_identity()
        assert after.certificate_der is not None
        privateKey = self._wrapper.unwrap(after.wrapped_private_key)
        secrets: list[str] = [recordedTokens[0]]
        secrets.extend(recordedTokens[0].split("."))
        for blob in (
            privateKey.private_bytes_raw(),
            after.wrapped_private_key,
            after.enrollment_csr_der,
        ):
            secrets.extend([blob.hex(), str(blob), repr(blob)])

        self.assertIn(renewal.RENEWED_EVENT, self._logHandler.eventNames())
        for record in self._logHandler.records:
            haystack = " ".join(
                [str(record.getMessage())]
                + [str(value) for value in record.__dict__.values()]
            )
            for secret in secrets:
                self.assertNotIn(secret, haystack)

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


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
