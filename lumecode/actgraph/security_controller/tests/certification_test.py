"""Tests for `WorkloadCertifier` against real PostgreSQL, real keys, real tokens.

Everything on the path is real. The Security Controller reaches the state
certification starts from through `Enroller`, because the credential every
`CertifyWorkloadKey` request presents is the operational certificate enrollment
produces. The workload identities reach their state through `JobAdmitter` and a
capability token the real `job_capability_tokens` minter signed, because the
reference count that decides whether an identity is renewed is written by
admission and release, not by a fixture. The database is the in-memory
PostgreSQL instance the security schema owns, reached over a UNIX domain
socket; the ORM is the generated ORM; the stores are the real stores; the CSRs,
certificates and access tokens are real `cryptography` and the real minter.

`FakeSimApi` is the only stand-in, and it is the one the plan allows: it parses
CSRs, verifies proof of possession, issues real certificates, and authenticates
the bearer the way the frontend does. Where a test needs an answer the fake
does not give -- `403 WORKLOAD_NOT_ACTIVE`, a plain `403`, a `NOT_FOUND`
resolve -- SIM is the real `HttpxSimApiClient` over an `httpx.MockTransport`
answering it. The clock and the run loop's sleep are injected so time is exact
rather than waited for.
"""

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import json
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
import httpx
from python.runfiles import Runfiles
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from lumecode.base.python.logging import lumesof_logging
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabWorkloadIdentities,
)
from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.iam.job_capability_tokens.verifier import readJobCapabilityKeyReference
from lumecode.iam.service_identity_manager.api.client import HttpxSimApiClient
from lumecode.iam.service_identity_manager.api.contract import (
    CERTIFY_WORKLOAD_PATH,
    RESOLVE_WORKLOAD_INCARNATIONS_PATH,
    AlreadyCertifiedDifferentCsr,
    CertifyWorkloadKeyRequest,
    IssuedCertificate,
    NotEnrolled,
    ResolveWorkloadIncarnationsRequest,
    SimApiError,
    TransientSimApiError,
    WorkloadIncarnation,
    WorkloadIncarnationEnded,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import (
    AudiencePolicy,
    CertifiedIdentity,
    ServiceTokenVerifierConfig,
    parseServicePrincipal,
)
from lumecode.iam.service_identity_tokens.delegation import (
    issueDelegationCertificate,
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.fake_authority_bootstrap import (
    FAKE_AUTHORITY_IDENTITY_AUDIENCE,
    FAKE_AUTHORITY_SERVICES_AUDIENCE,
    FAKE_TOKEN_ENV,
)
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
    certificateMatchesKey,
    delegationCertificateRefusal,
    generateOperationalKey,
    securityControllerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import SecurityStore
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentConfig,
    EnrollmentOutcome,
    Enroller,
)
from lumecode.actgraph.security_controller.flow_server_identity import (
    infrastructureIdempotencyKey,
)
from lumecode.actgraph.security_controller.health_report import (
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.security_controller.tests.capability_keys_fixture import (
    InProcessCapabilityKeys,
)
from lumecode.actgraph.security_controller.workload import certification
from lumecode.actgraph.security_controller.workload.admission import (
    IDENTITY_SERVICE_ACCOUNT_NAME,
    AdmissionConfig,
    AdmissionOutcome,
    JobAdmitter,
    newIdentityNamespaceName,
)
from lumecode.actgraph.security_controller.workload.certification import (
    WORKLOAD_INCARNATION_ENDED_EVENT,
    WORKLOAD_RETRY_EVENT,
    WORKLOAD_UNKNOWN_WRAP_SCHEME_EVENT,
    CertificationOutcome,
    WorkloadCertificationIntegrityError,
    WorkloadCertifier,
    WorkloadCertifierConfig,
)
from lumecode.actgraph.security_controller.workload.incarnations import (
    IncarnationResolver,
)
from lumecode.actgraph.security_controller.workload.store import (
    IdentityMissing,
    NewIdentity,
    WorkloadStore,
)

logger = logging.getLogger(__name__)

_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=b"\x0a\x08payments")
_CONTROL_NAMESPACE = "lumeflow"
_START = datetime.datetime(2026, 9, 7, 12, 0, 0, tzinfo=datetime.timezone.utc)
#: `FakeSimApi.SERVICE_CERTIFICATE_LIFETIME`, and design §8.3's "six hours".
_CERTIFICATE_LIFETIME = datetime.timedelta(hours=6)
_BEFORE_MIDPOINT = datetime.timedelta(hours=2, minutes=59)
_MIDPOINT = datetime.timedelta(hours=3)


class _MutableClock:
    """A clock a test moves by hand."""

    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, delta: datetime.timedelta) -> None:
        self.now = self.now + delta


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


class _TokenRecordingSimApi:
    """A `SimApi` that keeps the bearer token it was handed, then delegates."""

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.tokens: list[str] = []

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        self.tokens.append(bearer_token)
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )


class _RecordingSimApi:
    """A `SimApi` that forwards every call to `delegate` and records two routes.

    `delegate` is `FakeSimApi` or the real `HttpxSimApiClient` over an
    `httpx.MockTransport`, and a test may swap it to change what SIM answers
    from then on. `certifyRequests` holds every workload certification
    forwarded, refused ones included, and `resolveRequests` the principals of
    every resolve, which is how a test says SIM was or was not asked;
    `resolveAnswers` the resolve answers that came back.
    """

    def __init__(self, delegate) -> None:
        self.delegate = delegate
        self.certifyRequests: list[CertifyWorkloadKeyRequest] = []
        self.resolveRequests: list[tuple[str, ...]] = []
        self.resolveAnswers: list[list[WorkloadIncarnation]] = []

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        self.certifyRequests.append(request)
        return await self.delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        self.resolveRequests.append(request.workload_principals)
        answers = await self.delegate.async_resolveWorkloadIncarnations(
            bearer_token=bearer_token, request=request
        )
        self.resolveAnswers.append(list(answers))
        return answers


class _FlakyCertifySimApi:
    """A `SimApi` that fails transiently, then delegates, then goes NotEnrolled.

    One class rather than three because the run-loop test needs a single fake to
    walk the whole outcome sequence in order.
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
        self.requests: list[CertifyWorkloadKeyRequest] = []

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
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
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )


class _UnretriableCertifySimApi:
    """A `SimApi` that answers some principals unretriably and delegates the rest.

    The answer is the base `SimApiError`, which is what the real client raises
    for a 400, a 404, a reused or unknown 409 code, an unmapped status, or an
    unparseable success body. After `not_enrolled_after` attempts it raises
    `NotEnrolled`, which is only there so a run-loop test has a way to end the
    loop.
    """

    def __init__(
        self,
        *,
        delegate: FakeSimApi,
        unretriable: set[str],
        not_enrolled_after: int | None = None,
    ) -> None:
        self._delegate = delegate
        self._unretriable = unretriable
        self._notEnrolledAfter = not_enrolled_after
        self.attempts = 0
        self.requests: list[CertifyWorkloadKeyRequest] = []

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        self.requests.append(request)
        if (
            self._notEnrolledAfter is not None
            and self.attempts > self._notEnrolledAfter
        ):
            raise NotEnrolled("the cluster is no longer enrolled")
        if request.workload_principal in self._unretriable:
            raise SimApiError(
                "BAD_REQUEST: /v1/workload-keys:certify rejected the request"
            )
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )


class _ProcessKilled(Exception):
    """Stands in for the pod being killed before the certify call is sent."""


class _CrashingCertifySimApi:
    """A `SimApi` whose first certification kills the process before it is sent."""

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.attempts = 0

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        if self.attempts == 1:
            raise _ProcessKilled("the pod was killed before the request was sent")
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )


class _ConflictingCertifySimApi:
    """A `SimApi` that answers `AlreadyCertifiedDifferentCsr` `conflicts` times."""

    def __init__(self, *, delegate: FakeSimApi, conflicts: int) -> None:
        self._delegate = delegate
        self._remainingConflicts = conflicts
        self.requests: list[CertifyWorkloadKeyRequest] = []

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        self.requests.append(request)
        if self._remainingConflicts > 0:
            self._remainingConflicts -= 1
            raise AlreadyCertifiedDifferentCsr(
                f"{request.workload_principal} is already certified under another key"
            )
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )


class _LostResponseSimApi:
    """A `SimApi` whose first answer is committed by the fake and then lost.

    It delegates to the real `FakeSimApi`, so the certificate is issued and
    recorded under the request's idempotency key, and then raises the
    transient error a dropped connection produces. Later calls are answered.
    `answers` holds what the fake returned each time it issued or replayed.
    """

    def __init__(self, *, delegate: FakeSimApi, armed: bool = True) -> None:
        self._delegate = delegate
        #: Loses the next answer while set, then clears itself.
        self.armed = armed
        self.answers: list[IssuedCertificate] = []
        #: Every request that reached the fake, refused ones included.
        self.requests: list[CertifyWorkloadKeyRequest] = []

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        self.requests.append(request)
        issued = await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )
        self.answers.append(issued)
        if self.armed:
            self.armed = False
            raise TransientSimApiError("the response was lost after the commit")
        return issued


class _ConflictAfterPeerRegeneratesSimApi:
    """A `SimApi` that, on its first call, lets a peer regenerate the slot and
    then answers `AlreadyCertifiedDifferentCsr`, so the certifier's own
    regeneration finds the slot already moved."""

    def __init__(self, *, delegate: FakeSimApi, store, wrapper) -> None:
        self._delegate = delegate
        self._store = store
        self._wrapper = wrapper
        self.peerCsr: bytes | None = None

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        if self.peerCsr is None:
            peerKey = generateOperationalKey()
            self.peerCsr = buildCsr(
                private_key=peerKey, subject_principal=request.workload_principal
            )
            assert await self._store.async_replacePendingKey(
                principal=request.workload_principal,
                previous_csr_der=request.csr_der,
                wrapped_private_key=self._wrapper.wrap(peerKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=self.peerCsr,
            )
            raise AlreadyCertifiedDifferentCsr("committed to another key")
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )


class _SlotMovingSimApi:
    """A `SimApi` during whose call for `principal` a peer regenerates its slot."""

    def __init__(self, *, delegate: FakeSimApi, store, wrapper, principal: str) -> None:
        self._delegate = delegate
        self._store = store
        self._wrapper = wrapper
        self._principal = principal
        self.peerCsr: bytes | None = None

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        if request.workload_principal == self._principal and self.peerCsr is None:
            peerKey = generateOperationalKey()
            self.peerCsr = buildCsr(private_key=peerKey, subject_principal=self._principal)
            assert await self._store.async_replacePendingKey(
                principal=self._principal,
                previous_csr_der=request.csr_der,
                wrapped_private_key=self._wrapper.wrap(peerKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=self.peerCsr,
            )
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )


def _csrPublicKeyRaw(csr_der: bytes) -> bytes:
    """The raw Ed25519 public key a CSR asks to certify."""
    publicKey = x509.load_der_x509_csr(csr_der).public_key()
    assert isinstance(publicKey, ed25519.Ed25519PublicKey)
    return publicKey.public_bytes_raw()


def _certifiedPublicKeyRaw(certificate_der: bytes) -> bytes:
    """The raw Ed25519 public key a certificate certifies."""
    return parseDelegationCertificate(certificate_der).publicKey.public_bytes_raw()


class _DifferentKeyCertifySimApi:
    """A `SimApi` that certifies a key the caller never asked about.

    It swaps the CSR for one built over a key of its own before delegating,
    which is what a compromised or buggy frontend looks like from here.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.substituted_key = generateOperationalKey()

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token,
            request=CertifyWorkloadKeyRequest(
                workload_principal=request.workload_principal,
                csr_der=buildCsr(
                    private_key=self.substituted_key,
                    subject_principal=request.workload_principal,
                ),
                idempotency_key=request.idempotency_key,
                expected_identity_uuid=request.expected_identity_uuid,
            ),
        )


class _NextSchemeKeyWrapper:
    """A real wrapper that announces a scheme the rows on disk do not carry.

    This is what a Security Controller rolled forward onto a second wrap scheme
    looks like to rows an older one wrote: the crypto still works -- wrapping
    and unwrapping delegate to the real `ClusterSecretKeyWrapper` -- and the
    only thing that differs is the name in `scheme`. That is deliberate. The
    database's CHECK constraint permits exactly one scheme name today, so a
    foreign row cannot be written; substituting the *reader* produces the same
    mismatch without pretending the schema allows something it does not.

    Because `unwrap` really would succeed, this class is also the falsification
    for the guard: without the comparison in `unwrapRecord` every test using it
    would certify happily.
    """

    scheme = "cluster-secret-aes256gcm-v2"

    def __init__(self, *, delegate: ClusterSecretKeyWrapper) -> None:
        self._delegate = delegate

    def wrap(self, private_key: ed25519.Ed25519PrivateKey) -> bytes:
        return self._delegate.wrap(private_key)

    def unwrap(self, wrapped: bytes) -> ed25519.Ed25519PrivateKey:
        return self._delegate.unwrap(wrapped)


_NEXT_SCHEME = "cluster-secret-aes256gcm-v2"


class _ForeignSchemeSecurityStore:
    """The real `SecurityStore`, with the identity row labelled a later scheme.

    The wrap scheme is relabelled on the way out of the store rather than on
    the way in for the same reason `_NextSchemeKeyWrapper` substitutes the
    reader: the schema's CHECK constraint admits exactly one scheme name today,
    so a row carrying a second one cannot be written, and pretending otherwise
    would test a database that does not exist. What can be modelled honestly is
    the row a *later* binary writes once the constraint is widened -- the same
    bytes, under a name this binary does not implement -- and that is a one-word
    substitution on a record the real store really produced from the real
    database.

    Relabelling the Security Controller's *own* row rather than the workload
    rows is the whole point: the two live in different tables, written at
    different times, so the certifier can perfectly well be able to read a
    workload key and unable to read the credential it would sign the request
    with. Before this was guarded, that combination escaped `mintAccessToken`
    and ended the pass.
    """

    def __init__(self, *, delegate: SecurityStore) -> None:
        self._delegate = delegate

    async def async_loadIdentity(self, *, cluster_id: uuid.UUID):
        record = await self._delegate.async_loadIdentity(cluster_id=cluster_id)
        if record is None:
            return None
        return dataclasses.replace(record, wrap_scheme=_NEXT_SCHEME)


class _ForeignSchemeWorkloadStore:
    """The real `WorkloadStore`, with one named identity labelled a later scheme.

    One row rather than all of them, because the case worth proving is the
    mixed one: a cluster part-way through a re-wrap holds rows both binaries
    wrote, and the pass has to keep telling an operator about each unreadable
    identity even on a tick where it cannot mint at all.
    """

    def __init__(self, *, delegate: WorkloadStore, principal: str) -> None:
        self._delegate = delegate
        self._principal = principal

    def _relabel(self, record):
        if record is None or record.principal != self._principal:
            return record
        return dataclasses.replace(record, wrap_scheme=_NEXT_SCHEME)

    async def async_loadIdentity(self, *, principal: str):
        return self._relabel(
            await self._delegate.async_loadIdentity(principal=principal)
        )

    async def async_listIdentitiesNeedingCertificate(self):
        return [
            self._relabel(record)
            for record in await self._delegate.async_listIdentitiesNeedingCertificate()
        ]

    async def async_listIdentitiesDueForRenewal(self, *, now, fraction):
        return [
            self._relabel(record)
            for record in await self._delegate.async_listIdentitiesDueForRenewal(
                now=now, fraction=fraction
            )
        ]

    async def async_storeCertificate(self, **kwargs):
        return await self._delegate.async_storeCertificate(**kwargs)


async def _async_repin(
    session_maker: async_sessionmaker, *, principal: str, identity_uuid: uuid.UUID
) -> None:
    """Another writer's commit: set the row's pin directly, outside the store."""
    async with session_maker() as session:
        async with session.begin():
            result = await session.execute(
                update(TabWorkloadIdentities)
                .where(TabWorkloadIdentities.principal == principal)
                .values(identity_uuid=identity_uuid)
            )
            assert result.rowcount == 1


class _PinnedConcurrentlyWorkloadStore(WorkloadStore):
    """The real `WorkloadStore`, with a concurrent pin landing before the pin.

    `async_pinIdentity` first commits `concurrent_pin` the way a concurrent
    admission's pin would -- after the certifier read the row unpinned and
    before its own write -- and then runs the real guarded pin, which must
    leave that pin standing and answer it.
    """

    def __init__(
        self, *, concurrent_pin: uuid.UUID, session_maker, **kwargs
    ) -> None:
        super().__init__(session_maker=session_maker, **kwargs)
        self._testSessionMaker = session_maker
        self._concurrentPin = concurrent_pin
        self.determinedPins: list[uuid.UUID] = []

    async def async_pinIdentity(
        self, *, principal: str, identity_uuid: uuid.UUID
    ) -> uuid.UUID:
        self.determinedPins.append(identity_uuid)
        await _async_repin(
            self._testSessionMaker,
            principal=principal,
            identity_uuid=self._concurrentPin,
        )
        return await super().async_pinIdentity(
            principal=principal, identity_uuid=identity_uuid
        )


class _RepinnedBeforeEndWorkloadStore(WorkloadStore):
    """The real `WorkloadStore`, with the row repinned before it is ended.

    `async_endIncarnation` first moves the row's pin to `repin` -- the row is
    no longer the one SIM refused -- and then runs the real guarded end, which
    must end nothing and say so.
    """

    def __init__(self, *, repin: uuid.UUID, session_maker, **kwargs) -> None:
        super().__init__(session_maker=session_maker, **kwargs)
        self._testSessionMaker = session_maker
        self._repin = repin
        self.endResults: list[bool] = []

    async def async_endIncarnation(
        self, *, principal: str, identity_uuid: uuid.UUID
    ) -> bool:
        await _async_repin(
            self._testSessionMaker, principal=principal, identity_uuid=self._repin
        )
        ended = await super().async_endIncarnation(
            principal=principal, identity_uuid=identity_uuid
        )
        self.endResults.append(ended)
        return ended


class WorkloadCertificationTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="certification_test_")
        self._socketDir = os.path.join(self._tmpDir.name, "sock")
        os.makedirs(self._socketDir, exist_ok=True)
        self._sqlPort = self._allocateFreePort()
        self._serverOutput: list[str] = []
        self._serverProcess = self._startDbServer()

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
        self._securityStore = SecurityStore(session_maker=self._sessionMaker)
        self._store = WorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=lambda: newIdentityNamespaceName(
                _CONTROL_NAMESPACE
            ),
        )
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
        self._userId = uuid.uuid4()
        self._sim.registerCluster(self._clusterId, self._organizationId)
        self._securityControllerPrincipal = securityControllerPrincipal(
            self._clusterId
        )
        self._minter = ServiceIdentityTokenMinter(self._clock, issuer=FAKE_TOKEN_ENV.simIssuer)

        # The Capability Token Service's signing key. Admission verifies tokens
        # this key really signed, so identities reach the certifier the way a
        # job puts them there.
        self._signingKey = ed25519.Ed25519PrivateKey.generate()
        # The keys the Capability Token Service publishes, behind the real CTS
        # key cache and verifier admission runs through (design §8.6).
        self._capabilityKeys = InProcessCapabilityKeys(
            clock=self._clock,
            published={self._keyIdOf(self._signingKey): self._signingKey.public_key()},
        )
        await self._capabilityKeys.async_start()
        # Admission pins each identity (design §8.3) through the same SIM,
        # with the credential `async_enrollForReal` obtains below, and the
        # certifier pins an unpinned row through the same instance, as the
        # binary wires them.
        self._resolver = self._resolverOver(self._sim)
        self._admitter = JobAdmitter(
            config=AdmissionConfig(
                cluster_id=self._clusterId,
                control_namespace=_CONTROL_NAMESPACE,
                capability_issuer=FAKE_TOKEN_ENV.ctsIssuer,
            ),
            store=self._store,
            wrapper=self._wrapper,
            verifier=self._capabilityKeys.verifier,
            clock=self._clock,
            incarnation_resolver=self._resolver,
        )

        self._tokenPath = os.path.join(self._tmpDir.name, "bootstrap-token")
        with open(self._tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{self._sim.mintBootstrapToken(self._clusterId)}\n")

        self._logHandler = _EventCapturingHandler()
        packageLogger = logging.getLogger(
            certification.__name__.rsplit(".", 2)[0]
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
            store=self._securityStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            clock=self._clock,
            sleep=_RecordingSleep(),
        ).async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)

    def _keyIdOf(self, signing_key: ed25519.Ed25519PrivateKey) -> str:
        """The `kid` the minter puts in a token's header, read off a real token."""
        probe = mintJobCapabilityToken(
            signing_key=signing_key,
            user_id=uuid.uuid4(),
            cluster_id=uuid.uuid4(),
            submission_hash=_SUBMISSION_HASH,
            service_principals=[
                f"service:probe@{uuid.uuid4()}-workloads.lumesof.dev"
            ],
            now_unix=int(_START.timestamp()),
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        )
        return readJobCapabilityKeyReference(probe.token)

    def _principal(self, name: str) -> str:
        return f"service:{name}@{self._organizationId}-workloads.lumesof.dev"

    async def async_admit(self, *, principal: str) -> uuid.UUID:
        """Admit a fresh job for `principal` and return the token id it burnt."""
        tokenId = uuid.uuid4()
        token = mintJobCapabilityToken(
            signing_key=self._signingKey,
            user_id=self._userId,
            cluster_id=self._clusterId,
            submission_hash=_SUBMISSION_HASH,
            service_principals=[principal],
            now_unix=int(self._clock().timestamp()),
            token_id=tokenId,
            issuer=FAKE_TOKEN_ENV.ctsIssuer,
        ).token
        result = await self._admitter.async_admit(
            requested_principals=[principal], capability_token=token
        )
        self.assertEqual(result.outcome, AdmissionOutcome.ADMITTED)
        return tokenId

    def _certifier(
        self,
        *,
        sim_api=None,
        sleep=None,
        config=None,
        cluster_id=None,
        wrapper=None,
        store=None,
        security_store=None,
        incarnation_resolver=None,
    ) -> WorkloadCertifier:
        return WorkloadCertifier(
            config=config if config is not None else WorkloadCertifierConfig(),
            store=store if store is not None else self._store,
            security_store=(
                security_store if security_store is not None else self._securityStore
            ),
            wrapper=wrapper if wrapper is not None else self._wrapper,
            sim_api=sim_api if sim_api is not None else self._sim,
            minter=self._minter,
            cluster_id=cluster_id if cluster_id is not None else self._clusterId,
            clock=self._clock,
            sleep=sleep if sleep is not None else _RecordingSleep(),
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
            incarnation_resolver=(
                incarnation_resolver
                if incarnation_resolver is not None
                else self._resolver
            ),
        )

    def _resolverOver(self, sim_api) -> IncarnationResolver:
        """The real resolver, asking `sim_api` with this cluster's credential."""
        return IncarnationResolver(
            sim_api=sim_api,
            security_store=self._securityStore,
            wrapper=self._wrapper,
            minter=self._minter,
            cluster_id=self._clusterId,
            clock=self._clock,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
        )

    def _recordingCertifier(self, recording: _RecordingSimApi) -> WorkloadCertifier:
        """A certifier whose certifications and resolves both go to `recording`."""
        return self._certifier(
            sim_api=recording, incarnation_resolver=self._resolverOver(recording)
        )

    def _simAnswering(self, handler) -> HttpxSimApiClient:
        """The real SIM client over a transport that answers with `handler`."""
        baseUrl = "http://sim.invalid"
        client = HttpxSimApiClient(
            base_url=baseUrl,
            client=httpx.AsyncClient(
                base_url=baseUrl, transport=httpx.MockTransport(handler)
            ),
        )
        self.addAsyncCleanup(client.async_close)
        return client

    def _simRefusingCertification(
        self, status: int, body: dict
    ) -> tuple[HttpxSimApiClient, list[dict]]:
        """SIM answering every workload certification `status` with `body`.

        Returns the client and the list each certify request's JSON body is
        appended to, so a test can read what crossed the wire.
        """
        sent: list[dict] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            self.assertEqual(request.url.path, CERTIFY_WORKLOAD_PATH)
            sent.append(json.loads(request.content))
            return httpx.Response(status, json=body)

        return self._simAnswering(_handler), sent

    async def _async_pinnedIdentity(
        self, *, principal: str, identity_uuid: uuid.UUID
    ) -> None:
        """Admit `principal` through the store, pinned to `identity_uuid`.

        The row as an admission leaves it, for an incarnation chosen by the
        test rather than resolved: a key committed, no certificate, one
        reference and the pin.
        """
        await self._store.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=self._clock() + datetime.timedelta(hours=1),
            principals=[principal],
            pins={principal: identity_uuid},
            new_identities=[
                NewIdentity(
                    principal=principal,
                    service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
                    wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
                    wrap_scheme=self._wrapper.scheme,
                )
            ],
        )

    async def _async_unpinnedIdentity(self, *, principal: str) -> None:
        """A row as a Security Controller that predates pinning created it.

        A key committed with no certificate and no pin, through the store's
        own insert. Not unreferenced, so both passes consider it.
        """
        await self._store.async_createIdentity(
            principal=principal,
            namespace_name=newIdentityNamespaceName(_CONTROL_NAMESPACE),
            service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
            wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
            wrap_scheme=self._wrapper.scheme,
        )

    async def _async_certifyWithoutSelector(self, principal: str) -> uuid.UUID:
        """Certify the row the way a Security Controller before pinning did.

        The identity's own committed key, the Security Controller's real
        operational token and the real fake authority, with no
        `expected_identity_uuid`; the certificate is stored through the store
        and the row stays unpinned. Returns the identity UUID the certificate
        certifies.
        """
        record = await self._async_row(principal)
        identity = await self._securityStore.async_loadIdentity(
            cluster_id=self._clusterId
        )
        assert identity is not None and identity.certificate_der is not None
        csrDer = buildCsr(
            private_key=self._wrapper.unwrap(record.wrapped_private_key),
            subject_principal=principal,
        )
        token = certification.mintOperationalSimToken(
            minter=self._minter,
            controller_key=self._wrapper.unwrap(identity.wrapped_private_key),
            controller_certificate_der=identity.certificate_der,
            cluster_id=self._clusterId,
            services_audience=FAKE_AUTHORITY_SERVICES_AUDIENCE,
        ).token
        issued = await self._sim.async_certifyWorkloadKey(
            bearer_token=token,
            request=CertifyWorkloadKeyRequest(
                workload_principal=principal,
                csr_der=csrDer,
                idempotency_key=infrastructureIdempotencyKey(
                    csr_der=csrDer, previous_certificate_expires_at=None
                ),
            ),
        )
        await self._store.async_storeCertificate(
            principal=principal,
            certificate_der=issued.certificate_der,
            issued_at=issued.issued_at,
            expires_at=issued.expires_at,
        )
        certified = parseDelegationCertificate(
            issued.certificate_der
        ).certifiedIdentity
        assert certified is not None
        return certified.identityUuid

    def _twinSim(self, *, audience: str) -> FakeSimApi:
        """A second fake authority over this one's root that verifies `audience`.

        It has never seen this cluster enroll, and recovers the enrollment from
        the first operational token it verifies -- the served fake authority's
        restart behaviour. So it accepts exactly what `self._sim` accepts, save
        that its cluster routes verify `audience`: two twins that differ only
        there isolate the `aud` of the token the certifier presents.
        """
        twin = FakeSimApi(
            clock=self._clock,
            issuer_key=self._rootKey,
            token_env=dataclasses.replace(FAKE_TOKEN_ENV, servicesAudience=audience),
            recover_enrollment_from_operational_tokens=True,
        )
        twin.registerCluster(self._clusterId, self._organizationId)
        return twin

    async def _async_row(self, principal: str):
        record = await self._store.async_loadIdentity(principal=principal)
        assert record is not None
        return record

    def _storeOfKind(self, kind, **kwargs) -> WorkloadStore:
        """A `WorkloadStore` subclass over this test's database, as `asyncSetUp`'s."""
        return kind(
            session_maker=self._sessionMaker,
            namespace_name_factory=lambda: newIdentityNamespaceName(
                _CONTROL_NAMESPACE
            ),
            **kwargs,
        )

    async def _async_storeCertificateNaming(
        self, *, principal: str, certified_identity_uuid: uuid.UUID | None
    ) -> None:
        """Store a certificate over the row's own key, as an older SIM issued it.

        `certified_identity_uuid` None is the legacy profile: a single-URI SAN
        naming the principal and no identity UUID. Otherwise the URI SAN also
        certifies that UUID in this organization. Issued by the real delegation
        issuer under a throwaway CA key -- the certifier reads the SAN, it does
        not verify the chain -- for the six hours SIM issues.
        """
        record = await self._async_row(principal)
        certificateDer = issueDelegationCertificate(
            csr_der=buildCsr(
                private_key=self._wrapper.unwrap(record.wrapped_private_key),
                subject_principal=principal,
            ),
            principal=principal,
            issuer_private_key=ed25519.Ed25519PrivateKey.generate(),
            issuer_common_name="test-service-identity-manager",
            not_before=self._clock(),
            lifetime=_CERTIFICATE_LIFETIME,
            serial_number=1,
            certified_identity=(
                None
                if certified_identity_uuid is None
                else CertifiedIdentity(
                    identityUuid=certified_identity_uuid,
                    organizationId=self._organizationId,
                )
            ),
        )
        await self._store.async_storeCertificate(
            principal=principal,
            certificate_der=certificateDer,
            issued_at=self._clock(),
            expires_at=self._clock() + _CERTIFICATE_LIFETIME,
        )

    # ------------------------------------------------------------- issuance

    async def test_anAdmittedIdentityIsCertifiedByTheIssuancePass(self) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)

        outcomes = await self._certifier().async_issueOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.CERTIFIED)])
        record = await self._async_row(principal)
        assert record.certificate_der is not None
        self.assertEqual(record.certificate_issued_at, self._clock())
        self.assertEqual(
            record.certificate_expires_at, self._clock() + _CERTIFICATE_LIFETIME
        )
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=record.certificate_der,
                private_key=self._wrapper.unwrap(record.wrapped_private_key),
            )
        )

    async def test_theCertifyRequestCarriesTheIdentityAndNothingAboutTheJob(
        self,
    ) -> None:
        # Identity design §10.6 and PR 4: `CertifyWorkloadKey` has exactly four
        # fields and none of them names a job. The fourth,
        # `expected_identity_uuid`, is the incarnation selector (identity design
        # §10.3, §10.6): an identity UUID, not a job. The dataclass shape is
        # asserted here as well as the value, because a further field appearing
        # later is exactly the regression this check exists for.
        self.assertEqual(
            [field.name for field in dataclasses.fields(CertifyWorkloadKeyRequest)],
            [
                "workload_principal",
                "csr_der",
                "idempotency_key",
                "expected_identity_uuid",
            ],
        )
        principal = self._principal("payments")
        await self.async_admit(principal=principal)

        await self._certifier().async_issueOnce()

        self.assertEqual(len(self._sim.certified_workload_keys), 1)
        request = self._sim.certified_workload_keys[-1]
        pinned = await self._async_row(principal)
        self.assertIsNotNone(pinned.identity_uuid)
        # The selector is the row's pin, the incarnation admission stored
        # (design §8.3, *Pin*).
        self.assertEqual(
            request,
            CertifyWorkloadKeyRequest(
                workload_principal=principal,
                csr_der=request.csr_der,
                # The first generation has no previous expiry to mix in.
                idempotency_key=infrastructureIdempotencyKey(
                    csr_der=request.csr_der, previous_certificate_expires_at=None
                ),
                expected_identity_uuid=pinned.identity_uuid,
            ),
        )
        self.assertNotEqual(
            request.workload_principal, self._securityControllerPrincipal
        )
        record = await self._async_row(principal)
        self.assertEqual(
            request.csr_der,
            buildCsr(
                private_key=self._wrapper.unwrap(record.wrapped_private_key),
                subject_principal=principal,
            ),
        )

    async def test_theCertifyTokenIsTheSecurityControllersOwnIdentity(self) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        recording = _TokenRecordingSimApi(delegate=self._sim)

        outcomes = await self._certifier(sim_api=recording).async_issueOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.CERTIFIED)])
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
        self.assertEqual(
            verified.principal,
            parseServicePrincipal(self._securityControllerPrincipal),
        )
        self.assertNotEqual(verified.principal, parseServicePrincipal(principal))
        # The services audience: `CertifyWorkloadKey` is a cluster route (SIM
        # design §5; unified design §4.4), and the fleet and identity
        # audiences are refused there.
        self.assertEqual(verified.audience, {FAKE_AUTHORITY_SERVICES_AUDIENCE})

    async def test_theCertifyTokenIsAcceptedOnlyByTheServicesAudience(self) -> None:
        """A fake verifying `lumesof.dev` or the identity audience refuses the
        certify call; its services twin, otherwise identical, accepts it (SIM
        design §5, §8; unified design §4.4)."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        for audience in (FAKE_TOKEN_ENV.ordinaryAudience, FAKE_AUTHORITY_IDENTITY_AUDIENCE):
            with self.subTest(audience=audience):
                otherSim = self._twinSim(audience=audience)

                refused = await self._certifier(sim_api=otherSim).async_issueOnce()

                self.assertEqual(refused, [(principal, CertificationOutcome.RETRY_LATER)])
                self.assertEqual(otherSim.certified_workload_keys, [])

        servicesSim = self._twinSim(audience=FAKE_AUTHORITY_SERVICES_AUDIENCE)
        accepted = await self._certifier(sim_api=servicesSim).async_issueOnce()

        self.assertEqual(accepted, [(principal, CertificationOutcome.CERTIFIED)])
        self.assertEqual(len(servicesSim.certified_workload_keys), 1)

    async def test_certifyingAnIdentityTheClusterDoesNotHoldRefuses(self) -> None:
        # A key is committed by admission; a caller asking for a certificate
        # over one that was never committed is a bug, not a state to retry.
        with self.assertRaises(IdentityMissing):
            await self._certifier().async_certifyOnce(self._principal("ghost"))
        self.assertEqual(self._sim.certified_workload_keys, [])

    # --------------------------------------------------- incarnation pinning

    async def test_aFirstCertificationNamesThePinAdmissionStored(self) -> None:
        """*Pin*: the first certification sends the row's pin as its selector,
        and the certificate certifies that incarnation."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        pin = (await self._async_row(principal)).identity_uuid
        assert pin is not None

        outcomes = await self._certifier().async_issueOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.CERTIFIED)])
        self.assertEqual(len(self._sim.certified_workload_keys), 1)
        self.assertEqual(
            self._sim.certified_workload_keys[0].expected_identity_uuid, pin
        )
        record = await self._async_row(principal)
        self.assertEqual(record.identity_uuid, pin)
        assert record.certificate_der is not None
        certified = parseDelegationCertificate(
            record.certificate_der
        ).certifiedIdentity
        assert certified is not None
        self.assertEqual(certified.identityUuid, pin)

    async def test_aRenewalNamesThePin(self) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        pin = (await self._async_row(principal)).identity_uuid
        assert pin is not None
        certifier = self._certifier()
        await certifier.async_issueOnce()
        self._clock.advance(_MIDPOINT)

        outcomes = await certifier.async_renewOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.RENEWED)])
        self.assertEqual(
            [
                request.expected_identity_uuid
                for request in self._sim.certified_workload_keys
            ],
            [pin, pin],
        )
        self.assertEqual((await self._async_row(principal)).identity_uuid, pin)

    async def test_aReplacedIncarnationEndsTheRowForGood(self) -> None:
        """*End*: SIM's live incarnation is not the pin, so it answers
        `IDENTITY_UUID_MISMATCH`; the row ends and is never asked about again."""
        principal = self._principal("payments")
        # SIM holds a live incarnation for the name, asked the production way.
        live = (await self._resolver.async_resolve([principal]))[principal]
        # The row is pinned to another one: the predecessor it was admitted for.
        predecessor = uuid.uuid4()
        self.assertNotEqual(predecessor, live)
        await self._async_pinnedIdentity(
            principal=principal, identity_uuid=predecessor
        )
        recording = _RecordingSimApi(self._sim)
        certifier = self._recordingCertifier(recording)

        outcomes = await certifier.async_issueOnce()

        self.assertEqual(
            outcomes, [(principal, CertificationOutcome.INCARNATION_ENDED)]
        )
        self.assertEqual(
            [request.expected_identity_uuid for request in recording.certifyRequests],
            [predecessor],
        )
        record = await self._async_row(principal)
        self.assertIsNotNone(record.incarnation_ended_at)
        self.assertIsNone(record.certificate_der)
        self.assertEqual(record.identity_uuid, predecessor)
        self.assertEqual(self._sim.certified_workload_keys, [])
        ended = self._logHandler.recordForEvent(WORKLOAD_INCARNATION_ENDED_EVENT)
        assert ended is not None
        self.assertEqual(ended.levelno, logging.WARNING)
        self.assertEqual(ended.__dict__["principal"], principal)
        self.assertEqual(ended.__dict__["identity_uuid"], str(predecessor))
        self.assertEqual(
            ended.__dict__["code"], WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH
        )

        # Neither pass lists it again, and SIM is not asked.
        self.assertEqual(await certifier.async_issueOnce(), [])
        self._clock.advance(_MIDPOINT)
        self.assertEqual(await certifier.async_renewOnce(), [])
        self.assertEqual(len(recording.certifyRequests), 1)
        # A direct caller is told, without a call either.
        self.assertEqual(
            await certifier.async_certifyOnce(principal),
            CertificationOutcome.SKIPPED_INCARNATION_ENDED,
        )
        self.assertEqual(len(recording.certifyRequests), 1)
        self.assertEqual(recording.resolveRequests, [])

    async def test_aDeletedIncarnationEndsTheRowOnARenewal(self) -> None:
        """`403 WORKLOAD_NOT_ACTIVE` on a renewal: ended, and the certificate it
        holds is kept to run out; the pending slot is left for release."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        recording = _RecordingSimApi(self._sim)
        certifier = self._recordingCertifier(recording)
        self.assertEqual(
            await certifier.async_issueOnce(),
            [(principal, CertificationOutcome.CERTIFIED)],
        )
        before = await self._async_row(principal)
        assert before.identity_uuid is not None
        self._clock.advance(_MIDPOINT)
        recording.delegate, sent = self._simRefusingCertification(
            403,
            {"code": "WORKLOAD_NOT_ACTIVE", "message": f"{principal} is deleted"},
        )

        outcomes = await certifier.async_renewOnce()

        self.assertEqual(
            outcomes, [(principal, CertificationOutcome.INCARNATION_ENDED)]
        )
        # The selector crossed the wire as the pin.
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0]["expected_identity_uuid"], str(before.identity_uuid))
        after = await self._async_row(principal)
        self.assertIsNotNone(after.incarnation_ended_at)
        self.assertEqual(after.certificate_der, before.certificate_der)
        self.assertEqual(after.wrapped_private_key, before.wrapped_private_key)
        self.assertIsNotNone(after.pending_csr_der)
        ended = self._logHandler.recordForEvent(WORKLOAD_INCARNATION_ENDED_EVENT)
        assert ended is not None
        self.assertEqual(
            ended.__dict__["code"], WorkloadIncarnationEnded.WORKLOAD_NOT_ACTIVE
        )

        self._clock.advance(_MIDPOINT)
        self.assertEqual(await certifier.async_renewOnce(), [])
        self.assertEqual(len(sent), 1)

    async def test_aDeletedIncarnationEndsTheRowOnAFirstCertification(self) -> None:
        """`403 WORKLOAD_NOT_ACTIVE` before any certificate: the name was
        deleted after admission pinned it."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        pin = (await self._async_row(principal)).identity_uuid
        recording = _RecordingSimApi(None)
        recording.delegate, sent = self._simRefusingCertification(
            403,
            {"code": "WORKLOAD_NOT_ACTIVE", "message": f"{principal} is deleted"},
        )
        certifier = self._recordingCertifier(recording)

        outcomes = await certifier.async_issueOnce()

        self.assertEqual(
            outcomes, [(principal, CertificationOutcome.INCARNATION_ENDED)]
        )
        self.assertEqual([body["expected_identity_uuid"] for body in sent], [str(pin)])
        record = await self._async_row(principal)
        self.assertIsNotNone(record.incarnation_ended_at)
        self.assertIsNone(record.certificate_der)
        self.assertEqual(await certifier.async_issueOnce(), [])
        self.assertEqual(len(sent), 1)

    async def test_aPlainForbiddenRetriesAndDoesNotEndTheRow(self) -> None:
        """Any other `403` is a refused token, today's retry every pass."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        pin = (await self._async_row(principal)).identity_uuid
        recording = _RecordingSimApi(None)
        recording.delegate, sent = self._simRefusingCertification(
            403, {"code": "FORBIDDEN", "message": "no"}
        )
        certifier = self._recordingCertifier(recording)

        for _ in range(2):
            self.assertEqual(
                await certifier.async_issueOnce(),
                [(principal, CertificationOutcome.RETRY_LATER)],
            )

        self.assertEqual(len(sent), 2)
        record = await self._async_row(principal)
        self.assertIsNone(record.incarnation_ended_at)
        self.assertEqual(record.identity_uuid, pin)
        self.assertIsNone(
            self._logHandler.recordForEvent(WORKLOAD_INCARNATION_ENDED_EVENT)
        )

    async def test_aRowThatPredatesPinningIsPinnedFromItsCertificate(self) -> None:
        """*Rows that predate pinning*: before its next renewal, from the SAN of
        the certificate it holds, never by resolving the live incarnation."""
        principal = self._principal("payments")
        await self._async_unpinnedIdentity(principal=principal)
        certifiedUuid = await self._async_certifyWithoutSelector(principal)
        self.assertIsNone((await self._async_row(principal)).identity_uuid)
        recording = _RecordingSimApi(self._sim)
        certifier = self._recordingCertifier(recording)
        self._clock.advance(_MIDPOINT)

        outcomes = await certifier.async_renewOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.RENEWED)])
        self.assertEqual(recording.resolveRequests, [])
        self.assertEqual(
            [request.expected_identity_uuid for request in recording.certifyRequests],
            [certifiedUuid],
        )
        self.assertEqual(
            (await self._async_row(principal)).identity_uuid, certifiedUuid
        )

    async def test_anUnpinnedUncertifiedRowIsResolvedAndPinnedBeforeCertifying(
        self,
    ) -> None:
        """*Pin*: a row an older Security Controller admitted and nobody
        certified is resolved through SIM, pinned, then certified under it."""
        principal = self._principal("payments")
        await self._async_unpinnedIdentity(principal=principal)
        recording = _RecordingSimApi(self._sim)
        certifier = self._recordingCertifier(recording)

        outcomes = await certifier.async_issueOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.CERTIFIED)])
        self.assertEqual(recording.resolveRequests, [(principal,)])
        resolved = recording.resolveAnswers[0][0].identity_uuid
        assert resolved is not None
        self.assertEqual(
            [request.expected_identity_uuid for request in recording.certifyRequests],
            [resolved],
        )
        record = await self._async_row(principal)
        self.assertEqual(record.identity_uuid, resolved)
        self.assertIsNone(record.incarnation_ended_at)

    async def test_aNameSimDoesNotKnowIsLeftUnpinnedAndUnended(self) -> None:
        """A `NOT_FOUND` resolve pins nothing and ends nothing -- only a pinned
        row can end -- and asks for no certificate; the next pass asks again."""
        principal = self._principal("payments")
        await self._async_unpinnedIdentity(principal=principal)
        paths: list[str] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            paths.append(request.url.path)
            self.assertEqual(request.url.path, RESOLVE_WORKLOAD_INCARNATIONS_PATH)
            return httpx.Response(
                200,
                json={
                    "incarnations": [
                        {"workload_principal": principal, "state": "NOT_FOUND"}
                    ]
                },
            )

        recording = _RecordingSimApi(self._simAnswering(_handler))
        certifier = self._recordingCertifier(recording)

        for _ in range(2):
            self.assertEqual(
                await certifier.async_issueOnce(),
                [(principal, CertificationOutcome.SKIPPED_UNRETRIABLE)],
            )

        self.assertEqual(paths, [RESOLVE_WORKLOAD_INCARNATIONS_PATH] * 2)
        self.assertEqual(recording.certifyRequests, [])
        record = await self._async_row(principal)
        self.assertIsNone(record.identity_uuid)
        self.assertIsNone(record.incarnation_ended_at)
        self.assertIsNone(record.certificate_der)

    async def test_aRowWhoseCertificateNamesNoIncarnationIsSkippedAndNeverResolved(
        self,
    ) -> None:
        """*Rows that predate pinning*, when the certificate cannot say which.

        A pre-pinning row whose certificate is the legacy single-URI-SAN
        profile names no incarnation. Resolving the live one instead could
        certify a successor under a predecessor's row, so the row is skipped:
        nothing resolved, nothing certified, nothing pinned or ended.
        """
        principal = self._principal("payments")
        await self._async_unpinnedIdentity(principal=principal)
        await self._async_storeCertificateNaming(
            principal=principal, certified_identity_uuid=None
        )
        before = await self._async_row(principal)
        # SIM would answer a live incarnation for the name if it were asked.
        recording = _RecordingSimApi(self._sim)
        certifier = self._recordingCertifier(recording)
        self._clock.advance(_MIDPOINT)

        outcomes = await certifier.async_renewOnce()

        self.assertEqual(
            outcomes, [(principal, CertificationOutcome.SKIPPED_UNRETRIABLE)]
        )
        self.assertEqual(recording.resolveRequests, [])
        self.assertEqual(recording.certifyRequests, [])
        after = await self._async_row(principal)
        self.assertIsNone(after.identity_uuid)
        self.assertIsNone(after.incarnation_ended_at)
        self.assertEqual(after.certificate_der, before.certificate_der)

    async def test_theStoredPinWinsOverTheDeterminedOne(self) -> None:
        """A concurrent pin lands between the certifier's read and its pin: the
        request names the stored pin, never the UUID SIM resolved."""
        principal = self._principal("payments")
        await self._async_unpinnedIdentity(principal=principal)
        concurrentPin = uuid.uuid4()
        store = self._storeOfKind(
            _PinnedConcurrentlyWorkloadStore, concurrent_pin=concurrentPin
        )
        recording = _RecordingSimApi(self._sim)
        certifier = self._certifier(
            store=store,
            sim_api=recording,
            incarnation_resolver=self._resolverOver(recording),
        )

        outcome = await certifier.async_certifyOnce(principal)

        # SIM resolved its own live incarnation, which is not the stored pin.
        self.assertEqual(recording.resolveRequests, [(principal,)])
        resolved = recording.resolveAnswers[0][0].identity_uuid
        assert resolved is not None
        self.assertNotEqual(resolved, concurrentPin)
        self.assertEqual(store.determinedPins, [resolved])
        self.assertEqual(
            [request.expected_identity_uuid for request in recording.certifyRequests],
            [concurrentPin],
        )
        # The stored pin is not SIM's live incarnation, so SIM refuses it and
        # the row -- still pinned to it, never to `resolved` -- ends.
        self.assertEqual(outcome, CertificationOutcome.INCARNATION_ENDED)
        record = await self._async_row(principal)
        self.assertEqual(record.identity_uuid, concurrentPin)
        self.assertIsNotNone(record.incarnation_ended_at)

    async def test_anUnavailableResolveRetriesLaterAndPinsNothing(self) -> None:
        """A `503` resolve is `RETRY_LATER`: no pin and no certification."""
        principal = self._principal("payments")
        await self._async_unpinnedIdentity(principal=principal)
        paths: list[str] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            paths.append(request.url.path)
            return httpx.Response(503, json={"message": "unavailable"})

        recording = _RecordingSimApi(self._simAnswering(_handler))
        certifier = self._recordingCertifier(recording)

        outcomes = await certifier.async_issueOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.RETRY_LATER)])
        self.assertEqual(paths, [RESOLVE_WORKLOAD_INCARNATIONS_PATH])
        self.assertEqual(recording.certifyRequests, [])
        record = await self._async_row(principal)
        self.assertIsNone(record.identity_uuid)
        self.assertIsNone(record.incarnation_ended_at)
        self.assertIsNone(record.certificate_der)
        retry = self._logHandler.recordForEvent(WORKLOAD_RETRY_EVENT)
        assert retry is not None
        self.assertEqual(
            retry.__dict__["reason"], "IncarnationResolutionUnavailable"
        )

    async def test_aRowPinnedFromItsCertificateThatSimReportsReplacedEnds(
        self,
    ) -> None:
        """A pre-pinning row whose certificate certifies A, while SIM's live
        incarnation is B: pinned to A from the SAN, refused as replaced, and
        ended under A -- never re-pinned to B."""
        principal = self._principal("payments")
        # SIM holds B for the name, asked the production way.
        liveB = (await self._resolver.async_resolve([principal]))[principal]
        certifiedA = uuid.uuid4()
        self.assertNotEqual(certifiedA, liveB)
        await self._async_unpinnedIdentity(principal=principal)
        await self._async_storeCertificateNaming(
            principal=principal, certified_identity_uuid=certifiedA
        )
        before = await self._async_row(principal)
        recording = _RecordingSimApi(self._sim)
        certifier = self._recordingCertifier(recording)
        self._clock.advance(_MIDPOINT)

        outcomes = await certifier.async_renewOnce()

        self.assertEqual(
            outcomes, [(principal, CertificationOutcome.INCARNATION_ENDED)]
        )
        self.assertEqual(recording.resolveRequests, [])
        self.assertEqual(
            [request.expected_identity_uuid for request in recording.certifyRequests],
            [certifiedA],
        )
        after = await self._async_row(principal)
        self.assertEqual(after.identity_uuid, certifiedA)
        self.assertIsNotNone(after.incarnation_ended_at)
        self.assertEqual(after.certificate_der, before.certificate_der)
        ended = self._logHandler.recordForEvent(WORKLOAD_INCARNATION_ENDED_EVENT)
        assert ended is not None
        self.assertEqual(ended.__dict__["identity_uuid"], str(certifiedA))
        self.assertEqual(
            ended.__dict__["code"], WorkloadIncarnationEnded.IDENTITY_UUID_MISMATCH
        )

    async def test_anEndThatDidNotApplyIsRetriedNotReported(self) -> None:
        """SIM refuses the pinned incarnation, but the row was repinned before
        the end: nothing ended, so no end is reported and the pass retries."""
        principal = self._principal("payments")
        live = (await self._resolver.async_resolve([principal]))[principal]
        predecessor = uuid.uuid4()
        repin = uuid.uuid4()
        self.assertNotIn(live, (predecessor, repin))
        await self._async_pinnedIdentity(
            principal=principal, identity_uuid=predecessor
        )
        store = self._storeOfKind(_RepinnedBeforeEndWorkloadStore, repin=repin)
        recording = _RecordingSimApi(self._sim)
        certifier = self._certifier(
            store=store,
            sim_api=recording,
            incarnation_resolver=self._resolverOver(recording),
        )

        outcome = await certifier.async_certifyOnce(principal)

        self.assertEqual(outcome, CertificationOutcome.RETRY_LATER)
        self.assertEqual(
            [request.expected_identity_uuid for request in recording.certifyRequests],
            [predecessor],
        )
        self.assertEqual(store.endResults, [False])
        record = await self._async_row(principal)
        self.assertIsNone(record.incarnation_ended_at)
        self.assertEqual(record.identity_uuid, repin)
        self.assertEqual(
            self._logHandler.recordsForEvent(WORKLOAD_INCARNATION_ENDED_EVENT), []
        )
        retry = self._logHandler.recordForEvent(WORKLOAD_RETRY_EVENT)
        assert retry is not None
        self.assertEqual(retry.levelno, logging.INFO)
        self.assertEqual(retry.__dict__["reason"], "incarnation_end_not_applied")
        self.assertEqual(retry.__dict__["identity_uuid"], str(predecessor))

    # --------------------------------------------------------------- renewal

    async def test_renewalIsNotDueBeforeTheMidpointAndRenewsAfterIt(self) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        await self._certifier().async_issueOnce()
        before = await self._async_row(principal)
        assert before.certificate_expires_at is not None

        self._clock.advance(_BEFORE_MIDPOINT)
        self.assertEqual(await self._certifier().async_renewOnce(), [])
        self.assertEqual(len(self._sim.certified_workload_keys), 1)
        self.assertEqual(await self._async_row(principal), before)

        self._clock.advance(_MIDPOINT - _BEFORE_MIDPOINT)
        outcomes = await self._certifier().async_renewOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.RENEWED)])
        after = await self._async_row(principal)
        assert after.certificate_der is not None
        self.assertNotEqual(after.certificate_der, before.certificate_der)
        self.assertEqual(after.certificate_issued_at, self._clock())
        self.assertEqual(
            after.certificate_expires_at, self._clock() + _CERTIFICATE_LIFETIME
        )
        # A fresh key, swapped in with its certificate; the slot is empty and
        # the old private key is gone from the row (design section 6).
        self.assertNotEqual(after.wrapped_private_key, before.wrapped_private_key)
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=after.certificate_der,
                private_key=self._wrapper.unwrap(after.wrapped_private_key),
            )
        )
        self.assertIsNone(after.pending_wrapped_private_key)
        self.assertIsNone(after.pending_wrap_scheme)
        self.assertIsNone(after.pending_csr_der)

        self.assertEqual(len(self._sim.certified_workload_keys), 2)
        first, second = self._sim.certified_workload_keys
        self.assertNotEqual(second.csr_der, first.csr_der)
        self.assertNotEqual(second.idempotency_key, first.idempotency_key)
        self.assertEqual(
            second.idempotency_key,
            infrastructureIdempotencyKey(
                csr_der=second.csr_der,
                previous_certificate_expires_at=before.certificate_expires_at,
            ),
        )

    async def test_issuanceAndTwoRenewalsCertifyThreeDifferentKeys(self) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        certifier = self._certifier()

        self.assertEqual(
            await certifier.async_issueOnce(),
            [(principal, CertificationOutcome.CERTIFIED)],
        )
        publicKeys = [
            _certifiedPublicKeyRaw((await self._async_row(principal)).certificate_der)
        ]
        for _ in range(2):
            self._clock.advance(_MIDPOINT)
            self.assertEqual(
                await certifier.async_renewOnce(),
                [(principal, CertificationOutcome.RENEWED)],
            )
            row = await self._async_row(principal)
            assert row.certificate_der is not None
            self.assertIsNone(row.pending_csr_der)
            self.assertTrue(
                certificateMatchesKey(
                    certificate_der=row.certificate_der,
                    private_key=self._wrapper.unwrap(row.wrapped_private_key),
                )
            )
            publicKeys.append(_certifiedPublicKeyRaw(row.certificate_der))

        self.assertEqual(len(set(publicKeys)), 3)
        self.assertEqual(len(self._sim.certified_workload_keys), 3)

    async def test_aCrashAfterThePendingKeyIsPersistedCertifiesThatSameKey(
        self,
    ) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        await self._certifier().async_issueOnce()
        live = await self._async_row(principal)
        self._clock.advance(_MIDPOINT)
        crashing = _CrashingCertifySimApi(delegate=self._sim)

        with self.assertRaises(_ProcessKilled):
            await self._certifier(sim_api=crashing).async_renewOnce()

        pending = await self._async_row(principal)
        assert pending.pending_wrapped_private_key is not None
        assert pending.pending_csr_der is not None
        self.assertEqual(pending.pending_wrap_scheme, self._wrapper.scheme)
        self.assertEqual(pending.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(pending.certificate_der, live.certificate_der)
        self.assertEqual(len(self._sim.certified_workload_keys), 1)

        # A new process certifies the persisted pending key, not a second one.
        self.assertEqual(
            await self._certifier().async_renewOnce(),
            [(principal, CertificationOutcome.RENEWED)],
        )
        self.assertEqual(
            self._sim.certified_workload_keys[-1].csr_der, pending.pending_csr_der
        )
        renewed = await self._async_row(principal)
        self.assertEqual(
            renewed.wrapped_private_key, pending.pending_wrapped_private_key
        )
        self.assertEqual(
            _certifiedPublicKeyRaw(renewed.certificate_der),
            self._wrapper.unwrap(pending.pending_wrapped_private_key)
            .public_key()
            .public_bytes_raw(),
        )
        self.assertIsNone(renewed.pending_csr_der)

    async def test_aRefusedReAskCertifiesADifferentKeyFromTheRefusedOne(
        self,
    ) -> None:
        """`#refused-` re-asks bring a fresh key: SIM certified the refused one."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        certifier = self._certifier()
        await certifier.async_issueOnce()
        live = await self._async_row(principal)
        self._clock.advance(_MIDPOINT)
        self._sim.issueWithoutLeafProfile = True

        self.assertEqual(
            await certifier.async_renewOnce(),
            [(principal, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE)],
        )
        refusedCsr = self._sim.certified_workload_keys[-1].csr_der
        refused = await self._async_row(principal)
        # The refused key is discarded from the slot; the live row is intact.
        self.assertIsNone(refused.pending_csr_der)
        self.assertEqual(refused.certificate_der, live.certificate_der)

        self._sim.issueWithoutLeafProfile = False
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_FIRST_RETRY_SECONDS + 1
            )
        )
        self.assertEqual(
            await certifier.async_renewOnce(),
            [(principal, CertificationOutcome.RENEWED)],
        )
        reAsk = self._sim.certified_workload_keys[-1]
        self.assertNotEqual(reAsk.csr_der, refusedCsr)
        renewed = await self._async_row(principal)
        refusedKey = _csrPublicKeyRaw(refusedCsr)
        self.assertNotEqual(_certifiedPublicKeyRaw(renewed.certificate_der), refusedKey)
        self.assertNotEqual(
            _certifiedPublicKeyRaw(renewed.certificate_der),
            _certifiedPublicKeyRaw(live.certificate_der),
        )

    async def test_aConflictDuringRenewalRegeneratesOnlyThePendingSlot(
        self,
    ) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        await self._certifier().async_issueOnce()
        live = await self._async_row(principal)
        self._clock.advance(_MIDPOINT)
        conflicting = _ConflictingCertifySimApi(delegate=self._sim, conflicts=1)
        certifier = self._certifier(sim_api=conflicting)

        self.assertEqual(
            await certifier.async_renewOnce(),
            [(principal, CertificationOutcome.SKIPPED_UNRETRIABLE)],
        )

        afterConflict = await self._async_row(principal)
        # The live key and certificate are untouched and still current.
        self.assertEqual(afterConflict.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(afterConflict.certificate_der, live.certificate_der)
        self.assertGreater(afterConflict.certificate_expires_at, self._clock())
        # The slot holds a regenerated key, not the refused one.
        assert afterConflict.pending_csr_der is not None
        self.assertNotEqual(
            afterConflict.pending_csr_der, conflicting.requests[0].csr_der
        )

        self.assertEqual(
            await certifier.async_renewOnce(),
            [(principal, CertificationOutcome.RENEWED)],
        )
        self.assertEqual(
            conflicting.requests[-1].csr_der, afterConflict.pending_csr_der
        )
        renewed = await self._async_row(principal)
        self.assertEqual(
            renewed.wrapped_private_key, afterConflict.pending_wrapped_private_key
        )

    async def test_aPendingSlotUnderAnotherSchemeIsSkippedAndNeverRegenerated(
        self,
    ) -> None:
        """A slot this binary cannot read is skipped, untouched (design section 5).

        The schema's CHECK constraints admit one scheme for the slot as for the
        live key, so the binary is moved instead, as the live-scheme tests do:
        it wraps under the next scheme, and the live rows -- the workload's and
        the Security Controller's own -- are relabelled to it on the way out of
        the real stores. Only the slot's own `pending_wrap_scheme` refuses.
        """
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        await self._certifier().async_issueOnce()
        slotKey = generateOperationalKey()
        self.assertTrue(
            await self._store.async_fillPendingKey(
                principal=principal,
                wrapped_private_key=self._wrapper.wrap(slotKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=buildCsr(private_key=slotKey, subject_principal=principal),
            )
        )
        before = await self._async_row(principal)
        self._clock.advance(_MIDPOINT)

        self.assertEqual(
            await self._certifier(
                wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper),
                store=_ForeignSchemeWorkloadStore(
                    delegate=self._store, principal=principal
                ),
                security_store=_ForeignSchemeSecurityStore(
                    delegate=self._securityStore
                ),
            ).async_renewOnce(),
            [(principal, CertificationOutcome.SKIPPED_UNKNOWN_WRAP_SCHEME)],
        )
        self.assertEqual(await self._async_row(principal), before)
        self.assertEqual(len(self._sim.certified_workload_keys), 1)

    async def test_aLostRenewalResponseIsReplayedAndPromotedOnTheNextPass(
        self,
    ) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        await self._certifier().async_issueOnce()
        self._clock.advance(_MIDPOINT)
        lost = _LostResponseSimApi(delegate=self._sim)
        certifier = self._certifier(sim_api=lost)

        self.assertEqual(
            await certifier.async_renewOnce(),
            [(principal, CertificationOutcome.RETRY_LATER)],
        )
        pending = await self._async_row(principal)
        assert pending.pending_csr_der is not None

        self.assertEqual(
            await certifier.async_renewOnce(),
            [(principal, CertificationOutcome.RENEWED)],
        )
        first, second = self._sim.certified_workload_keys[-2:]
        self.assertEqual(second.csr_der, first.csr_der)
        self.assertEqual(second.idempotency_key, first.idempotency_key)
        self.assertEqual(first.csr_der, pending.pending_csr_der)
        self.assertEqual(lost.answers[-1].certificate_der, lost.answers[-2].certificate_der)
        renewed = await self._async_row(principal)
        self.assertEqual(renewed.certificate_der, lost.answers[-2].certificate_der)
        self.assertEqual(renewed.wrapped_private_key, pending.pending_wrapped_private_key)
        self.assertIsNone(renewed.pending_csr_der)

    async def test_aLostReAskResponseUnderAMovedBucketRegeneratesTheSlot(
        self,
    ) -> None:
        """A `#refused-` re-ask whose response is lost, asked again only after
        the hour bucket moved: SIM sees a new idempotency key for a key it has
        certified, answers `KEY_ALREADY_CERTIFIED`, the slot is regenerated,
        and the next pass renews with the new key."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        lost = _LostResponseSimApi(delegate=self._sim, armed=False)
        lossy = self._certifier(sim_api=lost)
        await lossy.async_issueOnce()
        self._clock.advance(_MIDPOINT)
        self._sim.issueWithoutLeafProfile = True
        self.assertEqual(
            await lossy.async_renewOnce(),
            [(principal, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE)],
        )
        self._sim.issueWithoutLeafProfile = False
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_FIRST_RETRY_SECONDS + 1
            )
        )
        lost.armed = True

        self.assertEqual(
            await lossy.async_renewOnce(),
            [(principal, CertificationOutcome.RETRY_LATER)],
        )
        lostSlot = (await self._async_row(principal)).pending_csr_der
        assert lostSlot is not None
        lostRequest = lost.requests[-1]
        self.assertEqual(lostRequest.csr_der, lostSlot)
        live = await self._async_row(principal)

        # The bucket moves before the retry.
        self._clock.advance(
            datetime.timedelta(seconds=certification.PROFILE_REFUSAL_RETRY_SECONDS + 1)
        )
        self.assertEqual(
            await lossy.async_renewOnce(),
            [(principal, CertificationOutcome.SKIPPED_UNRETRIABLE)],
        )
        # The request the fake refused: the lost slot again, under the moved
        # bucket's idempotency key. The fake records only accepted requests,
        # so this is read from the wrapper.
        retried = lost.requests[-1]
        self.assertEqual(retried.csr_der, lostSlot)
        self.assertNotEqual(retried.idempotency_key, lostRequest.idempotency_key)
        self.assertNotEqual(self._sim.certified_workload_keys[-1], retried)
        regenerated = await self._async_row(principal)
        assert regenerated.pending_csr_der is not None
        self.assertNotEqual(regenerated.pending_csr_der, lostSlot)
        # Only the slot moved: the live key and certificate are untouched.
        self.assertEqual(regenerated.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(regenerated.certificate_der, live.certificate_der)
        unretriable = self._logHandler.recordForEvent(
            certification.WORKLOAD_UNRETRIABLE_EVENT
        )
        assert unretriable is not None
        self.assertEqual(unretriable.__dict__["reason"], "KeyAlreadyCertified")

        self.assertEqual(
            await lossy.async_renewOnce(),
            [(principal, CertificationOutcome.RENEWED)],
        )
        renewed = await self._async_row(principal)
        self.assertEqual(
            renewed.wrapped_private_key, regenerated.pending_wrapped_private_key
        )
        self.assertEqual(
            self._sim.certified_workload_keys[-1].csr_der,
            regenerated.pending_csr_der,
        )

    async def test_aSlotMovedBeforeTheSwapSkipsOnlyThatIdentity(self) -> None:
        moved = self._principal("alpha")
        other = self._principal("beta")
        await self.async_admit(principal=moved)
        await self.async_admit(principal=other)
        await self._certifier().async_issueOnce()
        movedBefore = await self._async_row(moved)
        self._clock.advance(_MIDPOINT)
        moving = _SlotMovingSimApi(
            delegate=self._sim,
            store=self._store,
            wrapper=self._wrapper,
            principal=moved,
        )

        outcomes = await self._certifier(sim_api=moving).async_renewOnce()

        self.assertEqual(
            outcomes,
            [
                (moved, CertificationOutcome.SKIPPED_PENDING_KEY_MOVED),
                (other, CertificationOutcome.RENEWED),
            ],
        )
        movedAfter = await self._async_row(moved)
        self.assertEqual(movedAfter.wrapped_private_key, movedBefore.wrapped_private_key)
        self.assertEqual(movedAfter.certificate_der, movedBefore.certificate_der)
        self.assertEqual(movedAfter.pending_csr_der, moving.peerCsr)
        warning = self._logHandler.recordForEvent(
            certification.WORKLOAD_PENDING_KEY_MOVED_EVENT
        )
        assert warning is not None
        self.assertEqual(warning.levelno, logging.WARNING)
        self.assertEqual(warning.__dict__["principal"], moved)

        # The next pass certifies the peer's slot -- a new CSR, so a new
        # idempotency key -- and swaps it in; nothing raises.
        self.assertEqual(
            await self._certifier().async_renewOnce(),
            [(moved, CertificationOutcome.RENEWED)],
        )
        self.assertEqual(self._sim.certified_workload_keys[-1].csr_der, moving.peerCsr)
        renewed = await self._async_row(moved)
        self.assertIsNone(renewed.pending_csr_der)
        self.assertEqual(
            _certifiedPublicKeyRaw(renewed.certificate_der),
            _csrPublicKeyRaw(moving.peerCsr),
        )

    async def test_aSlotMovedBeforeItIsRegeneratedSkipsTheIdentity(self) -> None:
        """A peer replaces the slot between the conflict and the regeneration:
        the predicated replace finds nothing, the identity is skipped with one
        WARNING, and the peer's slot is what the next pass certifies."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        await self._certifier().async_issueOnce()
        live = await self._async_row(principal)
        self._clock.advance(_MIDPOINT)
        racing = _ConflictAfterPeerRegeneratesSimApi(
            delegate=self._sim, store=self._store, wrapper=self._wrapper
        )

        self.assertEqual(
            await self._certifier(sim_api=racing).async_renewOnce(),
            [(principal, CertificationOutcome.SKIPPED_PENDING_KEY_MOVED)],
        )
        after = await self._async_row(principal)
        self.assertEqual(after.pending_csr_der, racing.peerCsr)
        self.assertEqual(after.wrapped_private_key, live.wrapped_private_key)
        self.assertEqual(after.certificate_der, live.certificate_der)
        warning = self._logHandler.recordForEvent(
            certification.WORKLOAD_PENDING_KEY_MOVED_EVENT
        )
        assert warning is not None
        self.assertEqual(warning.__dict__["principal"], principal)

        self.assertEqual(
            await self._certifier().async_renewOnce(),
            [(principal, CertificationOutcome.RENEWED)],
        )
        self.assertEqual(self._sim.certified_workload_keys[-1].csr_der, racing.peerCsr)

    async def test_aRefusedAdmissionKeyRequestLeavesALeftoverSlotAlone(
        self,
    ) -> None:
        """Only a request made with the slot's key empties the slot on a refusal."""
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        leftoverKey = generateOperationalKey()
        leftoverCsr = buildCsr(private_key=leftoverKey, subject_principal=principal)
        self.assertTrue(
            await self._store.async_fillPendingKey(
                principal=principal,
                wrapped_private_key=self._wrapper.wrap(leftoverKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=leftoverCsr,
            )
        )
        self._sim.issueWithoutLeafProfile = True

        self.assertEqual(
            await self._certifier().async_issueOnce(),
            [(principal, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE)],
        )
        # The refused request carried the admission key, not the slot's.
        self.assertNotEqual(self._sim.certified_workload_keys[-1].csr_der, leftoverCsr)
        self.assertEqual((await self._async_row(principal)).pending_csr_der, leftoverCsr)

    async def test_anUnreferencedIdentityIsNotRenewedAndIsAllowedToExpire(
        self,
    ) -> None:
        principal = self._principal("payments")
        tokenId = await self.async_admit(principal=principal)
        await self._certifier().async_issueOnce()
        issued = await self._async_row(principal)
        assert issued.certificate_expires_at is not None

        await self._store.async_releaseJob(token_id=tokenId)
        released = await self._async_row(principal)
        self.assertIsNotNone(released.unreferenced_since)

        self._clock.advance(_MIDPOINT)
        self.assertEqual(await self._certifier().async_renewOnce(), [])
        # It also stays out of the issuance pass: it holds a certificate.
        self.assertEqual(await self._certifier().async_issueOnce(), [])

        self._clock.advance(_CERTIFICATE_LIFETIME - _MIDPOINT)
        self.assertGreaterEqual(self._clock(), issued.certificate_expires_at)
        self.assertEqual(await self._certifier().async_renewOnce(), [])
        self.assertEqual(await self._certifier().async_issueOnce(), [])

        # Nothing beyond the single issuance ever reached the frontend, and the
        # dead certificate is still the one on file.
        self.assertEqual(len(self._sim.certified_workload_keys), 1)
        self.assertEqual(
            (await self._async_row(principal)).certificate_der,
            issued.certificate_der,
        )

    async def test_anUnreferencedIdentityWithNoCertificateIsSkippedNotCertified(
        self,
    ) -> None:
        principal = self._principal("payments")
        tokenId = await self.async_admit(principal=principal)
        await self._store.async_releaseJob(token_id=tokenId)

        outcomes = await self._certifier().async_issueOnce()

        self.assertEqual(
            outcomes, [(principal, CertificationOutcome.SKIPPED_UNREFERENCED)]
        )
        self.assertEqual(self._sim.certified_workload_keys, [])
        self.assertIsNone((await self._async_row(principal)).certificate_der)

    async def test_anIdentityWrappedUnderAnUnknownSchemeIsSkippedAndLogged(
        self,
    ) -> None:
        # The row is written by the real wrapper, through the real admitter, so
        # `wrap_scheme` holds exactly what the schema permits. The certifier is
        # the one that has moved on to a second scheme.
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        self.assertEqual(
            (await self._async_row(principal)).wrap_scheme,
            "cluster-secret-aes256gcm-v1",
        )
        certifier = self._certifier(
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper)
        )

        outcomes = await certifier.async_issueOnce()

        self.assertEqual(
            outcomes,
            [(principal, CertificationOutcome.SKIPPED_UNKNOWN_WRAP_SCHEME)],
        )
        # Nothing was asked of the frontend and nothing was written: a row this
        # binary cannot read is a row it must not certify.
        self.assertEqual(self._sim.certified_workload_keys, [])
        self.assertIsNone((await self._async_row(principal)).certificate_der)

        record = self._logHandler.recordForEvent(WORKLOAD_UNKNOWN_WRAP_SCHEME_EVENT)
        assert record is not None
        self.assertEqual(record.levelno, logging.ERROR)
        self.assertEqual(record.__dict__["principal"], principal)
        self.assertEqual(
            record.__dict__["found_wrap_scheme"], "cluster-secret-aes256gcm-v1"
        )
        self.assertEqual(
            record.__dict__["expected_wrap_scheme"], "cluster-secret-aes256gcm-v2"
        )

    async def test_anUnknownWrapSchemeDoesNotStopThePassOrDamageTheRow(
        self,
    ) -> None:
        # The reason the mismatch is reported rather than raised: both passes
        # walk every identity the cluster holds, and a raise on the first
        # unreadable row would cost all the others their certificate. The
        # schema's CHECK constraint admits exactly one scheme name, so a
        # cluster cannot hold a mix; what it can hold is rows an older binary
        # wrote, which is what a certifier under the next scheme sees here.
        first = self._principal("payments")
        second = self._principal("ledger")
        await self.async_admit(principal=first)
        await self.async_admit(principal=second)

        outcomes = await self._certifier(
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper)
        ).async_issueOnce()

        # Two outcomes, not one exception: the pass reached the second row.
        self.assertEqual(
            outcomes,
            [
                (second, CertificationOutcome.SKIPPED_UNKNOWN_WRAP_SCHEME),
                (first, CertificationOutcome.SKIPPED_UNKNOWN_WRAP_SCHEME),
            ],
        )
        self.assertEqual(self._sim.certified_workload_keys, [])

        # Nothing about the rows was changed by being skipped, so the binary
        # that *can* read them still certifies both.
        recovered = await self._certifier().async_issueOnce()
        self.assertEqual(
            recovered,
            [
                (second, CertificationOutcome.CERTIFIED),
                (first, CertificationOutcome.CERTIFIED),
            ],
        )
        for principal in (first, second):
            record = await self._async_row(principal)
            assert record.certificate_der is not None
            self.assertTrue(
                certificateMatchesKey(
                    certificate_der=record.certificate_der,
                    private_key=self._wrapper.unwrap(record.wrapped_private_key),
                )
            )

    async def test_theUnknownSchemeErrorIsLoggedOncePerIdentityNotPerPass(
        self,
    ) -> None:
        """One record an operator can act on, not one per identity per poll.

        The certifier revisits every referenced identity on every pass, and an
        identity a peer binary wrote stays unreadable for as long as that
        binary is around -- which, during a rolling update or a rollback, is
        indefinitely. At ERROR, once per identity per pass, that is a log that
        buries every other thing in it, including the one an operator is
        looking for.

        Three passes over two identities: six skips, two records. The condition
        stays visible without the log -- every pass keeps returning
        `SKIPPED_UNKNOWN_WRAP_SCHEME`, which is asserted here too, because
        damping the log must not damp the outcome.
        """
        first = self._principal("payments")
        second = self._principal("ledger")
        await self.async_admit(principal=first)
        await self.async_admit(principal=second)
        certifier = self._certifier(
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper)
        )

        for _ in range(3):
            outcomes = await certifier.async_issueOnce()
            self.assertEqual(
                [outcome for _, outcome in outcomes],
                [CertificationOutcome.SKIPPED_UNKNOWN_WRAP_SCHEME] * 2,
            )
            self.assertEqual(
                sorted(principal for principal, _ in outcomes),
                sorted([first, second]),
            )

        records = self._logHandler.recordsForEvent(
            WORKLOAD_UNKNOWN_WRAP_SCHEME_EVENT
        )
        self.assertEqual(len(records), 2, f"expected one per identity: {records}")
        self.assertEqual(
            sorted(record.__dict__["principal"] for record in records),
            sorted([first, second]),
        )
        for record in records:
            self.assertEqual(record.levelno, logging.ERROR)

        # Nothing was certified and nothing was written across any of the three
        # passes, so the damping did not turn a skip into a silent success.
        self.assertEqual(self._sim.certified_workload_keys, [])
        for principal in (first, second):
            self.assertIsNone((await self._async_row(principal)).certificate_der)

    async def test_anUnreadableSecurityControllerKeyBlocksMintingNotThePass(
        self,
    ) -> None:
        """The credential is a row too, and it can be the unreadable one.

        `mintAccessToken` is handed the Security Controller's *own* key, read
        out of a different table from the workload keys and written at a
        different time -- at enrollment, quite possibly by a binary under the
        previous wrap scheme. Unwrapping it used to raise straight out of the
        mint call, which ended the pass on its first identity and took with it
        every skip and every ERROR the identities behind it were owed.

        Here the workload keys are readable and the Security Controller's is
        not. The pass must reach both identities, tell the operator about the
        one that is itself unreadable, and report the credential failure as
        `NOT_ENROLLED` -- which is what it is: a certificate on file that
        nothing here can mint with.
        """
        readable = self._principal("payments")
        unreadable = self._principal("ledger")
        await self.async_admit(principal=readable)
        await self.async_admit(principal=unreadable)

        certifier = self._certifier(
            store=_ForeignSchemeWorkloadStore(
                delegate=self._store, principal=unreadable
            ),
            security_store=_ForeignSchemeSecurityStore(delegate=self._securityStore),
        )

        outcomes = await certifier.async_issueOnce()

        # Two outcomes, not one exception: the pass reached both rows.
        self.assertEqual(
            dict(outcomes),
            {
                readable: CertificationOutcome.NOT_ENROLLED,
                unreadable: CertificationOutcome.SKIPPED_UNKNOWN_WRAP_SCHEME,
            },
        )
        # Nothing was minted and nothing was asked of the frontend: a request
        # signed with a key this binary cannot read is a request it cannot make.
        self.assertEqual(self._sim.certified_workload_keys, [])
        for principal in (readable, unreadable):
            self.assertIsNone((await self._async_row(principal)).certificate_der)

        # The identity that is individually unreadable still got its own ERROR,
        # naming itself, even on a pass that could not have certified it anyway.
        skipped = self._logHandler.recordForEvent(WORKLOAD_UNKNOWN_WRAP_SCHEME_EVENT)
        assert skipped is not None
        self.assertEqual(skipped.levelno, logging.ERROR)
        self.assertEqual(skipped.__dict__["principal"], unreadable)

        # And the credential failure was reported as itself, with both scheme
        # names, under the Security Controller's principal rather than a
        # workload's.
        blocked = self._logHandler.recordForEvent(
            certification.WORKLOAD_NOT_ENROLLED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["reason"], "wrap_scheme_mismatch")
        self.assertEqual(
            blocked.__dict__["principal"], self._securityControllerPrincipal
        )
        self.assertEqual(blocked.__dict__["found_wrap_scheme"], _NEXT_SCHEME)
        self.assertEqual(
            blocked.__dict__["expected_wrap_scheme"], self._wrapper.scheme
        )

    async def test_theUnreadableCredentialErrorIsLoggedOncePerProcess(self) -> None:
        """One ERROR for the credential, however many identities want it.

        The damper is keyed on `(site, principal)`, and the credential site has
        exactly one principal, so a pass over many identities -- repeated every
        five minutes -- reports it once. The condition stays visible without the
        log: every identity keeps answering `NOT_ENROLLED`, which is asserted
        here too, because damping the log must not damp the outcome.
        """
        first = self._principal("payments")
        second = self._principal("ledger")
        await self.async_admit(principal=first)
        await self.async_admit(principal=second)
        certifier = self._certifier(
            security_store=_ForeignSchemeSecurityStore(delegate=self._securityStore)
        )

        for _ in range(3):
            outcomes = await certifier.async_issueOnce()
            self.assertEqual(
                [outcome for _, outcome in outcomes],
                [CertificationOutcome.NOT_ENROLLED] * 2,
            )

        records = [
            record
            for record in self._logHandler.recordsForEvent(
                certification.WORKLOAD_NOT_ENROLLED_EVENT
            )
            if record.__dict__.get("reason") == "wrap_scheme_mismatch"
        ]
        self.assertEqual(len(records), 1, f"expected one per process: {records}")
        self.assertEqual(self._sim.certified_workload_keys, [])

    async def test_reAdmissionAfterExpiryIsPickedUpByRenewalNotIssuance(self) -> None:
        # The two store queries together: the issuance pass looks for rows with
        # *no* certificate, so an expired one is invisible to it; the renewal
        # pass looks for referenced rows past their midpoint, and re-admission
        # is what clears `unreferenced_since`. Design §8.3's five-minute cadence
        # is the whole of the gap.
        principal = self._principal("payments")
        tokenId = await self.async_admit(principal=principal)
        await self._certifier().async_issueOnce()
        expiredCertificate = (await self._async_row(principal)).certificate_der
        await self._store.async_releaseJob(token_id=tokenId)
        self._clock.advance(_CERTIFICATE_LIFETIME)

        await self.async_admit(principal=principal)
        readmitted = await self._async_row(principal)
        self.assertIsNone(readmitted.unreferenced_since)
        self.assertEqual(readmitted.certificate_der, expiredCertificate)

        self.assertEqual(await self._certifier().async_issueOnce(), [])
        outcomes = await self._certifier().async_renewOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.RENEWED)])
        renewed = await self._async_row(principal)
        assert renewed.certificate_der is not None
        self.assertNotEqual(renewed.certificate_der, expiredCertificate)
        self.assertEqual(renewed.certificate_issued_at, self._clock())
        self.assertEqual(
            renewed.certificate_expires_at, self._clock() + _CERTIFICATE_LIFETIME
        )
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=renewed.certificate_der,
                private_key=self._wrapper.unwrap(renewed.wrapped_private_key),
            )
        )

    # ---------------------------------------------------------------- retries

    async def test_aTransientFailureRetriesWithTheSameIdempotencyKey(self) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        flaky = _FlakyCertifySimApi(delegate=self._sim, transient_failures=1)

        outcomes = await self._certifier(sim_api=flaky).async_issueOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.RETRY_LATER)])
        self.assertIsNone((await self._async_row(principal)).certificate_der)
        self.assertEqual(self._sim.certified_workload_keys, [])
        retryRecord = self._logHandler.recordForEvent(
            certification.WORKLOAD_RETRY_EVENT
        )
        assert retryRecord is not None
        self.assertEqual(retryRecord.__dict__["reason"], "TransientSimApiError")

        outcomes = await self._certifier(sim_api=flaky).async_issueOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.CERTIFIED)])
        self.assertEqual(flaky.attempts, 2)
        # One generation, one idempotency key: a retry is the same request.
        self.assertEqual(
            flaky.requests[0].idempotency_key, flaky.requests[1].idempotency_key
        )
        self.assertEqual(flaky.requests[0].csr_der, flaky.requests[1].csr_der)

    async def test_anUnretriableAnswerIsSkippedAndThePassContinues(self) -> None:
        """An unretriable answer for one identity costs the one behind it nothing.

        The store lists the issuance work in principal order, so `alpha` is
        asked first; before the guard its `SimApiError` escaped and `beta` was
        never asked at all.
        """
        unretriablePrincipal = self._principal("alpha")
        certifiedPrincipal = self._principal("beta")
        await self.async_admit(principal=unretriablePrincipal)
        await self.async_admit(principal=certifiedPrincipal)
        unretriable = _UnretriableCertifySimApi(
            delegate=self._sim, unretriable={unretriablePrincipal}
        )

        with self.assertLogs(level=logging.ERROR) as captured:
            outcomes = await self._certifier(sim_api=unretriable).async_issueOnce()

        self.assertEqual(
            outcomes,
            [
                (unretriablePrincipal, CertificationOutcome.SKIPPED_UNRETRIABLE),
                (certifiedPrincipal, CertificationOutcome.CERTIFIED),
            ],
        )
        self.assertIsNone((await self._async_row(unretriablePrincipal)).certificate_der)
        certified = await self._async_row(certifiedPrincipal)
        assert certified.certificate_der is not None
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=certified.certificate_der,
                private_key=self._wrapper.unwrap(certified.wrapped_private_key),
            )
        )
        answered = [
            record
            for record in captured.records
            if getattr(record, "event", None)
            == certification.WORKLOAD_UNRETRIABLE_EVENT
        ]
        self.assertEqual(len(answered), 1)
        self.assertEqual(answered[0].levelno, logging.ERROR)
        self.assertEqual(answered[0].__dict__["principal"], unretriablePrincipal)
        self.assertEqual(answered[0].__dict__["reason"], "SimApiError")
        self.assertIn("BAD_REQUEST", answered[0].__dict__["detail"])

        # Nothing is remembered: the unretriable identity is still on the work
        # list and is asked again on the next pass.
        outcomes = await self._certifier(sim_api=unretriable).async_issueOnce()
        self.assertEqual(
            outcomes, [(unretriablePrincipal, CertificationOutcome.SKIPPED_UNRETRIABLE)]
        )
        self.assertEqual(
            [request.workload_principal for request in unretriable.requests],
            [unretriablePrincipal, certifiedPrincipal, unretriablePrincipal],
        )

    async def test_anUnretriableAnswerDoesNotStopOrBackOffTheLoop(self) -> None:
        """`SKIPPED_UNRETRIABLE` is neither the terminal stop nor the backoff.

        The unretriable identity is asked on every pass and the loop waits the
        full poll interval between passes, as it does after a quiet pass. The
        wrapper turns `NotEnrolled` on the fourth attempt only so the loop ends.
        """
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        unretriable = _UnretriableCertifySimApi(
            delegate=self._sim, unretriable={principal}, not_enrolled_after=3
        )
        sleeps: list[float] = []

        async def _sleep(seconds: float) -> None:
            sleeps.append(seconds)

        await self._certifier(
            sim_api=unretriable,
            sleep=_sleep,
            config=WorkloadCertifierConfig(
                poll_interval_seconds=300.0,
                initial_backoff_seconds=5.0,
                max_backoff_seconds=600.0,
            ),
        ).async_runForever()

        # Three unretriable passes -> three full polls, no 5s/10s/20s backoff;
        # the loop did not return on the first unretriable answer; the fourth
        # attempt is the NotEnrolled that ends it.
        self.assertEqual(sleeps, [300.0, 300.0, 300.0])
        self.assertEqual(unretriable.attempts, 4)
        self.assertEqual(
            len(
                self._logHandler.recordsForEvent(
                    certification.WORKLOAD_UNRETRIABLE_EVENT
                )
            ),
            3,
        )
        self.assertIsNone((await self._async_row(principal)).certificate_der)

    # --------------------------------------------------- integrity of the row

    async def test_aCertificateForADifferentKeyIsRefusedAndTheRowUnchanged(
        self,
    ) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        before = await self._async_row(principal)
        substituting = _DifferentKeyCertifySimApi(delegate=self._sim)

        with self.assertRaises(WorkloadCertificationIntegrityError):
            await self._certifier(sim_api=substituting).async_certifyOnce(principal)

        self.assertEqual(await self._async_row(principal), before)
        self.assertIsNone((await self._async_row(principal)).certificate_der)

    async def test_aCertificateWithoutTheLeafProfileSkipsOneIdentityNotThePass(
        self,
    ) -> None:
        """SIM answers with a certificate that certifies the key but is no leaf.

        The key check alone accepts it, so before the gate it was stored and
        every pod that later exchanged a token for that identity got a bare
        `ValueError` out of the minter -- gRPC `UNKNOWN`, over a certificate the
        Security Controller wrote itself.

        Two identities, because the interesting half is what happens to the
        *second* one: the fault is the Service Identity Manager's and is
        identical for every principal, so raising would cost every identity
        behind the first its certificate. Each is skipped with its own ERROR,
        the pass runs to the end, and both rows are left exactly as they were.
        """
        first = self._principal("payments")
        second = self._principal("ledger")
        await self.async_admit(principal=first)
        await self.async_admit(principal=second)
        before = {
            principal: await self._async_row(principal)
            for principal in (first, second)
        }
        self._sim.issueWithoutLeafProfile = True

        with self.assertLogs(level=logging.ERROR) as captured:
            outcomes = await self._certifier().async_issueOnce()

        self.assertEqual(
            sorted(outcomes),
            sorted(
                [
                    (first, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE),
                    (second, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE),
                ]
            ),
        )
        for principal in (first, second):
            self.assertEqual(await self._async_row(principal), before[principal])
            self.assertIsNone((await self._async_row(principal)).certificate_der)
        refused = [
            record
            for record in captured.records
            if getattr(record, "event", None)
            == certification.WORKLOAD_CERTIFICATE_PROFILE_EVENT
        ]
        self.assertEqual(
            sorted(record.__dict__["principal"] for record in refused),
            sorted([first, second]),
        )
        self.assertEqual(
            {record.__dict__["reason"] for record in refused}, {"INVALID_HEADER"}
        )

        # Both identities are still on the issuance work list, because nothing
        # was written -- and a *fresh* certifier is refused again even with the
        # fake issuing correctly, because `CertifyWorkloadKey` is idempotent on
        # the idempotency key and the Service Identity Manager replays the
        # certificate it already issued. That is the shape this outcome is built
        # for: a skip that costs one identity its certificate and no other
        # identity anything, held until the backend state itself is repaired.
        self._sim.issueWithoutLeafProfile = False
        self.assertEqual(
            sorted(await self._certifier().async_issueOnce()),
            sorted(
                [
                    (first, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE),
                    (second, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE),
                ]
            ),
        )
        for principal in (first, second):
            self.assertIsNone((await self._async_row(principal)).certificate_der)

    async def test_aProfileRefusalIsNotReAskedUntilTheIdempotencyKeyChanges(
        self,
    ) -> None:
        """One call and one ERROR per generation, not one per pass.

        The refusal is an answer to a specific idempotency key, and a correctly
        idempotent frontend replays the certificate it issued for that key. So
        asking again inside the same generation cannot produce different bytes:
        it is one `CertifyWorkloadKey`, one mint and one ERROR per identity every
        five minutes, forever, for an answer already known. On a cluster with
        many identities that is a log an operator cannot read and a load on a
        frontend that is already misbehaving.

        The recovery path is the one that must not be damped shut, and it is a
        deadline rather than an operator: past `PROFILE_REFUSAL_RETRY_SECONDS`
        the identity is asked once more, under a key nothing has answered.
        `infrastructureIdempotencyKey` moves on a renewal window as well -- it
        mixes the previous certificate's expiry in -- and the third leg here
        drives both: a certificate is stored on the row, exactly what a
        successful certification would have written, *and* the clock is advanced
        past the deadline. The clock is what makes the call happen; the stored
        certificate is what the renewal window would have contributed.
        """
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        self._sim.issueWithoutLeafProfile = True
        certifier = self._certifier()

        with self.assertLogs(level=logging.ERROR) as captured:
            self.assertEqual(
                await certifier.async_certifyOnce(principal),
                CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE,
            )
        self.assertEqual(len(self._sim.certified_workload_keys), 1)
        self.assertEqual(
            [
                record
                for record in captured.records
                if getattr(record, "event", None)
                == certification.WORKLOAD_CERTIFICATE_PROFILE_EVENT
            ].__len__(),
            1,
        )

        # Second pass: same outcome, no call, no second ERROR.
        with self.assertNoLogs(level=logging.ERROR):
            self.assertEqual(
                await certifier.async_certifyOnce(principal),
                CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE,
            )
        self.assertEqual(len(self._sim.certified_workload_keys), 1)

        # A new generation -- what the next renewal window produces -- is asked
        # again once the deadline has passed, because it is a request the
        # frontend has never answered.
        await self._store.async_storeCertificate(
            principal=principal,
            certificate_der=b"a-previous-certificate",
            issued_at=self._clock(),
            expires_at=self._clock() + datetime.timedelta(days=2),
        )
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_RETRY_SECONDS + 1
            )
        )
        with self.assertLogs(level=logging.ERROR):
            self.assertEqual(
                await certifier.async_certifyOnce(principal),
                CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE,
            )
        self.assertEqual(len(self._sim.certified_workload_keys), 2)

    async def test_aNeverCertifiedIdentityIsReAskedUnderANewKeyAfterTheRetryDeadline(
        self,
    ) -> None:
        """The damper is bounded, and that is what makes recovery possible here.

        An identity that has never been certified is on the issuance work list
        on *every* pass, and its idempotency key never moves on its own: there
        is no previous expiry to mix in, so the generation is `"initial"`
        forever. A refusal remembered against that key alone would be permanent,
        and a repaired Service Identity Manager would never be noticed for this
        identity -- asking again under the same key only fetches the replay of
        the unusable certificate.

        So the refusal carries a deadline and the re-ask carries the wall-clock
        bucket of the moment it is made. Before the deadline nothing is asked;
        after it the identity is asked once, under a key the frontend has never
        seen, and a repaired frontend answers it correctly. The first deadline
        this process sets is the short one, so the three asks driven here are a
        minute and then an hour apart, and the three keys the frontend saw are
        pairwise distinct -- which is the whole reason the third one can be
        answered rather than replayed.
        """
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        self._sim.issueWithoutLeafProfile = True
        certifier = self._certifier()

        with self.assertLogs(level=logging.ERROR) as captured:
            self.assertEqual(
                await certifier.async_issueOnce(),
                [(principal, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE)],
            )
        self.assertEqual(len(self._sim.certified_workload_keys), 1)
        self.assertEqual(
            len(
                [
                    record
                    for record in captured.records
                    if getattr(record, "event", None)
                    == certification.WORKLOAD_CERTIFICATE_PROFILE_EVENT
                ]
            ),
            1,
        )

        # The very next pass, with the clock where it was: no call, no ERROR.
        with self.assertNoLogs(level=logging.ERROR):
            self.assertEqual(
                await certifier.async_issueOnce(),
                [(principal, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE)],
            )
        self.assertEqual(len(self._sim.certified_workload_keys), 1)

        # One second short of the *first* deadline the damper still holds. The
        # first refusal this process saw waits a minute rather than an hour.
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_FIRST_RETRY_SECONDS - 1
            )
        )
        with self.assertNoLogs(level=logging.ERROR):
            self.assertEqual(
                await certifier.async_issueOnce(),
                [(principal, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE)],
            )
        self.assertEqual(len(self._sim.certified_workload_keys), 1)

        # Two seconds later the minute has passed, so the identity is asked
        # again -- under this hour's bucket, a key nothing has answered. The
        # Service Identity Manager is still broken, so it is refused again, and
        # this second refusal sets the full-hour deadline.
        self._clock.advance(datetime.timedelta(seconds=2))
        with self.assertLogs(level=logging.ERROR):
            self.assertEqual(
                await certifier.async_issueOnce(),
                [(principal, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE)],
            )
        self.assertEqual(len(self._sim.certified_workload_keys), 2)

        # The Service Identity Manager is repaired. One second short of the hour
        # the damper still holds, so nothing notices yet.
        self._sim.issueWithoutLeafProfile = False
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_RETRY_SECONDS - 1
            )
        )
        with self.assertNoLogs(level=logging.ERROR):
            self.assertEqual(
                await certifier.async_issueOnce(),
                [(principal, CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE)],
            )
        self.assertEqual(len(self._sim.certified_workload_keys), 2)
        self.assertIsNone((await self._async_row(principal)).certificate_der)

        # Two seconds later the hour has passed. One new call, under the *next*
        # hour's bucket, so it issues rather than replays.
        self._clock.advance(datetime.timedelta(seconds=2))
        self.assertEqual(
            await certifier.async_issueOnce(),
            [(principal, CertificationOutcome.CERTIFIED)],
        )
        self.assertEqual(len(self._sim.certified_workload_keys), 3)
        seenKeys = [
            request.idempotency_key
            for request in self._sim.certified_workload_keys
        ]
        self.assertEqual(len(set(seenKeys)), 3, seenKeys)
        row = await self._async_row(principal)
        assert row.certificate_der is not None
        # A real leaf over this identity's own key, not the replayed bad bytes.
        self.assertIsNone(
            delegationCertificateRefusal(
                certificate_der=row.certificate_der,
                private_key=self._wrapper.unwrap(row.wrapped_private_key),
            )
        )
        self.assertNotIn(principal, certifier._profileRefusals)

    async def test_aRestartedCertifierRecoversUnderAKeyTheFrontendHasNotSeen(
        self,
    ) -> None:
        """The re-ask key comes from the clock, so a restart does not re-walk.

        The refusal damper lives in process memory, and that is deliberate --
        but it means a restarted Security Controller starts again from "nothing
        was refused" and re-asks the un-suffixed key, which the frontend
        answered with the unusable certificate and will replay. If the key the
        *second* ask carried were derived from how many refusals this process
        had seen, that ask would land on a key the previous process already
        burned, and a pod restarting more often than the re-ask interval would
        never reach an unseen key at all.

        The bucket is read from the wall clock instead, so the second ask of a
        fresh process is decided by what time it is and not by what this
        process remembers. Here certifier A burns the un-suffixed key and two
        hourly buckets against a broken frontend; certifier B is built over the
        same store, the same frontend and the same clock, in a later hour, with
        the frontend repaired. B pays exactly one replay and then asks a key the
        frontend has never been given -- asserted against the frontend's own
        issued-certificate table before the call -- and is certified.
        """
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        self._sim.issueWithoutLeafProfile = True

        certifierA = self._certifier()
        # Un-suffixed key.
        self.assertEqual(
            await certifierA.async_certifyOnce(principal),
            CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE,
        )
        # This hour's bucket, a minute later.
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_FIRST_RETRY_SECONDS + 1
            )
        )
        self.assertEqual(
            await certifierA.async_certifyOnce(principal),
            CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE,
        )
        # The next hour's bucket, an hour after that.
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_RETRY_SECONDS + 1
            )
        )
        self.assertEqual(
            await certifierA.async_certifyOnce(principal),
            CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE,
        )
        self.assertEqual(len(self._sim.certified_workload_keys), 3)
        burnedKeys = {
            request.idempotency_key
            for request in self._sim.certified_workload_keys
        }
        self.assertEqual(len(burnedKeys), 3)

        # The process restarts an hour later, into a bucket A never used, and
        # the Service Identity Manager has been repaired in the meantime.
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_RETRY_SECONDS
            )
        )
        self._sim.issueWithoutLeafProfile = False
        certifierB = self._certifier()

        # B remembers nothing, so its first ask is the un-suffixed key: the
        # frontend replays the unusable certificate it issued for it, and B
        # refuses it again. One replay is the whole cost of the restart.
        self.assertEqual(
            await certifierB.async_certifyOnce(principal),
            CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE,
        )
        self.assertEqual(len(self._sim.certified_workload_keys), 4)
        self.assertEqual(
            self._sim.certified_workload_keys[3].idempotency_key,
            self._sim.certified_workload_keys[0].idempotency_key,
        )

        # A minute later -- the short first deadline -- B asks again, under the
        # current wall-clock bucket. The frontend holds no certificate for that
        # key, so it must issue one.
        self._clock.advance(
            datetime.timedelta(
                seconds=certification.PROFILE_REFUSAL_FIRST_RETRY_SECONDS + 1
            )
        )
        row = await self._async_row(principal)
        self.assertIsNone(row.certificate_expires_at)
        answeredBefore = set(
            self._sim._clusters[self._clusterId].service_certificates
        )

        self.assertEqual(
            await certifierB.async_certifyOnce(principal),
            CertificationOutcome.CERTIFIED,
        )
        # The re-ask carries a fresh key (SIM certifies a key once), under the
        # current wall-clock bucket: a key the frontend had never answered.
        reAsk = self._sim.certified_workload_keys[4]
        self.assertNotEqual(
            reAsk.csr_der,
            buildCsr(
                private_key=self._wrapper.unwrap(row.wrapped_private_key),
                subject_principal=principal,
            ),
        )
        self.assertEqual(
            reAsk.idempotency_key,
            infrastructureIdempotencyKey(
                csr_der=reAsk.csr_der,
                previous_certificate_expires_at=None,
                refusal_bucket=int(
                    self._clock().timestamp()
                    // certification.PROFILE_REFUSAL_RETRY_SECONDS
                ),
            ),
        )
        self.assertNotIn(reAsk.idempotency_key, answeredBefore)
        certified = await self._async_row(principal)
        assert certified.certificate_der is not None
        self.assertIsNone(
            delegationCertificateRefusal(
                certificate_der=certified.certificate_der,
                private_key=self._wrapper.unwrap(certified.wrapped_private_key),
            )
        )
        self.assertNotIn(principal, certifierB._profileRefusals)

    # ------------------------------------------------------------ not enrolled

    async def test_certificationWithoutAnOperationalCertificateIsNotEnrolled(
        self,
    ) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        # A cluster this Security Controller never enrolled: there is no
        # credential to authenticate `CertifyWorkloadKey` with.
        unenrolledClusterId = uuid.uuid4()

        outcomes = await self._certifier(
            cluster_id=unenrolledClusterId
        ).async_issueOnce()

        self.assertEqual(outcomes, [(principal, CertificationOutcome.NOT_ENROLLED)])
        self.assertEqual(self._sim.certified_workload_keys, [])
        self.assertIsNone((await self._async_row(principal)).certificate_der)
        record = self._logHandler.recordForEvent(
            certification.WORKLOAD_NOT_ENROLLED_EVENT
        )
        assert record is not None
        self.assertEqual(record.levelno, logging.ERROR)
        self.assertEqual(record.__dict__["reason"], "no_identity")

    # ---------------------------------------------------------------- run loop

    async def test_theRunLoopPollsBacksOffAndStopsWhenCertificationIsImpossible(
        self,
    ) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        flaky = _FlakyCertifySimApi(
            delegate=self._sim, transient_failures=2, not_enrolled_after=3
        )
        sleeps: list[float] = []

        async def _sleep(seconds: float) -> None:
            sleeps.append(seconds)
            if len(sleeps) == 4:
                # The poll after a quiet pass: time passes and renewal is due.
                self._clock.advance(_MIDPOINT)

        await self._certifier(
            sim_api=flaky,
            sleep=_sleep,
            config=WorkloadCertifierConfig(
                poll_interval_seconds=300.0,
                initial_backoff_seconds=5.0,
                max_backoff_seconds=600.0,
            ),
        ).async_runForever()

        # RETRY_LATER x2 -> 5, 10; CERTIFIED -> poll; nothing due -> poll; then
        # the backend reports NotEnrolled and the loop returns without sleeping.
        self.assertEqual(sleeps, [5.0, 10.0, 300.0, 300.0])
        self.assertEqual(flaky.attempts, 4)
        self.assertEqual(len(self._sim.certified_workload_keys), 1)
        self.assertIsNotNone(
            self._logHandler.recordForEvent(
                certification.WORKLOAD_NOT_ENROLLED_EVENT
            )
        )

    # ------------------------------------------------------------------- logs

    async def test_noKeyOrTokenMaterialReachesTheLogs(self) -> None:
        principal = self._principal("payments")
        await self.async_admit(principal=principal)
        recording = _TokenRecordingSimApi(delegate=self._sim)

        outcomes = await self._certifier(sim_api=recording).async_issueOnce()
        self.assertEqual(outcomes, [(principal, CertificationOutcome.CERTIFIED)])

        record = await self._async_row(principal)
        workloadKey = self._wrapper.unwrap(record.wrapped_private_key)
        csrDer = buildCsr(private_key=workloadKey, subject_principal=principal)
        secrets: list[str] = [recording.tokens[0]]
        secrets.extend(recording.tokens[0].split("."))
        for blob in (
            workloadKey.private_bytes_raw(),
            record.wrapped_private_key,
            csrDer,
        ):
            secrets.extend([blob.hex(), str(blob), repr(blob)])

        self.assertIn(
            certification.WORKLOAD_CERTIFIED_EVENT, self._logHandler.eventNames()
        )
        for logRecord in self._logHandler.records:
            haystack = " ".join(
                [str(logRecord.getMessage())]
                + [str(value) for value in logRecord.__dict__.values()]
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
                        select(TabWorkloadIdentities.principal).limit(1)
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
