"""Tests for the Security Controller binary, driven through `async_run`.

Everything on the path is real: the security schema's own in-memory PostgreSQL
started per test and reached over a UNIX domain socket, the generated ORM,
`SecurityStore`, real Ed25519 keys, real PKCS#10 CSRs, real AES-GCM wrapping,
the real `StandardGrpcHealthService` bound to a real grpclib server on a UDS,
and a real grpclib client dialling it. Health is observed the way Kubernetes
observes it -- over the wire -- rather than by reading the service object.

The collaborators that are injected are the genuinely external ones: the
Service Identity Manager (`FakeSimApi`, which enforces the real state machine),
the clock, the sleep enrollment and renewal wait on, and the Cluster Manager
health reporter, which stands in for an endpoint Cluster Manager does not
expose yet. The renewal tests drive time forward from inside that injected
sleep, so a 36-hour midpoint and a 72-hour expiry are reached in milliseconds.
The token those tests see is minted by the real minter over the real key and
certificate. There is no `unittest.mock` here. Command-line arguments go
through the binary's own parser, so a flag that stops parsing fails these tests
too.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import datetime
import io
import json
import logging
import os
import pathlib
import re
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid

import httpx
from cryptography import x509
from cryptography.hazmat.primitives.asymmetric import ed25519
from grpclib import GRPCError
from grpclib.client import Channel
from grpclib.const import Status as GrpcStatus
from python.runfiles import Runfiles
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from cryptography.hazmat.primitives import serialization

from lumecode.base.proto.grpc_health import health_grpc, health_pb2
from lumecode.base.python.grpc_health.health_service import StandardGrpcHealthService
from lumecode.base.python.logging import lumesof_logging
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabSecurityControllerIdentity,
    TabWorkloadIdentities,
)
from lumecode.iam.job_capability_tokens.contract import jobSubmissionHashHex
from lumecode.iam.job_capability_tokens.minter import mintJobCapabilityToken
from lumecode.iam.service_identity_manager.api.contract import (
    CertifyInfrastructureKeyRequest,
    CertifyWorkloadKeyRequest,
    EnrollSecurityControllerRequest,
    IssuedCertificate,
    NotEnrolled,
    ResolveWorkloadIncarnationsRequest,
    RotateSecurityControllerRequest,
    TransientSimApiError,
    WorkloadIncarnation,
)
from lumecode.iam.service_identity_manager.api.fake import FakeSimApi
from lumecode.iam.service_identity_tokens.contract import (
    AudiencePolicy,
    ServiceTokenVerifierConfig,
)
from lumecode.iam.service_identity_tokens.verifier import verifyServiceAccessToken
from lumecode.actgraph.cluster.namespace_posture import (
    FLOW_SERVER_SERVICE_ACCOUNT_NAME,
    IDENTITY_TOKEN_AUDIENCE,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    FakeKubernetesApi,
)
from lumecode.iam.common.token_env import (
    CTS_ISSUER_ENV,
    IDENTITY_AUDIENCE_ENV,
    ORDINARY_AUDIENCE_ENV,
    SERVICES_AUDIENCE_ENV,
    SIM_ISSUER_ENV,
    readTokenEnv,
)
from lumecode.actgraph.security_controller import (
    security_controller_api_grpc,
    security_controller_api_pb2,
)
from lumecode.actgraph.security_controller import (
    enrollment as enrollment_module,
    flow_server_identity,
    health_report,
    renewal,
    security_controller_main,
)
from lumecode.actgraph.security_controller.custody import keys as custody_keys
from lumecode.actgraph.security_controller.custody import store as custody_store
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    buildCsr,
    certificateMatchesKey,
    generateOperationalKey,
    securityControllerPrincipal,
)
from lumecode.actgraph.security_controller.custody.keys import (
    flowServerPrincipal,
    imagePullerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import (
    EnrollmentRowReplaced,
    IdentityRecord,
    SecurityStore,
)
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentConfig,
    EnrollmentIntegrityError,
    EnrollmentOutcome,
    EnrollmentRegenerationExhausted,
    Enroller,
)
from lumecode.actgraph.security_controller.flow_server_identity import (
    FlowServerIdentityConfig,
)
from lumecode.actgraph.security_controller.health_report import (
    ServiceIdentityTokenMinter,
)
from lumecode.actgraph.security_controller.renewal import RenewalConfig
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    ConfigMap,
    NamespaceSpec,
    Secret as KubernetesSecret,
)
from lumecode.actgraph.security_controller.cluster_manager_api import (
    HttpxClusterManagerApiClient,
)
from lumecode.actgraph.security_controller.workload import registry_entries
from lumecode.actgraph.security_controller.workload.image_pull_connections import (
    IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
)
from lumecode.actgraph.security_controller.origin_identity import (
    ORIGIN_SECRET_KEYS,
    OriginIdentityConfig,
    originHostname,
)
from lumecode.actgraph.security_controller.tests.origin_test_gateway import (
    OriginTestIssuer,
    mockTransportHandler,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    FakeKubernetesApi,
)
from lumecode.actgraph.security_controller.tests.capability_jwks_server import (
    CapabilityJwksServer,
)
from lumecode.actgraph.security_controller.workload.admission import (
    IDENTITY_SERVICE_ACCOUNT_NAME,
    newIdentityNamespaceName,
)
from lumecode.actgraph.security_controller.workload.kubernetes_objects import (
    IdentityObjectManager,
)
from lumecode.actgraph.security_controller.workload.certification import (
    WorkloadCertifier,
    WorkloadCertifierConfig,
)
from lumecode.actgraph.security_controller.workload.incarnations import (
    IncarnationResolver,
)
from lumecode.actgraph.security_controller.workload.store import WorkloadStore
from lumecode.actgraph.security_controller.workload.trust import (
    SIM_ANCHORS_FILE_NAME,
)

logger = logging.getLogger(__name__)

_SUBMISSION_HASH = jobSubmissionHashHex(serialized_dag=b"\x0a\x08payments")
_START = datetime.datetime(2026, 9, 6, 12, 0, 0, tzinfo=datetime.timezone.utc)
_BEYOND_BOOTSTRAP_TOKEN_LIFETIME = datetime.timedelta(hours=3)
_MIDPOINT = datetime.timedelta(hours=36)
_PAST_CERTIFICATE_EXPIRY = datetime.timedelta(hours=73)
_READY_TIMEOUT_S = 60.0
# A hung `cts.api` must not hold readiness: well under the CTS client's 10 s
# default timeout. Shutdown waits for the fetch in flight, so its bound is that
# timeout plus a margin.
_HUNG_CTS_READY_BOUND_S = 4.0
_HUNG_CTS_SHUTDOWN_BOUND_S = 20.0
_POLL_S = 0.1
#: The token environment the process runs with in this suite: staging's, as
#: its Cluster Manager renders it (unified design §4.5; design §8.6, "Token
#: configuration"). The in-process SIM holds the same values, so every token
#: the process mints carries staging's SIM issuer and audiences.
_STAGING_TOKEN_ENVIRONMENT = {
    SIM_ISSUER_ENV: "https://sim.api.lumesof-staging.dev",
    CTS_ISSUER_ENV: "https://cts.api.lumesof-staging.dev",
    ORDINARY_AUDIENCE_ENV: "lumesof-staging.dev",
    IDENTITY_AUDIENCE_ENV: "identity.lumesof-staging.dev",
    SERVICES_AUDIENCE_ENV: "services.lumesof-staging.dev",
}
_STAGING_TOKEN_ENV = readTokenEnv(
    _STAGING_TOKEN_ENVIRONMENT,
    simIssuer=True,
    ctsIssuer=True,
    ordinary=True,
    identity=True,
    services=True,
)
#: The staging Cluster Manager's ordinary audience, which the origin pull's
#: bearer carries (`LUMESOF_ORDINARY_AUDIENCE`).
_STAGING_AUDIENCE = _STAGING_TOKEN_ENV.ordinaryAudience
_KEY_CACHE_LOGGER_NAME = "lumecode.iam.capability_token_service.api.key_cache"
_CAPABILITY_KEYS_LOADED_MESSAGE = "capability keys loaded"


async def _async_immediateSleep(seconds: float) -> None:
    """A backoff that yields to the loop and returns.

    Used where a retry is expected and must not cost the test its wall clock;
    the tests that assert a retry never *happens* use `_RetryIsAFailureSleep`.
    """
    del seconds
    await asyncio.sleep(0)


class _MutableClock:
    """A clock a test moves by hand."""

    def __init__(self, now: datetime.datetime) -> None:
        self.now = now

    def __call__(self) -> datetime.datetime:
        return self.now

    def advance(self, delta: datetime.timedelta) -> None:
        self.now = self.now + delta


class _EventCapturingHandler(logging.Handler):
    """Keeps the structured `event` of every record the module logs."""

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


class _ReadinessObservingReporter:
    """Records the readiness status observed while the report is in flight.

    Design section 3 completes bootstrap at "minted and reported", not at
    "certificate persisted", so readiness must still be NOT_SERVING here. This
    reporter is the only place from which that ordering can be observed.
    """

    def __init__(
        self, *, check_health, failure: Exception | None = None
    ) -> None:
        self._checkHealth = check_health
        self._failure = failure
        self.tokens: list[str] = []
        self.readiness: list[int] = []

    async def async_reportAuthenticatedHealth(
        self, *, cluster_id: uuid.UUID, operational_token: str
    ) -> None:
        self.tokens.append(operational_token)
        self.readiness.append(await self._checkHealth(serviceName="readiness"))
        if self._failure is not None:
            raise self._failure


class _FirstCallFailsSimApi:
    """A `SimApi` that fails its first enrollment attempt, then delegates.

    This is what makes the "NOT_SERVING while enrolling" assertion meaningful:
    without it enrollment finishes before a test can observe the interval, and
    an implementation that set readiness to SERVING before enrolling would pass.

    Certification and incarnation resolution pass straight through: once
    enrollment succeeds the binary starts the Flow Server loop, and -- as soon
    as a job has been admitted -- the workload issuance loop, against this same
    object, and its `IncarnationResolver`, which admission asks to pin each
    identity (design section 8.3), is built over it too. A stand-in that
    covered only enrollment would fail the process, or the admission, with an
    `AttributeError` rather than exercising anything.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.attempts = 0

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        if self.attempts == 1:
            raise TransientSimApiError("the frontend is briefly unreachable")
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        return await self._delegate.async_resolveWorkloadIncarnations(
            bearer_token=bearer_token, request=request
        )


class _PeerWinsEnrollmentSimApi:
    """A peer Security Controller for the same cluster that enrolls first.

    Two Security Controllers can be beside one cluster during a rolling update,
    and both find the same uncertified identity row. This one models the peer
    winning: before this process's request reaches the Service Identity
    Manager, the peer replaces the row with its own key and CSR, gets that CSR
    certified, and commits the certificate. Everything the peer does is the
    real store and the real fake, in the order the peer would do it.

    The losing request is then delegated untouched, so the answer to it is the
    fake's own `AlreadyCertifiedDifferentCsr` -- not something this class
    invented -- and the row the loser reads on its next attempt is the row the
    winner committed.
    """

    def __init__(self, *, delegate: FakeSimApi, store: SecurityStore, wrapper) -> None:
        self._delegate = delegate
        self._store = store
        self._wrapper = wrapper
        self.attempts = 0
        self.peer_certificate_der: bytes | None = None

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        if self.peer_certificate_der is None:
            privateKey = generateOperationalKey()
            csrDer = buildCsr(
                private_key=privateKey,
                subject_principal=securityControllerPrincipal(request.cluster_id),
            )
            await self._store.async_replaceUnenrolledIdentity(
                cluster_id=request.cluster_id,
                wrapped_private_key=self._wrapper.wrap(privateKey),
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=csrDer,
            )
            issued = await self._delegate.async_enrollSecurityController(
                bearer_token=bearer_token,
                request=EnrollSecurityControllerRequest(
                    cluster_id=request.cluster_id, csr_der=csrDer
                ),
            )
            await self._store.async_storeCertificate(
                cluster_id=request.cluster_id,
                certificate_der=issued.certificate_der,
                issued_at=issued.issued_at,
                expires_at=issued.expires_at,
                enrollment_csr_der=csrDer,
            )
            self.peer_certificate_der = issued.certificate_der
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        return await self._delegate.async_resolveWorkloadIncarnations(
            bearer_token=bearer_token, request=request
        )


class _SubstitutedKeyEnrollSimApi:
    """A frontend that certifies a key the Security Controller never sent.

    The CSR is swapped for one built over a fresh key before the request is
    delegated, so the certificate that comes back is a real certificate from
    the real fake -- over a key this cluster does not hold. That is what a
    substituted response looks like from here, and it is the state
    `EnrollmentCertificateMismatch` exists to make terminal.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.attempts = 0
        self.substituted_key = generateOperationalKey()

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token,
            request=EnrollSecurityControllerRequest(
                cluster_id=request.cluster_id,
                csr_der=buildCsr(
                    private_key=self.substituted_key,
                    subject_principal=securityControllerPrincipal(
                        request.cluster_id
                    ),
                ),
            ),
        )

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        return await self._delegate.async_resolveWorkloadIncarnations(
            bearer_token=bearer_token, request=request
        )


class _ForeignCsrAlreadyCertifiedSimApi:
    """The frontend is already committed to a key nobody here holds.

    It enrolls a CSR of its own for this cluster once, against the real fake,
    and touches the store not at all. Every request this process then makes is
    answered with the fake's own `AlreadyCertifiedDifferentCsr`, while the
    identity row stays exactly as this process wrote it: uncertified, carrying
    the CSR it sent.

    That combination is the terminal half of that refusal. Nobody won a race --
    there is no peer, and no row to read on a second look -- so the key the
    Service Identity Manager certified is one this cluster can never produce.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.attempts = 0
        self._committed = False

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        if not self._committed:
            self._committed = True
            foreignKey = generateOperationalKey()
            await self._delegate.async_enrollSecurityController(
                bearer_token=bearer_token,
                request=EnrollSecurityControllerRequest(
                    cluster_id=request.cluster_id,
                    csr_der=buildCsr(
                        private_key=foreignKey,
                        subject_principal=securityControllerPrincipal(
                            request.cluster_id
                        ),
                    ),
                ),
            )
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        return await self._delegate.async_resolveWorkloadIncarnations(
            bearer_token=bearer_token, request=request
        )


class _RowReplacedUnderEnrollmentSimApi:
    """A peer that replaces the identity row while a certificate is in flight.

    The certificate really is issued -- the request is delegated to the fake
    first -- and only then does the peer replace the row it was issued for, the
    same real `async_replaceUnenrolledIdentity` a peer that found the bytes
    unusable would call. The certificate that comes back therefore certifies a
    key the row no longer holds, which is exactly what
    `EnrollmentRowReplaced` exists to refuse.
    """

    def __init__(self, *, delegate: FakeSimApi, store: SecurityStore, wrapper) -> None:
        self._delegate = delegate
        self._store = store
        self._wrapper = wrapper
        self.attempts = 0
        self.replaced = False

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        self.attempts += 1
        issued = await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )
        if not self.replaced:
            privateKey = generateOperationalKey()
            await self._store.async_replaceUnenrolledIdentity(
                cluster_id=request.cluster_id,
                wrapped_private_key=self._wrapper.wrap(privateKey),
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=buildCsr(
                    private_key=privateKey,
                    subject_principal=securityControllerPrincipal(
                        request.cluster_id
                    ),
                ),
            )
            self.replaced = True
        return issued

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyWorkloadKey(
        self, *, bearer_token: str, request: CertifyWorkloadKeyRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_certifyWorkloadKey(
            bearer_token=bearer_token, request=request
        )

    async def async_resolveWorkloadIncarnations(
        self, *, bearer_token: str, request: ResolveWorkloadIncarnationsRequest
    ) -> list[WorkloadIncarnation]:
        return await self._delegate.async_resolveWorkloadIncarnations(
            bearer_token=bearer_token, request=request
        )


class _NextSchemeKeyWrapper:
    """A real wrapper announcing a scheme the row on disk was not written under.

    Both methods delegate to the real `ClusterSecretKeyWrapper`, so the only
    thing that differs is the name in `scheme`: a Security Controller rolled
    forward onto a second wrap scheme, reading a row an older one wrote. It is
    the only honest way to produce the mismatch here, because the schema's
    CHECK constraint permits exactly one scheme name and no row carrying
    another can be written.
    """

    scheme = "cluster-secret-aes256gcm-v2"

    def __init__(self, *, delegate: ClusterSecretKeyWrapper) -> None:
        self._delegate = delegate

    def wrap(self, private_key: ed25519.Ed25519PrivateKey) -> bytes:
        return self._delegate.wrap(private_key)

    def unwrap(self, wrapped: bytes) -> ed25519.Ed25519PrivateKey:
        return self._delegate.unwrap(wrapped)


class _WriteLosingStore(SecurityStore):
    """A real `SecurityStore` whose replacement write never lands.

    Every read and every other write are the real store against the real
    database. This is the persistently corrupting database of design §3: the
    row read back after a replacement is still the one that could not be read.
    """

    def __init__(self, *, session_maker) -> None:
        super().__init__(session_maker=session_maker)
        self.replace_calls = 0

    async def async_replaceUnenrolledIdentity(
        self,
        *,
        cluster_id: uuid.UUID,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        enrollment_csr_der: bytes,
    ) -> None:
        self.replace_calls += 1


class _PeerCertifiesFirstStore(SecurityStore):
    """The real store, with a peer certifying just before a replacement lands.

    `async_replaceUnenrolledIdentity` is the recovery for an uncertified row
    whose bytes are unusable, and its `certificate_der IS NULL` predicate is
    what makes it safe: a certificate committed concurrently cannot be
    overwritten. This subclass runs that concurrent commit -- a peer Security
    Controller enrolling its own key against the real fake, through the real
    store -- in the window between this process deciding to replace and the
    UPDATE reaching the database.

    The replacement therefore matches zero rows and the *real* store raises the
    *real* `IdentityNotReplaceable`. Nothing about the exception is
    manufactured; only its timing is.
    """

    def __init__(self, *, session_maker, sim: FakeSimApi, wrapper, bearer_token: str) -> None:
        super().__init__(session_maker=session_maker)
        self._sim = sim
        self._wrapper = wrapper
        self._bearerToken = bearer_token
        self.peer_certificate_der: bytes | None = None

    async def async_replaceUnenrolledIdentity(self, **kwargs) -> None:
        if self.peer_certificate_der is None:
            clusterId = kwargs["cluster_id"]
            peerKey = generateOperationalKey()
            peerCsr = buildCsr(
                private_key=peerKey,
                subject_principal=securityControllerPrincipal(clusterId),
            )
            await super().async_replaceUnenrolledIdentity(
                cluster_id=clusterId,
                wrapped_private_key=self._wrapper.wrap(peerKey),
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=peerCsr,
            )
            issued = await self._sim.async_enrollSecurityController(
                bearer_token=self._bearerToken,
                request=EnrollSecurityControllerRequest(
                    cluster_id=clusterId, csr_der=peerCsr
                ),
            )
            await super().async_storeCertificate(
                cluster_id=clusterId,
                certificate_der=issued.certificate_der,
                issued_at=issued.issued_at,
                expires_at=issued.expires_at,
                enrollment_csr_der=peerCsr,
            )
            self.peer_certificate_der = issued.certificate_der
        return await super().async_replaceUnenrolledIdentity(**kwargs)


class _RetryIsAFailureSleep:
    """An injected `sleep` that fails the test rather than waiting.

    The only caller that reaches it in the test below is the enrollment
    backoff, and reaching it at all is the failure: a row this binary cannot
    unwrap must end the attempt, not schedule another. Raising rather than
    recording is deliberate -- a loop over a permanently blocked enrollment
    never ends, so a test that merely recorded the call would hang instead of
    reporting.
    """

    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)
        raise AssertionError(
            f"enrollment waited {seconds}s to retry a row it can never unwrap"
        )


class _RecordingReporter:
    """Accepts every health report and keeps the tokens it was given."""

    def __init__(self) -> None:
        self.tokens: list[str] = []

    async def async_reportAuthenticatedHealth(
        self, *, cluster_id: uuid.UUID, operational_token: str
    ) -> None:
        self.tokens.append(operational_token)


class _NotEnrolledRotateSimApi:
    """Disowns the cluster at renewal; every other call is the real fake.

    The state under test is one the fake cannot represent: a Security
    Controller holding a valid certificate the Service Identity Manager has no
    record of. Only `RotateSecurityController` is overridden -- everything else
    is forwarded to `FakeSimApi`, so enrollment and every other loop the
    process runs behave exactly as they do in the tests around this one, and a
    new call the binary starts making does not have to be added here.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.rotations = 0

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        self.rotations += 1
        raise NotEnrolled(
            f"cluster {request.cluster_id} has no initial certificate"
        )


class _NotEnrolledCertifySimApi:
    """Disowns the cluster on the Flow Server certify route and nowhere else.

    Everything but `CertifyInfrastructureKey` is forwarded to `FakeSimApi`, so
    enrollment, health and renewal behave exactly as in the tests around this
    one: the process under test is a healthy Security Controller with one
    degraded loop, which is the whole point of the assertion.
    """

    def __init__(self, *, delegate: FakeSimApi) -> None:
        self._delegate = delegate
        self.certifications = 0

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        self.certifications += 1
        raise NotEnrolled(f"{request.target_principal} belongs to no known cluster")


class _ImagePullerNotEnrolledSimApi:
    """Disowns the cluster on the certify route for `image-puller` alone.

    Every other call, the Flow Server certification included, goes to
    `FakeSimApi` unchanged, so the process under test has exactly one
    degraded infrastructure loop.
    """

    def __init__(self, *, delegate: FakeSimApi, image_puller_principal: str) -> None:
        self._delegate = delegate
        self._imagePullerPrincipal = image_puller_principal
        self.imagePullerCertifications = 0

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)

    async def async_enrollSecurityController(
        self, *, bearer_token: str, request: EnrollSecurityControllerRequest
    ) -> IssuedCertificate:
        return await self._delegate.async_enrollSecurityController(
            bearer_token=bearer_token, request=request
        )

    async def async_certifyInfrastructureKey(
        self, *, bearer_token: str, request: CertifyInfrastructureKeyRequest
    ) -> IssuedCertificate:
        if request.target_principal == self._imagePullerPrincipal:
            self.imagePullerCertifications += 1
            raise NotEnrolled(f"{request.target_principal} belongs to no known cluster")
        return await self._delegate.async_certifyInfrastructureKey(
            bearer_token=bearer_token, request=request
        )


class _DifferentKeyRotateSimApi:
    """Returns a rotation certificate over a key the caller never asked about.

    This is what a compromised or buggy frontend looks like from inside the
    process, and it is the one failure `_async_renewUntilImpossible` documents
    and absorbs.
    """

    def __init__(self, *, delegate: FakeSimApi, principal: str) -> None:
        self._delegate = delegate
        self._principal = principal
        self._substitutedKey = generateOperationalKey()
        self.rotations = 0

    def __getattr__(self, name: str):
        return getattr(self._delegate, name)

    async def async_rotateSecurityController(
        self, *, bearer_token: str, request: RotateSecurityControllerRequest
    ) -> IssuedCertificate:
        self.rotations += 1
        return await self._delegate.async_rotateSecurityController(
            bearer_token=bearer_token,
            request=RotateSecurityControllerRequest(
                cluster_id=request.cluster_id,
                csr_der=buildCsr(
                    private_key=self._substitutedKey,
                    subject_principal=self._principal,
                ),
            ),
        )


class _FirstLoadFailsStore(SecurityStore):
    """The real store, with one dropped database read at the front.

    A subclass rather than a stand-in: every other method, every query and the
    real schema are untouched, so the loop that restarts above it is doing real
    work against real PostgreSQL on its second run.
    """

    def __init__(self, *, session_maker) -> None:
        super().__init__(session_maker=session_maker)
        self.loads = 0

    async def async_loadIdentity(
        self, *, cluster_id: uuid.UUID
    ) -> IdentityRecord | None:
        self.loads += 1
        if self.loads == 1:
            raise RuntimeError("the database connection dropped")
        return await super().async_loadIdentity(cluster_id=cluster_id)


class _LoadAfterEnrollmentFailsStore(SecurityStore):
    """The real store, with the first read *after* the certificate lands dropped.

    A subclass, so every query, the real schema and every other method are
    untouched. The single dropped read is the one
    `_async_certificateExpiryForLog` takes to put an expiry on the enrolled
    log record -- the first `async_loadIdentity` after
    `async_storeCertificate` returns. `async_reportEnrolledHealth` re-reads
    the row a moment later and gets the real one, which is the point: the
    certificate is on file and the only thing that failed is a log attribute.

    `OSError` rather than a `SecurityStoreError` on purpose. A dropped
    connection is not a row that changed under this process, and the classifier
    must not need it to be one for the pod to survive.
    """

    def __init__(self, *, session_maker) -> None:
        super().__init__(session_maker=session_maker)
        self._failNextLoad = False
        self.dropped_loads = 0

    async def async_storeCertificate(self, **kwargs) -> None:
        await super().async_storeCertificate(**kwargs)
        self._failNextLoad = True

    async def async_loadIdentity(
        self, *, cluster_id: uuid.UUID
    ) -> IdentityRecord | None:
        if self._failNextLoad:
            self._failNextLoad = False
            self.dropped_loads += 1
            raise OSError("the database connection dropped")
        return await super().async_loadIdentity(cluster_id=cluster_id)


class _FirstReadinessFlipFailsHealthService(StandardGrpcHealthService):
    """The real health service, with one dropped readiness flip at the front.

    The flip is the very last thing on the post-enrollment path, after the
    certificate is persisted and after Cluster Manager has taken the health
    report. It used to sit outside the classified region, so a raise here left
    `_async_enrollUntilServing` -- which has no handler -- and `async_run`,
    which has none either, and took the process down from the one place where
    everything else had already worked.

    A subclass rather than a stand-in: the second flip is the real one, served
    over the real gRPC health service the test then reads over the wire.
    """

    def __init__(self) -> None:
        super().__init__()
        self.ready_calls = 0

    async def async_setReady(self) -> None:
        self.ready_calls += 1
        if self.ready_calls == 1:
            raise OSError("the readiness socket went away")
        await super().async_setReady()


class _FirstReplacementFailsStore(SecurityStore):
    """The real store whose first replacement UPDATE never reaches the database.

    The regeneration budget is one replacement per process, and this is the
    attempt that must not spend it: `OSError` out of the UPDATE means no row was
    touched, no operational key was committed, and nothing about the cluster
    changed. Every later call is the real store against real PostgreSQL, so the
    replacement the next attempt makes is a real one.

    `OSError` rather than a `SecurityStoreError` deliberately -- a store error
    would be classified `store_conflict` and prove nothing about the budget,
    because the interesting question is what an unenumerated failure does to it.
    """

    def __init__(self, *, session_maker) -> None:
        super().__init__(session_maker=session_maker)
        self.replace_calls = 0

    async def async_replaceUnenrolledIdentity(self, **kwargs) -> None:
        self.replace_calls += 1
        if self.replace_calls == 1:
            raise OSError("the database connection dropped mid-UPDATE")
        return await super().async_replaceUnenrolledIdentity(**kwargs)


class _RecordingSleep:
    """An injected backoff that records what it was asked to wait and returns."""

    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)
        await asyncio.sleep(0)


class _FirstListFailsWorkloadStore(WorkloadStore):
    """The real workload store, with one dropped database read at the front.

    A subclass rather than a stand-in, for the reason `_FirstLoadFailsStore` is
    one: every other method, every query and the real schema are untouched, so
    the certification loop that restarts above it does real work against real
    PostgreSQL on its second run.
    """

    def __init__(self, *, session_maker, namespace_name_factory) -> None:
        super().__init__(
            session_maker=session_maker,
            namespace_name_factory=namespace_name_factory,
        )
        self.lists = 0

    async def async_listIdentitiesNeedingCertificate(self):
        self.lists += 1
        if self.lists == 1:
            raise RuntimeError("the database connection dropped")
        return await super().async_listIdentitiesNeedingCertificate()


class SecurityControllerMainTest(unittest.IsolatedAsyncioTestCase):
    _startupTimeoutS = 270.0
    _startupPollS = 0.25

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )

        self._tmpDir = tempfile.TemporaryDirectory(prefix="security_controller_main_test_")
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
        self._workloadStore = WorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=lambda: newIdentityNamespaceName("lumeflow"),
        )

        # A real 32-byte cluster secret, written to the mounted file as raw
        # bytes exactly as the kubelet mounts the decoded Secret value.
        self._clusterSecret = os.urandom(32)
        self._wrapper = ClusterSecretKeyWrapper(cluster_secret=self._clusterSecret)

        self._clock = _MutableClock(_START)
        self._sim = FakeSimApi(
            clock=self._clock, token_env=_STAGING_TOKEN_ENV
        )
        self._clusterId = uuid.uuid4()
        self._organizationId = uuid.uuid4()
        self._sim.registerCluster(self._clusterId, self._organizationId)

        self._bootstrapDir = os.path.join(self._tmpDir.name, "bootstrap")
        os.makedirs(self._bootstrapDir, exist_ok=True)
        self._writeBootstrapSecret(token=self._sim.mintBootstrapToken(self._clusterId))

        self._healthSocketPath = os.path.join(self._socketDir, "health.sock")
        self._apiSocketPath = os.path.join(self._socketDir, "api.sock")
        # The Capability Token Service's signing key, for the tests that serve
        # the workload API; its public half is published by the JWKS endpoint
        # `async_startCts` serves.
        self._capabilitySigningKey = ed25519.Ed25519PrivateKey.generate()

        # Attached to the package logger, not the module one: `async_run` and
        # `health_report` both log here, and the ordering assertion below needs
        # both streams in one list, in the order they happened.
        self._logHandler = _EventCapturingHandler()
        packageLogger = logging.getLogger(
            security_controller_main.__name__.rsplit(".", 1)[0]
        )
        packageLogger.addHandler(self._logHandler)
        packageLogger.setLevel(logging.INFO)
        self.addCleanup(packageLogger.removeHandler, self._logHandler)

        await self.async_waitForDbReady()

    async def asyncTearDown(self) -> None:
        if hasattr(self, "_engine"):
            await self._engine.dispose()
        if hasattr(self, "_serverProcess"):
            self._stopDbServer()
        if hasattr(self, "_tmpDir"):
            self._tmpDir.cleanup()

    # ------------------------------------------------------------------ tests

    async def test_enrollmentFlipsReadinessToServingAndPersistsACertificate(self) -> None:
        simApi = _FirstCallFailsSimApi(delegate=self._sim)
        reporter = _ReadinessObservingReporter(check_health=self.async_checkHealth)
        readinessDuringEnrollment: list[int] = []

        async def _sleep(seconds: float) -> None:
            # Enrollment is between its failed first attempt and its retry
            # right here, which is the only moment "not ready while enrolling"
            # can be observed from outside the process. The renewal loop waits
            # on the same injected sleep once enrollment is done, so only the
            # sleeps taken before the successful attempt are readings of it.
            if simApi.attempts < 2:
                readinessDuringEnrollment.append(
                    await self.async_checkHealth(serviceName="readiness")
                )
            # Renewal polls through here too; without a real yield the loop
            # would spin against the database for the rest of the test.
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: simApi,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                reporter=reporter,
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )

        self.assertEqual(simApi.attempts, 2)
        self.assertEqual(
            readinessDuringEnrollment,
            [health_pb2.HealthCheckResponse.NOT_SERVING],
        )
        self.assertEqual(
            await self.async_checkHealth(serviceName="liveness"),
            health_pb2.HealthCheckResponse.SERVING,
        )

        record = self._logHandler.recordForEvent(
            security_controller_main.ENROLLED_EVENT
        )
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(record.__dict__["cluster_id"], str(self._clusterId))

        # Health is reported after enrollment and before readiness flips, and
        # the token that was reported never reaches a log record.
        events = self._logHandler.eventNames()
        self.assertIn(health_report.HEALTH_REPORTED_EVENT, events)
        self.assertLess(
            events.index(security_controller_main.ENROLLED_EVENT),
            events.index(health_report.HEALTH_REPORTED_EVENT),
        )
        self.assertEqual(
            reporter.readiness, [health_pb2.HealthCheckResponse.NOT_SERVING]
        )
        self.assertEqual(len(reporter.tokens), 1)
        token = reporter.tokens[0]
        for logRecord in self._logHandler.records:
            haystack = " ".join(
                [str(logRecord.getMessage())]
                + [str(value) for value in logRecord.__dict__.values()]
            )
            for secret in [token, *token.split(".")]:
                self.assertNotIn(secret, haystack)

        # The certificate on the row certifies the key on the same row, unwrapped
        # with the cluster secret the process read from the mounted Secret.
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        assert identity.certificate_der is not None
        privateKey = self._wrapper.unwrap(identity.wrapped_private_key)
        certificatePublicKey = x509.load_der_x509_certificate(
            identity.certificate_der
        ).public_key()
        assert isinstance(certificatePublicKey, ed25519.Ed25519PublicKey)
        self.assertEqual(
            certificatePublicKey.public_bytes_raw(),
            privateKey.public_key().public_bytes_raw(),
        )
        self.assertIsNotNone(identity.certificate_expires_at)

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    # ---------------------------------------------- wrapping key source (5.1)

    async def _async_enrollUnder(self, wrapper: ClusterSecretKeyWrapper) -> None:
        """An enrolled identity row whose key is wrapped under `wrapper`'s bytes,
        through the real enroller, as a process holding them left it."""
        outcome = await Enroller(
            config=EnrollmentConfig(
                cluster_id=self._clusterId,
                bootstrap_token_path=pathlib.Path(self._bootstrapDir)
                / security_controller_main.BOOTSTRAP_TOKEN_FILE_NAME,
            ),
            store=self._store,
            wrapper=wrapper,
            sim_api=self._sim,
            clock=self._clock,
            sleep=asyncio.sleep,
        ).async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)

    def _writeWrappingKey(self, data: bytes) -> str:
        """The mounted `security-controller-wrapping-key` Secret: raw bytes
        under `wrapping-key`, as the kubelet writes the decoded value."""
        directory = os.path.join(self._tmpDir.name, "wrapping-key")
        os.makedirs(directory, exist_ok=True)
        with open(
            os.path.join(directory, security_controller_main.WRAPPING_KEY_FILE_NAME), "wb"
        ) as handle:
            handle.write(data)
        return directory

    async def _async_serveUntilReady(self, args) -> None:
        """Run the process until readiness is SERVING, then stop it. The row is
        already enrolled, so SERVING means the process unwrapped its key: the
        health report's operational token is the key's first use."""
        stopEvent = asyncio.Event()

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        task = asyncio.create_task(
            security_controller_main.async_run(
                args,
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)
        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    def _assertBytesInNoLogRecord(self, data: bytes) -> None:
        for record in self._logHandler.records:
            haystack = " ".join(
                [str(record.getMessage())] + [str(value) for value in record.__dict__.values()]
            )
            self.assertNotIn(data.hex(), haystack)
            self.assertNotIn(base64.b64encode(data).decode("ascii"), haystack)

    async def test_theDedicatedSourceUnwrapsWithTheWrappingKeyNotTheClusterSecret(self) -> None:
        """A row wrapped under the dedicated Secret's bytes is served by a
        process told `dedicated`, while the bootstrap Secret beside it holds a
        different cluster secret it must not use."""
        wrappingKey = os.urandom(32)
        self.assertNotEqual(wrappingKey, self._clusterSecret)
        await self._async_enrollUnder(ClusterSecretKeyWrapper(cluster_secret=wrappingKey))
        directory = self._writeWrappingKey(wrappingKey)

        await self._async_serveUntilReady(
            self._buildArgs(
                extra=("--wrapping-key-source=dedicated", f"--wrapping-key-secret-dir={directory}")
            )
        )

        starting = self._logHandler.recordForEvent(security_controller_main.STARTING_EVENT)
        assert starting is not None
        self.assertEqual(starting.__dict__["wrapping_key_source"], "dedicated")
        self.assertEqual(starting.__dict__["wrapping_key_secret_dir"], directory)
        self._assertBytesInNoLogRecord(wrappingKey)
        self._assertBytesInNoLogRecord(self._clusterSecret)

    async def test_theBootstrapSourceUnwrapsWithTheClusterSecretBesideAWrappingKey(self) -> None:
        """`bootstrap`, named explicitly, reads the bootstrap Secret's cluster
        secret as every cluster before the flag did, whatever is mounted at
        the dedicated directory."""
        await self._async_enrollUnder(self._wrapper)
        directory = self._writeWrappingKey(os.urandom(32))

        await self._async_serveUntilReady(
            self._buildArgs(
                extra=("--wrapping-key-source=bootstrap", f"--wrapping-key-secret-dir={directory}")
            )
        )

        starting = self._logHandler.recordForEvent(security_controller_main.STARTING_EVENT)
        assert starting is not None
        self.assertEqual(starting.__dict__["wrapping_key_source"], "bootstrap")
        self._assertBytesInNoLogRecord(self._clusterSecret)

    async def test_theDedicatedSourceFailsClosedWithoutItsFileEvenBesideAClusterSecret(self) -> None:
        """No wrapping key, an empty one, or one that cannot be read stops
        startup naming the path -- and never falls back to the bootstrap
        Secret's `cluster-secret`, which is right there. Bounded, so a process
        that fell back and came up fails this test instead of hanging it."""
        self.assertTrue(
            os.path.exists(
                os.path.join(self._bootstrapDir, security_controller_main.CLUSTER_SECRET_FILE_NAME)
            )
        )
        absent = os.path.join(self._tmpDir.name, "no-such-wrapping-key")
        empty = self._writeWrappingKey(b"")
        unreadable = os.path.join(self._tmpDir.name, "unreadable-wrapping-key")
        # A directory where the file should be: `read_bytes` raises.
        os.makedirs(
            os.path.join(unreadable, security_controller_main.WRAPPING_KEY_FILE_NAME), exist_ok=True
        )
        for label, directory, message in (
            ("absent", absent, "cannot be read"),
            ("empty", empty, "is empty"),
            ("unreadable", unreadable, "cannot be read"),
        ):
            with self.subTest(label):
                with self.assertRaisesRegex(ValueError, message) as raised:
                    await asyncio.wait_for(
                        security_controller_main.async_run(
                            self._buildArgs(
                                extra=(
                                    "--wrapping-key-source=dedicated",
                                    f"--wrapping-key-secret-dir={directory}",
                                )
                            ),
                            sim_api_factory=lambda base_url: self._sim,
                            clock=self._clock,
                            sleep=asyncio.sleep,
                            stop_event=asyncio.Event(),
                        ),
                        timeout=30.0,
                    )
                self.assertIn(
                    os.path.join(directory, security_controller_main.WRAPPING_KEY_FILE_NAME),
                    str(raised.exception),
                )
        # Nothing was enrolled under any secret.
        self.assertIsNone(await self._store.async_loadIdentity(cluster_id=self._clusterId))
        self._assertBytesInNoLogRecord(self._clusterSecret)

    def test_theWrappingKeySourceDefaultsToBootstrapAndRefusesAnyOtherValue(self) -> None:
        parsed = self._buildArgs()
        self.assertEqual(parsed.wrapping_key_source, "bootstrap")
        self.assertEqual(
            parsed.wrapping_key_secret_dir, security_controller_main.DEFAULT_WRAPPING_KEY_SECRET_DIR
        )
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                self._buildArgs(extra=("--wrapping-key-source=Dedicated",))

    async def test_expiredBootstrapTokenKeepsTheProcessRunningAndNotServing(self) -> None:
        # Design section 3: an expired bootstrap token is not a crash loop. The
        # pod stays up, NOT_SERVING, until Cluster Manager replaces the Secret
        # or tears the cluster down.
        self._clock.advance(_BEYOND_BOOTSTRAP_TOKEN_LIFETIME)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)

        record = await self.async_waitForEvent(
            security_controller_main.ENROLLMENT_BLOCKED_EVENT
        )
        self.assertEqual(record.levelno, logging.ERROR)
        self.assertEqual(record.__dict__["outcome"], "bootstrap_token_expired")

        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.NOT_SERVING,
        )
        self.assertEqual(
            await self.async_checkHealth(serviceName="liveness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        # Still running: the process does not exit on a terminal outcome.
        self.assertFalse(task.done())

        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        self.assertIsNone(identity.certificate_der)

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_aFailingHealthReportKeepsTheProcessRunningAndNotServing(self) -> None:
        # Enrolled but unable to prove it: design section 3 counts that as
        # bootstrap not complete, so readiness must not flip.
        reporter = _ReadinessObservingReporter(
            check_health=self.async_checkHealth,
            failure=RuntimeError("cluster manager rejected the report"),
        )

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
                reporter=reporter,
            )
        )
        self.addCleanup(stopEvent.set)

        record = await self.async_waitForEvent(
            security_controller_main.ENROLLMENT_BLOCKED_EVENT
        )
        self.assertEqual(record.levelno, logging.ERROR)
        # The reporter raised a plain `RuntimeError`, which the classification
        # table does not name and must not: a Cluster Manager that rejects a
        # report has no exception type of its own, and inventing a
        # `health_report_failed` label for "whatever came out of the reporter"
        # was a second, silent classifier beside the table. It is
        # `unexpected_error`, `RETRY` either way, with the type on the record.
        self.assertEqual(record.__dict__["outcome"], "unexpected_error")
        self.assertEqual(record.__dict__["exception_type"], "RuntimeError")

        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.NOT_SERVING,
        )
        self.assertEqual(len(reporter.tokens), 1)
        # Still running: a failed report is not a crash loop either.
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_enrollmentRetriesUntilTheRowTheWinnerCommittedIsReadable(
        self,
    ) -> None:
        """Losing the enrollment race must not park the pod for its lifetime.

        Enrollment ran exactly once, so any blocked outcome left the process
        NOT_SERVING with nothing in it that would ever look again -- and the
        commonest blocked outcome is transient by construction: a peer Security
        Controller for the same cluster replaced the identity row and got its
        own CSR certified while this process was asking about the old one. The
        row the peer committed is one this process can read; it just has to
        look a second time.
        """
        simApi = _PeerWinsEnrollmentSimApi(
            delegate=self._sim, store=self._store, wrapper=self._wrapper
        )
        reporter = _RecordingReporter()

        async def _sleep(seconds: float) -> None:
            # The enrollment backoff and every loop below share this seam; a
            # real yield keeps the retry from spinning against the database.
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: simApi,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                reporter=reporter,
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )

        # The first attempt was refused, and the refusal was the fake's own.
        blocked = self._logHandler.recordForEvent(
            security_controller_main.ENROLLMENT_BLOCKED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["outcome"], "rejected_different_csr")
        retry = self._logHandler.recordForEvent(
            security_controller_main.ENROLLMENT_RETRY_EVENT
        )
        assert retry is not None
        self.assertEqual(
            retry.__dict__["retry_in_seconds"],
            security_controller_main.ENROLLMENT_RETRY_INITIAL_SECONDS,
        )
        # Exactly one request was ever sent: the second attempt read the row
        # the winner had certified and never needed to ask again.
        self.assertEqual(simApi.attempts, 1)

        # Serving on the row the winner committed: the certificate on it is the
        # peer's, and it certifies the key on that same row.
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        assert identity.certificate_der is not None
        self.assertEqual(identity.certificate_der, simApi.peer_certificate_der)
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=identity.certificate_der,
                private_key=self._wrapper.unwrap(identity.wrapped_private_key),
            )
        )
        # Health was reported with that identity, which is what SERVING means,
        # and the loops that need a mintable certificate are running.
        self.assertEqual(len(reporter.tokens), 1)
        # And the loops that only start on that certificate are running: Flow
        # Server certification authenticates with it, so its event is proof the
        # process moved past enrollment rather than merely logging that it had.
        await self.async_waitForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFIED_EVENT,
            attrs={"principal": flowServerPrincipal(self._clusterId)},
        )

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_anIdentityRowReplacedInFlightIsRetriedNotParkedOn(self) -> None:
        """`EnrollmentRowReplaced` used to be the end of the process's life.

        The certificate came back for a CSR the row no longer carried, the
        store refused to write it -- correctly -- and the resulting
        `EnrollmentIntegrityError` left readiness NOT_SERVING with no code path
        that would try again. The pod had to be deleted by hand. It now backs
        off and enrolls again against whatever row is there.
        """
        simApi = _RowReplacedUnderEnrollmentSimApi(
            delegate=self._sim, store=self._store, wrapper=self._wrapper
        )

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: simApi,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)

        blocked = await self.async_waitForEvent(
            security_controller_main.ENROLLMENT_BLOCKED_EVENT
        )
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["outcome"], "integrity_error")
        self.assertIn("discarded", str(blocked.__dict__["reason"]))
        self.assertTrue(simApi.replaced)

        # The pod is not parked: it says it will look again, and it does.
        await self.async_waitForEvent(
            security_controller_main.ENROLLMENT_RETRY_EVENT
        )
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while simApi.attempts < 2 and time.monotonic() < deadline:
            await asyncio.sleep(_POLL_S)
        self.assertGreaterEqual(simApi.attempts, 2)

        # Still NOT_SERVING while it retries, and still up.
        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.NOT_SERVING,
        )
        self.assertEqual(
            await self.async_checkHealth(serviceName="liveness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_anIdentityRowUnderAnUnknownWrapSchemeIsNeverRetried(self) -> None:
        """The one blocked outcome that must stay terminal.

        Every other reason enrollment blocks is a state some other actor can
        change while this process waits. A row wrapped under a scheme this
        binary does not implement is not: no re-read can make it readable, and
        only a re-wrap migration or the peer binary that implements the scheme
        moves it. Retrying would replace one actionable ERROR naming both
        schemes with one a minute, forever.

        The loop is driven directly here because `async_run` builds its own
        wrapper from the mounted cluster secret, and the mismatch needs a
        binary on the *next* scheme -- which is the rolling-update state, and
        the only honest way to produce it: the schema's one-value CHECK
        constraint means no row naming a second scheme can be written until the
        migration widens it. Everything else is the real thing: the real
        uncertified row written by the real store, the real `Enroller`, the
        real `FakeSimApi`, the real health service.
        """
        privateKey = generateOperationalKey()
        await self._store.async_createIdentity(
            cluster_id=self._clusterId,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=buildCsr(
                private_key=privateKey,
                subject_principal=securityControllerPrincipal(self._clusterId),
            ),
        )
        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RetryIsAFailureSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=self._store,
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper),
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertFalse(enrolled)
        # It returned rather than looping: nothing waited, nothing retried.
        self.assertEqual(sleep.calls, [])
        self.assertIsNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_RETRY_EVENT
            )
        )
        blockedRecords = [
            record
            for record in self._logHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == security_controller_main.ENROLLMENT_BLOCKED_EVENT
        ]
        self.assertEqual(len(blockedRecords), 1)
        self.assertEqual(blockedRecords[0].levelno, logging.ERROR)
        self.assertEqual(
            blockedRecords[0].__dict__["outcome"], "wrap_scheme_mismatch"
        )
        self.assertEqual(
            blockedRecords[0].__dict__["row_wrap_scheme"],
            "cluster-secret-aes256gcm-v1",
        )
        self.assertEqual(
            blockedRecords[0].__dict__["binary_wrap_scheme"],
            "cluster-secret-aes256gcm-v2",
        )
        # Nothing was certified and nothing was reported: the row was never
        # read, let alone replaced.
        self.assertEqual(reporter.tokens, [])
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        self.assertIsNone(identity.certificate_der)

    async def test_aCertificateForAKeyThisClusterDoesNotHoldIsNeverRetried(
        self,
    ) -> None:
        """A substituted enrollment response is an answer, not a wait.

        The certificate comes back over a key this cluster never sent, which
        `EnrollmentIntegrityError` has always refused to store. What it did not
        do was say whether asking again could help, so the loop asked again --
        forever, one certify call and one ERROR per backoff, against a backend
        that answers the same identical request the same way every time.

        `EnrollmentCertificateMismatch` splits it out and is terminal. The row
        keeps its `NULL` certificate and its replayable CSR, so whoever fixes
        the backend loses nothing by the process having stopped asking.
        """
        simApi = _SubstitutedKeyEnrollSimApi(delegate=self._sim)
        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RetryIsAFailureSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=simApi,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertFalse(enrolled)
        self.assertEqual(simApi.attempts, 1)
        self.assertEqual(sleep.calls, [])
        self.assertIsNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_RETRY_EVENT
            )
        )
        blockedRecords = self._blockedRecords()
        self.assertEqual(len(blockedRecords), 1)
        self.assertEqual(blockedRecords[0].levelno, logging.ERROR)
        self.assertEqual(
            blockedRecords[0].__dict__["outcome"], "certificate_mismatch"
        )
        self.assertEqual(reporter.tokens, [])
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        self.assertIsNone(identity.certificate_der)

    async def test_aFrontendCommittedToAForeignCsrIsNeverRetried(self) -> None:
        """`ALREADY_CERTIFIED_DIFFERENT_CSR` with nobody on the other side.

        The same refusal a lost enrollment race produces, and the two must not
        share an answer. A race has a winner, and the winner's row is one the
        next attempt reads as `ALREADY_ENROLLED` -- so that half is retried,
        and `test_enrollmentRetriesUntilTheRowTheWinnerCommittedIsReadable`
        pins it.

        Here there is no peer. The Service Identity Manager is committed to a
        key this cluster does not hold, and the identity row is untouched:
        still uncertified, still carrying the CSR this process sent. Re-reading
        it is what tells the two apart, and finding it unchanged is what makes
        this terminal -- no attempt produces the key the backend has certified,
        and the cluster has to be reprovisioned.
        """
        simApi = _ForeignCsrAlreadyCertifiedSimApi(delegate=self._sim)
        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RetryIsAFailureSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=simApi,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertFalse(enrolled)
        self.assertEqual(simApi.attempts, 1)
        self.assertEqual(sleep.calls, [])
        self.assertIsNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_RETRY_EVENT
            )
        )
        blockedRecords = self._blockedRecords()
        self.assertEqual(len(blockedRecords), 1)
        self.assertEqual(
            blockedRecords[0].__dict__["outcome"], "different_csr_committed"
        )
        self.assertIn("reprovision", blockedRecords[0].__dict__["reason"])
        # The row is exactly as this process wrote it, which is the fact the
        # two halves of the refusal are told apart by.
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        self.assertIsNone(identity.certificate_der)
        self.assertEqual(reporter.tokens, [])

    async def test_aStoreConflictDuringEnrollmentIsRetriedNotFatal(self) -> None:
        """The losing pod of a two-pod race used to *exit*.

        `IdentityNotReplaceable` is a `SecurityStoreError` and not an
        `EnrollmentIntegrityError`, so it passed every `except` in the
        enrollment attempt and out of `async_run` -- and the process died,
        although the row that made the replacement impossible is a *certified*
        row its very next attempt reads as `ALREADY_ENROLLED`. The
        cluster-health rule is the opposite: a Security Controller idles
        NOT_SERVING and stays up, it does not crash-loop over enrollment state.

        The race is real end to end. The row's key is corrupted first, which is
        what sends this process down the replacement path at all; the peer then
        certifies its own key through the real store and the real fake inside
        the replacement window, so the real `certificate_der IS NULL` predicate
        matches nothing and the real store raises. The assertion is that the
        process reaches SERVING -- on the peer's certificate.
        """
        privateKey = generateOperationalKey()
        await self._store.async_createIdentity(
            cluster_id=self._clusterId,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=buildCsr(
                private_key=privateKey,
                subject_principal=securityControllerPrincipal(self._clusterId),
            ),
        )
        # Corrupt the key column so the enroller takes the one path that
        # replaces the row; without this it never calls the store method the
        # race is injected at.
        await self._async_flipAnIdentityByte("wrapped_private_key")

        racingStore = _PeerCertifiesFirstStore(
            session_maker=self._sessionMaker,
            sim=self._sim,
            wrapper=self._wrapper,
            bearer_token=self._sim.mintBootstrapToken(self._clusterId),
        )
        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=racingStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=_async_immediateSleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertTrue(enrolled)
        blockedRecords = self._blockedRecords()
        self.assertEqual(len(blockedRecords), 1)
        self.assertEqual(blockedRecords[0].__dict__["outcome"], "store_conflict")
        self.assertEqual(
            blockedRecords[0].__dict__["exception_type"], "IdentityNotReplaceable"
        )
        # Serving on the peer's certificate, which is the whole reason the
        # store conflict is retryable.
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        self.assertEqual(
            identity.certificate_der, racingStore.peer_certificate_der
        )
        self.assertEqual(len(reporter.tokens), 1)

    async def _async_flipAnIdentityByte(self, column: str) -> None:
        """Corrupt one byte of an identity bytea column through the ORM."""
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        original: bytes = getattr(identity, column)
        mutated = bytearray(original)
        mutated[len(mutated) // 2] ^= 0xFF
        async with self._sessionMaker() as session:
            await session.execute(
                update(TabSecurityControllerIdentity)
                .where(TabSecurityControllerIdentity.cluster_id == self._clusterId)
                .values(**{column: bytes(mutated)})
            )
            await session.commit()

    def _blockedRecords(self):
        return [
            record
            for record in self._logHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == security_controller_main.ENROLLMENT_BLOCKED_EVENT
        ]

    async def test_aCertifiedIdentityRowUnderAnUnknownWrapSchemeIsNeverRetried(
        self,
    ) -> None:
        """The mismatch that surfaces after enrollment has already succeeded.

        An uncertified row is caught by `_enrollableMaterial`, which is why
        that case is terminal already. A *certified* row is never unwrapped by
        enrollment at all -- `async_ensureEnrolled` sees `certificate_der IS
        NOT NULL` and answers `ALREADY_ENROLLED` before touching the key -- so
        the mismatch first appears where the key is actually used: minting the
        operational token for the health report.

        That used to land in the broad `except Exception` around the report and
        be classified `health_report_failed`, which is `RETRY`, which is right
        for the thing that branch is for -- a Cluster Manager that comes back.
        It is exactly wrong here: every attempt re-reads a row it cannot
        unwrap, so the pod would emit one ERROR a minute for the life of the
        container over a condition only a re-wrap migration, the peer binary
        that owns the scheme, or reprovisioning can clear.
        """
        await self.async_enrollForReal()
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        assert identity.certificate_der is not None
        self._logHandler.records.clear()

        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RetryIsAFailureSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=self._store,
            wrapper=_NextSchemeKeyWrapper(delegate=self._wrapper),
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertFalse(enrolled)
        # It returned rather than looping: nothing waited, nothing retried.
        self.assertEqual(sleep.calls, [])
        self.assertIsNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_RETRY_EVENT
            )
        )
        blockedRecords = [
            record
            for record in self._logHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == security_controller_main.ENROLLMENT_BLOCKED_EVENT
        ]
        self.assertEqual(len(blockedRecords), 1, f"{blockedRecords}")
        self.assertEqual(blockedRecords[0].levelno, logging.ERROR)
        # Classified as the mismatch it is, not as a failed health report.
        self.assertEqual(
            blockedRecords[0].__dict__["outcome"], "wrap_scheme_mismatch"
        )
        self.assertEqual(
            blockedRecords[0].__dict__["row_wrap_scheme"],
            "cluster-secret-aes256gcm-v1",
        )
        self.assertEqual(
            blockedRecords[0].__dict__["binary_wrap_scheme"],
            "cluster-secret-aes256gcm-v2",
        )
        # No token ever reached the reporter, and readiness never flipped: the
        # certificate is on file and this binary cannot mint with it.
        self.assertEqual(reporter.tokens, [])
        # The row is untouched, so the peer that can read it still serves.
        after = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert after is not None
        self.assertEqual(after.wrapped_private_key, identity.wrapped_private_key)
        self.assertEqual(after.certificate_der, identity.certificate_der)

    async def test_anUnreadableRowThatSurvivesOneReplacementIsNeverRetried(
        self,
    ) -> None:
        """The regeneration bound has to reach the classifier, not just raise.

        `EnrollmentRegenerationExhausted` says the row could not be read even
        after this process replaced it once, so something outside the process
        is making it unreadable -- a corrupted column, or a peer pod holding a
        different cluster secret. `RETRY` is actively wrong for that: every
        attempt that regenerates mints a new operational key, so retrying is
        the one response that makes the situation worse, and it would do it
        once a minute for the life of the container.

        The row here is wrapped under a second cluster secret, which is the
        real trigger, and the store loses the replacement write, which is what
        makes the second read fail without needing a second process.
        """
        peerWrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        peerKey = generateOperationalKey()
        await self._store.async_createIdentity(
            cluster_id=self._clusterId,
            wrapped_private_key=peerWrapper.wrap(peerKey),
            wrap_scheme=peerWrapper.scheme,
            enrollment_csr_der=buildCsr(
                private_key=peerKey,
                subject_principal=securityControllerPrincipal(self._clusterId),
            ),
        )
        losingStore = _WriteLosingStore(session_maker=self._sessionMaker)
        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RetryIsAFailureSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=losingStore,
            wrapper=self._wrapper,
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertFalse(enrolled)
        # It returned rather than looping, and it replaced the row exactly once.
        self.assertEqual(sleep.calls, [])
        self.assertEqual(losingStore.replace_calls, 1)
        self.assertIsNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_RETRY_EVENT
            )
        )
        blockedRecords = [
            record
            for record in self._logHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == security_controller_main.ENROLLMENT_BLOCKED_EVENT
        ]
        self.assertEqual(len(blockedRecords), 1, f"{blockedRecords}")
        self.assertEqual(blockedRecords[0].levelno, logging.ERROR)
        self.assertEqual(
            blockedRecords[0].__dict__["outcome"], "regeneration_exhausted"
        )
        # Nothing was reported, and the row is byte-for-byte the peer's: the
        # one regeneration this process was allowed never landed, and no
        # further key was minted for it to land.
        self.assertEqual(reporter.tokens, [])
        after = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert after is not None
        # AES-GCM is nonce-randomised, so the wrapped bytes are compared by
        # what they unwrap to rather than by equality with a second wrapping.
        self.assertEqual(
            peerWrapper.unwrap(after.wrapped_private_key).private_bytes_raw(),
            peerKey.private_bytes_raw(),
        )
        self.assertIsNone(after.certificate_der)

    async def test_aCertifiedIdentityRowThatDoesNotUnwrapIsNeverRetried(
        self,
    ) -> None:
        """The wrong cluster secret, under the scheme name this binary owns.

        `EnrollmentWrapSchemeMismatch` covers the row written by a binary on
        another scheme. This is its quieter sibling: the row names
        `cluster-secret-aes256gcm-v1`, this binary implements
        `cluster-secret-aes256gcm-v1`, and the AES-GCM tag still fails, because
        the cluster secret mounted into this pod is not the one the row was
        wrapped with. A wrong or truncated Secret does it, and so does a
        corrupted column.

        It reaches the same `unwrapRecord` call as the mismatch, from the same
        place -- `async_ensureEnrolled` answers `ALREADY_ENROLLED` without
        touching the key, and minting the operational token for the health
        report is where the key is first used. And it is constant in exactly
        the same way: the wrapper is built once per process, from the file, so
        every attempt unwraps the same bytes with the same key and gets the
        same failure. Retrying is one ERROR a minute for the life of the
        container.
        """
        await self.async_enrollForReal()
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        assert identity.certificate_der is not None
        self._logHandler.records.clear()

        # The real wrapper, the real scheme name, a different 32-byte secret:
        # exactly what a pod started against the wrong cluster Secret holds.
        wrongSecretWrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        self.assertEqual(wrongSecretWrapper.scheme, self._wrapper.scheme)

        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RetryIsAFailureSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=self._store,
            wrapper=wrongSecretWrapper,
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertFalse(enrolled)
        # It returned rather than looping: nothing waited, nothing retried.
        self.assertEqual(sleep.calls, [])
        self.assertIsNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_RETRY_EVENT
            )
        )
        blockedRecords = [
            record
            for record in self._logHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == security_controller_main.ENROLLMENT_BLOCKED_EVENT
        ]
        self.assertEqual(len(blockedRecords), 1, f"{blockedRecords}")
        self.assertEqual(blockedRecords[0].levelno, logging.ERROR)
        self.assertEqual(
            blockedRecords[0].__dict__["outcome"], "key_unwrap_failed"
        )
        self.assertEqual(
            blockedRecords[0].__dict__["exception_type"], "KeyUnwrapError"
        )
        # Nothing was minted or reported, readiness never flipped, and the row
        # is untouched: a peer holding the right Secret still serves it.
        self.assertEqual(reporter.tokens, [])
        after = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert after is not None
        self.assertEqual(after.wrapped_private_key, identity.wrapped_private_key)
        self.assertEqual(after.certificate_der, identity.certificate_der)

    async def test_aDroppedReadAfterEnrollmentDoesNotEndTheProcess(self) -> None:
        """The certificate is on file; only the log attribute was lost.

        The enrolled INFO record carries the certificate's expiry, and reading
        it is a second `async_loadIdentity` that used to sit *outside* every
        `except` in `_async_enrollAndReportHealth`. `_async_enrollUntilServing`
        has no handler and neither does `async_run`, so a dropped connection on
        that one read -- taken after enrollment had already succeeded -- ended
        the process.

        It is now inside the classified region, and best-effort within it:
        nothing downstream consumes the value, `async_reportEnrolledHealth`
        re-reads the row it actually needs, and paying for one log attribute
        with an enrollment attempt and a backoff would be the wrong trade. So
        the record is emitted without the expiry, a WARNING says the read
        failed, and the pod goes on to serve.
        """
        store = _LoadAfterEnrollmentFailsStore(session_maker=self._sessionMaker)
        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RetryIsAFailureSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertTrue(enrolled)
        self.assertEqual(store.dropped_loads, 1)
        # Straight through: the dropped read cost neither an attempt nor a wait.
        self.assertEqual(sleep.calls, [])
        self.assertIsNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_BLOCKED_EVENT
            )
        )
        enrolledRecord = self._logHandler.recordForEvent(
            security_controller_main.ENROLLED_EVENT
        )
        self.assertIsNotNone(enrolledRecord)
        assert enrolledRecord is not None
        # Logged without it, rather than not logged at all.
        self.assertIsNone(enrolledRecord.__dict__["certificate_expires_at"])
        expiryReadFailed = self._logHandler.recordForEvent(
            security_controller_main.ENROLLMENT_EXPIRY_READ_FAILED_EVENT
        )
        self.assertIsNotNone(
            expiryReadFailed, f"{self._logHandler.eventNames()}"
        )
        assert expiryReadFailed is not None
        self.assertEqual(expiryReadFailed.levelno, logging.WARNING)
        self.assertEqual(
            expiryReadFailed.__dict__.get("exception_type"), "OSError"
        )
        # The cluster really is enrolled and really did report health.
        self.assertEqual(len(reporter.tokens), 1)
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        self.assertIsNotNone(identity.certificate_der)
        self.assertIsNotNone(identity.certificate_expires_at)

    async def test_aFailedReadinessFlipIsRetriedRatherThanEndingTheProcess(
        self,
    ) -> None:
        """The last statement on the path used to be the unprotected one.

        `health_service.async_setReady()` runs after the certificate is
        persisted and after Cluster Manager has taken the health report, and it
        sat outside the classified region: a raise there travelled out of
        `_async_enrollAndReportHealth`, past `_async_enrollUntilServing` and
        out of `async_run`, none of which handle it. The one branch where
        everything had already succeeded was the one that could kill the pod.

        Inside the region it is an unenumerated failure, so `RETRY` -- and the
        second attempt reads `ALREADY_ENROLLED` off the row the first one
        committed, reports health again, and flips readiness for real.
        """
        healthService = _FirstReadinessFlipFailsHealthService()
        await healthService.async_setLive()
        sleep = _RecordingSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertTrue(enrolled)
        self.assertEqual(healthService.ready_calls, 2)
        # One classified failure, one backoff, one retry that served.
        blockedRecords = [
            record
            for record in self._logHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == security_controller_main.ENROLLMENT_BLOCKED_EVENT
        ]
        self.assertEqual(len(blockedRecords), 1, f"{blockedRecords}")
        self.assertEqual(blockedRecords[0].__dict__["outcome"], "unexpected_error")
        self.assertEqual(blockedRecords[0].__dict__["exception_type"], "OSError")
        self.assertEqual(
            sleep.calls,
            [security_controller_main.ENROLLMENT_RETRY_INITIAL_SECONDS],
        )
        self.assertIsNotNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_RETRY_EVENT
            )
        )
        # The second attempt read the row the first one committed and reported
        # health again over it: one enrollment, then an already-enrolled pass.
        self.assertEqual(len(reporter.tokens), 2)
        self.assertEqual(
            [
                record.__dict__["outcome"]
                for record in self._logHandler.records
                if record.__dict__.get(lumesof_logging.EVENT)
                == security_controller_main.ENROLLED_EVENT
            ],
            [
                EnrollmentOutcome.ENROLLED.value,
                EnrollmentOutcome.ALREADY_ENROLLED.value,
            ],
        )

    async def test_aReplacementWriteThatFailedDoesNotSpendTheRegenerationBudget(
        self,
    ) -> None:
        """The budget counts replacements, not attempts to make one.

        `EnrollmentRegenerationExhausted` bounds this process to one new
        operational key for the cluster, and the bound is right: two pods under
        different cluster secrets replacing each other's rows forever is what it
        exists to stop. But it was spent *before* the UPDATE was issued, so a
        replacement that never reached the database -- a dropped connection, a
        timeout -- burned the one recovery this process had. The next attempt
        then reported `regeneration_exhausted` for a replacement that had not
        happened, and the pod parked at NOT_SERVING with an unenrolled cluster
        whose row nothing had touched.

        Here the row is wrapped under a peer's cluster secret, so it is
        genuinely unreadable, and the first UPDATE raises. The second attempt
        must replace it -- exactly once -- and enroll.
        """
        peerWrapper = ClusterSecretKeyWrapper(cluster_secret=os.urandom(32))
        peerKey = generateOperationalKey()
        await self._store.async_createIdentity(
            cluster_id=self._clusterId,
            wrapped_private_key=peerWrapper.wrap(peerKey),
            wrap_scheme=peerWrapper.scheme,
            enrollment_csr_der=buildCsr(
                private_key=peerKey,
                subject_principal=securityControllerPrincipal(self._clusterId),
            ),
        )
        store = _FirstReplacementFailsStore(session_maker=self._sessionMaker)
        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RecordingSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertTrue(enrolled)
        # Two calls, one landed write: the budget was spent on the replacement
        # that happened, not on the one that raised.
        self.assertEqual(store.replace_calls, 2)
        blockedRecords = [
            record
            for record in self._logHandler.records
            if record.__dict__.get(lumesof_logging.EVENT)
            == security_controller_main.ENROLLMENT_BLOCKED_EVENT
        ]
        self.assertEqual(len(blockedRecords), 1, f"{blockedRecords}")
        self.assertEqual(blockedRecords[0].__dict__["outcome"], "unexpected_error")
        self.assertEqual(blockedRecords[0].__dict__["exception_type"], "OSError")
        self.assertNotIn(
            "regeneration_exhausted",
            [record.__dict__["outcome"] for record in blockedRecords],
        )
        # One real replacement: the row now holds a key this binary's cluster
        # secret unwraps, and a certificate over that same key.
        self.assertEqual(len(reporter.tokens), 1)
        identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert identity is not None
        assert identity.certificate_der is not None
        replacedKey = self._wrapper.unwrap(identity.wrapped_private_key)
        self.assertNotEqual(
            replacedKey.private_bytes_raw(), peerKey.private_bytes_raw()
        )
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=identity.certificate_der, private_key=replacedKey
            )
        )
        # And the cluster reached the enrolled state exactly once, by the
        # regeneration path rather than by a plain enrollment.
        self.assertEqual(
            [
                record.__dict__["outcome"]
                for record in self._logHandler.records
                if record.__dict__.get(lumesof_logging.EVENT)
                == security_controller_main.ENROLLED_EVENT
            ],
            [EnrollmentOutcome.ENROLLED_AFTER_REGENERATION.value],
        )

    def test_everyEnrollmentPathExceptionIsClassified(self) -> None:
        """A new exception type is a decision somebody has to make.

        The classifier is a table now precisely so that this can be asked. Every
        concrete exception class defined by the four modules on the enrollment
        path must either resolve to an entry in
        `ENROLLMENT_OUTCOME_BY_EXCEPTION` -- directly or through a mapped base,
        which is what the MRO walk is for -- or be named in
        `INTENTIONALLY_UNMAPPED` with a reason.

        Adding a new exception to any of those modules therefore fails here
        until somebody writes down whether it is `RETRY` or `TERMINAL`. The
        alternative, which is what the `except` ladder gave, is that a new type
        falls into the catch-all and is silently retried forever, and nobody
        finds out until a pod does it once a minute in production.

        The modules are introspected rather than listed so the enumeration
        cannot go stale; `__module__` filtering keeps imported names out.
        """
        modules = [
            custody_keys,
            custody_store,
            enrollment_module,
            health_report,
        ]
        discovered: dict[str, type[BaseException]] = {}
        for module in modules:
            for name, value in vars(module).items():
                if not isinstance(value, type):
                    continue
                if not issubclass(value, BaseException):
                    continue
                if value.__module__ != module.__name__:
                    continue
                discovered[f"{module.__name__}.{name}"] = value

        # The introspection itself has to be load-bearing: an import rename or a
        # module split that made this find nothing would otherwise pass.
        self.assertGreaterEqual(len(discovered), 15, f"{sorted(discovered)}")
        for expected in (
            "KeyUnwrapError",
            "WrapSchemeMismatchError",
            "SecurityStoreError",
            "EnrollmentRowReplaced",
            "EnrollmentIntegrityError",
            "EnrollmentRegenerationExhausted",
            "OperationalCertificateRejected",
            "TransientHealthReportError",
        ):
            self.assertIn(
                expected,
                {name.rsplit(".", 1)[1] for name in discovered},
                f"{sorted(discovered)}",
            )

        undecided: list[str] = []
        for qualifiedName, exceptionType in sorted(discovered.items()):
            classification = (
                security_controller_main.enrollmentClassificationForType(
                    exceptionType
                )
            )
            if classification is not None:
                continue
            if exceptionType in security_controller_main.INTENTIONALLY_UNMAPPED:
                reason = security_controller_main.INTENTIONALLY_UNMAPPED[
                    exceptionType
                ]
                self.assertTrue(
                    reason.strip(),
                    f"{qualifiedName} is in INTENTIONALLY_UNMAPPED with no reason",
                )
                continue
            undecided.append(qualifiedName)

        self.assertEqual(
            undecided,
            [],
            f"these exception types reach the enrollment classifier with no "
            f"decision recorded for them; add each to "
            f"ENROLLMENT_OUTCOME_BY_EXCEPTION or to INTENTIONALLY_UNMAPPED "
            f"with a reason: {undecided}",
        )

        # Every intentionally unmapped type must actually be unmapped, or the
        # note has outlived the decision it records.
        for exceptionType in security_controller_main.INTENTIONALLY_UNMAPPED:
            self.assertIsNone(
                security_controller_main.enrollmentClassificationForType(
                    exceptionType
                ),
                f"{exceptionType.__name__} is both classified and listed as "
                f"intentionally unmapped",
            )

    def test_theClassifierPrefersTheMostSpecificMappedType(self) -> None:
        """Precedence is the hierarchy's, not the dict literal's.

        `EnrollmentRegenerationExhausted` is a subclass of
        `EnrollmentIntegrityError`, and the two have opposite answers: terminal
        versus retryable. Under the `except` ladder that was true only because
        one `except` was written above the other, which is a fact no reader can
        check without reading the whole function. Under the table it is a
        property of the MRO, and this is the test that says so.
        """
        classify = security_controller_main.classifyEnrollmentFailure
        attempt = security_controller_main._EnrollmentAttempt

        self.assertEqual(
            classify(EnrollmentRegenerationExhausted("boom")).attempt,
            attempt.TERMINAL,
        )
        self.assertEqual(
            classify(EnrollmentIntegrityError("boom")).attempt, attempt.RETRY
        )
        # Reached only through its `SecurityStoreError` base.
        storeConflict = classify(EnrollmentRowReplaced("boom"))
        self.assertEqual(storeConflict.attempt, attempt.RETRY)
        self.assertEqual(storeConflict.outcome, "store_conflict")
        # Unmapped is retryable, and says so.
        unexpected = classify(RuntimeError("boom"))
        self.assertEqual(unexpected.attempt, attempt.RETRY)
        self.assertEqual(unexpected.outcome, "unexpected_error")

    async def test_aCertificateWithoutTheLeafProfileIsRefusedByName(self) -> None:
        """SIM does not meet SIM design §8, and the pod says so instead of raising.

        The obligation that a delegation certificate carries a critical
        `BasicConstraints(ca=false)` and a signing-only `KeyUsage` is SIM's (SIM design §8)
        and is not evidenced by anything here: `FakeSimApi` conforms because it
        issues through the shared library. So this test asks it not to, which is
        the only way to see what a non-conforming Service Identity Manager does
        to a Security Controller that has just enrolled against it.

        What must happen is what happens for every other identity fault:
        enrollment refuses the certificate *before* storing it, readiness stays
        NOT_SERVING, the process stays up, and the recorded reason names the
        profile -- so an operator reads that the certificate is not a
        delegation leaf and knows the fix is SIM's, rather than reading the
        minter's `invalid_header` some hours later.

        The refusal is at the persist site rather than at the first mint, and
        that is the point of the change this test was rewritten for: a stored
        non-conforming certificate is one the token exchange and renewal read
        too, so nothing must be able to write one.
        """
        self._sim.issueWithoutLeafProfile = True

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)

        record = await self.async_waitForEvent(
            security_controller_main.ENROLLMENT_BLOCKED_EVENT
        )
        self.assertEqual(record.levelno, logging.ERROR)
        # Enrollment's branch, not health reporting's: nothing was persisted,
        # so the health report never ran.
        self.assertEqual(record.__dict__["outcome"], "certificate_mismatch")
        reason = record.__dict__["reason"]
        self.assertIn("INVALID_HEADER", reason)
        self.assertIn("delegation leaf", reason)
        self.assertIn("SIM design §8", reason)
        self.assertIn("Nothing was stored", reason)

        # And the column is empty, which is the assertion the outcome name
        # alone does not make.
        async with self._sessionMaker() as session:
            stored = (
                await session.execute(
                    select(TabSecurityControllerIdentity.certificate_der).where(
                        TabSecurityControllerIdentity.cluster_id
                        == self._clusterId
                    )
                )
            ).scalars().all()
        self.assertEqual(stored, [None])

        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.NOT_SERVING,
        )
        # Not a crash loop: the pod is up for an operator to inspect.
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_aStoredCertificateWithoutTheLeafProfileIsNeverRetried(
        self,
    ) -> None:
        """The legacy row: enrolled once, with something that is not a leaf.

        No persist site can write this any more -- enrollment refuses it before
        the store -- but a row an earlier binary wrote is still a row this one
        reads, and `async_ensureEnrolled` returns `ALREADY_ENROLLED` for it
        without ever looking at the certificate. The refusal therefore happens
        at the first mint, in health reporting, as
        `OperationalCertificateRejected`.

        That has to be terminal. Every attempt mints with the same stored bytes
        and is refused identically, so retrying is one certify-free ERROR a
        minute for a condition only the Service Identity Manager reissuing can
        clear. It was `RETRY` because it fell through to the catch-all branch
        for health-report failures, which is right for a Cluster Manager that
        comes back and wrong for this.
        """
        # The row is written the way the earlier binary wrote it: a real
        # certificate the real fake really issued with its leaf-profile knob
        # off, over the key really on the row, through the real store.
        privateKey = generateOperationalKey()
        csrDer = buildCsr(
            private_key=privateKey,
            subject_principal=securityControllerPrincipal(self._clusterId),
        )
        await self._store.async_createIdentity(
            cluster_id=self._clusterId,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=csrDer,
        )
        self._sim.issueWithoutLeafProfile = True
        issued = await self._sim.async_enrollSecurityController(
            bearer_token=self._sim.mintBootstrapToken(self._clusterId),
            request=EnrollSecurityControllerRequest(
                cluster_id=self._clusterId, csr_der=csrDer
            ),
        )
        self._sim.issueWithoutLeafProfile = False
        await self._store.async_storeCertificate(
            cluster_id=self._clusterId,
            certificate_der=issued.certificate_der,
            issued_at=issued.issued_at,
            expires_at=issued.expires_at,
            enrollment_csr_der=csrDer,
        )

        healthService = StandardGrpcHealthService()
        await healthService.async_setLive()
        sleep = _RetryIsAFailureSleep()
        reporter = _RecordingReporter()

        enrolled = await security_controller_main._async_enrollUntilServing(
            args=self._buildArgs(),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            health_service=healthService,
            bootstrap_dir=pathlib.Path(self._bootstrapDir),
            clock=self._clock,
            sleep=sleep,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            reporter=reporter,
            stop_event=asyncio.Event(),
        )

        self.assertFalse(enrolled)
        # No second attempt, and no backoff waited: that is what terminal means
        # here, and it is what this test is for.
        self.assertEqual(sleep.calls, [])
        self.assertIsNone(
            self._logHandler.recordForEvent(
                security_controller_main.ENROLLMENT_RETRY_EVENT
            )
        )
        blockedRecords = self._blockedRecords()
        self.assertEqual(len(blockedRecords), 1)
        self.assertEqual(blockedRecords[0].levelno, logging.ERROR)
        self.assertEqual(
            blockedRecords[0].__dict__["outcome"], "certificate_profile"
        )
        self.assertIn("delegation leaf", blockedRecords[0].__dict__["reason"])
        # Nothing was reported, so the refusal really did stop at the mint.
        self.assertEqual(reporter.tokens, [])

    async def test_theCertifiedKeyIsTheOnlyIdentityRowForTheCluster(self) -> None:
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)
        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )

        # This is the only test that runs the shipped `LoggingHealthReporter`
        # (no `reporter=` argument), so it is the only place the intermediate
        # mode of design section 3 is observable: readiness is SERVING above,
        # and the report that got it there was accepted locally, not delivered.
        loggedReport = self._logHandler.recordForEvent(
            health_report.HEALTH_REPORT_LOGGED_EVENT
        )
        assert loggedReport is not None
        self.assertIs(loggedReport.__dict__.get("delivered"), False)

        async with self._sessionMaker() as session:
            rows = (
                await session.execute(
                    select(TabSecurityControllerIdentity).where(
                        TabSecurityControllerIdentity.cluster_id == self._clusterId
                    )
                )
            ).scalars().all()
        self.assertEqual(len(rows), 1)

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_theRunningProcessRenewsItsCertificateAndStaysServing(self) -> None:
        # The renewal loop is a task inside `async_run`, so this is the only
        # place the wiring -- config, minter, clock, health service -- is
        # exercised as the container runs it.
        async def _sleep(seconds: float) -> None:
            if self._clock.now < _START + _MIDPOINT:
                self._clock.advance(_MIDPOINT)
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                renewal_config=RenewalConfig(poll_interval_seconds=0.01),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        enrolled = await self._store.async_loadIdentity(cluster_id=self._clusterId)
        assert enrolled is not None
        assert enrolled.certificate_der is not None

        renewed = await self.async_waitForCertificateChange(
            previous=enrolled.certificate_der
        )
        assert renewed.certificate_der is not None
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=renewed.certificate_der,
                private_key=self._wrapper.unwrap(renewed.wrapped_private_key),
            )
        )
        self.assertNotEqual(renewed.wrapped_private_key, enrolled.wrapped_private_key)
        self.assertEqual(len(self._sim.rotate_requests), 1)
        self.assertEqual(
            self._sim.rotate_requests[0].cluster_id, self._clusterId
        )
        # Renewing does not disturb readiness: the cluster kept working.
        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_anExpiredCertificateFlipsReadinessAndKeepsTheProcessRunning(
        self,
    ) -> None:
        # Security Controller design section 4: expiry is a reprovision event.
        # The renewal loop stops, readiness drops, and the pod stays up so the
        # cluster's state is observable.
        async def _sleep(seconds: float) -> None:
            if self._clock.now < _START + _PAST_CERTIFICATE_EXPIRY:
                self._clock.advance(_PAST_CERTIFICATE_EXPIRY)
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                renewal_config=RenewalConfig(poll_interval_seconds=0.01),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.NOT_SERVING
        )

        record = await self.async_waitForEvent(renewal.CERTIFICATE_EXPIRED_EVENT)
        self.assertEqual(record.levelno, logging.ERROR)
        self.assertEqual(record.__dict__["cluster_id"], str(self._clusterId))
        self.assertEqual(self._sim.rotate_requests, [])
        self.assertEqual(
            await self.async_checkHealth(serviceName="liveness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        # Still running: renewal stopped, the process did not.
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_theRunningProcessCertifiesTheFlowServerKeyAndStaysServing(
        self,
    ) -> None:
        # The Flow Server certification loop is a task inside `async_run`, so
        # this is the only place its wiring -- config, minter, clock, store --
        # is exercised as the container runs it.
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        principal = flowServerPrincipal(self._clusterId)
        certified = await self.async_waitForFlowServerCertificate(principal=principal)

        assert certified.certificate_der is not None
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=certified.certificate_der,
                private_key=self._wrapper.unwrap(certified.wrapped_private_key),
            )
        )
        self.assertEqual(len(self._certifiedFor(principal)), 1)
        # Certifying Flow Server does not disturb readiness or the process.
        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_theRunningProcessPullsTheOriginCertificateWhenConfigured(
        self,
    ) -> None:
        # The origin pull of design section 6.1 is a task inside `async_run`:
        # this is where its flags, client, Kubernetes seam and minter are wired
        # as the container wires them. Cluster Manager is the gateway stand-in
        # behind `httpx.MockTransport`, verifying the bearer as the staging
        # Cluster Manager does -- staging's SIM issuer and ordinary audience,
        # the token environment this process read (design section 8.6, "Token
        # configuration"); Kubernetes is the stack's fake, holding the
        # rendered Secret.
        domain = "lumesof-staging.dev"
        issuer = OriginTestIssuer(
            cluster_id=self._clusterId,
            hostname=originHostname(self._clusterId, domain),
            clock=self._clock,
            verify_bearer=self._verifyStagingAudienceBearer,
            pending_polls=0,
        )
        kubernetes = FakeKubernetesApi()
        kubernetes.secrets[
            (security_controller_main.DEFAULT_CONTROL_NAMESPACE, "cluster-api-origin")
        ] = KubernetesSecret(
            name="cluster-api-origin", type="Opaque"
        )
        builtFor: list[str] = []

        def buildClient(base_url: str) -> HttpxClusterManagerApiClient:
            builtFor.append(base_url)
            return HttpxClusterManagerApiClient(
                base_url=base_url,
                client=httpx.AsyncClient(
                    base_url=base_url,
                    transport=httpx.MockTransport(mockTransportHandler(issuer)),
                ),
            )

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(
                    extra=(
                        "--cluster-manager-api-base-url=https://cm-api.example.dev",
                        f"--origin-environment-domain={domain}",
                    )
                ),
                sim_api_factory=lambda base_url: self._sim,
                kubernetes_api_factory=lambda args: kubernetes,
                cluster_manager_api_factory=buildClient,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
                origin_config=OriginIdentityConfig(poll_interval_seconds=0.01),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        deadline = time.monotonic() + _READY_TIMEOUT_S
        rows = []
        while time.monotonic() < deadline:
            rows = await self._store.async_loadOriginIdentities(cluster_id=self._clusterId)
            if [row.state for row in rows] == ["INSTALLED"]:
                break
            await asyncio.sleep(_POLL_S)
        self.assertEqual([row.state for row in rows], ["INSTALLED"], self._logHandler.eventNames())
        self.assertEqual(builtFor, ["https://cm-api.example.dev"])
        data = {
            key: base64.b64decode(value)
            for key, value in kubernetes.secrets[
                (security_controller_main.DEFAULT_CONTROL_NAMESPACE, "cluster-api-origin")
            ].data.items()
        }
        self.assertEqual(set(data), set(ORIGIN_SECRET_KEYS))
        key = serialization.load_pem_private_key(data["tls.key"], password=None)
        leaf = x509.load_pem_x509_certificates(data["tls.crt"])[0]
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=leaf.public_bytes(serialization.Encoding.DER),
                private_key=key,
            )
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_noOriginPullWithoutAClusterManagerBaseUrl(self) -> None:
        # Today's deployments and private clusters: no base URL rendered, a
        # WARNING, and no loop -- and the process serves as before.
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                kubernetes_api_factory=lambda args: FakeKubernetesApi(),
                cluster_manager_api_factory=lambda base_url: self.fail(
                    "no Cluster Manager client is built without a base URL"
                ),
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)
        record = await self.async_waitForEvent(
            security_controller_main.ORIGIN_PULL_DISABLED_EVENT
        )
        self.assertEqual(record.levelno, logging.WARNING)
        self.assertIn("--cluster-manager-api-base-url", record.getMessage())
        self.assertEqual(
            await self._store.async_loadOriginIdentities(cluster_id=self._clusterId), []
        )
        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_theRunningProcessAcquiresRegistryEntriesFromClusterManager(
        self,
    ) -> None:
        # Design section 8.3, "The registry entry": with a pull Secret name and
        # `--cluster-manager-api-base-url`, `async_run` wires `RegistryEntries`
        # over the Cluster Manager client its factory builds, and the identity
        # objects loop acquires each attached mapping's entry from the
        # image-pull route with the `image-puller` token. `--scp-api-base-url`,
        # which an older Cluster Manager may still render, parses with a value
        # the https rule would refuse and is ignored: one INFO, and nothing is
        # sent anywhere but Cluster Manager. Cluster Manager is the route's stand-in behind
        # `httpx.MockTransport`; Kubernetes is the stack's fake, holding the
        # ConfigMap Cluster Manager writes.
        mapping = {
            "id": "22222222-2222-4222-8222-222222222222",
            "repository_url_prefix": "us-central1-docker.pkg.dev/example-project/operators",
            "connection_reference": "33333333-3333-4333-8333-333333333333",
        }
        kubernetes = FakeKubernetesApi()
        kubernetes.putNamespace(NamespaceSpec(name="lumeflow"))
        kubernetes.putConfigMap(
            "lumeflow",
            ConfigMap(
                name=IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
                data={"version": "1", "connections.json": json.dumps([mapping])},
            ),
        )
        received: list[httpx.Request] = []

        def answerImagePullRoute(request: httpx.Request) -> httpx.Response:
            received.append(request)
            payload = json.dumps(
                {
                    "username": "oauth2accesstoken",
                    "password": "registry-password-from-cluster-manager",
                    "registry_host": "us-central1-docker.pkg.dev",
                }
            ).encode()
            expiresAt = self._clock() + datetime.timedelta(hours=1)
            return httpx.Response(
                200,
                json={
                    "kind": "USERNAME_PASSWORD",
                    "format": "docker-registry-login.v1+json",
                    "payload_base64": base64.b64encode(payload).decode("ascii"),
                    "expires_at": expiresAt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                },
            )

        builtFor: list[str] = []

        def buildClient(base_url: str) -> HttpxClusterManagerApiClient:
            builtFor.append(base_url)
            return HttpxClusterManagerApiClient(
                base_url=base_url,
                client=httpx.AsyncClient(
                    base_url=base_url,
                    transport=httpx.MockTransport(answerImagePullRoute),
                ),
            )

        async def _sleep(seconds: float) -> None:
            # Every loop's wait, the identity objects loop's included, is one
            # poll: the pass after `image-puller` is certified comes at once.
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(
                    extra=(
                        "--control-namespace=lumeflow",
                        "--image-pull-secret-name=gar-pull",
                        "--cluster-manager-api-base-url=https://cm-api.example.dev",
                        "--scp-api-base-url=http://scp-api.example.dev?ignored=1",
                    )
                ),
                sim_api_factory=lambda base_url: self._sim,
                kubernetes_api_factory=lambda args: kubernetes,
                cluster_manager_api_factory=buildClient,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(poll_interval_seconds=0.01),
            )
        )
        self.addCleanup(stopEvent.set)

        acquired = await self.async_waitForEvent(
            registry_entries.REGISTRY_ACQUIRED_EVENT,
            attrs={"mapping_id": mapping["id"]},
        )
        self.assertEqual(acquired.__dict__["registry_host"], "us-central1-docker.pkg.dev")
        # Only the registry client: no origin pull without its domain.
        self.assertEqual(builtFor, ["https://cm-api.example.dev"])
        self.assertTrue(received)
        request = received[0]
        self.assertEqual(request.method, "POST")
        self.assertEqual(
            str(request.url),
            f"https://cm-api.example.dev/api/v1/clusters/{self._clusterId}"
            f"/image-pull-credential",
        )
        self.assertEqual(
            json.loads(request.content),
            {
                "connection_id": mapping["connection_reference"],
                "target_resource": mapping["repository_url_prefix"],
            },
        )
        # `_token` Basic carrying this cluster's `image-puller` token, as
        # Cluster Manager verifies it: the staging SIM issuer and ordinary
        # audience.
        scheme, _, encoded = request.headers["authorization"].partition(" ")
        self.assertEqual(scheme, "Basic")
        username, _, token = base64.b64decode(encoded).decode("utf-8").partition(":")
        self.assertEqual(username, "_token")
        verified = verifyServiceAccessToken(
            token,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=_STAGING_AUDIENCE,
                audience_policy=AudiencePolicy(ordinary=_STAGING_AUDIENCE),
                issuer=_STAGING_TOKEN_ENV.simIssuer,
            ),
        )
        self.assertEqual(str(verified.principal), imagePullerPrincipal(self._clusterId))
        self.assertEqual(
            {request.url.host for request in received}, {"cm-api.example.dev"}
        )

        # The ignored flag: one INFO at startup.
        ignored = self._eventRecords(
            security_controller_main.SCP_API_BASE_URL_IGNORED_EVENT
        )
        self.assertEqual([r.levelno for r in ignored], [logging.INFO])
        self.assertEqual(
            self._eventRecords(registry_entries.REGISTRY_CLUSTER_MANAGER_API_UNSET_EVENT),
            [],
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_noRegistryAcquisitionWithoutAClusterManagerBaseUrl(self) -> None:
        # An empty `--cluster-manager-api-base-url` with an attached mapping:
        # every mapping skipped, degraded, one ERROR; no client is built by the
        # factory and nothing is sent.
        kubernetes = FakeKubernetesApi()
        kubernetes.putNamespace(NamespaceSpec(name="lumeflow"))
        kubernetes.putConfigMap(
            "lumeflow",
            ConfigMap(
                name=IMAGE_PULL_CONNECTIONS_CONFIG_MAP_NAME,
                data={
                    "version": "1",
                    "connections.json": json.dumps(
                        [
                            {
                                "id": "22222222-2222-4222-8222-222222222222",
                                "repository_url_prefix": (
                                    "us-central1-docker.pkg.dev/example-project/operators"
                                ),
                                "connection_reference": (
                                    "33333333-3333-4333-8333-333333333333"
                                ),
                            }
                        ]
                    ),
                },
            ),
        )

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(
                    extra=(
                        "--control-namespace=lumeflow",
                        "--image-pull-secret-name=gar-pull",
                        "--cluster-manager-api-base-url=",
                    )
                ),
                sim_api_factory=lambda base_url: self._sim,
                kubernetes_api_factory=lambda args: kubernetes,
                cluster_manager_api_factory=lambda base_url: self.fail(
                    "no Cluster Manager client is built without a base URL"
                ),
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)

        unset = await self.async_waitForEvent(
            registry_entries.REGISTRY_CLUSTER_MANAGER_API_UNSET_EVENT
        )
        self.assertEqual(unset.levelno, logging.ERROR)
        self.assertIn("--cluster-manager-api-base-url", unset.getMessage())
        self.assertEqual(unset.__dict__["mapping_count"], 1)
        self.assertEqual(self._eventRecords(registry_entries.REGISTRY_ACQUIRED_EVENT), [])
        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    def _verifyStagingAudienceBearer(self, token: str) -> None:
        verified = verifyServiceAccessToken(
            token,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                audience=_STAGING_AUDIENCE,
                audience_policy=AudiencePolicy(ordinary=_STAGING_AUDIENCE),
                issuer=_STAGING_TOKEN_ENV.simIssuer,
            ),
        )
        if verified.audience != {_STAGING_AUDIENCE}:
            raise ValueError(f"audience {verified.audience} is not {_STAGING_AUDIENCE}")
        if str(verified.principal) != securityControllerPrincipal(self._clusterId):
            raise ValueError(f"subject {verified.principal} is not this Security Controller")

    async def test_theRunningProcessCertifiesAnAdmittedWorkloadIdentity(
        self,
    ) -> None:
        # The workload certification loop is a task inside `async_run`, so this
        # is the only place its wiring -- both stores, the config, the minter,
        # the clock, the incarnation resolver -- is exercised as the container
        # runs it. The identity is put in the database the way an admission by
        # a Security Controller that predates pinning left it: a key committed
        # with no certificate and no pin, and a job holding a reference to it.
        # The process is not enrolled yet, so nothing here can ask SIM for the
        # incarnation; the running certifier resolves and pins it before the
        # first certification (design section 8.3, *Pin*).
        principal = (
            f"service:payments@{self._organizationId}-workloads.lumesof.dev"
        )
        await self._workloadStore.async_createIdentity(
            principal=principal,
            namespace_name=newIdentityNamespaceName("lumeflow"),
            service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
            wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
            wrap_scheme=self._wrapper.scheme,
        )
        await self._workloadStore.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_START + datetime.timedelta(hours=1),
            principals=[principal],
            pins={principal: uuid.uuid4()},
        )
        async with self._sessionMaker() as session:
            async with session.begin():
                await session.execute(
                    update(TabWorkloadIdentities)
                    .where(TabWorkloadIdentities.principal == principal)
                    .values(identity_uuid=None)
                )

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
                workload_certifier_config=WorkloadCertifierConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        certified = await self.async_waitForWorkloadCertificate(principal=principal)

        assert certified.certificate_der is not None
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=certified.certificate_der,
                private_key=self._wrapper.unwrap(certified.wrapped_private_key),
            )
        )
        self.assertEqual(len(self._sim.certified_workload_keys), 1)
        self.assertEqual(
            self._sim.certified_workload_keys[0].workload_principal, principal
        )
        # Pinned through the binary's resolver before the request, which named
        # the pin as its selector.
        self.assertIsNotNone(certified.identity_uuid)
        self.assertEqual(
            self._sim.certified_workload_keys[0].expected_identity_uuid,
            certified.identity_uuid,
        )
        # Certifying a workload identity disturbs neither readiness nor the
        # process.
        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_aHungCtsEndpointDoesNotDelayReadiness(self) -> None:
        # Design section 8.6: nothing in enrollment needs the capability keys,
        # so the first fetch runs in the refresh task. A `cts.api` that accepts
        # and never answers must not hold readiness for the client's timeout.
        trustDir = self._writeTrustDir()
        ctsBaseUrl = await self.async_startCts()
        self._ctsServer.hung = True

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        started = time.monotonic()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(trust_dir=trustDir, cts_base_url=ctsBaseUrl),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)

        await asyncio.wait_for(
            self.async_waitForHealth(
                serviceName="readiness",
                status=health_pb2.HealthCheckResponse.SERVING,
            ),
            timeout=_HUNG_CTS_READY_BOUND_S,
        )
        readyAfter = time.monotonic() - started
        logger.info(f"serving {readyAfter:.2f} s after start with cts.api hung")
        self.assertLess(readyAfter, _HUNG_CTS_READY_BOUND_S)
        # The first fetch is in flight and unanswered, not skipped.
        self.assertEqual(self._ctsServer.requestCount, 1)

        # Shutdown cancels the refresh task, then `CapabilityKeyCache.
        # async_close` waits for the fetch in flight, which the client's
        # timeout bounds (`async_close` never cancels it).
        stopEvent.set()
        stopping = time.monotonic()
        await asyncio.wait_for(task, timeout=_HUNG_CTS_SHUTDOWN_BOUND_S)
        logger.info(
            f"stopped {time.monotonic() - stopping:.2f} s after the stop event "
            f"with cts.api hung"
        )

    async def test_theWorkloadApiIsServedOnlyOnceEnrollmentIsComplete(self) -> None:
        # Design section 8.3: a cluster whose Security Controller is not
        # enrolled admits nothing, because it holds no credential to certify
        # the identities it would admit. Flow Server must find the port shut
        # rather than get an answer it can act on.
        simApi = _FirstCallFailsSimApi(delegate=self._sim)
        trustDir = self._writeTrustDir()
        refusedBeforeEnrollment: list[bool] = []
        # The API server Flow Server's projected token is reviewed by.
        kubernetes = FakeKubernetesApi()

        async def _sleep(seconds: float) -> None:
            if simApi.attempts < 2:
                refusedBeforeEnrollment.append(
                    await self.async_workloadApiIsRefused()
                )
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(
                    trust_dir=trustDir, cts_base_url=await self.async_startCts()
                ),
                sim_api_factory=lambda base_url: simApi,
                kubernetes_api_factory=lambda args: kubernetes,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        # Sampled from every sleep before the second enrollment attempt; with a
        # Kubernetes client wired, the identity-object loops sleep there too,
        # so there may be more than one sample. Every one must be a refusal.
        self.assertTrue(refusedBeforeEnrollment)
        self.assertTrue(all(refusedBeforeEnrollment), refusedBeforeEnrollment)
        await self.async_waitForEvent(security_controller_main.API_LISTENING_EVENT)

        # Flow Server's own bearer -- its pod's projected ServiceAccount token,
        # which the binary has the API server review -- and a real capability
        # token signed with the key `async_startCts` publishes, which the
        # binary discovers through its CTS client.
        principal = flowServerPrincipal(self._clusterId)
        await self.async_waitForFlowServerCertificate(principal=principal)
        bearer = self._projectFlowServerToken(kubernetes)

        tokenId = uuid.uuid4()
        servicePrincipal = (
            f"service:payments@{self._organizationId}-workloads.lumesof.dev"
        )
        await self.async_waitForCapabilityKeysLoaded()
        response = await self.async_admitJob(
            bearer=bearer,
            service_principal=servicePrincipal,
            capability_token_id=tokenId,
        )

        self.assertEqual(
            response.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        self.assertEqual(len(response.identities), 1)
        # The namespace is a random draw held on the row this admission wrote,
        # so the row is the only thing it can be checked against.
        record = await self._workloadStore.async_loadIdentity(
            principal=servicePrincipal
        )
        assert record is not None
        self.assertEqual(response.identities[0].namespace, record.namespace_name)
        # The process runs with no `--control-namespace`, so identity
        # namespaces derive from the binary's default.
        self.assertRegex(
            record.namespace_name,
            rf"^{re.escape(security_controller_main.DEFAULT_CONTROL_NAMESPACE)}-id-[a-z2-7]{{20}}$",
        )
        # With a Kubernetes client wired, the namespace and ServiceAccount are
        # created inside the admission.
        self.assertTrue(response.identities[0].kubernetes_objects_ready)
        self.assertEqual(response.capability_token_id, str(tokenId))
        self.assertTrue(
            await self._workloadStore.async_hasReference(
                token_id=tokenId, principal=servicePrincipal
            )
        )

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_theRunningProcessExchangesAProjectedTokenForAnAccessToken(
        self,
    ) -> None:
        # The exchange of design section 8.3, wired the way the container wires
        # it: the binary builds it, the binary owns the Kubernetes client the
        # identity-namespace loop shares, and the only thing this test supplies
        # is the fake API server that client would otherwise be.
        kubernetes = FakeKubernetesApi()
        trustDir = self._writeTrustDir()
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(
                    trust_dir=trustDir, cts_base_url=await self.async_startCts()
                ),
                sim_api_factory=lambda base_url: self._sim,
                kubernetes_api_factory=lambda args: kubernetes,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
                workload_certifier_config=WorkloadCertifierConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        await self.async_waitForEvent(security_controller_main.API_LISTENING_EVENT)
        await self.async_waitForFlowServerCertificate(
            principal=flowServerPrincipal(self._clusterId)
        )
        bearer = self._projectFlowServerToken(kubernetes)

        servicePrincipal = (
            f"service:payments@{self._organizationId}-workloads.lumesof.dev"
        )
        await self.async_waitForCapabilityKeysLoaded()
        admitted = await self.async_admitJob(
            bearer=bearer,
            service_principal=servicePrincipal,
        )
        self.assertEqual(
            admitted.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        # With a client wired, the namespace and ServiceAccount are created
        # inside the admission rather than a poll interval later.
        self.assertTrue(admitted.identities[0].kubernetes_objects_ready)
        await self.async_waitForWorkloadCertificate(principal=servicePrincipal)

        projected = kubernetes.issueProjectedToken(
            namespace=admitted.identities[0].namespace,
            serviceAccount=IDENTITY_SERVICE_ACCOUNT_NAME,
            podName="payments-operator-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )
        minted = await self.async_mintAccessToken(bearer=projected)

        verified = verifyServiceAccessToken(
            minted.token,
            trust_anchors=[self._sim.issuerPublicKey],
            nowUnix=int(self._clock().timestamp()),
            config=ServiceTokenVerifierConfig(
                issuer=_STAGING_TOKEN_ENV.simIssuer,
                audience=_STAGING_TOKEN_ENV.ordinaryAudience,
                audience_policy=AudiencePolicy(ordinary=_STAGING_TOKEN_ENV.ordinaryAudience),
            ),
        )
        self.assertEqual(str(verified.principal), servicePrincipal)
        self.assertEqual(minted.expires_at_unix, verified.expiresAtUnix)
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_theFixedClusterTokenAdmitsOverTheRealApiInFakeMode(self) -> None:
        """Design section 8.7 end to end, through the binary's own startup path.

        The process is started exactly as the `fake`-mode container is: a trust
        ConfigMap holding the anchors, a mounted token file named by
        `--fake-capability-token-path`, and no `--cts-base-url`. Nothing about
        the admission is reached in-process -- the token travels over the real
        gRPC API, authenticated with Flow Server's projected token -- so this fails
        if the flag is not read or if the fixed token is not accepted at
        admission.
        """
        fixedToken = base64.urlsafe_b64encode(os.urandom(32)).rstrip(b"=").decode()
        trustDir = self._writeTrustDir()
        tokenPath = self._writeFixedCapabilityToken(token=fixedToken)
        kubernetes = FakeKubernetesApi()
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(
                    trust_dir=trustDir, fake_capability_token_path=tokenPath
                ),
                sim_api_factory=lambda base_url: self._sim,
                kubernetes_api_factory=lambda args: kubernetes,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        await self.async_waitForEvent(
            security_controller_main.FAKE_CAPABILITY_TOKEN_EVENT
        )
        await self.async_waitForEvent(security_controller_main.API_LISTENING_EVENT)

        principal = flowServerPrincipal(self._clusterId)
        await self.async_waitForFlowServerCertificate(principal=principal)
        bearer = self._projectFlowServerToken(kubernetes)
        servicePrincipal = (
            f"service:payments@{self._organizationId}-workloads.lumesof.dev"
        )

        response = await self.async_admitJob(
            bearer=bearer,
            service_principal=servicePrincipal,
            capability_token=fixedToken,
        )

        self.assertEqual(
            response.outcome, security_controller_api_pb2.AdmitJobResponse.ADMITTED
        )
        record = await self._workloadStore.async_loadIdentity(
            principal=servicePrincipal
        )
        assert record is not None
        self.assertEqual(response.identities[0].namespace, record.namespace_name)
        # The id is the controller's own draw, and it is what the references
        # are keyed by -- there is no `jti` in an opaque token to take one from.
        self.assertTrue(
            await self._workloadStore.async_hasReference(
                token_id=uuid.UUID(response.capability_token_id),
                principal=servicePrincipal,
            )
        )

        # And a bearer that is not the fixed token is refused: in `fake` mode
        # there is no verifier and no key to verify it with (design 8.6).
        refused = await self.async_admitJob(
            bearer=bearer,
            service_principal=servicePrincipal,
            capability_token=f"{fixedToken}x",
        )
        self.assertEqual(
            refused.outcome,
            security_controller_api_pb2.AdmitJobResponse.REJECTED_TOKEN,
        )

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_anEmptyFixedTokenFileStopsTheProcessNamingThePath(self) -> None:
        """A pod that cannot admit anything must not come up healthy.

        An empty mounted Secret is a provisioning fault, and the only cheap
        place to see it is startup. `async_run` is what is called, not the
        reader, so this also pins that the read happens before anything binds.
        """
        trustDir = self._writeTrustDir()
        tokenPath = self._writeFixedCapabilityToken(token="")

        with self.assertRaises(ValueError) as raised:
            await security_controller_main.async_run(
                self._buildArgs(
                    trust_dir=trustDir, fake_capability_token_path=tokenPath
                ),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=asyncio.Event(),
            )

        self.assertIn(tokenPath, str(raised.exception))

    async def test_theExchangeIsUnimplementedWithoutAKubernetesClient(self) -> None:
        # `--kubernetes-mode=disabled` is a real deployment state -- a cluster
        # whose Security Controller has not been granted the ClusterRole of
        # design section 8.2. Neither the exchange nor admission can work
        # there: both authenticate their caller with a TokenReview, and there
        # is none to make.
        trustDir = self._writeTrustDir()
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(
                    trust_dir=trustDir, cts_base_url=await self.async_startCts()
                ),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        await self.async_waitForEvent(security_controller_main.API_LISTENING_EVENT)

        with self.assertRaises(GRPCError) as caught:
            await self.async_mintAccessToken(bearer="any-projected-token")
        self.assertEqual(caught.exception.status, GrpcStatus.UNIMPLEMENTED)
        self.assertIn("--kubernetes-mode", str(caught.exception.message))
        with self.assertRaises(GRPCError) as caught:
            await self.async_admitJob(
                bearer="any-projected-token",
                service_principal=(
                    f"service:payments@{self._organizationId}-workloads.lumesof.dev"
                ),
            )
        self.assertEqual(caught.exception.status, GrpcStatus.UNIMPLEMENTED)
        self.assertIn("--kubernetes-mode", str(caught.exception.message))

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    @staticmethod
    def _projectFlowServerToken(kubernetes: FakeKubernetesApi) -> str:
        """Flow Server's pod's projected token, as the API server issues it.

        The control namespace's `flow-server` ServiceAccount, audience
        `security-controller`: the bearer the admission calls admit.
        """
        return kubernetes.issueProjectedToken(
            namespace=security_controller_main.DEFAULT_CONTROL_NAMESPACE,
            serviceAccount=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            podName="flow-server-0",
            podUid=str(uuid.uuid4()),
            audiences=(IDENTITY_TOKEN_AUDIENCE,),
        )

    async def async_mintAccessToken(self, *, bearer: str):
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.MintAccessToken(
                security_controller_api_pb2.MintAccessTokenRequest(),
                metadata={"authorization": f"Bearer {bearer}"},
            )
        finally:
            channel.close()

    async def async_workloadApiIsRefused(self) -> bool:
        """Whether the workload API refuses a call right now.

        Either nothing is listening yet -- the usual state before enrollment,
        since the socket is not created until the server binds -- or something
        answers UNAVAILABLE. Both are "Flow Server cannot submit here".
        """
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            await stub.ReleaseJob(
                security_controller_api_pb2.ReleaseJobRequest(
                    capability_token_id=str(uuid.uuid4())
                )
            )
            return False
        except GRPCError as error:
            return error.status == GrpcStatus.UNAVAILABLE
        except OSError:
            return True
        finally:
            channel.close()

    async def async_admitJob(
        self,
        *,
        bearer: str,
        service_principal: str,
        capability_token_id: uuid.UUID | None = None,
        capability_token: str | None = None,
    ):
        token = (
            capability_token
            if capability_token is not None
            else mintJobCapabilityToken(
                signing_key=self._capabilitySigningKey,
                user_id=uuid.uuid4(),
                cluster_id=self._clusterId,
                submission_hash=_SUBMISSION_HASH,
                service_principals=[service_principal],
                now_unix=int(self._clock().timestamp()),
                token_id=capability_token_id,
                issuer=_STAGING_TOKEN_ENV.ctsIssuer,
            ).token
        )
        channel = Channel(path=self._apiSocketPath)
        try:
            stub = security_controller_api_grpc.SecurityControllerServiceStub(channel)
            return await stub.AdmitJob(
                security_controller_api_pb2.AdmitJobRequest(
                    service_principals=[service_principal],
                    capability_token=token,
                ),
                metadata={"authorization": f"Bearer {bearer}"},
            )
        finally:
            channel.close()

    def _writeFixedCapabilityToken(self, *, token: str) -> str:
        """The `fake`-mode Secret of design section 8.7, as a mounted file.

        Written with a trailing newline, which is what a Secret written from a
        shell holds and what the binary has to strip: a token compared with the
        newline still on it matches nothing.
        """
        directory = os.path.join(self._tmpDir.name, "fake-capability-token")
        os.makedirs(directory, exist_ok=True)
        path = os.path.join(
            directory, security_controller_main.FAKE_CAPABILITY_TOKEN_FILE_NAME
        )
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(f"{token}\n")
        return path

    def _writeTrustDir(self) -> str:
        """The `security-controller-trust` ConfigMap of design section 8.6.

        The SIM anchor is the fake's own issuer key, and it is the only file:
        capability keys are discovered through the CTS client, which the
        `lumesof`-mode tests point at `async_startCts`.
        """
        directory = os.path.join(self._tmpDir.name, "trust")
        os.makedirs(directory, exist_ok=True)
        with open(
            os.path.join(directory, SIM_ANCHORS_FILE_NAME), "w", encoding="ascii"
        ) as handle:
            handle.write(
                self._sim.issuerPublicKey.public_bytes(
                    encoding=serialization.Encoding.PEM,
                    format=serialization.PublicFormat.SubjectPublicKeyInfo,
                ).decode("ascii")
            )
        return directory

    async def async_startCts(self) -> str:
        """The `cts.api` JWKS endpoint, on a Unix socket; its base URL.

        It publishes the capability signing key's public half, so the binary's
        own CTS client, key cache and verifier are what admit a token here.
        """
        server = CapabilityJwksServer(socket_dir=self._socketDir)
        server.setKeys([self._capabilitySigningKey.public_key()])
        await server.async_start()
        self.addAsyncCleanup(server.async_stop)
        self._ctsServer = server
        # The key cache logs under its own package, outside the Security
        # Controller logger `asyncSetUp` captures; attached here, before
        # `async_run` starts, so the first load cannot be missed.
        self._keyCacheLogHandler = _EventCapturingHandler()
        keyCacheLogger = logging.getLogger(_KEY_CACHE_LOGGER_NAME)
        previousLevel = keyCacheLogger.level
        keyCacheLogger.addHandler(self._keyCacheLogHandler)
        keyCacheLogger.setLevel(logging.INFO)
        self.addCleanup(keyCacheLogger.setLevel, previousLevel)
        self.addCleanup(keyCacheLogger.removeHandler, self._keyCacheLogHandler)
        return server.base_url

    async def async_waitForCapabilityKeysLoaded(self) -> None:
        """Wait until the binary's key cache has fetched and loaded the JWKS.

        The first fetch runs in the refresh task, after readiness (design
        section 8.6), so an `AdmitJob` sent as soon as the API listens can
        reach a verifier that holds no keys yet.
        """
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while time.monotonic() < deadline:
            loaded = any(
                record.getMessage().startswith(_CAPABILITY_KEYS_LOADED_MESSAGE)
                for record in list(self._keyCacheLogHandler.records)
            )
            if self._ctsServer.requestCount >= 1 and loaded:
                return
            await asyncio.sleep(_POLL_S)
        raise AssertionError(
            f"the capability keys were never loaded; "
            f"requestCount={self._ctsServer.requestCount} "
            f"keyCacheLog={[r.getMessage() for r in self._keyCacheLogHandler.records]}"
        )

    async def async_waitForWorkloadCertificate(self, *, principal: str):
        """Poll the identity row until the issuance loop has certified the key."""
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while time.monotonic() < deadline:
            record = await self._workloadStore.async_loadIdentity(
                principal=principal
            )
            if record is not None and record.certificate_der is not None:
                return record
            await asyncio.sleep(_POLL_S)
        raise AssertionError(
            f"the workload identity was never certified; events="
            f"{self._logHandler.eventNames()}"
        )

    async def async_waitForFlowServerCertificate(self, *, principal: str):
        """Poll the infrastructure row until the loop has certified the key."""
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while time.monotonic() < deadline:
            record = await self._store.async_loadInfrastructureIdentity(
                principal=principal
            )
            if record is not None and record.certificate_der is not None:
                return record
            await asyncio.sleep(_POLL_S)
        raise AssertionError(
            f"the Flow Server key was never certified; events="
            f"{self._logHandler.eventNames()}"
        )

    async def test_aBlockedRenewalKeepsServingUntilTheCertificateExpires(
        self,
    ) -> None:
        # Security Controller design section 4: a renewal the backend will
        # never accept is not an outage. The certificate is still valid, so
        # readiness stays SERVING; what flips it is the expiry, and the loop
        # must still be polling when that arrives.
        blockedObserved = asyncio.Event()

        async def _sleep(seconds: float) -> None:
            if not blockedObserved.is_set():
                if self._clock.now < _START + _MIDPOINT:
                    self._clock.advance(_MIDPOINT)
            elif self._clock.now < _START + _PAST_CERTIFICATE_EXPIRY:
                self._clock.advance(_PAST_CERTIFICATE_EXPIRY)
            await asyncio.sleep(_POLL_S)

        simApi = _NotEnrolledRotateSimApi(delegate=self._sim)
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: simApi,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                renewal_config=RenewalConfig(poll_interval_seconds=0.01),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        blocked = await self.async_waitForEvent(renewal.RENEWAL_BLOCKED_EVENT)
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["reason"], "not_enrolled")

        # Blocked, and still serving: this is the assertion the whole ruling
        # rests on.
        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertEqual(simApi.rotations, 1)
        self.assertFalse(task.done())

        # Now let the certificate expire under the still-polling loop.
        blockedObserved.set()
        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.NOT_SERVING
        )
        expired = await self.async_waitForEvent(renewal.CERTIFICATE_EXPIRED_EVENT)
        self.assertEqual(expired.__dict__["cluster_id"], str(self._clusterId))
        # Still exactly one rotation: the blocked ticks never called out.
        self.assertEqual(simApi.rotations, 1)
        self.assertEqual(
            await self.async_checkHealth(serviceName="liveness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_anExpiredCertificateAlsoEndsFlowServerCertification(
        self,
    ) -> None:
        # The two halves of the readiness rule in design section 3, in one
        # process: the Security Controller's own expiry is what drops
        # readiness, and it is also the one thing that ends the Flow Server
        # loop -- because that loop borrows the expired credential.
        expire = asyncio.Event()

        async def _sleep(seconds: float) -> None:
            if expire.is_set() and self._clock.now < _START + _PAST_CERTIFICATE_EXPIRY:
                self._clock.advance(_PAST_CERTIFICATE_EXPIRY)
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                renewal_config=RenewalConfig(poll_interval_seconds=0.01),
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        await self.async_waitForFlowServerCertificate(
            principal=flowServerPrincipal(self._clusterId)
        )
        self.assertEqual(
            len(self._certifiedFor(flowServerPrincipal(self._clusterId))), 1
        )
        # The image-puller loop borrows the same credential; waiting for its
        # certificate too means neither loop has a request in flight below.
        await self.async_waitForFlowServerCertificate(
            principal=imagePullerPrincipal(self._clusterId)
        )

        expire.set()
        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.NOT_SERVING
        )
        await self.async_waitForEvent(renewal.CERTIFICATE_EXPIRED_EVENT)
        stopped = await self.async_waitForEvent(
            flow_server_identity.FLOW_SERVER_NOT_ENROLLED_EVENT,
            attrs={"principal": flowServerPrincipal(self._clusterId)},
        )
        self.assertEqual(stopped.__dict__["reason"], "certificate_expired")
        await self.async_waitForEvent(
            flow_server_identity.FLOW_SERVER_NOT_ENROLLED_EVENT,
            attrs={"principal": imagePullerPrincipal(self._clusterId)},
        )

        # The Flow Server loop has returned: certifications stop growing while
        # the process keeps running and answering probes.
        certifications = len(self._sim.certified_infrastructure_keys)
        await asyncio.sleep(0.2)
        self.assertEqual(len(self._sim.certified_infrastructure_keys), certifications)
        self.assertEqual(
            await self.async_checkHealth(serviceName="liveness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_aBlockedFlowServerCertificationKeepsTheClusterServing(
        self,
    ) -> None:
        # Design section 3, "what readiness means": Flow Server certification
        # is per-loop upkeep, not the Security Controller's own identity. A
        # backend that will not certify the key degrades that one loop and the
        # cluster keeps serving; the blocked event is what surfaces it.
        simApi = _NotEnrolledCertifySimApi(delegate=self._sim)

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: simApi,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        blocked = await self.async_waitForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT,
            attrs={"principal": flowServerPrincipal(self._clusterId)},
        )
        self.assertEqual(blocked.levelno, logging.ERROR)
        self.assertEqual(blocked.__dict__["reason"], "not_enrolled")
        # This fake disowns every certify call, so the image-puller loop is
        # blocked the same way; one call each, then none.
        await self.async_waitForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT,
            attrs={"principal": imagePullerPrincipal(self._clusterId)},
        )

        # Blocked, still serving, and no longer calling: the loop is polling
        # for a repaired backend, not hammering one.
        self.assertEqual(simApi.certifications, 2)
        await asyncio.sleep(0.2)
        self.assertEqual(simApi.certifications, 2)
        self.assertEqual(
            len(
                self._eventRecords(
                    flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT,
                    attrs={"principal": flowServerPrincipal(self._clusterId)},
                )
            ),
            1,
        )
        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_bothInfrastructurePrincipalsAreCertifiedAfterEnrollment(
        self,
    ) -> None:
        # Design section 6: the same path runs once per infrastructure
        # principal. Both loops are tasks inside `async_run`, so this is the
        # only place the second one's wiring is exercised as the container
        # runs it.
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: self._sim,
                clock=self._clock,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        principals = (
            flowServerPrincipal(self._clusterId),
            imagePullerPrincipal(self._clusterId),
        )
        for principal in principals:
            await self.async_waitForEvent(
                flow_server_identity.FLOW_SERVER_CERTIFIED_EVENT,
                attrs={"principal": principal},
            )
        for principal in principals:
            self.assertEqual(len(self._certifiedFor(principal)), 1, principal)
            row = await self._store.async_loadInfrastructureIdentity(
                principal=principal
            )
            assert row is not None
            assert row.certificate_der is not None
            self.assertTrue(
                certificateMatchesKey(
                    certificate_der=row.certificate_der,
                    private_key=self._wrapper.unwrap(row.wrapped_private_key),
                )
            )
        self.assertEqual(
            {
                request.target_principal
                for request in self._sim.certified_infrastructure_keys
            },
            set(principals),
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_aBlockedImagePullerLeavesFlowServerAndReadinessServing(
        self,
    ) -> None:
        # A terminal answer on `image-puller` is that loop's alone: Flow
        # Server is still certified, readiness stays SERVING, and the process
        # keeps answering probes.
        imagePuller = imagePullerPrincipal(self._clusterId)
        flowServer = flowServerPrincipal(self._clusterId)
        simApi = _ImagePullerNotEnrolledSimApi(
            delegate=self._sim, image_puller_principal=imagePuller
        )

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._buildArgs(),
                sim_api_factory=lambda base_url: simApi,
                clock=self._clock,
                sleep=_sleep,
                stop_event=stopEvent,
                flow_server_config=FlowServerIdentityConfig(
                    poll_interval_seconds=0.01
                ),
            )
        )
        self.addCleanup(stopEvent.set)

        await self.async_waitForHealth(
            serviceName="readiness", status=health_pb2.HealthCheckResponse.SERVING
        )
        blocked = await self.async_waitForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT,
            attrs={"principal": imagePuller},
        )
        self.assertEqual(blocked.__dict__["reason"], "not_enrolled")
        await self.async_waitForEvent(
            flow_server_identity.FLOW_SERVER_CERTIFIED_EVENT,
            attrs={"principal": flowServer},
        )

        await asyncio.sleep(0.2)
        self.assertEqual(simApi.imagePullerCertifications, 1)
        self.assertEqual(
            self._eventRecords(
                flow_server_identity.FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT,
                attrs={"principal": flowServer},
            ),
            [],
        )
        self.assertEqual(len(self._certifiedFor(flowServer)), 1)
        self.assertEqual(self._certifiedFor(imagePuller), [])
        self.assertIsNone(
            (
                await self._store.async_loadInfrastructureIdentity(
                    principal=imagePuller
                )
            ).certificate_der
        )
        self.assertEqual(
            await self.async_checkHealth(serviceName="readiness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertEqual(
            await self.async_checkHealth(serviceName="liveness"),
            health_pb2.HealthCheckResponse.SERVING,
        )
        self.assertFalse(task.done())

        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    # ------------------------------------------------------ loop supervision

    async def test_anUnexpectedFailureRestartsTheLoopAndItMakesProgress(
        self,
    ) -> None:
        # Before the supervisor existed this exception escaped into the task
        # and renewal was dead for the life of the pod while readiness stayed
        # SERVING. The restarted loop must actually renew, not merely run.
        await self.async_enrollForReal()
        self._clock.advance(_MIDPOINT)
        store = _FirstLoadFailsStore(session_maker=self._sessionMaker)

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        task = asyncio.create_task(
            security_controller_main._async_supervise(
                "renewal",
                lambda: security_controller_main._async_renewUntilImpossible(
                    store=store,
                    wrapper=self._wrapper,
                    sim_api=self._sim,
                    minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
                    health_service=StandardGrpcHealthService(),
                    cluster_id=self._clusterId,
                    services_audience=_STAGING_TOKEN_ENV.servicesAudience,
                    config=RenewalConfig(poll_interval_seconds=0.01),
                    clock=self._clock,
                    sleep=_sleep,
                ),
                sleep=_sleep,
            )
        )
        self.addCleanup(task.cancel)

        failure = await self.async_waitForEvent(
            security_controller_main.BACKGROUND_LOOP_FAILED_EVENT
        )
        self.assertEqual(failure.levelno, logging.ERROR)
        self.assertEqual(failure.__dict__["loop"], "renewal")
        self.assertEqual(failure.__dict__["exception_type"], "RuntimeError")
        self.assertEqual(
            failure.__dict__["error_message"], "the database connection dropped"
        )

        await self.async_waitForRotation()
        self.assertGreaterEqual(store.loads, 2)
        # Logged once: one failure, one restart, not a restart loop.
        self.assertEqual(
            self._logHandler.eventNames().count(
                security_controller_main.BACKGROUND_LOOP_FAILED_EVENT
            ),
            1,
        )
        self.assertFalse(task.done())

        # Cancellation still stops it promptly: the supervisor re-raises rather
        # than treating a cancel as one more failure to restart from.
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

    async def test_theIdentityObjectsLoopIsRestartedAfterAnUnexpectedFailure(
        self,
    ) -> None:
        """The same supervision, over the identity-namespace loop.

        `IdentityObjectManager.async_runOnce` absorbs a failure of either of its
        two passes, so the failure that escapes this loop is the one outside
        them -- here the injected sleep, which in production is the process's
        own. Unsupervised, that killed the task for the life of the pod and
        every admitted job's namespace stayed pending forever while the
        Security Controller went on reporting SERVING.

        Everything below is real: real PostgreSQL, the real `WorkloadStore`,
        the real manager, and the fake Kubernetes API this stack uses for
        Kubernetes everywhere.
        """
        store = WorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=lambda: newIdentityNamespaceName("lumeflow"),
        )
        api = FakeKubernetesApi()
        sleepCalls = 0

        async def _sleep(seconds: float) -> None:
            nonlocal sleepCalls
            sleepCalls += 1
            if sleepCalls == 1:
                raise RuntimeError("the event loop sleep failed")
            await asyncio.sleep(_POLL_S)

        manager = IdentityObjectManager(
            api=api,
            store=store,
            control_namespace="lumeflow",
            clock=self._clock,
            poll_interval_seconds=0.01,
            sleep=_sleep,
        )
        task = asyncio.create_task(
            security_controller_main._async_supervise(
                "identity_objects",
                manager.async_runForever,
                sleep=_sleep,
            )
        )
        self.addCleanup(task.cancel)

        failure = await self.async_waitForEvent(
            security_controller_main.BACKGROUND_LOOP_FAILED_EVENT
        )
        self.assertEqual(failure.levelno, logging.ERROR)
        self.assertEqual(failure.__dict__["loop"], "identity_objects")
        self.assertEqual(failure.__dict__["exception_type"], "RuntimeError")

        # Progress after the restart, not merely a running task: an identity
        # created now must get its Kubernetes objects and be marked ready.
        principal = f"service:payments@{uuid.uuid4()}-workloads.lumesof.dev"
        namespaceName = newIdentityNamespaceName("lumeflow")
        await store.async_createIdentity(
            principal=principal,
            namespace_name=namespaceName,
            service_account_name="operator",
            wrapped_private_key=os.urandom(64),
            wrap_scheme=self._wrapper.scheme,
        )

        deadline = time.monotonic() + _READY_TIMEOUT_S
        record = None
        while time.monotonic() < deadline:
            record = await store.async_loadIdentity(principal=principal)
            if record is not None and record.kubernetes_objects_ready:
                break
            await asyncio.sleep(_POLL_S)
        assert record is not None
        self.assertTrue(
            record.kubernetes_objects_ready,
            "the restarted identity-objects loop never finished the namespace",
        )
        self.assertIn(namespaceName, api.namespaces)
        # Logged once: one failure, one restart, not a restart loop.
        self.assertEqual(
            self._logHandler.eventNames().count(
                security_controller_main.BACKGROUND_LOOP_FAILED_EVENT
            ),
            1,
        )
        self.assertFalse(task.done())

    async def test_theWorkloadCertifierLoopIsRestartedAfterAnUnexpectedFailure(
        self,
    ) -> None:
        """The fourth loop, supervised like the other three.

        Unsupervised, a dropped connection on the issuance read killed the task
        for the life of the pod: every workload identity admitted afterwards
        kept a key with no certificate, so its operators could mint nothing,
        while the process went on reporting SERVING.
        """
        await self.async_enrollForReal()
        principal = (
            f"service:payments@{self._organizationId}-workloads.lumesof.dev"
        )
        await self._workloadStore.async_createIdentity(
            principal=principal,
            namespace_name=newIdentityNamespaceName("lumeflow"),
            service_account_name=IDENTITY_SERVICE_ACCOUNT_NAME,
            wrapped_private_key=self._wrapper.wrap(generateOperationalKey()),
            wrap_scheme=self._wrapper.scheme,
        )
        # The pin admission would store: the incarnation SIM resolves, asked
        # with the operational certificate enrolled above.
        resolver = IncarnationResolver(
            sim_api=self._sim,
            security_store=self._store,
            wrapper=self._wrapper,
            minter=ServiceIdentityTokenMinter(
                self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer
            ),
            cluster_id=self._clusterId,
            clock=self._clock,
            services_audience=_STAGING_TOKEN_ENV.servicesAudience,
        )
        await self._workloadStore.async_admitJob(
            token_id=uuid.uuid4(),
            token_expires_at=_START + datetime.timedelta(hours=1),
            principals=[principal],
            pins=await resolver.async_resolve([principal]),
        )
        store = _FirstListFailsWorkloadStore(
            session_maker=self._sessionMaker,
            namespace_name_factory=lambda: newIdentityNamespaceName("lumeflow"),
        )

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        certifier = WorkloadCertifier(
            config=WorkloadCertifierConfig(poll_interval_seconds=0.01),
            store=store,
            security_store=self._store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
            cluster_id=self._clusterId,
            clock=self._clock,
            sleep=_sleep,
            services_audience=_STAGING_TOKEN_ENV.servicesAudience,
            incarnation_resolver=resolver,
        )
        task = asyncio.create_task(
            security_controller_main._async_supervise(
                "workload_certification",
                certifier.async_runForever,
                sleep=_sleep,
            )
        )
        self.addCleanup(task.cancel)

        failure = await self.async_waitForEvent(
            security_controller_main.BACKGROUND_LOOP_FAILED_EVENT
        )
        self.assertEqual(failure.levelno, logging.ERROR)
        self.assertEqual(failure.__dict__["loop"], "workload_certification")
        self.assertEqual(failure.__dict__["exception_type"], "RuntimeError")
        self.assertEqual(
            failure.__dict__["error_message"], "the database connection dropped"
        )

        # Progress after the restart, not merely a running task: the identity
        # that was pending when the loop died is certified by the loop that
        # replaced it, with a certificate over the key the cluster holds.
        certified = await self.async_waitForWorkloadCertificate(principal=principal)
        assert certified.certificate_der is not None
        self.assertTrue(
            certificateMatchesKey(
                certificate_der=certified.certificate_der,
                private_key=self._wrapper.unwrap(certified.wrapped_private_key),
            )
        )
        self.assertGreaterEqual(store.lists, 2)
        # Logged once: one failure, one restart, not a restart loop.
        self.assertEqual(
            self._logHandler.eventNames().count(
                security_controller_main.BACKGROUND_LOOP_FAILED_EVENT
            ),
            1,
        )
        self.assertFalse(task.done())

    async def test_aDocumentedIntegrityErrorEndsTheLoopWithoutRestarting(
        self,
    ) -> None:
        # The other half of the supervisor's contract: a loop that ends on a
        # failure it documents has decided, and the supervisor does not
        # second-guess it by starting it again.
        await self.async_enrollForReal()
        self._clock.advance(_MIDPOINT)
        simApi = _DifferentKeyRotateSimApi(
            delegate=self._sim, principal=securityControllerPrincipal(self._clusterId)
        )

        async def _sleep(seconds: float) -> None:
            await asyncio.sleep(_POLL_S)

        await asyncio.wait_for(
            security_controller_main._async_supervise(
                "renewal",
                lambda: security_controller_main._async_renewUntilImpossible(
                    store=self._store,
                    wrapper=self._wrapper,
                    sim_api=simApi,
                    minter=ServiceIdentityTokenMinter(self._clock, issuer=_STAGING_TOKEN_ENV.simIssuer),
                    health_service=StandardGrpcHealthService(),
                    cluster_id=self._clusterId,
                    services_audience=_STAGING_TOKEN_ENV.servicesAudience,
                    config=RenewalConfig(poll_interval_seconds=0.01),
                    clock=self._clock,
                    sleep=_sleep,
                ),
                sleep=_sleep,
            ),
            timeout=_READY_TIMEOUT_S,
        )

        # It returned rather than restarted, and it said why once.
        self.assertEqual(simApi.rotations, 1)
        blocked = self._logHandler.recordForEvent(
            security_controller_main.ENROLLMENT_BLOCKED_EVENT
        )
        assert blocked is not None
        self.assertEqual(blocked.__dict__["outcome"], "renewal_integrity")
        self.assertNotIn(
            security_controller_main.BACKGROUND_LOOP_FAILED_EVENT,
            self._logHandler.eventNames(),
        )

    async def async_enrollForReal(self) -> None:
        """Reach the enrolled state through the real enroller, once."""
        outcome = await Enroller(
            config=EnrollmentConfig(
                cluster_id=self._clusterId,
                bootstrap_token_path=pathlib.Path(self._bootstrapDir)
                / security_controller_main.BOOTSTRAP_TOKEN_FILE_NAME,
            ),
            store=self._store,
            wrapper=self._wrapper,
            sim_api=self._sim,
            clock=self._clock,
            sleep=asyncio.sleep,
        ).async_ensureEnrolled()
        self.assertEqual(outcome, EnrollmentOutcome.ENROLLED)

    async def async_waitForRotation(self):
        """Poll until the renewal loop has completed a rotation."""
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while time.monotonic() < deadline:
            if self._sim.rotate_requests:
                return self._sim.rotate_requests[0]
            await asyncio.sleep(_POLL_S)
        raise AssertionError(
            f"the renewal loop never rotated; events="
            f"{self._logHandler.eventNames()}"
        )

    async def async_waitForFlowServerCertificate(self, *, principal: str):
        """Poll the infrastructure row until the loop has certified the key."""
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while time.monotonic() < deadline:
            record = await self._store.async_loadInfrastructureIdentity(
                principal=principal
            )
            if record is not None and record.certificate_der is not None:
                return record
            await asyncio.sleep(_POLL_S)
        raise AssertionError(
            f"the Flow Server key was never certified; events="
            f"{self._logHandler.eventNames()}"
        )

    async def async_waitForCertificateChange(self, *, previous: bytes):
        """Poll the identity row until the renewal loop has replaced the cert."""
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while time.monotonic() < deadline:
            identity = await self._store.async_loadIdentity(
                cluster_id=self._clusterId
            )
            if identity is not None and identity.certificate_der != previous:
                return identity
            await asyncio.sleep(_POLL_S)
        raise AssertionError(
            f"the operational certificate was never renewed; events="
            f"{self._logHandler.eventNames()}"
        )

    # ------------------------------------------------------- process plumbing

    def _buildArgs(
        self,
        *,
        api_bind: str = "",
        trust_dir: str = "",
        fake_capability_token_path: str = "",
        cts_base_url: str = "",
        extra: tuple[str, ...] = (),
    ):
        """Arguments as the container gets them, through the real parser.

        `--trust-dir` defaults to empty here, which is the explicit opt-out of
        design section 8.6: most tests in this suite are about enrollment,
        renewal and certification and mount no ConfigMap, and the empty value
        is the only way to say that without the process reading a directory
        that does not exist.
        """
        return security_controller_main.parseArgs(
            [
                f"--cluster-id={self._clusterId}",
                # With `sslmode=disable`, exactly as the runtime ConfigMap
                # publishes SECURITY_DATABASE_URL. asyncpg rejects that
                # parameter, so a binary that hands the URL to it unchanged
                # fails every enrollment attempt; the first GKE deploy did.
                f"--security-database-url={self._dbUrl}&sslmode=disable",
                "--sim-api-base-url=https://sim.invalid",
                f"--bootstrap-secret-dir={self._bootstrapDir}",
                f"--health-bind=unix://{self._healthSocketPath}",
                f"--api-bind={api_bind or f'unix://{self._apiSocketPath}'}",
                f"--trust-dir={trust_dir}",
                f"--fake-capability-token-path={fake_capability_token_path}",
                f"--cts-base-url={cts_base_url}",
                # No Kubernetes API in this suite: the identity-namespace loop
                # of design section 8.3 is exercised against the real fake in
                # `kubernetes_objects_test`, and an in-cluster client here would
                # try to read a ServiceAccount token that does not exist.
                "--kubernetes-mode=disabled",
                *extra,
            ],
            environ=_STAGING_TOKEN_ENVIRONMENT,
        )

    def _writeBootstrapSecret(self, *, token: str) -> None:
        with open(
            os.path.join(
                self._bootstrapDir, security_controller_main.BOOTSTRAP_TOKEN_FILE_NAME
            ),
            "w",
            encoding="utf-8",
        ) as handle:
            handle.write(token)
        # Raw bytes, exactly as the kubelet writes the decoded Secret value
        # into the mounted file. The deployer generates 32 random bytes and
        # nothing on the way here re-encodes them.
        with open(
            os.path.join(
                self._bootstrapDir, security_controller_main.CLUSTER_SECRET_FILE_NAME
            ),
            "wb",
        ) as handle:
            handle.write(self._clusterSecret)

    async def async_checkHealth(self, *, serviceName: str) -> int:
        """Ask the running process for a health status over its UDS."""
        channel = Channel(path=self._healthSocketPath)
        try:
            response = await health_grpc.HealthStub(channel).Check(
                health_pb2.HealthCheckRequest(service=serviceName)
            )
            return int(response.status)
        finally:
            channel.close()

    async def async_waitForHealth(self, *, serviceName: str, status: int) -> None:
        deadline = time.monotonic() + _READY_TIMEOUT_S
        lastError: Exception | None = None
        lastStatus: int | None = None
        while time.monotonic() < deadline:
            try:
                lastStatus = await self.async_checkHealth(serviceName=serviceName)
                if lastStatus == status:
                    return
            except Exception as error:  # the server may not be bound yet
                lastError = error
            await asyncio.sleep(_POLL_S)
        raise AssertionError(
            f"health {serviceName} never reached status={status}; "
            f"last status={lastStatus} last error={lastError} "
            f"events={self._logHandler.eventNames()}"
        )

    def _eventRecords(
        self, event: str, *, attrs: dict[str, str] | None = None
    ) -> list[logging.LogRecord]:
        """Every record of `event` whose attributes include all of `attrs`."""
        return [
            record
            for record in list(self._logHandler.records)
            if record.__dict__.get(lumesof_logging.EVENT) == event
            and all(
                record.__dict__.get(key) == value
                for key, value in (attrs or {}).items()
            )
        ]

    def _certifiedFor(self, principal: str) -> list[CertifyInfrastructureKeyRequest]:
        """The certify requests the fake SIM accepted for `principal`."""
        return [
            request
            for request in self._sim.certified_infrastructure_keys
            if request.target_principal == principal
        ]

    async def async_waitForEvent(
        self, event: str, *, attrs: dict[str, str] | None = None
    ) -> logging.LogRecord:
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while time.monotonic() < deadline:
            records = self._eventRecords(event, attrs=attrs)
            if records:
                return records[0]
            await asyncio.sleep(_POLL_S)
        raise AssertionError(
            f"never logged event={event} attrs={attrs}; "
            f"saw {self._logHandler.eventNames()}"
        )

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


class CapabilityKeySourceFlagTest(unittest.IsolatedAsyncioTestCase):
    """The two flag rules of design 8.6, through `parseArgs` and `async_run`.

    With trust material mounted exactly one of `--cts-base-url` and
    `--fake-capability-token-path` is set; with an empty `--trust-dir` neither
    is. A refused combination must stop the process before the health server
    binds. An accepted one must get past the rule: the health server binds,
    and in `lumesof` mode the key cache's first fetch reaches the CTS endpoint.
    No database is started -- nothing past enrollment's first attempt is
    exercised, and the stop event is already set (or, in `lumesof` mode, set
    once the first fetch is seen), so `async_run` returns after that attempt;
    the full startups are `SecurityControllerMainTest`'s.
    """

    async def asyncSetUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
        )
        self._tmpDir = tempfile.TemporaryDirectory(prefix="sc_flag_test_")
        self.addCleanup(self._tmpDir.cleanup)
        root = self._tmpDir.name
        self._socketDir = os.path.join(root, "sock")
        os.makedirs(self._socketDir)
        self._healthSocketPath = os.path.join(self._socketDir, "health.sock")
        self._clusterId = uuid.uuid4()
        self._sim = FakeSimApi(
            clock=lambda: _START, token_env=_STAGING_TOKEN_ENV
        )
        self._sim.registerCluster(self._clusterId, uuid.uuid4())

        self._bootstrapDir = os.path.join(root, "bootstrap")
        os.makedirs(self._bootstrapDir)
        with open(
            os.path.join(
                self._bootstrapDir, security_controller_main.BOOTSTRAP_TOKEN_FILE_NAME
            ),
            "w",
            encoding="utf-8",
        ) as handle:
            handle.write(self._sim.mintBootstrapToken(self._clusterId))
        with open(
            os.path.join(
                self._bootstrapDir, security_controller_main.CLUSTER_SECRET_FILE_NAME
            ),
            "wb",
        ) as handle:
            handle.write(os.urandom(32))

        self._trustDir = os.path.join(root, "trust")
        os.makedirs(self._trustDir)
        with open(
            os.path.join(self._trustDir, SIM_ANCHORS_FILE_NAME), "w", encoding="ascii"
        ) as handle:
            handle.write(
                self._sim.issuerPublicKey.public_bytes(
                    encoding=serialization.Encoding.PEM,
                    format=serialization.PublicFormat.SubjectPublicKeyInfo,
                ).decode("ascii")
            )
        tokenDir = os.path.join(root, "fake-capability-token")
        os.makedirs(tokenDir)
        self._tokenPath = os.path.join(
            tokenDir, security_controller_main.FAKE_CAPABILITY_TOKEN_FILE_NAME
        )
        with open(self._tokenPath, "w", encoding="utf-8") as handle:
            handle.write(f"{base64.urlsafe_b64encode(os.urandom(32)).decode()}\n")

        self._cts = CapabilityJwksServer(socket_dir=self._socketDir)
        self._cts.setKeys([ed25519.Ed25519PrivateKey.generate().public_key()])
        await self._cts.async_start()
        self.addAsyncCleanup(self._cts.async_stop)

        self._logHandler = _EventCapturingHandler()
        packageLogger = logging.getLogger(
            security_controller_main.__name__.rsplit(".", 1)[0]
        )
        packageLogger.addHandler(self._logHandler)
        packageLogger.setLevel(logging.INFO)
        self.addCleanup(packageLogger.removeHandler, self._logHandler)

    def _args(
        self, *, trust: bool, cts: bool, fake_token: bool
    ) -> argparse.Namespace:
        return security_controller_main.parseArgs(
            [
                f"--cluster-id={self._clusterId}",
                # No server listens here: the one enrollment attempt an accepted
                # combination reaches fails fast and is retried after the stop.
                f"--security-database-url=postgresql+asyncpg://postgres@/none?"
                f"host={self._socketDir}/no-db&port=1",
                "--sim-api-base-url=https://sim.invalid",
                f"--bootstrap-secret-dir={self._bootstrapDir}",
                f"--health-bind=unix://{self._healthSocketPath}",
                f"--api-bind=unix://{self._socketDir}/api.sock",
                f"--trust-dir={self._trustDir if trust else ''}",
                f"--fake-capability-token-path={self._tokenPath if fake_token else ''}",
                f"--cts-base-url={self._cts.base_url if cts else ''}",
                "--kubernetes-mode=disabled",
            ],
            environ=_STAGING_TOKEN_ENVIRONMENT,
        )

    async def _async_run(self, args: argparse.Namespace) -> None:
        stopEvent = asyncio.Event()
        stopEvent.set()
        await asyncio.wait_for(
            security_controller_main.async_run(
                args,
                sim_api_factory=lambda base_url: self._sim,
                clock=lambda: _START,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
            ),
            timeout=_READY_TIMEOUT_S,
        )

    async def _async_assertRefused(
        self, args: argparse.Namespace, *, message: str
    ) -> None:
        with self.assertRaises(ValueError) as raised:
            await self._async_run(args)
        self.assertEqual(str(raised.exception), message)
        # Refused before anything bound, and before the cache fetched.
        self.assertFalse(os.path.exists(self._healthSocketPath))
        self.assertNotIn(
            security_controller_main.LISTENING_EVENT, self._logHandler.eventNames()
        )
        self.assertEqual(self._cts.requestCount, 0)

    async def test_bothFlagsWithTrustMaterialAreRefused(self) -> None:
        await self._async_assertRefused(
            self._args(trust=True, cts=True, fake_token=True),
            message=(
                "--cts-base-url and --fake-capability-token-path are mutually "
                "exclusive (design 8.6)"
            ),
        )

    async def test_neitherFlagWithTrustMaterialIsRefused(self) -> None:
        await self._async_assertRefused(
            self._args(trust=True, cts=False, fake_token=False),
            message=(
                "one of --cts-base-url or --fake-capability-token-path is "
                "required when trust material is mounted (design 8.6)"
            ),
        )

    async def test_eitherFlagWithAnEmptyTrustDirIsRefused(self) -> None:
        for cts, fakeToken in ((True, False), (False, True), (True, True)):
            with self.subTest(cts=cts, fake_token=fakeToken):
                await self._async_assertRefused(
                    self._args(trust=False, cts=cts, fake_token=fakeToken),
                    message=(
                        "--cts-base-url and --fake-capability-token-path require "
                        "trust material; --trust-dir is empty (design 8.6)"
                    ),
                )

    async def test_theCtsBaseUrlAloneStartsAndFetchesTheCapabilityKeys(
        self,
    ) -> None:
        # The first fetch runs in the refresh task, beside enrollment, so the
        # process runs until it has been seen rather than past a preset stop.
        stopEvent = asyncio.Event()
        task = asyncio.create_task(
            security_controller_main.async_run(
                self._args(trust=True, cts=True, fake_token=False),
                sim_api_factory=lambda base_url: self._sim,
                clock=lambda: _START,
                sleep=asyncio.sleep,
                stop_event=stopEvent,
            )
        )
        self.addCleanup(stopEvent.set)
        deadline = time.monotonic() + _READY_TIMEOUT_S
        while self._cts.requestCount < 1 and time.monotonic() < deadline:
            self.assertFalse(task.done(), "async_run ended before the first fetch")
            await asyncio.sleep(_POLL_S)
        stopEvent.set()
        await asyncio.wait_for(task, timeout=_READY_TIMEOUT_S)

        self.assertIn(
            security_controller_main.LISTENING_EVENT, self._logHandler.eventNames()
        )
        # The key cache started with the process, through the binary's own CTS
        # client, against the URL on argv.
        self.assertEqual(self._cts.requestCount, 1)
        starting = self._logHandler.recordForEvent(
            security_controller_main.STARTING_EVENT
        )
        assert starting is not None
        self.assertIn(self._cts.base_url, str(starting.__dict__))

    async def test_theFakeTokenAloneStartsAndFetchesNothing(self) -> None:
        await self._async_run(self._args(trust=True, cts=False, fake_token=True))

        self.assertIn(
            security_controller_main.LISTENING_EVENT, self._logHandler.eventNames()
        )
        self.assertIn(
            security_controller_main.FAKE_CAPABILITY_TOKEN_EVENT,
            self._logHandler.eventNames(),
        )
        self.assertEqual(self._cts.requestCount, 0)

    async def test_noFlagAndNoTrustMaterialStartsAndFetchesNothing(self) -> None:
        await self._async_run(self._args(trust=False, cts=False, fake_token=False))

        self.assertIn(
            security_controller_main.LISTENING_EVENT, self._logHandler.eventNames()
        )
        self.assertEqual(self._cts.requestCount, 0)


class TokenEnvironmentTest(unittest.TestCase):
    """Design section 8.6, "Token configuration" (unified design §4.5): the
    five variables Cluster Manager renders, each required, none derived, read
    through `readTokenEnv`; the per-service flags they replace are gone."""

    _ARGV = (
        f"--cluster-id={uuid.uuid4()}",
        "--security-database-url=postgresql+asyncpg://x/y",
        "--sim-api-base-url=https://sim.example.dev",
    )

    def _refusal(self, *extra: str, environ: dict[str, str]) -> str:
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(SystemExit):
                security_controller_main.parseArgs([*self._ARGV, *extra], environ=environ)
        return stderr.getvalue()

    def test_theStagingValuesAreRead(self) -> None:
        args = security_controller_main.parseArgs(
            list(self._ARGV), environ=_STAGING_TOKEN_ENVIRONMENT
        )

        self.assertEqual(args.token_env, _STAGING_TOKEN_ENV)
        self.assertEqual(args.token_env.simIssuer, "https://sim.api.lumesof-staging.dev")
        self.assertEqual(args.token_env.ctsIssuer, "https://cts.api.lumesof-staging.dev")

    def test_eachMissingVariableStopsStartupNamingIt(self) -> None:
        for name in _STAGING_TOKEN_ENVIRONMENT:
            with self.subTest(missing=name):
                environ = {
                    key: value
                    for key, value in _STAGING_TOKEN_ENVIRONMENT.items()
                    if key != name
                }
                refusal = self._refusal(environ=environ)
                self.assertIn(f"{name} is required", refusal)

    def test_noValueIsDerived(self) -> None:
        # A services audience of another environment is refused, not replaced.
        refusal = self._refusal(
            environ={
                **_STAGING_TOKEN_ENVIRONMENT,
                SERVICES_AUDIENCE_ENV: "services.lumesof.dev",
            }
        )
        self.assertIn(SERVICES_AUDIENCE_ENV, refusal)

    def test_theRetiredFlagsAreRefused(self) -> None:
        for flag in (
            "--identity-audience=identity.lumesof-staging.dev",
            "--services-audience=services.lumesof-staging.dev",
            "--cluster-manager-token-audience=lumesof-staging.dev",
        ):
            with self.subTest(flag=flag):
                refusal = self._refusal(flag, environ=_STAGING_TOKEN_ENVIRONMENT)
                self.assertIn("unrecognized arguments", refusal)


class RegistryFlagsTest(unittest.TestCase):
    """`--lore-registry-host` (design 8.3, 8.7), and the ignored `--scp-api-base-url`.

    Parsed and validated before startup. The pull credential reads the LORe
    host. Registry entries come from `--cluster-manager-api-base-url` (see
    `test_theRunningProcessAcquiresRegistryEntriesFromClusterManager`).
    `--scp-api-base-url`, which Cluster Manager no longer renders, is still
    accepted with any value and ignored, so an older Cluster Manager that
    renders it does not crash-loop this controller; the acceptance goes once
    every deployed Cluster Manager has stopped rendering it.
    """

    def _parse(self, *extra: str) -> argparse.Namespace:
        return security_controller_main.parseArgs(
            [
                f"--cluster-id={uuid.uuid4()}",
                "--security-database-url=postgresql+asyncpg://x/y",
                "--sim-api-base-url=https://sim.example.dev",
                *extra,
            ],
            environ=_STAGING_TOKEN_ENVIRONMENT,
        )

    def _refusal(self, *extra: str) -> str:
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(SystemExit):
                self._parse(*extra)
        return stderr.getvalue()

    def test_theLoreHostDefaultsEmpty(self) -> None:
        args = self._parse()

        self.assertEqual(args.lore_registry_host, "")
        self.assertEqual(args.scp_api_base_url, "")

    def test_anEmptyLoreHostIsAccepted(self) -> None:
        self.assertEqual(self._parse("--lore-registry-host=").lore_registry_host, "")

    def test_theScpApiBaseUrlFlagIsAcceptedWithAnyValueAndIgnored(self) -> None:
        # Not validated: values the https rule refuses parse too, kept as given.
        for value in (
            "",
            "https://scp-api.example.dev/",
            "http://scp-api.example.dev",
            "not a url?x=1#frag",
        ):
            with self.subTest(value=value):
                args = self._parse(f"--scp-api-base-url={value}")
                logger.info(f"accepted --scp-api-base-url={value!r}")
                self.assertEqual(args.scp_api_base_url, value)

    def test_aRegistryHostIsKeptTrimmedAndLowerCased(self) -> None:
        for value, expected in (
            ("lore.example.test", "lore.example.test"),
            (" LORE.Example.Test:5000 ", "lore.example.test:5000"),
            ("LORE.example.test:5000", "lore.example.test:5000"),
        ):
            with self.subTest(value=value):
                self.assertEqual(
                    self._parse(f"--lore-registry-host={value}").lore_registry_host,
                    expected,
                )

    def test_anythingButAHostAndPortIsRefused(self) -> None:
        """One rule, shared textually with `validateOciRegistryLoreHost`."""
        for value in (
            "https://lore.example.test",
            "lore.example.test/v2",
            "lore example.test",
            "user@lore",
            "lore:abc",
            "lore:",
            "a:b:c",
            "lore?x",
            "#x",
            "lore:0",
            "lore:65536",
        ):
            with self.subTest(value=value):
                stderr = self._refusal(f"--lore-registry-host={value}")
                self.assertIn("--lore-registry-host", stderr)
                self.assertIn("bare registry host", stderr)


class ClusterManagerApiBaseUrlFlagTest(unittest.TestCase):
    """`--cluster-manager-api-base-url` takes the https base URL rule (design 8.3).

    The origin pull and every registry entry send the controller's bearer to
    this origin, and a registry entry's response carries the registry
    password, so the value is refused at startup unless it is an absolute
    `https://` URL with no userinfo, query or fragment. Empty stays inert: no
    origin pull and no registry entries.
    """

    def _parse(self, *extra: str) -> argparse.Namespace:
        return security_controller_main.parseArgs(
            [
                f"--cluster-id={uuid.uuid4()}",
                "--security-database-url=postgresql+asyncpg://x/y",
                "--sim-api-base-url=https://sim.example.dev",
                *extra,
            ],
            environ=_STAGING_TOKEN_ENVIRONMENT,
        )

    def _refusal(self, value: str) -> str:
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(SystemExit):
                self._parse(f"--cluster-manager-api-base-url={value}")
        refusal = stderr.getvalue()
        logger.info(f"refused {value!r}: {refusal.strip().splitlines()[-1]}")
        self.assertIn("--cluster-manager-api-base-url", refusal)
        return refusal

    def test_anEmptyValueIsAcceptedAndStaysEmpty(self) -> None:
        for extra in ((), ("--cluster-manager-api-base-url=",), ("--cluster-manager-api-base-url=  ",)):
            with self.subTest(extra=extra):
                self.assertEqual(self._parse(*extra).cluster_manager_api_base_url, "")

    def test_anHttpsUrlIsAcceptedWithoutItsTrailingSlash(self) -> None:
        for value, expected in (
            ("https://cmgr.api.lumesof-staging.dev", "https://cmgr.api.lumesof-staging.dev"),
            ("https://cm-api.example.dev/", "https://cm-api.example.dev"),
            ("https://cm-api.local:8443/base/", "https://cm-api.local:8443/base"),
        ):
            with self.subTest(value=value):
                self.assertEqual(
                    self._parse(
                        f"--cluster-manager-api-base-url={value}"
                    ).cluster_manager_api_base_url,
                    expected,
                )

    def test_aPlaintextHttpUrlIsRefused(self) -> None:
        for value in ("http://cm-api.example.dev", "HTTP://cm-api.example.dev/"):
            with self.subTest(value=value):
                self.assertIn("must be an absolute https:// URL", self._refusal(value))

    def test_aUrlWithUserinfoIsRefused(self) -> None:
        for value in ("https://u:p@cm-api.example.dev", "https://u@cm-api.example.dev"):
            with self.subTest(value=value):
                self.assertIn("no userinfo", self._refusal(value))

    def test_aUrlWithAQueryIsRefused(self) -> None:
        for value in ("https://cm-api.example.dev/?x=1", "https://cm-api.example.dev?"):
            with self.subTest(value=value):
                self.assertIn("no query or fragment", self._refusal(value))

    def test_aUrlWithAFragmentIsRefused(self) -> None:
        for value in ("https://cm-api.example.dev/#top", "https://cm-api.example.dev#"):
            with self.subTest(value=value):
                self.assertIn("no query or fragment", self._refusal(value))

    def test_aNonHttpsRelativeHostlessWhitespaceOrBadPortUrlIsRefused(self) -> None:
        for value, reason in (
            ("cm-api.example.dev", "absolute https:// URL"),
            ("ftp://cm-api.example.dev", "absolute https:// URL"),
            ("https://", "must name a host"),
            ("https://cm-api.example.dev/a b", "whitespace"),
            ("https://h:abc", "port in 1..65535"),
            ("https://h:0", "port in 1..65535"),
            ("https://h:65536", "port in 1..65535"),
            ("https://h:", "port in 1..65535"),
        ):
            with self.subTest(value=value):
                self.assertIn(reason, self._refusal(value))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
