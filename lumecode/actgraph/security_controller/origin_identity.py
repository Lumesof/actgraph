"""The FastAPI origin certificate, pulled from Cluster Manager.

This implements §6.1 of
`//lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md` in the
machinery of §6: the Security Controller generates the origin key, persists it
wrapped before the CSR leaves the process, submits the CSR to Cluster Manager
once per key (`SubmitOriginCsr`), polls `RetrieveOriginCertificate` by the
CSR's hash every tick -- also after issuance, so a request Cluster Manager no
longer holds starts a new key -- checks the returned chain against the
persisted key, and writes the key and the chain into the origin Secret in the
control namespace, which the gateway reads (`cluster_api/origin_tls.py`).

It differs from the Flow Server key in the five ways §6.1 lists, and each is
visible below: the bearer carries the deploying environment's ordinary
audience (`LUMESOF_ORDINARY_AUDIENCE`, rendered by its Cluster
Manager), not the identity audience; the idempotency key is Cluster Manager's (cluster, CSR hash); the
key is replaced at every renewal; a definitive "not reachable" refusal clears
the Secret's data; and the key is written unwrapped into the Secret.

Every step is idempotent after a crash, because the row's state says what is
durable:

- PENDING with no `submitted_at`: the key is persisted and may never have
  been sent; the same CSR is submitted.
- PENDING: polled by hash; `NOT_FOUND` resubmits the same CSR. A chain not
  yet valid by the local clock stays PENDING and is asked for again.
- ISSUED: the chain is verified and stored but may not be in the Secret; on
  the next `ISSUED` answer the stored chain is written and the row marked
  INSTALLED. The previous INSTALLED row is retired in the same transaction.
  `NOT_FOUND` discards the row: Cluster Manager no longer holds the request,
  and a new key follows.
- INSTALLED: polled by hash; `NOT_FOUND` starts a new key.

The Secret is only ever written by `replace` (the Role grants `get` and
`update` by name, never `create`), and never with a chain that did not pass
the key check.

Nothing here logs key material, wrapped bytes, CSR bytes, a chain, or a token.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Awaitable, Callable, Optional
import base64
import hashlib
import uuid

from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.types import PrivateKeyTypes
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
)

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApi,
    KubernetesApiError,
    KubernetesApiTimeoutError,
    Secret,
)
from lumecode.actgraph.security_controller.cluster_manager_api import (
    ClusterManagerApiError,
    HttpxClusterManagerApiClient,
    ORIGIN_STATUS_ISSUED,
    OriginCsrRefused,
    OriginNotReachable,
    OriginPullRefused,
    OriginRequestUnknown,
    OriginRetrieval,
)
from lumecode.actgraph.security_controller.custody.keys import (
    KeyWrapper,
    certificateMatchesKey,
    securityControllerPrincipal,
    unwrapInPass,
    unwrapPkcs8Record,
)
from lumecode.actgraph.security_controller.custody.store import (
    ORIGIN_STATE_INSTALLED,
    ORIGIN_STATE_ISSUED,
    ORIGIN_STATE_PENDING,
    IdentityRecord,
    OriginIdentityRecord,
    SecurityStore,
)
from lumecode.actgraph.security_controller.health_report import TokenMinter

ORIGIN_SUBMITTED_EVENT = "lumesof.security_controller.origin_csr_submitted"
ORIGIN_INSTALLED_EVENT = "lumesof.security_controller.origin_installed"
ORIGIN_NOT_REACHABLE_EVENT = "lumesof.security_controller.origin_not_reachable"
ORIGIN_CHAIN_MISMATCH_EVENT = "lumesof.security_controller.origin_chain_mismatch"
ORIGIN_CSR_REFUSED_EVENT = "lumesof.security_controller.origin_csr_refused"
ORIGIN_PULL_REFUSED_EVENT = "lumesof.security_controller.origin_pull_refused"
ORIGIN_RETRY_EVENT = "lumesof.security_controller.origin_pull_retry"
ORIGIN_SECRET_MISSING_EVENT = "lumesof.security_controller.origin_secret_missing"
ORIGIN_NOT_ENROLLED_EVENT = "lumesof.security_controller.origin_not_enrolled"
ORIGIN_BLOCKED_EVENT = "lumesof.security_controller.origin_pull_blocked"
ORIGIN_NOT_YET_VALID_EVENT = "lumesof.security_controller.origin_chain_not_yet_valid"
ORIGIN_REQUEST_FORGOTTEN_EVENT = (
    "lumesof.security_controller.origin_request_forgotten"
)

#: `originChainRefusal`'s answer for a leaf whose `notBefore` is ahead of the
#: local clock: not a defect of the chain, so the key is kept and polled again.
CHAIN_NOT_YET_VALID = "not_yet_valid"

#: The two keys of the origin Secret, the contract with the gateway's
#: `cluster_api/origin_tls.py` (`ORIGIN_SECRET_KEYS` there).
ORIGIN_CERT_CHAIN_KEY = "tls.crt"
ORIGIN_PRIVATE_KEY_KEY = "tls.key"
ORIGIN_SECRET_KEYS = (
    ORIGIN_CERT_CHAIN_KEY,
    ORIGIN_PRIVATE_KEY_KEY,
)

#: The origin Secret the cluster manifest renders (`CLUSTER_API_ORIGIN_SECRET_NAME`
#: in `//lumecode/actgraph/cluster:components.py`).
DEFAULT_ORIGIN_SECRET_NAME = "cluster-api-origin"

#: The `key_algorithm` the schema admits.
ORIGIN_KEY_ALGORITHM = "EC_P256"

#: Boundary design §6.1: the origin hostname's first label is this prefix and
#: the canonical UUID. The same formula as Cluster Manager's `originHostname`
#: (`lumecode/platform/cluster_manager/core/origin_names.py`), which this
#: component may not import; both are tested against
#: `lumecode/platform/cluster_manager/core/origin_hostname_vectors.json`.
ORIGIN_LABEL_PREFIX = "cluster-"

#: Identity design §4: an access token is short-lived and minted per call.
OPERATIONAL_TOKEN_LIFETIME = timedelta(hours=1)

_CONTROLLER_KEY_SITE = "origin_security_controller_key"
_ORIGIN_KEY_SITE = "origin_key"

structuredLogger = lumesof_logging.getLogger(__name__)


def originHostname(cluster_id: uuid.UUID, environment_domain: str) -> str:
    """`cluster-<uuid>.<h>.origins.<environment_domain>`, `<h>` the UUID's first
    hex digit: the one DNS SAN of the origin CSR."""
    canonical = str(cluster_id)
    return f"{ORIGIN_LABEL_PREFIX}{canonical}.{canonical[0]}.origins.{environment_domain}"


def generateOriginKey() -> ec.EllipticCurvePrivateKey:
    """A fresh EC P-256 origin key. It leaves this process only into the Secret."""
    return ec.generate_private_key(ec.SECP256R1())


def buildOriginCsr(*, private_key: ec.EllipticCurvePrivateKey, hostname: str) -> bytes:
    """The DER CSR Cluster Manager's check accepts: `hostname` as the one DNS
    SAN, signed SHA-256 with the key.

    The subject is empty, with no common name: an origin hostname is 66
    characters for `lumesof.dev` and longer for staging, past X.509's 64-character
    common-name limit, and Cluster Manager's check accepts an absent CN. With an
    empty subject RFC 5280 requires the SAN extension to be critical.
    """
    return (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([]))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName(hostname)]), critical=True
        )
        .sign(private_key, hashes.SHA256())
        .public_bytes(Encoding.DER)
    )


def originCsrHash(csr_der: bytes) -> str:
    """Lower-case hex SHA-256 of the DER CSR: Cluster Manager's request key."""
    return hashlib.sha256(csr_der).hexdigest()


def originChainRefusal(
    *,
    chain_pem: str,
    private_key: PrivateKeyTypes,
    hostname: str,
    now: datetime,
) -> Optional[str]:
    """Why this chain must not be stored or installed, or `None` if it may be.

    Design §6.1 "verify, then write": the leaf (the first certificate) must
    certify the persisted key, name `hostname` among its DNS SANs, and be
    within its validity at `now`. A leaf past `notAfter` is
    `"outside_validity"`; one before `notBefore` is `CHAIN_NOT_YET_VALID`,
    which the caller waits out rather than discarding the key: a clock behind
    the issuer's is not a reason to throw away a correct certificate.
    """
    try:
        certificates = x509.load_pem_x509_certificates(chain_pem.encode("ascii"))
    except (ValueError, UnicodeEncodeError):
        return "chain_unparsable"
    if not certificates:
        return "chain_empty"
    leaf = certificates[0]
    if not certificateMatchesKey(
        certificate_der=leaf.public_bytes(Encoding.DER), private_key=private_key
    ):
        return "key_mismatch"
    try:
        names = leaf.extensions.get_extension_for_class(
            x509.SubjectAlternativeName
        ).value.get_values_for_type(x509.DNSName)
    except x509.ExtensionNotFound:
        names = []
    if hostname not in names:
        return "hostname_mismatch"
    if now >= leaf.not_valid_after_utc:
        return "outside_validity"
    if now < leaf.not_valid_before_utc:
        return CHAIN_NOT_YET_VALID
    return None


def _leafValidity(chain_pem: str) -> tuple[datetime, datetime]:
    leaf = x509.load_pem_x509_certificates(chain_pem.encode("ascii"))[0]
    return leaf.not_valid_before_utc, leaf.not_valid_after_utc


@dataclass(frozen=True)
class OriginIdentityConfig:
    """Everything the origin pull needs that is not a collaborator."""

    renew_at_fraction: float = 0.5  # of (expires_at - issued_at), design §4
    poll_interval_seconds: float = 300.0
    initial_backoff_seconds: float = 5.0
    max_backoff_seconds: float = 600.0


class OriginOutcome(Enum):
    """How one `OriginIdentityManager.async_ensurePulled` tick ended."""

    #: A new key's CSR was submitted (or a PENDING one resubmitted).
    SUBMITTED = "submitted"
    #: Cluster Manager is still issuing.
    PENDING = "pending"
    #: A verified chain and its key were written to the Secret.
    INSTALLED = "installed"
    #: The installed chain is current.
    CURRENT = "current"
    #: The in-flight key was discarded (a chain failing the check, or a CSR
    #: Cluster Manager refused); a new key is generated next tick.
    DISCARDED = "discarded"
    #: The definitive refusal: the Secret's data was cleared.
    NOT_REACHABLE = "not_reachable"
    #: The bearer was refused; retried at the poll interval.
    REFUSED = "refused"
    #: A transient failure; retried with backoff.
    RETRY_LATER = "retry_later"
    #: A row is wrapped under a scheme this binary does not implement.
    BLOCKED = "blocked"
    #: The Security Controller's own identity cannot authenticate. Ends the loop.
    NOT_ENROLLED = "not_enrolled"


class OriginIdentityManager:
    """Keeps the cluster's origin Secret holding a current, matching certificate."""

    def __init__(
        self,
        *,
        config: OriginIdentityConfig,
        store: SecurityStore,
        wrapper: KeyWrapper,
        cluster_manager_api: HttpxClusterManagerApiClient,
        minter: TokenMinter,
        kubernetes_api: KubernetesApi,
        cluster_id: uuid.UUID,
        environment_domain: str,
        token_audience: str,
        control_namespace: str,
        secret_name: str,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]],
    ) -> None:
        """`token_audience` is the `aud` of every bearer on the origin routes:
        the deploying environment's ordinary audience, which its Cluster
        Manager verifies (`LUMESOF_ORDINARY_AUDIENCE`)."""
        if not environment_domain:
            raise ValueError("environment_domain must be provided")
        if not token_audience:
            raise ValueError("token_audience must be provided")
        self._config = config
        self._store = store
        self._wrapper = wrapper
        self._cmApi = cluster_manager_api
        self._minter = minter
        self._kubernetesApi = kubernetes_api
        self._clusterId = cluster_id
        self._hostname = originHostname(cluster_id, environment_domain)
        self._tokenAudience = token_audience
        self._controlNamespace = control_namespace
        self._secretName = secret_name
        self._clock = clock
        self._sleep = sleep
        self._unwrapDamper: set[tuple[str, str]] = set()

    @property
    def hostname(self) -> str:
        """The origin hostname this cluster's CSRs name."""
        return self._hostname

    async def async_ensurePulled(self) -> OriginOutcome:
        """Take one step toward a current origin certificate in the Secret.

        Nothing raises out of a tick: every failure becomes an outcome, and the
        row's state is what the next tick resumes from. That includes loading
        the Security Controller's own identity, which is inside the guard.
        """
        try:
            identity = await self._store.async_loadIdentity(cluster_id=self._clusterId)
            unusable = self._unusableIdentityReason(identity)
            if identity is None or unusable is not None:
                structuredLogger.error(
                    "the Security Controller cannot pull the origin certificate "
                    "without a usable operational certificate of its own",
                    event=ORIGIN_NOT_ENROLLED_EVENT,
                    attrs={"cluster_id": str(self._clusterId), "reason": unusable},
                )
                return OriginOutcome.NOT_ENROLLED
            outcome = await self._async_step(identity)
        except OriginPullRefused as error:
            # The identity may be mid-renewal; the poll interval, not backoff.
            structuredLogger.error(
                "Cluster Manager refused the Security Controller's token on an "
                "origin route; retrying at the poll interval",
                event=ORIGIN_PULL_REFUSED_EVENT,
                attrs={"cluster_id": str(self._clusterId), "reason": str(error)},
            )
            outcome = OriginOutcome.REFUSED
        except (
            ClusterManagerApiError,
            KubernetesApiError,
            KubernetesApiTimeoutError,
        ) as error:
            structuredLogger.info(
                "pulling the origin certificate failed; retrying",
                event=ORIGIN_RETRY_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "exception_type": type(error).__name__,
                    "reason": str(error),
                },
            )
            outcome = OriginOutcome.RETRY_LATER
        except Exception as error:  # noqa: BLE001 - nothing escapes a tick
            structuredLogger.error(
                "pulling the origin certificate failed unexpectedly; retrying",
                event=ORIGIN_RETRY_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "exception_type": type(error).__name__,
                    "reason": str(error),
                },
            )
            outcome = OriginOutcome.RETRY_LATER
        try:
            await self._store.async_deleteRetiredOriginIdentities(before=self._clock())
        except Exception as error:  # noqa: BLE001 - housekeeping only
            structuredLogger.info(
                "deleting expired retired origin keys failed; retrying next tick",
                event=ORIGIN_RETRY_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "exception_type": type(error).__name__,
                },
            )
        return outcome

    async def async_runForever(self) -> None:
        """Tick until the Security Controller's own identity is gone.

        `RETRY_LATER` backs off, doubling to `max_backoff_seconds`; every other
        outcome waits `poll_interval_seconds`. Only `NOT_ENROLLED` returns.
        """
        backoffSeconds = self._config.initial_backoff_seconds
        while True:
            outcome = await self.async_ensurePulled()
            if outcome is OriginOutcome.NOT_ENROLLED:
                return
            if outcome is OriginOutcome.RETRY_LATER:
                await self._sleep(backoffSeconds)
                backoffSeconds = min(
                    backoffSeconds * 2.0, self._config.max_backoff_seconds
                )
                continue
            backoffSeconds = self._config.initial_backoff_seconds
            await self._sleep(self._config.poll_interval_seconds)

    # ----------------------------------------------------------------- private

    async def _async_step(self, identity: IdentityRecord) -> OriginOutcome:
        rows = await self._store.async_loadOriginIdentities(cluster_id=self._clusterId)
        installed = next(
            (row for row in rows if row.state == ORIGIN_STATE_INSTALLED), None
        )
        inFlight = next(
            (
                row
                for row in rows
                if row.state in (ORIGIN_STATE_PENDING, ORIGIN_STATE_ISSUED)
            ),
            None,
        )
        if inFlight is not None:
            return await self._async_advanceInFlight(
                identity=identity, row=inFlight, installed=installed
            )
        if installed is None or self._isDue(installed):
            return await self._async_startNewKey(identity)
        return await self._async_pollInstalled(identity=identity, row=installed)

    async def _async_startNewKey(self, identity: IdentityRecord) -> OriginOutcome:
        """Generate a key, persist it PENDING (step 1), then submit (step 2)."""
        privateKey = generateOriginKey()
        csrDer = buildOriginCsr(private_key=privateKey, hostname=self._hostname)
        csrHash = originCsrHash(csrDer)
        await self._store.async_createOriginIdentity(
            csr_hash=csrHash,
            cluster_id=self._clusterId,
            wrapped_private_key=self._wrapper.wrapPkcs8(privateKey),
            wrap_scheme=self._wrapper.PKCS8_SCHEME,
            key_algorithm=ORIGIN_KEY_ALGORITHM,
            csr_der=csrDer,
        )
        return await self._async_submit(
            identity=identity, csr_hash=csrHash, csr_der=csrDer
        )

    async def _async_submit(
        self, *, identity: IdentityRecord, csr_hash: str, csr_der: bytes
    ) -> OriginOutcome:
        bearer = self._mintBearer(identity)
        if bearer is None:
            return OriginOutcome.BLOCKED
        try:
            await self._cmApi.async_submitOriginCsr(
                bearer=bearer, cluster_id=self._clusterId, csr_der=csr_der
            )
        except OriginNotReachable:
            return await self._async_notReachable(discard=csr_hash)
        except OriginCsrRefused as error:
            # Our own CSR refused is a defect here, not a condition to wait
            # out: the same key would be refused again, so it is dropped.
            structuredLogger.error(
                "Cluster Manager refused the origin CSR; discarding the key",
                event=ORIGIN_CSR_REFUSED_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "csr_hash": csr_hash,
                    "detail": error.detail,
                },
            )
            await self._store.async_discardOriginIdentity(csr_hash=csr_hash)
            return OriginOutcome.DISCARDED
        await self._store.async_markOriginSubmitted(
            csr_hash=csr_hash, submitted_at=self._clock()
        )
        structuredLogger.info(
            "submitted the origin CSR to Cluster Manager",
            event=ORIGIN_SUBMITTED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "csr_hash": csr_hash,
                "hostname": self._hostname,
            },
        )
        return OriginOutcome.SUBMITTED

    async def _async_advanceInFlight(
        self,
        *,
        identity: IdentityRecord,
        row: OriginIdentityRecord,
        installed: Optional[OriginIdentityRecord],
    ) -> OriginOutcome:
        if row.state == ORIGIN_STATE_PENDING and row.submitted_at is None:
            # Persisted, possibly never sent: a crash between steps 1 and 2.
            return await self._async_submit(
                identity=identity, csr_hash=row.csr_hash, csr_der=row.csr_der
            )
        privateKey = self._unwrapOriginKey(row)
        if privateKey is None:
            return OriginOutcome.BLOCKED
        retrieval = await self._async_retrieve(identity=identity, csr_hash=row.csr_hash)
        if isinstance(retrieval, OriginOutcome):
            return retrieval
        if retrieval is None and row.state == ORIGIN_STATE_ISSUED:
            # NOT_FOUND after issuance: Cluster Manager discarded the request
            # (retention, or the cluster stopped qualifying). A chain Cluster
            # Manager has forgotten is not installed, and a resubmission could
            # not move an ISSUED row, so the key is dropped and a new one
            # follows next tick.
            structuredLogger.info(
                "Cluster Manager no longer holds the issued origin request; "
                "discarding the key, a new one is generated next tick",
                event=ORIGIN_REQUEST_FORGOTTEN_EVENT,
                attrs={"cluster_id": str(self._clusterId), "csr_hash": row.csr_hash},
            )
            await self._store.async_discardOriginIdentity(csr_hash=row.csr_hash)
            return OriginOutcome.DISCARDED
        if retrieval is None:
            # NOT_FOUND on a PENDING row: Cluster Manager holds no request for
            # this hash, so the same CSR is submitted again.
            return await self._async_submit(
                identity=identity, csr_hash=row.csr_hash, csr_der=row.csr_der
            )
        if retrieval.status != ORIGIN_STATUS_ISSUED:
            return OriginOutcome.PENDING

        if row.state == ORIGIN_STATE_PENDING:
            refusal = originChainRefusal(
                chain_pem=retrieval.chain_pem,
                private_key=privateKey,
                hostname=self._hostname,
                now=self._clock(),
            )
            if refusal == CHAIN_NOT_YET_VALID:
                # Nothing stored, nothing discarded: the next poll returns the
                # same chain, and the clock will have caught up with it.
                structuredLogger.info(
                    "the origin chain is not yet valid by the local clock; "
                    "asking again next tick",
                    event=ORIGIN_NOT_YET_VALID_EVENT,
                    attrs={"cluster_id": str(self._clusterId), "csr_hash": row.csr_hash},
                )
                return OriginOutcome.PENDING
            if refusal is not None:
                structuredLogger.error(
                    "the origin chain Cluster Manager returned does not pass the "
                    "key check; discarding the key, a new one is generated next tick",
                    event=ORIGIN_CHAIN_MISMATCH_EVENT,
                    attrs={
                        "cluster_id": str(self._clusterId),
                        "csr_hash": row.csr_hash,
                        "reason": refusal,
                        "outcome": "origin_chain_mismatch",
                    },
                )
                await self._store.async_discardOriginIdentity(csr_hash=row.csr_hash)
                return OriginOutcome.DISCARDED
            issuedAt, expiresAt = _leafValidity(retrieval.chain_pem)
            await self._store.async_storeOriginChain(
                csr_hash=row.csr_hash,
                chain_pem=retrieval.chain_pem,
                issued_at=issuedAt,
                expires_at=expiresAt,
            )
            chainPem = retrieval.chain_pem
        else:
            # ISSUED: the chain verified and stored before a crash is the one
            # that goes into the Secret.
            assert row.chain_pem is not None  # the schema's CHECK
            chainPem = row.chain_pem

        if not await self._async_writeSecret(chain_pem=chainPem, private_key=privateKey):
            return OriginOutcome.RETRY_LATER
        await self._store.async_markOriginInstalled(
            csr_hash=row.csr_hash, installed_at=self._clock()
        )
        structuredLogger.info(
            "installed the origin certificate in the origin Secret",
            event=ORIGIN_INSTALLED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "csr_hash": row.csr_hash,
                "replaced_csr_hash": None if installed is None else installed.csr_hash,
            },
        )
        return OriginOutcome.INSTALLED

    async def _async_pollInstalled(
        self, *, identity: IdentityRecord, row: OriginIdentityRecord
    ) -> OriginOutcome:
        """Poll the installed request: one Cluster Manager no longer holds
        starts a new key."""
        retrieval = await self._async_retrieve(identity=identity, csr_hash=row.csr_hash)
        if isinstance(retrieval, OriginOutcome):
            return retrieval
        if retrieval is None:
            # Cluster Manager no longer holds this request -- discarded while
            # the cluster was not reachable, as on wake. The cluster pulls
            # afresh (design §6.1): a new key, whose install retires this row.
            return await self._async_startNewKey(identity)
        return OriginOutcome.CURRENT

    async def _async_retrieve(
        self,
        *,
        identity: IdentityRecord,
        csr_hash: str,
    ) -> OriginRetrieval | OriginOutcome | None:
        """The retrieval, `None` for NOT_FOUND, or the outcome that ends the tick."""
        bearer = self._mintBearer(identity)
        if bearer is None:
            return OriginOutcome.BLOCKED
        try:
            return await self._cmApi.async_retrieveOriginCertificate(
                bearer=bearer,
                cluster_id=self._clusterId,
                csr_hash=csr_hash,
            )
        except OriginRequestUnknown:
            return None
        except OriginNotReachable:
            return await self._async_notReachable(discard=csr_hash)

    async def _async_notReachable(self, *, discard: str) -> OriginOutcome:
        """The definitive refusal: drop the in-flight key, retire the installed
        one, and clear the Secret.

        `discard` deletes only an in-flight row. The cluster's INSTALLED row is
        then RETIRED (it keeps its chain and is reaped at expiry like any
        retired row), so the next tick starts a new key instead of polling a
        request whose chain is no longer in the Secret. Retire, then clear: a
        crash between the two leaves no INSTALLED row and a full Secret, and
        the next tick's new key either meets the refusal again (and clears) or
        installs (and overwrites).
        """
        await self._store.async_discardOriginIdentity(csr_hash=discard)
        await self._store.async_retireInstalledOriginIdentity(cluster_id=self._clusterId)
        structuredLogger.info(
            "Cluster Manager reports this cluster is not reachable; clearing the "
            "origin Secret",
            event=ORIGIN_NOT_REACHABLE_EVENT,
            attrs={"cluster_id": str(self._clusterId)},
        )
        current = await self._kubernetesApi.async_getSecret(
            namespace=self._controlNamespace, name=self._secretName
        )
        if current is None:
            self._logSecretMissing()
            return OriginOutcome.NOT_REACHABLE
        if any(current.data.get(key) for key in ORIGIN_SECRET_KEYS):
            await self._async_replaceSecret(
                {key: "" for key in ORIGIN_SECRET_KEYS}, missing_ok=True
            )
        return OriginOutcome.NOT_REACHABLE

    async def _async_writeSecret(
        self,
        *,
        chain_pem: str,
        private_key: PrivateKeyTypes,
    ) -> bool:
        """Replace the Secret's data with the two keys; `False` if it is absent."""
        keyPem = private_key.private_bytes(
            Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()
        )
        return await self._async_replaceSecret(
            {
                ORIGIN_CERT_CHAIN_KEY: _encode(chain_pem.encode("ascii")),
                ORIGIN_PRIVATE_KEY_KEY: _encode(keyPem),
            },
            missing_ok=False,
        )

    async def _async_replaceSecret(self, data: dict[str, str], *, missing_ok: bool) -> bool:
        try:
            await self._kubernetesApi.async_replaceSecret(
                namespace=self._controlNamespace,
                secret=Secret(name=self._secretName, type="Opaque", data=data),
            )
        except KubernetesApiError as error:
            if not error.isNotFound():
                raise
            # The manifest renders this Secret on every cluster, so its absence
            # is a deploy defect. It is never created here: the Role has no
            # `create`, and a name this process could free is one a token
            # Secret could be planted under (design §6.1).
            self._logSecretMissing()
            return missing_ok
        return True

    def _logSecretMissing(self) -> None:
        structuredLogger.error(
            "the origin Secret does not exist; the cluster manifest renders it, so "
            "this is a deploy defect; it is not created here",
            event=ORIGIN_SECRET_MISSING_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "namespace": self._controlNamespace,
                "secret_name": self._secretName,
            },
        )

    def _mintBearer(self, identity: IdentityRecord) -> Optional[str]:
        """A fresh token as the Security Controller itself, for the origin
        routes only: `aud` is the configured `token_audience`."""
        principal = securityControllerPrincipal(self._clusterId)
        controllerKey = unwrapInPass(
            self._wrapper,
            wrapped_private_key=identity.wrapped_private_key,
            wrap_scheme=identity.wrap_scheme,
            site=_CONTROLLER_KEY_SITE,
            principal=principal,
            damper=self._unwrapDamper,
            on_blocked=lambda error: self._logBlocked(
                f"the operational key is wrapped under scheme {error.found!r}, but "
                f"this Security Controller wraps under {error.expected!r}; the "
                f"origin certificate cannot be pulled until a re-wrap migration runs"
            ),
        )
        if controllerKey is None:
            return None
        assert identity.certificate_der is not None  # checked by the caller
        return self._minter.mintAccessToken(
            private_key=controllerKey,
            certificate_der=identity.certificate_der,
            subject=principal,
            audience=self._tokenAudience,
            lifetime=OPERATIONAL_TOKEN_LIFETIME,
        ).token

    def _unwrapOriginKey(self, row: OriginIdentityRecord) -> Optional[PrivateKeyTypes]:
        try:
            return unwrapPkcs8Record(
                self._wrapper,
                wrapped_private_key=row.wrapped_private_key,
                wrap_scheme=row.wrap_scheme,
            )
        except Exception as error:
            key = (_ORIGIN_KEY_SITE, row.csr_hash)
            if key not in self._unwrapDamper:
                self._unwrapDamper.add(key)
                self._logBlocked(
                    f"the origin key {row.csr_hash} cannot be unwrapped "
                    f"({type(error).__name__}: {error})"
                )
            return None

    def _logBlocked(self, message: str) -> None:
        structuredLogger.error(
            message,
            event=ORIGIN_BLOCKED_EVENT,
            attrs={"cluster_id": str(self._clusterId)},
        )

    def _unusableIdentityReason(
        self, identity: Optional[IdentityRecord]
    ) -> Optional[str]:
        if identity is None:
            return "no_identity"
        if identity.certificate_der is None:
            return "no_certificate"
        expiresAt = identity.certificate_expires_at
        assert expiresAt is not None  # set with the certificate
        if self._clock() >= expiresAt:
            return "certificate_expired"
        return None

    def _isDue(self, row: OriginIdentityRecord) -> bool:
        """Whether the installed certificate is past the §4 midpoint."""
        issuedAt = row.certificate_issued_at
        expiresAt = row.certificate_expires_at
        assert issuedAt is not None and expiresAt is not None  # the schema's CHECK
        renewAt = issuedAt + self._config.renew_at_fraction * (expiresAt - issuedAt)
        return self._clock() >= renewAt


def _encode(value: bytes) -> str:
    """A Secret `data` value: the API server carries base64."""
    return base64.b64encode(value).decode("ascii")
