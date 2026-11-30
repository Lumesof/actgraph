"""Certification and renewal of an infrastructure principal's signing key.

One `FlowServerIdentityManager` runs per infrastructure principal
(`flow-server` or `image-puller`); the principal is a constructor argument, and
the custody row, idempotency key, renewal schedule and every log line are that
principal's. The text below says "Flow Server" for the first of them.

This implements §6 of
`//lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md` and the
Security Controller's half of identity design §10.4 `CertifyInfrastructureKey`.
Flow Server does not enroll itself: the Security Controller generates its key,
holds it under the same custody rules as its own (§5), has it certified with the
Security Controller's *own* operational credential, renews the resulting 72-hour
certificate at the ~36-hour midpoint, and mints Flow Server access tokens
locally.

The shape mirrors `renewal.py` deliberately -- same due-window fraction, same
outcome enum discipline, same run loop -- but four properties are specific to
this module and are the reason it exists rather than a branch inside `Renewer`:

- **The credential is not the identity being certified.** Renewal authenticates
  as the identity it replaces; certification authenticates as the Security
  Controller and asks for a certificate over *another* principal's key. Minting
  the certify token with the Flow Server key would present a subject the
  Security Controller's certificate does not certify, and the frontend rejects
  it (identity design §10.5: the principal constraint is `security-controller@C`).
- **Persist before the network call.** A freshly generated Flow Server key is
  committed with `async_upsertInfrastructureKey` before any request leaves the
  process. A crash between the two leaves a key with no certificate, and the
  next attempt certifies that same key rather than generating a second one that
  nothing has certified.
- **Verify before storing.** A returned certificate goes through
  `delegationCertificateRefusal` before it reaches the store: it must be the
  delegation leaf profile of identity design §4.1 *and* certify the persisted
  key it was asked for -- at a renewal, the pending key. A key mismatch raises `FlowServerIntegrityError`; a profile
  violation blocks with `reason="certificate_profile"`, because this loop
  re-certifies the same key under the same idempotency key and would be handed
  the same unusable bytes on every attempt. Either way the row is left
  untouched, so the previous certificate -- if there is one -- keeps working.
- **Every renewal certifies a fresh key.** SIM certifies a key exactly once
  (identity design §10.8), so renewal generates a key, persists it, its wrap
  scheme and its CSR in the row's pending key slot before the call, and on
  success swaps key and certificate in one write that clears the slot and
  discards the old private key (design §6, "Fresh-key renewal"). A filled slot
  -- a crash before the call, a retry -- is reused, never overwritten. The
  live key and certificate keep minting until the swap. Recovery:
  `AlreadyCertifiedDifferentCsr` (or `KeyAlreadyCertified`) means the backend
  will not certify these bytes, so the key -- the pending slot at a renewal,
  the row's key at a first certification -- is regenerated once and certified
  again in the same tick (design §6).
- **A degraded Flow Server certification never takes the cluster out of
  service.** The Security Controller's own identity is what readiness reports
  (design §3), and it is untouched by anything the certify route answers. A
  rejection nothing here can argue with is recorded, logged once, and then
  polled quietly: `CERTIFICATION_BLOCKED` stops the SIM calls and the minting,
  not the loop.

Nothing here logs key material, wrapped bytes, CSR bytes, or a minted token.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Awaitable, Callable, Optional
import hashlib
import uuid

from lumecode.base.python.logging import lumesof_logging
from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    CertifyInfrastructureKeyRequest,
    KeyAlreadyCertified,
    NotEnrolled,
    SimApi,
    TransientSimApiError,
    Unauthorized,
)
from lumecode.actgraph.security_controller.custody.keys import (
    KeyWrapper,
    buildCsr,
    CERTIFICATE_KEY_MISMATCH_REASON,
    delegationCertificateRefusal,
    generateOperationalKey,
    securityControllerPrincipal,
    unwrapInPass,
    unwrapRecord,
)
from lumecode.actgraph.security_controller.custody.store import (
    IdentityMissing,
    IdentityRecord,
    InfrastructureRecord,
    PendingKeyReplaced,
    SecurityStore,
)
from lumecode.actgraph.security_controller.health_report import (
    MintedAccessToken,
    TokenMinter,
)

FLOW_SERVER_CERTIFIED_EVENT = "lumesof.security_controller.flow_server_certified"
FLOW_SERVER_PENDING_KEY_MOVED_EVENT = (
    "lumesof.security_controller.flow_server_pending_key_moved"
)
FLOW_SERVER_RETRY_EVENT = "lumesof.security_controller.flow_server_certify_retry"
FLOW_SERVER_NOT_ENROLLED_EVENT = "lumesof.security_controller.flow_server_not_enrolled"
FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT = (
    "lumesof.security_controller.flow_server_certification_blocked"
)
FLOW_SERVER_KEY_REGENERATED_EVENT = (
    "lumesof.security_controller.flow_server_key_regenerated"
)
FLOW_SERVER_PENDING_KEY_EVENT = (
    "lumesof.security_controller.flow_server_pending_key_stored"
)

#: `unwrapInPass` sites in this module: the key being certified, and the
#: Security Controller key the request is signed with. Two rows, two tables,
#: two principals -- and either can be the unreadable one.
_INFRASTRUCTURE_KEY_SITE = "infrastructure_key"
#: The pending key slot of a renewal, read under its own `pending_wrap_scheme`.
_PENDING_KEY_SITE = "infrastructure_pending_key"
_CONTROLLER_KEY_SITE = "security_controller_key"

#: Identity design §4: an access token is short-lived and re-minted on demand.
#: The certify call mints a fresh one per attempt for the same reason
#: `renewal.py` does -- a retry loop can outlive a token.
OPERATIONAL_TOKEN_LIFETIME = timedelta(hours=1)

#: Identity design §7: a Flow Server access token is a normal service access
#: token. One hour matches every other token this component mints.
FLOW_SERVER_TOKEN_LIFETIME = timedelta(hours=1)

structuredLogger = lumesof_logging.getLogger(__name__)


class FlowServerIntegrityError(Exception):
    """Certification returned a certificate for a key we do not hold.

    Terminal for this attempt and never retried automatically: the certificate
    is not stored and the infrastructure row is untouched, so the certificate
    already on file -- if there is one -- keeps working for the rest of its
    life. Retrying inside the same generation does not help and the loop does
    not try: the bad request reached the frontend under this generation's
    idempotency key, and a correctly idempotent frontend replays the
    certificate it issued for it. Recovery is the next generation or a human.
    Either the backend is faulty or the response was substituted, and both need
    one.
    """


class ImagePullerNotCertified(ValueError):
    """`async_mintAccessToken` found the key but no delegation certificate yet.

    Certification has not completed for this manager's principal, so no token
    can be minted. Raised for every principal; named for the caller that tells
    it apart from other mint failures, the pull-credential composer
    (`workload/pull_credential.py`), which reports it as "not yet certified"
    rather than as a failure. A `ValueError` so callers catching the bare
    `ValueError` this used to be still catch it.
    """


@dataclass(frozen=True)
class FlowServerIdentityConfig:
    """Everything Flow Server certification needs that is not a collaborator."""

    renew_at_fraction: float = 0.5  # of (expires_at - issued_at)
    poll_interval_seconds: float = 300.0
    initial_backoff_seconds: float = 5.0
    max_backoff_seconds: float = 600.0


class InfrastructureOutcome(Enum):
    """How one `FlowServerIdentityManager.async_ensureCertified` attempt ended."""

    CERTIFIED = "certified"
    RENEWED = "renewed"
    NOT_DUE = "not_due"
    RETRY_LATER = "retry_later"
    #: The Security Controller's own identity cannot authenticate the certify
    #: call. Terminal for the loop, because `renewal.py` owns that state.
    NOT_ENROLLED = "not_enrolled"
    #: The Service Identity Manager will not certify this Flow Server key
    #: again. Polling continues, but the block returns before any certify call
    #: is made and no token is minted, so a repaired backend is noticed only
    #: after a process restart -- the documented cost of blocking here.
    CERTIFICATION_BLOCKED = "certification_blocked"


def infrastructureIdempotencyKey(
    *,
    csr_der: bytes,
    previous_certificate_expires_at: Optional[datetime],
    refusal_bucket: Optional[int] = None,
) -> str:
    """The `idempotency_key` for one certification *generation*.

    This is the Security Controller's answer to identity design §17 item 5 for
    infrastructure keys, and it is not `sha256(csr_der)`. It was introduced
    when renewal re-certified the same key, whose Ed25519 CSR is byte-identical
    every time, so a bare CSR hash would have named one generation forever.
    Every renewal now certifies a fresh key (design §6), whose CSR differs; the
    generation stays in the key so every retry of one renewal sends the same
    pending CSR under the same key and is deduplicated.

    Mixing in the expiry of the certificate being replaced makes the key change
    exactly when a new certificate is wanted and stay fixed otherwise: every
    retry inside one renewal generation sends the same key and is deduplicated,
    and the next generation asks for something new. `"initial"` stands in for
    the first certification, where there is no previous expiry.

    A generation the frontend answered with an unusable certificate is not
    re-asked under the same key, because a correctly idempotent frontend replays
    it; `refusal_bucket` moves the identity to a fresh key once the Security
    Controller decides to ask again. The bucket is a wall-clock bucket of the
    moment of the ask, not a count of refusals, so two processes asking in
    different hours ask different keys and a restarted process does not walk
    back over keys the frontend has already answered. The default of `None`
    leaves every key byte-identical to what it was before the bucket existed.
    """
    if previous_certificate_expires_at is None:
        generation = b"initial"
    else:
        generation = (
            previous_certificate_expires_at.astimezone(timezone.utc)
            .isoformat()
            .encode("utf-8")
        )
    if refusal_bucket is not None:
        generation = generation + b"#refused-" + str(refusal_bucket).encode()
    return hashlib.sha256(csr_der + b"\n" + generation).hexdigest()


class FlowServerIdentityManager:
    """Keeps one infrastructure principal's delegation certificate current.

    The principal is an infrastructure principal (`flow-server` or
    `image-puller`), passed whole as `principal`; one manager runs per
    principal against the same store, and none shares state with another.
    """

    def __init__(
        self,
        *,
        config: FlowServerIdentityConfig,
        store: SecurityStore,
        wrapper: KeyWrapper,
        sim_api: SimApi,
        minter: TokenMinter,
        cluster_id: uuid.UUID,
        principal: str,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]],
        services_audience: str,
        ordinary_audience: str,
    ) -> None:
        """`services_audience` is the `aud` of the Security Controller's
        `CertifyInfrastructureKey` bearer, a cluster route (SIM design §5, §8;
        unified design §4.4).
        It is not the certified principal's token audience: that is
        `ordinary_audience`, the environment's `LUMESOF_ORDINARY_AUDIENCE`,
        which `async_mintAccessToken` mints for when asked for no other.

        `principal` is the full principal string whose key this manager
        certifies, e.g. `flowServerPrincipal(cluster_id)`.
        """
        if not services_audience:
            raise ValueError("services_audience must be provided")
        if not ordinary_audience:
            raise ValueError("ordinary_audience must be provided")
        if not principal:
            raise ValueError("principal must be provided")
        self._config = config
        self._store = store
        self._wrapper = wrapper
        self._simApi = sim_api
        self._minter = minter
        self._clusterId = cluster_id
        self._principal = principal
        self._clock = clock
        self._sleep = sleep
        self._servicesAudience = services_audience
        self._ordinaryAudience = ordinary_audience
        #: Set once, by the first answer that makes further certification of
        #: this key pointless. Its presence is what removes the SIM call and
        #: the minting from every later tick. It is never cleared: nothing this
        #: process can do un-commits the Service Identity Manager's decision.
        self._blockedReason: Optional[str] = None
        #: The `(site, principal)` pairs `unwrapInPass` has already reported.
        #: `_blockedReason` short-circuits every later tick before it reaches
        #: either read, so this set is belt to that brace; it is passed anyway
        #: so the damping rule lives in one place for every pass in the
        #: component.
        self._unwrapDamper: set[tuple[str, str]] = set()

    async def async_ensureCertified(self) -> InfrastructureOutcome:
        """Certify or renew the Flow Server key, and report what happened.

        Idempotent and safe to call on any schedule: before the midpoint it
        reads the row and returns, and after a crash it resumes from whatever
        the previous attempt made durable.

        Two dead ends are distinguished, and the difference is which identity
        is broken:

        - `NOT_ENROLLED` is about the *Security Controller's own* identity --
          no row, no certificate, or an expired one. It ends the loop, because
          this module does not own that state: `renewal.py` does, and it is
          renewal that drops readiness to NOT_SERVING when the certificate
          expires (design §4). The other two shapes are design-violating rather
          than operational -- `security_controller_main.py` starts this loop
          only after enrollment reported health -- so there is nothing here to
          poll for.
        - `CERTIFICATION_BLOCKED` is about the *Flow Server* key, and it does
          not end the loop and does not touch readiness. The cluster is working
          and its Security Controller can still authenticate; what has stopped
          is one piece of per-loop upkeep, which surfaces through Flow Server's
          health aggregation (design §11) rather than by taking the cluster out
          of service. Polling continues at `poll_interval_seconds` so that the
          Security Controller identity check at the top of each tick keeps
          running; a repaired backend is noticed only after a process restart.
        """
        clusterId = self._clusterId
        principal = self._principal

        identity = await self._store.async_loadIdentity(cluster_id=clusterId)
        unusable = self._unusableIdentityReason(identity)
        if identity is None or unusable is not None:
            # The Security Controller's own certificate is the credential this
            # call needs; without a usable one there is nothing to authenticate
            # with and no amount of retrying changes that. An expired
            # certificate belongs here rather than in a retry path: minting
            # with it raises rather than producing a token, and `renewal.py`
            # has already declared that state unrecoverable without
            # reprovisioning (design §4).
            structuredLogger.error(
                f"the Security Controller cannot certify the infrastructure key "
                f"for {principal} without a usable operational certificate of "
                f"its own",
                event=FLOW_SERVER_NOT_ENROLLED_EVENT,
                attrs={
                    "cluster_id": str(clusterId),
                    "principal": principal,
                    "reason": unusable,
                },
            )
            return InfrastructureOutcome.NOT_ENROLLED

        if self._blockedReason is not None:
            # Returns before any call: no `CertifyWorkloadKey`, no mint, no key
            # read, no row read. Deliberately after the Security Controller
            # identity check above, though -- a blocked tick exists only so the
            # loop is still running, and still watching that identity's own
            # expiry. The reason was logged when it was set; repeating it every
            # poll interval would bury it.
            return InfrastructureOutcome.CERTIFICATION_BLOCKED

        record = await self._async_loadOrCreateKey(principal=principal)
        previousCertificate = record.certificate_der
        if previousCertificate is not None and not self._isDue(record):
            return InfrastructureOutcome.NOT_DUE
        # A renewal certifies a fresh key through the pending slot (design §6,
        # "Fresh-key renewal"); a first certification certifies the row's key.
        renewing = previousCertificate is not None

        # At most two passes, and only ever two: the second is the regenerated
        # key after a conflict, and a conflict on *that* is a backend nobody
        # here can reconcile with.
        regenerated = False
        while True:
            # Blocked, not raised. Raising escapes into the supervisor, which
            # restarts the loop, which reaches this same row and raises again
            # -- forever, at whatever the backoff is, with an ERROR every time.
            # Nothing about a restart can change the answer: the row is wrapped
            # under a scheme this binary does not implement, and only a re-wrap
            # migration or the peer binary that does implement it can move it.
            #
            # Blocking keeps the loop alive so the Security Controller's own
            # identity is still checked each tick, logs the two scheme names
            # once, and leaves the Flow Server certificate already on file
            # working until it expires -- which is the window an operator has
            # to act in, and is named in the log.
            flowServerKey = unwrapInPass(
                self._wrapper,
                wrapped_private_key=record.wrapped_private_key,
                wrap_scheme=record.wrap_scheme,
                site=_INFRASTRUCTURE_KEY_SITE,
                principal=principal,
                damper=self._unwrapDamper,
                on_blocked=lambda error: self._block(
                    reason="wrap_scheme_mismatch",
                    message=(
                        f"the infrastructure key for {principal} is "
                        f"wrapped under scheme {error.found!r}, but this "
                        f"Security Controller wraps under {error.expected!r}; "
                        f"it cannot be certified or renewed until a re-wrap "
                        f"migration runs"
                    ),
                    expires_at=record.certificate_expires_at,
                ),
            )
            if flowServerKey is None:
                return InfrastructureOutcome.CERTIFICATION_BLOCKED
            if renewing:
                # The live row is readable (checked just above): a binary that
                # cannot read it is beside a peer that wrote it, and must stop
                # rather than commit the cluster to a key that peer cannot use.
                # The certified key is the pending one, read under its own
                # scheme; a slot this binary cannot read blocks the same way
                # and is never regenerated (design §5).
                record = await self._async_ensurePendingKey(
                    principal=principal, record=record
                )
                assert record.pending_wrapped_private_key is not None
                assert record.pending_wrap_scheme is not None
                assert record.pending_csr_der is not None
                pendingRecord = record
                certifiedKey = unwrapInPass(
                    self._wrapper,
                    wrapped_private_key=pendingRecord.pending_wrapped_private_key,
                    wrap_scheme=pendingRecord.pending_wrap_scheme,
                    site=_PENDING_KEY_SITE,
                    principal=principal,
                    damper=self._unwrapDamper,
                    on_blocked=lambda error: self._block(
                        reason="pending_wrap_scheme_mismatch",
                        message=(
                            f"the pending infrastructure key for {principal} is "
                            f"wrapped under scheme {error.found!r}, but this "
                            f"Security Controller wraps under {error.expected!r}; "
                            f"it cannot be certified or swapped in until a "
                            f"re-wrap migration runs"
                        ),
                        expires_at=pendingRecord.certificate_expires_at,
                    ),
                )
                if certifiedKey is None:
                    return InfrastructureOutcome.CERTIFICATION_BLOCKED
                csrDer = pendingRecord.pending_csr_der
            else:
                certifiedKey = flowServerKey
                csrDer = buildCsr(
                    private_key=flowServerKey, subject_principal=principal
                )
            idempotencyKey = infrastructureIdempotencyKey(
                csr_der=csrDer,
                previous_certificate_expires_at=record.certificate_expires_at,
            )

            # The Security Controller's credential, never the Flow Server's:
            # the frontend authorizes this operation on the caller being
            # `security-controller@C` (identity design §10.5). Read through the
            # same helper as the key above, and for the same reason: the two
            # rows live in different tables and either can be the one this
            # binary cannot unwrap. Unreadable, it blocks rather than escaping
            # `mintAccessToken` into the supervisor.
            controllerPrincipal = securityControllerPrincipal(clusterId)
            controllerKey = unwrapInPass(
                self._wrapper,
                wrapped_private_key=identity.wrapped_private_key,
                wrap_scheme=identity.wrap_scheme,
                site=_CONTROLLER_KEY_SITE,
                principal=controllerPrincipal,
                damper=self._unwrapDamper,
                on_blocked=lambda error: self._block(
                    reason="identity_wrap_scheme_mismatch",
                    message=(
                        f"the operational key for cluster {clusterId} is "
                        f"wrapped under scheme {error.found!r}, but this "
                        f"Security Controller wraps under {error.expected!r}; "
                        f"it cannot sign a request to certify the infrastructure "
                        f"key for {principal} until a re-wrap migration runs"
                    ),
                    expires_at=record.certificate_expires_at,
                ),
            )
            if controllerKey is None:
                return InfrastructureOutcome.CERTIFICATION_BLOCKED
            minted = self._minter.mintAccessToken(
                private_key=controllerKey,
                certificate_der=identity.certificate_der,
                subject=securityControllerPrincipal(clusterId),
                # The `services` audience, a cluster route (SIM design §5, §8).
                audience=self._servicesAudience,
                lifetime=OPERATIONAL_TOKEN_LIFETIME,
            )
            try:
                issued = await self._simApi.async_certifyInfrastructureKey(
                    bearer_token=minted.token,
                    request=CertifyInfrastructureKeyRequest(
                        target_principal=principal,
                        csr_der=csrDer,
                        idempotency_key=idempotencyKey,
                    ),
                )
            except (TransientSimApiError, Unauthorized) as error:
                # Either the current Flow Server certificate has ~36 hours left
                # or there is none yet and nothing is depending on one; both
                # make this a retry rather than a failure.
                structuredLogger.info(
                    f"certifying the infrastructure key for {principal} failed; "
                    f"retrying",
                    event=FLOW_SERVER_RETRY_EVENT,
                    attrs={
                        "cluster_id": str(clusterId),
                        "principal": principal,
                        "reason": type(error).__name__,
                    },
                )
                return InfrastructureOutcome.RETRY_LATER
            except NotEnrolled:
                # The Service Identity Manager has no record of a cluster whose
                # operational certificate it issued and whose token it just
                # accepted. Nothing here can reconcile that, and retrying is
                # pure noise -- but the cluster is still working, so it is
                # blocked rather than terminal.
                return self._block(
                    reason="not_enrolled",
                    message=(
                        f"the Service Identity Manager reports this cluster is not "
                        f"enrolled, so the infrastructure key for {principal} "
                        f"cannot be certified; the cluster keeps serving with the "
                        f"identity it holds"
                    ),
                    expires_at=record.certificate_expires_at,
                )
            except (AlreadyCertifiedDifferentCsr, KeyAlreadyCertified) as error:
                # The backend will never certify these bytes for us: it
                # committed this idempotency generation to a key this cluster
                # does not hold, or it has certified this key before and
                # certifies a key only once. Unlike enrollment, the key is not
                # a permanent commitment of a cluster UUID: a new key gives a
                # new CSR, and a new CSR gives a new generation (see
                # `infrastructureIdempotencyKey`). So recover once, in this
                # same tick, rather than retrying bytes that are dead.
                reason = (
                    "certified_different_csr"
                    if isinstance(error, AlreadyCertifiedDifferentCsr)
                    else "key_already_certified"
                )
                if regenerated:
                    return self._block(
                        reason=reason,
                        message=(
                            f"the Service Identity Manager refused the regenerated "
                            f"infrastructure key for {principal} as well "
                            f"({reason}); certification is blocked until the "
                            f"backend state is repaired"
                        ),
                        expires_at=record.certificate_expires_at,
                    )
                if renewing:
                    # Only the pending slot is regenerated: the live key and
                    # certificate stay untouched, and keep minting, until a
                    # successful swap (design §6).
                    try:
                        record = await self._async_regeneratePendingKey(
                            principal=principal, previous=record, reason=reason
                        )
                    except PendingKeyReplaced:
                        return self._pendingKeyMoved(principal=principal)
                else:
                    record = await self._async_regenerateKey(
                        principal=principal, previous=record, reason=reason
                    )
                    # The regenerating upsert cleared the certificate columns,
                    # so the row now holds a key with no certificate: this
                    # tick, if it succeeds, is a first certification.
                    previousCertificate = None
                regenerated = True
                continue
            break

        refusal = delegationCertificateRefusal(
            certificate_der=issued.certificate_der, private_key=certifiedKey
        )
        if refusal == CERTIFICATE_KEY_MISMATCH_REASON:
            raise FlowServerIntegrityError(
                f"the certificate returned for {principal} does not certify the "
                f"persisted {'pending ' if renewing else ''}infrastructure key"
            )
        if refusal is not None:
            # Blocked rather than retried, and that is the difference from
            # renewal: within one generation this loop asks for the *same* key
            # with the same CSR and the same idempotency key -- the pending
            # slot is kept -- so the Service Identity Manager replays the
            # certificate it already issued and every further attempt gets the
            # same unusable bytes back. Polling continues but
            # the block returns before any call, so a backend that starts
            # meeting SIM design §8 is noticed only after a process restart --
            # the documented cost of blocking here, and what this PR's own test
            # asserts by counting no further certify calls. Nothing is stored
            # and no token is minted from it.
            return self._block(
                reason="certificate_profile",
                message=(
                    f"the Service Identity Manager returned a certificate for "
                    f"{principal} that is not a usable delegation leaf "
                    f"({refusal}); identity design 4.1 requires a critical "
                    f"BasicConstraints(ca=false) and a critical KeyUsage "
                    f"asserting digitalSignature alone, and SIM design §8 "
                    f"obliges the Service Identity Manager to issue it. Nothing "
                    f"was stored"
                ),
                expires_at=record.certificate_expires_at,
            )

        if renewing:
            # One write: the pending key becomes the live key under its own
            # scheme, the certificate is stored, the slot is cleared and the
            # old private key is gone. Tokens minted under the old key carry
            # their certificate and stay verifiable until they expire.
            try:
                await self._store.async_promoteInfrastructurePendingKey(
                    principal=principal,
                    csr_der=csrDer,
                    certificate_der=issued.certificate_der,
                    issued_at=issued.issued_at,
                    expires_at=issued.expires_at,
                )
            except PendingKeyReplaced:
                # A peer moved the slot while this certificate was in flight;
                # it certifies a key the row no longer holds, so it is dropped
                # and the next tick certifies whatever slot is there now.
                return self._pendingKeyMoved(principal=principal)
        else:
            await self._store.async_storeInfrastructureCertificate(
                principal=principal,
                certificate_der=issued.certificate_der,
                issued_at=issued.issued_at,
                expires_at=issued.expires_at,
            )
        outcome = (
            InfrastructureOutcome.CERTIFIED
            if previousCertificate is None
            else InfrastructureOutcome.RENEWED
        )
        structuredLogger.info(
            f"the Security Controller certified the infrastructure key for "
            f"{principal}",
            event=FLOW_SERVER_CERTIFIED_EVENT,
            attrs={
                "cluster_id": str(clusterId),
                "principal": principal,
                "outcome": outcome.value,
                "certificate_expires_at": issued.expires_at.isoformat(),
            },
        )
        return outcome

    async def async_runForever(self) -> None:
        """Poll until the Security Controller's own identity is gone, then stop.

        Only `NOT_ENROLLED` ends the loop, and it means the credential this
        module borrows is unusable; `renewal.py` owns that state and readiness
        with it. `CERTIFICATION_BLOCKED` does not end the loop -- it polls on at
        `poll_interval_seconds` with the SIM call and the minting removed, so
        that the Security Controller identity check at the top of each tick
        keeps running; a repaired backend is noticed only after a process
        restart.

        Identical policy to `Renewer.async_runForever`, and for the same reason:
        the process stays alive on a terminal outcome so an operator sees a
        Security Controller that is up rather than a pod restarting forever.
        """
        backoffSeconds = self._config.initial_backoff_seconds
        while True:
            outcome = await self.async_ensureCertified()
            if outcome is InfrastructureOutcome.NOT_ENROLLED:
                return
            if outcome is InfrastructureOutcome.RETRY_LATER:
                await self._sleep(backoffSeconds)
                backoffSeconds = min(
                    backoffSeconds * 2.0, self._config.max_backoff_seconds
                )
                continue
            backoffSeconds = self._config.initial_backoff_seconds
            await self._sleep(self._config.poll_interval_seconds)

    async def async_mintFlowServerAccessToken(
        self,
        *,
        audience: str | None = None,
        lifetime: timedelta = FLOW_SERVER_TOKEN_LIFETIME,
    ) -> MintedAccessToken:
        """The name Flow Server's callers already use for `async_mintAccessToken`."""
        return await self.async_mintAccessToken(audience=audience, lifetime=lifetime)

    async def async_mintAccessToken(
        self,
        *,
        audience: str | None = None,
        lifetime: timedelta = FLOW_SERVER_TOKEN_LIFETIME,
    ) -> MintedAccessToken:
        """Mint an access token as this manager's principal, for `audience`,
        or the environment's ordinary audience when it is None.

        This is the local minting §6 describes. It is a coroutine because the
        key and certificate live in the Security database and are read on
        demand: caching them in the manager would hand out tokens under a
        certificate a later certification had already replaced.

        How Flow Server *obtains* this token from the Security Controller is
        part of the workload-facing interface and is out of scope (design §10);
        this method is the seam that interface will call.
        """
        principal = self._principal
        record = await self._store.async_loadInfrastructureIdentity(
            principal=principal
        )
        if record is None:
            raise IdentityMissing(
                f"no infrastructure key is held for {principal}; certification "
                f"has not run"
            )
        if record.certificate_der is None:
            raise ImagePullerNotCertified(
                f"{principal} holds no delegation certificate; a token cannot be "
                f"minted before certification completes"
            )
        return self._minter.mintAccessToken(
            private_key=unwrapRecord(
                self._wrapper,
                wrapped_private_key=record.wrapped_private_key,
                wrap_scheme=record.wrap_scheme,
            ),
            certificate_der=record.certificate_der,
            subject=principal,
            audience=self._ordinaryAudience if audience is None else audience,
            lifetime=lifetime,
        )

    # ----------------------------------------------------------------- private

    def _block(
        self, *, reason: str, message: str, expires_at: Optional[datetime]
    ) -> InfrastructureOutcome:
        """Record why this key can never be certified again, and say so once.

        The ERROR is emitted here rather than on every blocked tick, so the log
        carries one entry an operator can act on instead of one per poll. The
        expiry it names is the Flow Server certificate still on file, if any:
        that is how long Flow Server keeps working while nobody looks.
        """
        self._blockedReason = reason
        structuredLogger.error(
            message,
            event=FLOW_SERVER_CERTIFICATION_BLOCKED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": self._principal,
                "reason": reason,
                "flow_server_certificate_expires_at": (
                    None if expires_at is None else expires_at.isoformat()
                ),
            },
        )
        return InfrastructureOutcome.CERTIFICATION_BLOCKED

    def _pendingKeyMoved(self, *, principal: str) -> InfrastructureOutcome:
        """The slot changed under this tick: say so, and try again next tick.

        A WARNING, not an ERROR: it is a peer racing this process over one
        row, which the next tick resolves on its own. `RETRY_LATER` rather than
        a block, because nothing about the backend is wrong.
        """
        structuredLogger.warning(
            f"the pending key slot for {principal} changed while it was being "
            f"certified; nothing was swapped, and the next tick certifies the "
            f"slot as it is then",
            event=FLOW_SERVER_PENDING_KEY_MOVED_EVENT,
            attrs={"cluster_id": str(self._clusterId), "principal": principal},
        )
        return InfrastructureOutcome.RETRY_LATER

    async def _async_ensurePendingKey(
        self, *, principal: str, record: InfrastructureRecord
    ) -> InfrastructureRecord:
        """The renewal's fresh key and CSR, made durable before any network call.

        A filled slot is reused as it is: it is a renewal already in flight --
        a crash before the call, a retry, a blocked tick -- and certifying it
        rather than a second key is what keeps the generation's idempotency
        key naming one request. An empty slot is filled with a key generated
        here, wrapped under this binary's scheme, and its CSR.
        """
        if record.pending_csr_der is not None:
            return record
        privateKey = generateOperationalKey()
        await self._store.async_fillInfrastructurePendingKey(
            principal=principal,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            csr_der=buildCsr(private_key=privateKey, subject_principal=principal),
        )
        structuredLogger.info(
            f"the Security Controller generated a fresh key to renew the "
            f"certificate of {principal}",
            event=FLOW_SERVER_PENDING_KEY_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "replaced_certificate_expires_at": (
                    None
                    if record.certificate_expires_at is None
                    else record.certificate_expires_at.isoformat()
                ),
            },
        )
        # Re-read rather than assumed: if a peer filled the slot first, its key
        # is the one to certify.
        reloaded = await self._store.async_loadInfrastructureIdentity(
            principal=principal
        )
        if reloaded is None or reloaded.pending_csr_der is None:
            raise IdentityMissing(
                f"no pending infrastructure key for {principal} immediately after "
                f"storing one"
            )
        return reloaded

    async def _async_regeneratePendingKey(
        self, *, principal: str, previous: InfrastructureRecord, reason: str
    ) -> InfrastructureRecord:
        """Replace the pending key after a refusal, once per generation.

        The live key and certificate are untouched: they keep minting until a
        renewal succeeds (design §6). Logged at ERROR for the reason
        `_async_regenerateKey` gives.
        """
        assert previous.pending_csr_der is not None  # a renewal's slot
        privateKey = generateOperationalKey()
        if not await self._store.async_replaceInfrastructurePendingKey(
            principal=principal,
            previous_csr_der=previous.pending_csr_der,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            csr_der=buildCsr(private_key=privateKey, subject_principal=principal),
        ):
            # The slot no longer carries the refused CSR: a peer moved it.
            raise PendingKeyReplaced(
                f"the pending key slot for {principal} moved before it could "
                f"be regenerated"
            )
        structuredLogger.error(
            f"the Service Identity Manager refused the pending key renewing "
            f"{principal}; regenerating the pending key and certifying it again, "
            f"while the current key and certificate stay in use",
            event=FLOW_SERVER_KEY_REGENERATED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "reason": reason,
                "current_certificate_expires_at": (
                    None
                    if previous.certificate_expires_at is None
                    else previous.certificate_expires_at.isoformat()
                ),
            },
        )
        record = await self._store.async_loadInfrastructureIdentity(
            principal=principal
        )
        if record is None or record.pending_csr_der is None:
            raise IdentityMissing(
                f"no pending infrastructure key for {principal} immediately after "
                f"regenerating it"
            )
        return record

    async def _async_regenerateKey(
        self, *, principal: str, previous: InfrastructureRecord, reason: str
    ) -> InfrastructureRecord:
        """Replace the Flow Server key after a refusal, once per generation.

        Two answers lead here at a first certification:
        `ALREADY_CERTIFIED_DIFFERENT_CSR` (`reason="certified_different_csr"`),
        where the backend
        committed this generation to a key this cluster does not hold, and
        `KEY_ALREADY_CERTIFIED` (`reason="key_already_certified"`), where SIM
        has certified this key before and certifies a key only once. Either
        way these bytes can never be certified for us, and a new key is a new
        CSR and a new generation.

        `async_upsertInfrastructureKey` clears the certificate columns with the
        key, because a certificate issued over the previous public key cannot be
        proved with the new one. Nothing therefore keeps the replaced
        certificate: the row is the only place it lived, so the log line below
        is the record that it existed and when it would have expired. That is
        deliberate -- a certificate whose key is gone is not history worth
        keeping in a table that only ever holds the current identity.

        Logged at ERROR rather than INFO: a well-behaved backend never answers
        `CertifyInfrastructureKey` with either refusal here, so reaching this is
        something a human should see even though the process recovers from it.
        """
        privateKey = generateOperationalKey()
        await self._store.async_upsertInfrastructureKey(
            principal=principal,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
        )
        refusal = (
            f"certified an infrastructure key for {principal} that this cluster "
            f"does not hold"
            if reason == "certified_different_csr"
            else f"has certified the infrastructure key for {principal} before "
            f"and certifies a key only once"
        )
        structuredLogger.error(
            f"the Service Identity Manager {refusal}; regenerating the key and "
            f"certifying it again",
            event=FLOW_SERVER_KEY_REGENERATED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "reason": reason,
                "replaced_certificate_expires_at": (
                    None
                    if previous.certificate_expires_at is None
                    else previous.certificate_expires_at.isoformat()
                ),
            },
        )
        record = await self._store.async_loadInfrastructureIdentity(
            principal=principal
        )
        if record is None:
            raise IdentityMissing(
                f"no infrastructure row for {principal} immediately after "
                f"regenerating its key"
            )
        return record

    def _unusableIdentityReason(
        self, identity: Optional[IdentityRecord]
    ) -> Optional[str]:
        """Why the Security Controller's own identity cannot authenticate, if so."""
        if identity is None:
            return "no_identity"
        if identity.certificate_der is None:
            return "no_certificate"
        expiresAt = identity.certificate_expires_at
        assert expiresAt is not None  # set with the certificate
        if self._clock() >= expiresAt:
            return "certificate_expired"
        return None

    def _isDue(self, record: InfrastructureRecord) -> bool:
        """Whether the midpoint of the current certificate's life has passed."""
        issuedAt = record.certificate_issued_at
        expiresAt = record.certificate_expires_at
        assert issuedAt is not None and expiresAt is not None  # set with the cert
        renewAt = issuedAt + self._config.renew_at_fraction * (expiresAt - issuedAt)
        return self._clock() >= renewAt

    async def _async_loadOrCreateKey(self, *, principal: str) -> InfrastructureRecord:
        """The Flow Server key to certify, made durable before any network call.

        Reuses an existing row rather than regenerating: the key is the identity
        Flow Server holds, and replacing it on every attempt would invalidate
        certificates already issued over it. Renewal does not replace it here
        either; it goes through the pending slot (`_async_ensurePendingKey`).
        """
        record = await self._store.async_loadInfrastructureIdentity(
            principal=principal
        )
        if record is not None:
            return record

        privateKey = generateOperationalKey()
        await self._store.async_upsertInfrastructureKey(
            principal=principal,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
        )
        record = await self._store.async_loadInfrastructureIdentity(
            principal=principal
        )
        if record is None:
            raise IdentityMissing(
                f"no infrastructure row for {principal} immediately after creating one"
            )
        return record
