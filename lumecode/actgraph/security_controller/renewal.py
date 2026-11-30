"""Renewal of the operational certificate at the midpoint of its lifetime.

This implements §4 of
`//lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md` and the
Security Controller's half of identity design §6.2 "Renewal carries no second
credential" and §10.4 `RotateSecurityController`.

The shape is deliberately the same as `enrollment.py`, and for the same
reasons, but one property is specific to renewal and is the reason the module
exists rather than a branch inside the enroller:

- **The credential is the identity being replaced.** There is no bootstrap
  token and no recovery credential; the rotation call is authenticated with a
  token minted from the *current* key and certificate. That is why renewal
  happens at the midpoint: it leaves roughly 36 hours of retry budget while the
  credential that authorizes the retry is still valid, and why an expired
  certificate is terminal rather than retryable — there is nothing left to
  authenticate with.
- **Persist before the network call, retry with the exact persisted CSR.** The
  replacement key and its CSR bytes are committed before the first rotation
  request. A crash between the two leaves a replacement row, and the next
  attempt sends those same bytes rather than a freshly generated CSR.
- **A corrupt replacement row is discarded, not replayed.** Renewal is not
  one-shot: nothing is committed to a replacement CSR until it is promoted, so
  a replacement whose key will not unwrap, or whose CSR is not a CSR for that
  key, is deleted and regenerated rather than retried forever. This is the
  lenient sibling of the enrollment carve-out in design §3, invariant 2, and it
  is bounded to one discard per renewal tick.
- **Verify before promoting, and promote only onto the row that asked.** A
  returned certificate is checked against the persisted replacement key before
  `async_promoteReplacement` swaps it in. A mismatch raises
  `RenewalIntegrityError` and leaves the replacement row alone, so the current
  identity keeps working and the same CSR stays replayable. The promotion
  itself names the replacement CSR the rotation was issued for, because the
  discard above can happen in a peer while this rotation is in flight: without
  that predicate the certificate for one key would be copied onto a row holding
  another. `ReplacementRowReplaced` means exactly that happened, and the
  response is dropped rather than promoted.
- **A key this binary cannot unwrap blocks the renewer, not the pod.** An
  identity row wrapped under a scheme this binary does not implement is the
  same class of dead end as the two backend refusals below, so it takes the
  same path: logged once, polling continues, expiry still observed.
- **A rejection renewal cannot argue with blocks the renewer, not the pod.**
  Three answers from the Service Identity Manager mean no future rotation can
  succeed: `NotEnrolled` (it has no record of this cluster),
  `AlreadyCertifiedDifferentCsr` (it committed a rotation whose key we no
  longer hold), and a certificate that is not the delegation leaf profile of
  identity design §4.1 (SIM does not meet SIM design §8, and nothing obliges
  it to issue anew for a CSR it has already answered). Retrying any of them is
  pure noise. But the current certificate is
  still valid and the process can still mint with it, so the renewer records
  the reason, logs it once, and keeps polling with the SIM calls and the
  minting removed -- the tick becomes an expiry check and nothing else. What
  ends the blocked state is expiry, which fires `EXPIRED_UNRECOVERABLE` on time
  and hands the caller its `on_unrecoverable`. Stopping the loop instead would
  be worse than useless: nothing would then observe the expiry, and readiness
  would stay SERVING on a cluster that had silently stopped being able to
  authenticate.

The single exception is a missing certificate. `no_certificate` means renewal
started before enrollment persisted one, which the binary's own ordering makes
impossible; there is no valid credential to keep serving with and no expiry to
wait for, so it fires `on_unrecoverable` immediately and stops the loop.

`on_unrecoverable` is how a caller reacts to an expired certificate without
this module knowing what health is: the binary passes the health service's
"not ready" transition. Nothing here logs key material, wrapped bytes, CSR
bytes, or a minted token.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Awaitable, Callable, Optional
import uuid

from lumecode.base.python.logging import lumesof_logging
from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    NotEnrolled,
    RotateSecurityControllerRequest,
    SimApi,
    TransientSimApiError,
    Unauthorized,
)
from lumecode.actgraph.security_controller.custody.keys import (
    CERTIFICATE_KEY_MISMATCH_REASON,
    KeyUnwrapError,
    KeyWrapper,
    WrapSchemeMismatchError,
    buildCsr,
    csrMatchesKey,
    delegationCertificateRefusal,
    generateOperationalKey,
    securityControllerPrincipal,
    unwrapInPass,
    unwrapRecord,
)
from lumecode.actgraph.security_controller.custody.store import (
    IdentityMissing,
    ReplacementAlreadyExists,
    ReplacementRecord,
    ReplacementRowReplaced,
    SecurityStore,
)
from lumecode.actgraph.security_controller.health_report import TokenMinter

RENEWED_EVENT = "lumesof.security_controller.renewed"
RENEWAL_RETRY_EVENT = "lumesof.security_controller.renewal_retry"
CERTIFICATE_EXPIRED_EVENT = "lumesof.security_controller.certificate_expired"
NOT_ENROLLED_EVENT = "lumesof.security_controller.renewal_not_enrolled"
RENEWAL_BLOCKED_EVENT = "lumesof.security_controller.renewal_blocked"
REPLACEMENT_DISCARDED_EVENT = "lumesof.security_controller.replacement_discarded"

#: `unwrapInPass` sites in this module. Both read a key belonging to the
#: Security Controller principal, so the principal alone would not tell an
#: operator which of the two rows -- the identity in service, or the
#: replacement being rotated to -- is the unreadable one.
_IDENTITY_KEY_SITE = "security_controller_identity_key"
_REPLACEMENT_KEY_SITE = "security_controller_replacement_key"
ROTATION_DROPPED_EVENT = "lumesof.security_controller.rotation_dropped"

#: Identity design §4: an access token is short-lived and re-minted on demand.
#: The rotation call mints a fresh one per attempt for the same reason
#: `health_report.py` does -- a retry loop can outlive a token.
OPERATIONAL_TOKEN_LIFETIME = timedelta(hours=1)

structuredLogger = lumesof_logging.getLogger(__name__)


class RenewalIntegrityError(Exception):
    """The rotation returned a certificate for a key we do not hold.

    Terminal for this attempt and never retried automatically: the certificate
    is not promoted, the identity row is untouched, and the replacement row is
    kept so an honest response can still complete the same rotation. Either the
    backend is faulty or the response was substituted, and both need a human.
    """


@dataclass(frozen=True)
class RenewalConfig:
    """Everything renewal needs that is not a collaborator."""

    renew_at_fraction: float = 0.5  # of (expires_at - issued_at)
    poll_interval_seconds: float = 300.0
    initial_backoff_seconds: float = 5.0
    max_backoff_seconds: float = 600.0


class RenewalOutcome(Enum):
    """How one `Renewer.async_renewOnce` attempt finished."""

    NOT_DUE = "not_due"
    RENEWED = "renewed"
    RETRY_LATER = "retry_later"
    #: Renewal started before enrollment persisted a certificate. Terminal for
    #: the loop, and the only outcome besides expiry that stops it.
    NOT_ENROLLED = "not_enrolled"
    #: The Service Identity Manager will not certify this cluster again, but the
    #: current certificate is still valid. Polling continues for the expiry
    #: check alone; no further rotation is attempted and no token is minted.
    RENEWAL_BLOCKED = "renewal_blocked"
    EXPIRED_UNRECOVERABLE = "expired_unrecoverable"


class Renewer:
    """Keeps the cluster's operational certificate ahead of its expiry."""

    def __init__(
        self,
        *,
        config: RenewalConfig,
        store: SecurityStore,
        wrapper: KeyWrapper,
        sim_api: SimApi,
        minter: TokenMinter,
        cluster_id: uuid.UUID,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]],
        services_audience: str,
        on_unrecoverable: Optional[Callable[[], Awaitable[None]]] = None,
    ) -> None:
        if not services_audience:
            raise ValueError("services_audience must be provided")
        self._config = config
        self._store = store
        self._wrapper = wrapper
        self._simApi = sim_api
        self._minter = minter
        self._clusterId = cluster_id
        self._clock = clock
        self._sleep = sleep
        self._onUnrecoverable = on_unrecoverable
        self._servicesAudience = services_audience
        #: The `(site, principal)` pairs `unwrapInPass` has already reported.
        #: Renewal reads two keys per tick -- the replacement it is rotating to
        #: and the identity it authenticates with -- and either can be a row
        #: this binary cannot unwrap. Both block, and `_blockedReason` below
        #: stops later ticks from reaching them again, so in practice this set
        #: is belt to that brace; it is passed anyway so the damping rule lives
        #: in one place for every pass in the component.
        self._unwrapDamper: set[tuple[str, str]] = set()
        #: Set once, by the first answer that makes further rotation pointless.
        #: Its presence is what removes the SIM call and the minting from every
        #: later tick, and it is never cleared: nothing this process can do
        #: un-commits the Service Identity Manager's decision.
        self._blockedReason: Optional[str] = None

    async def async_renewOnce(self) -> RenewalOutcome:
        """Renew if the midpoint has passed, and report what happened.

        Idempotent and safe to call on any schedule: before the midpoint it
        reads the identity row and returns, and after a crash it resumes from
        whatever the previous attempt made durable.
        """
        clusterId = self._clusterId
        identity = await self._store.async_loadIdentity(cluster_id=clusterId)
        if identity is None:
            raise IdentityMissing(
                f"cluster {clusterId} has no identity row to renew; renewal ran "
                f"before enrollment"
            )
        if identity.certificate_der is None:
            # Design-violating: the binary only starts renewal after enrollment
            # persisted a certificate. Unlike every other dead end here there is
            # no valid credential to keep serving with and no expiry to wait
            # for, so this is the one case that goes unrecoverable at once.
            structuredLogger.error(
                "Security Controller cannot renew: no operational certificate",
                event=NOT_ENROLLED_EVENT,
                attrs={"cluster_id": str(clusterId), "reason": "no_certificate"},
            )
            if self._onUnrecoverable is not None:
                await self._onUnrecoverable()
            return RenewalOutcome.NOT_ENROLLED

        issuedAt = identity.certificate_issued_at
        expiresAt = identity.certificate_expires_at
        assert issuedAt is not None and expiresAt is not None  # set with the cert
        now = self._clock()

        if now >= expiresAt:
            # §4: the credential renewal authenticates with is the certificate
            # itself, so there is nothing left to rotate with. Recovery is
            # reprovisioning by Cluster Manager.
            structuredLogger.error(
                "the Security Controller operational certificate has expired; "
                "renewal is no longer possible and the cluster must be reprovisioned",
                event=CERTIFICATE_EXPIRED_EVENT,
                attrs={
                    "cluster_id": str(clusterId),
                    "certificate_expires_at": expiresAt.isoformat(),
                },
            )
            if self._onUnrecoverable is not None:
                await self._onUnrecoverable()
            return RenewalOutcome.EXPIRED_UNRECOVERABLE

        if self._blockedReason is not None:
            # Deliberately after the expiry check above and before anything
            # that touches the network: a blocked tick exists only so expiry is
            # still observed on time. The reason was logged when it was set;
            # repeating it every poll interval would bury it.
            return RenewalOutcome.RENEWAL_BLOCKED

        renewAt = issuedAt + self._config.renew_at_fraction * (expiresAt - issuedAt)
        if now < renewAt:
            return RenewalOutcome.NOT_DUE

        replacement = await self._async_loadOrCreateReplacement()
        # `_replacementIsUsable` only screens a replacement this process
        # *loaded*; the row that comes back after `ReplacementAlreadyExists` is
        # a peer's, written between the load and the insert, and has never been
        # screened by anything. If that peer wraps under another scheme the
        # unwrap here used to escape into the supervisor, which restarts this
        # loop, which loses the same race and raises again. So the scheme is
        # compared before the bytes are touched and a mismatch blocks, exactly
        # as the identity key below does: the peer that wrote the row is the
        # one that can rotate with it, and this process keeps its tick alive as
        # an expiry check.
        replacementPrincipal = securityControllerPrincipal(clusterId)
        replacementKey = unwrapInPass(
            self._wrapper,
            wrapped_private_key=replacement.wrapped_private_key,
            wrap_scheme=replacement.wrap_scheme,
            site=_REPLACEMENT_KEY_SITE,
            principal=replacementPrincipal,
            damper=self._unwrapDamper,
            on_blocked=lambda error: self._block(
                reason="replacement_wrap_scheme_mismatch",
                message=(
                    f"the in-flight replacement key for cluster {clusterId} is "
                    f"wrapped under scheme {error.found!r}, but this Security "
                    f"Controller wraps under {error.expected!r}; it cannot "
                    f"rotate to a key it cannot read, and the peer that wrote "
                    f"the row is the process that can"
                ),
                expires_at=expiresAt,
            ),
        )
        if replacementKey is None:
            return RenewalOutcome.RENEWAL_BLOCKED

        # The current identity is the credential; there is no other. Blocked,
        # not raised, for the reason Flow Server certification gives on the
        # same failure: raising escapes into the supervisor, which restarts
        # this loop, which reads the same row and raises again -- forever, with
        # an ERROR every time. No restart changes the answer, because only a
        # re-wrap migration or the peer binary that implements the row's scheme
        # can move it.
        #
        # Blocking keeps the tick alive as an expiry check, which is the one
        # thing still worth doing: the certificate on file remains valid and
        # mintable by whoever *can* read the key, and when it expires this loop
        # is what reports `EXPIRED_UNRECOVERABLE` and drops readiness on time.
        identityKey = unwrapInPass(
            self._wrapper,
            wrapped_private_key=identity.wrapped_private_key,
            wrap_scheme=identity.wrap_scheme,
            site=_IDENTITY_KEY_SITE,
            principal=securityControllerPrincipal(clusterId),
            damper=self._unwrapDamper,
            on_blocked=lambda error: self._block(
                reason="wrap_scheme_mismatch",
                message=(
                    f"the operational key for cluster {clusterId} is wrapped "
                    f"under scheme {error.found!r}, but this Security "
                    f"Controller wraps under {error.expected!r}; it cannot be "
                    f"renewed until a re-wrap migration runs"
                ),
                expires_at=expiresAt,
            ),
        )
        if identityKey is None:
            return RenewalOutcome.RENEWAL_BLOCKED
        minted = self._minter.mintAccessToken(
            private_key=identityKey,
            certificate_der=identity.certificate_der,
            subject=securityControllerPrincipal(clusterId),
            # The `services` audience, not the ordinary audience nor the identity
            # audience: `sim.api` accepts nothing else on the cluster routes
            # (SIM design §5, §8; unified design §4.4).
            audience=self._servicesAudience,
            lifetime=OPERATIONAL_TOKEN_LIFETIME,
        )
        try:
            issued = await self._simApi.async_rotateSecurityController(
                bearer_token=minted.token,
                request=RotateSecurityControllerRequest(
                    cluster_id=clusterId, csr_der=replacement.csr_der
                ),
            )
        except (TransientSimApiError, Unauthorized) as error:
            # The current certificate is valid for up to ~36 more hours, and
            # that is the retry budget the midpoint exists to create.
            structuredLogger.info(
                "renewing the Security Controller certificate failed; retrying",
                event=RENEWAL_RETRY_EVENT,
                attrs={
                    "cluster_id": str(clusterId),
                    "reason": type(error).__name__,
                    "certificate_expires_at": expiresAt.isoformat(),
                },
            )
            return RenewalOutcome.RETRY_LATER
        except NotEnrolled:
            # The Service Identity Manager has no record of this cluster while
            # we hold a certificate it issued. Nothing here can reconcile that,
            # and the replacement row is left alone: it is evidence.
            return self._block(
                reason="not_enrolled",
                message=(
                    "the Service Identity Manager reports this cluster is not "
                    "enrolled, but it holds an operational certificate; renewal "
                    "is blocked until the certificate expires"
                ),
                expires_at=expiresAt,
            )
        except AlreadyCertifiedDifferentCsr:
            # `RotateSecurityController` does define this code (identity design
            # §10.4), and the discard-and-regenerate path above is how it is
            # reached: a rotation committed at the backend, its response lost,
            # and the replacement row then found corrupt and replaced. The key
            # the backend certified is gone, so waiting fixes nothing. The
            # replacement row is kept for diagnosis rather than deleted.
            return self._block(
                reason="rotation_conflict",
                message=(
                    "the Service Identity Manager has already certified a "
                    "different key for this rotation; the certified key is not "
                    "one this cluster holds, so renewal is blocked until the "
                    "certificate expires"
                ),
                expires_at=expiresAt,
            )

        refusal = delegationCertificateRefusal(
            certificate_der=issued.certificate_der, private_key=replacementKey
        )
        if refusal == CERTIFICATE_KEY_MISMATCH_REASON:
            raise RenewalIntegrityError(
                f"the certificate returned for cluster {clusterId} does not certify "
                f"the persisted replacement key"
            )
        if refusal is not None:
            # Blocked, exactly as `flow_server_identity.py` blocks on the same
            # answer, and for the same reason: the next tick would send the same
            # rotation and get the same bytes back.
            #
            # This used to retry, on the belief that a rotation is a fresh
            # certificate every time and so a repaired Service Identity Manager
            # would be noticed without an operator. It is not: identity design
            # specifies CSR replay for *enrollment*, and nothing obliges
            # `RotateSecurityController` to issue anew for a repeated CSR.
            # `FakeSimApi.rotate` does, but that is the fake being generous, not
            # a contract -- SIM design §8 says what SIM must issue, not
            # that it must reissue. Retrying on an unproven property costs one
            # rotate call and one mint per poll for as long as the fault lasts,
            # against a backend that is already misbehaving.
            #
            # Blocking keeps the tick: `_block` is checked *after* the expiry
            # check above, so the row is still polled every interval, expiry is
            # still observed on time, and the cluster still idles NOT_SERVING
            # rather than crash-looping. Nothing is promoted, so the column
            # health reporting and the token exchange read never holds a
            # certificate this cluster cannot mint with -- the failure this gate
            # exists for.
            return self._block(
                reason="certificate_profile",
                message=(
                    f"the Service Identity Manager returned a certificate for "
                    f"cluster {clusterId} that is not a usable delegation leaf "
                    f"({refusal}); identity design 4.1 requires a critical "
                    f"BasicConstraints(ca=false) and a critical KeyUsage "
                    f"asserting digitalSignature alone, and SIM design §8 "
                    f"obliges the Service Identity Manager to issue it. Nothing "
                    f"was promoted and renewal is blocked until the certificate "
                    f"expires"
                ),
                expires_at=expiresAt,
            )

        try:
            await self._store.async_promoteReplacement(
                cluster_id=clusterId,
                certificate_der=issued.certificate_der,
                issued_at=issued.issued_at,
                expires_at=issued.expires_at,
                csr_der=replacement.csr_der,
            )
        except ReplacementRowReplaced as error:
            # The replacement row this rotation was issued for was discarded
            # while the call was in flight -- a peer found it unusable, or this
            # process did on an overlapping tick -- and the store refused to
            # promote a certificate over the key the row no longer holds. The
            # response is dropped rather than forced: the current certificate
            # is untouched and still valid, and the next tick re-evaluates
            # whichever replacement is on the row then.
            structuredLogger.info(
                "dropping the rotation response: the replacement it was issued "
                "for is no longer the replacement in flight",
                event=ROTATION_DROPPED_EVENT,
                attrs={
                    "cluster_id": str(clusterId),
                    "reason": type(error).__name__,
                    "certificate_expires_at": expiresAt.isoformat(),
                },
            )
            return RenewalOutcome.RETRY_LATER
        structuredLogger.info(
            "the Security Controller renewed its operational certificate",
            event=RENEWED_EVENT,
            attrs={
                "cluster_id": str(clusterId),
                "certificate_expires_at": issued.expires_at.isoformat(),
            },
        )
        return RenewalOutcome.RENEWED

    async def async_runForever(self) -> None:
        """Poll until renewal is impossible, then stop polling.

        Only two outcomes end the loop: `EXPIRED_UNRECOVERABLE`, and the
        `NOT_ENROLLED` that means no certificate was ever persisted.
        `RENEWAL_BLOCKED` does not -- it polls on at `poll_interval_seconds`,
        which is what keeps the expiry check running on a renewer that can no
        longer renew.

        The loop returns rather than raises on the terminal outcomes. The
        process stays alive: the binary is waiting on its stop event, the
        health server keeps answering, and an operator can see a Security
        Controller that is up and NOT_SERVING. Crash-looping would replace that
        with a pod restarting forever and no readable state.
        """
        backoffSeconds = self._config.initial_backoff_seconds
        while True:
            outcome = await self.async_renewOnce()
            if outcome in (
                RenewalOutcome.EXPIRED_UNRECOVERABLE,
                RenewalOutcome.NOT_ENROLLED,
            ):
                return
            if outcome is RenewalOutcome.RETRY_LATER:
                await self._sleep(backoffSeconds)
                backoffSeconds = min(
                    backoffSeconds * 2.0, self._config.max_backoff_seconds
                )
                continue
            backoffSeconds = self._config.initial_backoff_seconds
            await self._sleep(self._config.poll_interval_seconds)

    # ----------------------------------------------------------------- private

    def _block(
        self, *, reason: str, message: str, expires_at: datetime
    ) -> RenewalOutcome:
        """Record why renewal can never succeed again, and say so once.

        The ERROR is emitted here rather than on every blocked tick, so the log
        carries one entry an operator can act on instead of one per poll. The
        expiry it names is the deadline the cluster now has.
        """
        self._blockedReason = reason
        structuredLogger.error(
            message,
            event=RENEWAL_BLOCKED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "reason": reason,
                "certificate_expires_at": expires_at.isoformat(),
            },
        )
        return RenewalOutcome.RENEWAL_BLOCKED

    async def _async_loadOrCreateReplacement(self) -> ReplacementRecord:
        """The replacement key and CSR to rotate to, made durable first.

        Reuses an existing row rather than regenerating: those bytes may
        already have reached the Service Identity Manager, and a rotation
        retried with different bytes is a different rotation.

        The one reason a row is not reused is that it is provably unusable --
        the key does not unwrap, or the CSR is not a CSR for that key. Those
        bytes cannot produce a rotation anyone will accept, so the row is
        deleted and a fresh replacement generated below, once per tick. The
        freshly created row is not re-checked: if the database is still
        corrupting it, the caller's `unwrap` raises and the tick fails loudly,
        which is the visible failure a persistently broken database deserves.
        """
        clusterId = self._clusterId
        replacement = await self._store.async_loadReplacement(cluster_id=clusterId)
        if replacement is not None:
            if self._replacementIsUsable(replacement):
                return replacement
            await self._store.async_deleteReplacement(cluster_id=clusterId)

        privateKey = generateOperationalKey()
        csrDer = buildCsr(
            private_key=privateKey,
            subject_principal=securityControllerPrincipal(clusterId),
        )
        try:
            await self._store.async_createReplacement(
                cluster_id=clusterId,
                wrapped_private_key=self._wrapper.wrap(privateKey),
                wrap_scheme=self._wrapper.scheme,
                csr_der=csrDer,
            )
        except ReplacementAlreadyExists:
            # Another attempt won the race; its bytes are the ones in flight.
            pass

        replacement = await self._store.async_loadReplacement(cluster_id=clusterId)
        if replacement is None:
            raise IdentityMissing(
                f"cluster {clusterId} has no replacement row immediately after "
                f"creating one"
            )
        return replacement

    def _replacementIsUsable(self, replacement: ReplacementRecord) -> bool:
        """Whether the persisted replacement can still be rotated to.

        A replacement wrapped under a scheme this binary does not implement is
        discarded on the same branch as a corrupt one: neither can be read
        here, and keeping bytes no rotation can use would block renewal on them
        forever.

        Discarding is not free, and the earlier claim that "nothing is
        committed until promotion" is not quite true -- the
        `AlreadyCertifiedDifferentCsr` handler below exists precisely for the
        case where it was. A rotation request can commit at the Service
        Identity Manager and lose its response, and the replacement row this
        method then discards is the only local record of the key that backend
        certified. What makes discarding safe anyway is that the alternative is
        no better and the outcome is bounded: the certified key is one this
        cluster cannot read, so replaying its CSR could not produce a usable
        identity either. The next rotation attempt is answered
        `AlreadyCertifiedDifferentCsr`, renewal blocks on that answer rather
        than retrying it, the current certificate keeps working, and expiry
        ends the blocked state with `EXPIRED_UNRECOVERABLE` on time. A cluster
        in that position needs reprovisioning, and the blocked path is what
        makes it say so instead of churning keys.

        The ERROR log names the cluster and the column that failed, and nothing
        else: no key material, no wrapped bytes, no CSR bytes. A scheme
        mismatch additionally names both schemes.
        """
        clusterId = self._clusterId
        try:
            privateKey = unwrapRecord(
                self._wrapper,
                wrapped_private_key=replacement.wrapped_private_key,
                wrap_scheme=replacement.wrap_scheme,
            )
        except WrapSchemeMismatchError as error:
            structuredLogger.error(
                "discarding the in-flight replacement: it is wrapped under a "
                "scheme this Security Controller does not implement, so no "
                "rotation with it can succeed",
                event=REPLACEMENT_DISCARDED_EVENT,
                attrs={
                    "cluster_id": str(clusterId),
                    "column": "wrap_scheme",
                    "found_wrap_scheme": error.found,
                    "expected_wrap_scheme": error.expected,
                },
            )
            return False
        except KeyUnwrapError as error:
            structuredLogger.error(
                "discarding the in-flight replacement: its wrapped key does not "
                "unwrap, so no rotation with it can succeed",
                event=REPLACEMENT_DISCARDED_EVENT,
                attrs={
                    "cluster_id": str(clusterId),
                    "column": "wrapped_private_key",
                    "reason": type(error).__name__,
                },
            )
            return False
        if not csrMatchesKey(
            csr_der=replacement.csr_der, private_key=privateKey
        ):
            structuredLogger.error(
                "discarding the in-flight replacement: its CSR is not a valid CSR "
                "for its own key, so no rotation with it can succeed",
                event=REPLACEMENT_DISCARDED_EVENT,
                attrs={"cluster_id": str(clusterId), "column": "csr_der"},
            )
            return False
        return True
