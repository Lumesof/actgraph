"""Issue and renew the delegation certificates of workload identities.

This is the "Issuance and renewal" half of Security Controller design §8.3, and
the cluster end of identity design §8 steps 4 to 6. It is the generalisation of
`flow_server_identity.py` the design asks for: the same credential rule, the
same persist-before-call ordering, the same verify-before-store check, and the
same generation-based idempotency key -- applied to every row of
`tab_workload_identities` rather than to one infrastructure principal.

Four properties are the reason this module exists rather than a second branch
inside `FlowServerIdentityManager`:

- **The credential is the Security Controller's, never the workload's.** A
  workload identity has no certificate to authenticate with the first time it
  is certified, and once it has one it still may not ask for its own
  certificate: identity design §10.6 authorizes `CertifyWorkloadKey` on the
  caller being `security-controller@C`. So every request here is minted under
  the Security Controller's own key and certificate, with
  `securityControllerPrincipal(cluster_id)` as the subject.
- **The first key is already durable.** `JobAdmitter` generates, wraps and
  commits an identity's key inside admission, before anything asks for a
  certificate over it (design §3 invariant 1, §8.3 step 4), and the first
  certification certifies that key. Every later certification -- a renewal,
  or a re-ask after a refused certificate -- certifies a *fresh* key, because
  SIM certifies a key exactly once (identity design §10.8): it is generated
  here, persisted with its CSR in the row's pending key slot before the call,
  and swapped in with its certificate in one write that clears the slot and
  discards the old private key (design §6, "Fresh-key renewal"). A filled
  slot is reused, never overwritten, so a crash before the call resumes with
  the same key.
- **Verify before storing.** A returned certificate goes through
  `delegationCertificateRefusal` before it reaches the store: it must be the
  delegation leaf profile of identity design §4.1 *and* certify the key it was
  asked for -- the identity's own key, or at a renewal its pending key. A key mismatch raises `WorkloadCertificationIntegrityError`; a
  profile violation is `SKIPPED_CERTIFICATE_PROFILE`, because that fault is the
  Service Identity Manager's and is the same for every principal, so failing
  the pass on it would cost the identities behind this one their renewal.
  Either way the row is left untouched and the certificate already on file --
  if any -- keeps working.
- **Renewal is gated on use, issuance is not.** The renewal pass asks the store
  for identities that are *referenced* and past their midpoint, which is design
  §8.3's decision that a certificate nobody is using is allowed to expire
  rather than be renewed forever. The issuance pass certifies rows that hold no
  certificate at all; an unreferenced one there is skipped explicitly, because
  a job that was admitted and released before its first certificate landed is
  on its way to removal and does not need one.

A consequence worth stating, because it is what the two store queries mean
together: an identity whose certificate **expired** while it was unreferenced is
not picked up by the issuance pass when a job re-admits it -- the row holds a
certificate, just a dead one. It is picked up by the *renewal* pass on the very
next tick, because re-admission clears `unreferenced_since` and a certificate
past its expiry is well past its midpoint. Design §8.3's five-minute cadence is
the whole of the gap, and §8.3 "Token exchange" already has pods retry across
it.

Every request names the row's pinned incarnation as `expected_identity_uuid`,
the first certification included (design §8.3, *Incarnation pinning*). A row
with no pin is pinned before its request is built: from its certificate's URI
SAN when it holds one, a row certified before pinning existed, and never by
resolving the live incarnation; otherwise -- a row an older Security Controller
admitted and nobody has certified -- through SIM's
`ResolveWorkloadIncarnations`. A refusal of the pinned incarnation itself,
deleted or replaced, ends the row (`INCARNATION_ENDED`); neither pass lists an
ended row again. Every other refusal keeps the answer it always had.

Nothing here logs key material, wrapped bytes, CSR bytes, or a minted token.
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
    CertifyWorkloadKeyRequest,
    KeyAlreadyCertified,
    NotEnrolled,
    SimApi,
    SimApiError,
    TransientSimApiError,
    Unauthorized,
    WorkloadIncarnationEnded,
)
from lumecode.actgraph.security_controller.custody.keys import (
    CERTIFICATE_KEY_MISMATCH_REASON,
    KeyWrapper,
    WrapSchemeMismatchError,
    buildCsr,
    delegationCertificateRefusal,
    generateOperationalKey,
    securityControllerPrincipal,
    unwrapInPass,
)
from lumecode.actgraph.security_controller.custody.store import (
    IdentityRecord,
    SecurityStore,
)
from lumecode.actgraph.security_controller.flow_server_identity import (
    infrastructureIdempotencyKey,
)
from lumecode.actgraph.security_controller.health_report import TokenMinter
# The operational-token helper and its lifetime live in `incarnations.py`,
# which `certification.py` imports for the resolver and the SAN rule; they are
# re-exported here for the callers that import them from this module.
from lumecode.actgraph.security_controller.workload.incarnations import (
    OPERATIONAL_TOKEN_LIFETIME,
    IncarnationNotGranted,
    IncarnationResolutionFailed,
    IncarnationResolutionUnavailable,
    IncarnationResolver,
    certifiedIdentityUuid,
    mintOperationalSimToken,
)
from lumecode.actgraph.security_controller.workload.store import (
    IdentityMissing,
    PendingKeyReplaced,
    WorkloadIdentityRecord,
    WorkloadStore,
)

__all__ = [
    "OPERATIONAL_TOKEN_LIFETIME",
    "PROFILE_REFUSAL_FIRST_RETRY_SECONDS",
    "PROFILE_REFUSAL_RETRY_SECONDS",
    "WORKLOAD_CERTIFICATE_PROFILE_EVENT",
    "WORKLOAD_CERTIFIED_EVENT",
    "WORKLOAD_INCARNATION_ENDED_EVENT",
    "WORKLOAD_NOT_ENROLLED_EVENT",
    "WORKLOAD_PENDING_KEY_EVENT",
    "WORKLOAD_PENDING_KEY_MOVED_EVENT",
    "WORKLOAD_RETRY_EVENT",
    "WORKLOAD_UNRETRIABLE_EVENT",
    "WORKLOAD_UNKNOWN_WRAP_SCHEME_EVENT",
    "CertificationOutcome",
    "WorkloadCertifier",
    "WorkloadCertifierConfig",
    "WorkloadCertificationIntegrityError",
    "mintOperationalSimToken",
]

WORKLOAD_CERTIFIED_EVENT = "lumesof.security_controller.workload_certified"
WORKLOAD_RETRY_EVENT = "lumesof.security_controller.workload_certify_retry"
WORKLOAD_NOT_ENROLLED_EVENT = "lumesof.security_controller.workload_not_enrolled"
WORKLOAD_UNRETRIABLE_EVENT = (
    "lumesof.security_controller.workload_certify_unretriable"
)
WORKLOAD_CERTIFICATE_PROFILE_EVENT = (
    "lumesof.security_controller.workload_certificate_profile_refused"
)
WORKLOAD_UNKNOWN_WRAP_SCHEME_EVENT = (
    "lumesof.security_controller.workload_unknown_wrap_scheme"
)
WORKLOAD_PENDING_KEY_EVENT = (
    "lumesof.security_controller.workload_pending_key_stored"
)
WORKLOAD_PENDING_KEY_MOVED_EVENT = (
    "lumesof.security_controller.workload_pending_key_moved"
)
WORKLOAD_INCARNATION_ENDED_EVENT = (
    "lumesof.security_controller.workload_incarnation_ended"
)

#: `unwrapInPass` sites in this module. They are separate damper keys because
#: they are separate diagnoses: one says a workload row is unreadable, the
#: other says the credential every request here is signed with is unreadable,
#: and an operator must be told both even though the second implies no more
#: certificates for anyone.
_WORKLOAD_KEY_SITE = "workload_identity_key"
#: The pending key slot of a renewal or re-ask, read under its own
#: `pending_wrap_scheme`.
_WORKLOAD_PENDING_KEY_SITE = "workload_identity_pending_key"
_CONTROLLER_KEY_SITE = "security_controller_key"

#: How long a certificate-profile refusal damps the next `CertifyWorkloadKey` for
#: that principal, and the width of the wall-clock bucket mixed into the next
#: idempotency key. A bounded re-ask, so a repaired Service Identity Manager is
#: noticed within an hour without an operator, while a broken one costs one call
#: and one ERROR per identity per hour rather than one per five-minute pass.
PROFILE_REFUSAL_RETRY_SECONDS = 3600.0

#: How long the *first* refusal seen by this process damps that principal. The
#: first refusal after this process started retries after a minute, so a
#: restarted process does not spend an hour replaying a key the frontend has
#: already answered: the replay costs one call, and the ask a minute later
#: carries the current wall-clock bucket, which no process has asked before.
#: Later refusals wait the full `PROFILE_REFUSAL_RETRY_SECONDS`.
PROFILE_REFUSAL_FIRST_RETRY_SECONDS = 60.0


structuredLogger = lumesof_logging.getLogger(__name__)


class WorkloadCertificationIntegrityError(Exception):
    """`CertifyWorkloadKey` returned a certificate for a key we do not hold.

    Terminal for this attempt and never retried automatically, exactly as
    `FlowServerIntegrityError` is: the certificate is not stored and the
    identity row is untouched, so whatever certificate the identity already
    holds keeps working for the rest of its life. Retrying inside the same
    generation cannot help -- the substituted request reached the frontend under
    this generation's idempotency key, and a correctly idempotent frontend
    replays the certificate it issued for it. Either the backend is faulty or
    the response was substituted, and both need a human.
    """


@dataclass(frozen=True)
class WorkloadCertifierConfig:
    """Everything the two passes need that is not a collaborator.

    The values are §8.3's: renew at the midpoint of the certificate's life, poll
    every five minutes, and back off from five seconds to ten minutes. They
    match `FlowServerIdentityConfig` deliberately -- the cadence is a property of
    the Service Identity Manager, not of what is being certified.
    """

    renew_at_fraction: float = 0.5  # of (expires_at - issued_at)
    poll_interval_seconds: float = 300.0
    initial_backoff_seconds: float = 5.0
    max_backoff_seconds: float = 600.0


class CertificationOutcome(Enum):
    """How one `WorkloadCertifier.async_certifyOnce` attempt ended."""

    #: The identity held no certificate and now holds one.
    CERTIFIED = "certified"
    #: The identity held a certificate and now holds a newer one.
    RENEWED = "renewed"
    #: A transient frontend fault, a rejected token, or an incarnation SIM
    #: refused while the row no longer holds that pin (deleted, repinned or
    #: ended by a peer meanwhile), so nothing was ended. The next pass retries,
    #: reloading the row as it is.
    RETRY_LATER = "retry_later"
    #: No job references the identity, so it is left to expire and be removed.
    SKIPPED_UNREFERENCED = "skipped_unreferenced"
    #: The Service Identity Manager returned a certificate that is not a usable
    #: delegation leaf, so nothing was stored for this principal. One ERROR
    #: names it and the pass moves on to the next identity: the fault is SIM's,
    #: it is the same fault for every principal, and it must not cost the
    #: identities whose certificates *are* usable their renewal.
    #:
    #: Returned without a call until the re-ask deadline: the refusal is
    #: remembered against the principal with a deadline
    #: `PROFILE_REFUSAL_RETRY_SECONDS` away -- or
    #: `PROFILE_REFUSAL_FIRST_RETRY_SECONDS` for the first refusal this process
    #: sees -- so no further `CertifyWorkloadKey` is sent before it. Past the
    #: deadline the identity is asked once more, under a fresh idempotency key.
    #: The outcome is what keeps the condition visible between those asks while
    #: the ERROR stays at one per re-ask.
    SKIPPED_CERTIFICATE_PROFILE = "skipped_certificate_profile"
    #: The *Security Controller* holds no usable certificate of its own, so
    #: there is nothing to authenticate a certify call with. Terminal. Covers
    #: an operational key wrapped under a scheme this binary cannot unwrap:
    #: the certificate is on file and valid, and still unusable here, because
    #: minting needs the key.
    NOT_ENROLLED = "not_enrolled"
    #: The identity's key is wrapped under a scheme this binary does not
    #: implement, so it cannot be read and no CSR can be built over it. The
    #: row is skipped rather than raised on: one identity that a future
    #: Security Controller wrote must not stop the pass from certifying every
    #: other identity the cluster holds.
    SKIPPED_UNKNOWN_WRAP_SCHEME = "skipped_unknown_wrap_scheme"
    #: The Service Identity Manager answered this one request with something
    #: that is not retriable: a 400, a 404, a reused or unknown 409 code, an
    #: unmapped status, or an unparseable success body (the client raises the
    #: base `SimApiError` for all of them). Nothing is stored, the pass moves
    #: on, and the identity is asked again on the next pass -- which by design
    #: repeats its one ERROR once per pass for as long as the answer stands.
    SKIPPED_UNRETRIABLE = "skipped_unretriable"
    #: The identity's pending key slot changed while it was being certified
    #: or regenerated -- a peer moved it -- so nothing was swapped. One
    #: WARNING; the pass moves on and the next pass certifies the slot as it
    #: is then.
    SKIPPED_PENDING_KEY_MOVED = "skipped_pending_key_moved"
    #: The Service Identity Manager refused the identity's pinned incarnation
    #: -- deleted (`403 WORKLOAD_NOT_ACTIVE`) or replaced by a recreated name
    #: (`409 IDENTITY_UUID_MISMATCH`) -- and the row is now ended (design §8.3
    #: *Incarnation pinning*, *End*). One WARNING; the row is never certified or
    #: asked about again, and the certificate it holds, if any, runs out.
    INCARNATION_ENDED = "incarnation_ended"
    #: The row was ended by an earlier answer, so nothing was asked. Neither
    #: pass lists an ended row; this is what a direct caller is told.
    SKIPPED_INCARNATION_ENDED = "skipped_incarnation_ended"


@dataclass(frozen=True)
class _ProfileRefusal:
    """What is remembered about a principal the frontend refused to certify.

    `retry_at` is when this principal may be asked again, and it is the whole
    record: the key the re-ask carries is not derived from anything here but
    from the wall clock at the moment of the ask, bucketed by
    `PROFILE_REFUSAL_RETRY_SECONDS`. Within one hour of a refusal the same
    bucket, and so the same key, is sent -- the frontend replays, which is what
    idempotency is for -- and every later hour is a bucket, and a key, the
    frontend has never been asked. That holds across a restart, because the
    bucket is read from the clock rather than from this process's memory.
    """

    retry_at: datetime


class WorkloadCertifier:
    """Keeps every referenced workload identity's certificate current."""

    def __init__(
        self,
        *,
        config: WorkloadCertifierConfig,
        store: WorkloadStore,
        security_store: SecurityStore,
        wrapper: KeyWrapper,
        sim_api: SimApi,
        minter: TokenMinter,
        cluster_id: uuid.UUID,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]],
        services_audience: str,
        incarnation_resolver: IncarnationResolver,
    ) -> None:
        """`incarnation_resolver` pins a row an older Security Controller
        admitted without a pin and that holds no certificate, before its first
        certification (design §8.3, *Pin*); the binary passes the instance it
        gives `JobAdmitter`."""
        if not services_audience:
            raise ValueError("services_audience must be provided")
        self._config = config
        self._store = store
        # The Security Controller's *own* identity, which is the credential
        # every request this module makes is authenticated with. A second store
        # rather than a second method on the first: the two live in different
        # tables with different owners (design §5 and §8.3).
        self._securityStore = security_store
        self._wrapper = wrapper
        self._simApi = sim_api
        self._minter = minter
        self._clusterId = cluster_id
        self._clock = clock
        self._sleep = sleep
        self._servicesAudience = services_audience
        self._incarnationResolver = incarnation_resolver
        # The principals the Service Identity Manager has answered with a
        # certificate that is not a delegation leaf, each with a re-ask
        # deadline.
        #
        # A refusal under a given idempotency key is not a state a retry can
        # change: the key names one generation of one CSR, and a correctly
        # idempotent frontend replays the certificate it issued for that key, so
        # asking again under it is one `CertifyWorkloadKey` call, one mint, and
        # one ERROR per identity per five-minute pass, forever, for the same
        # unusable bytes. Both costs matter -- the log stops being somewhere an
        # operator can find anything, and a cluster with many identities hammers
        # a frontend that is already misbehaving.
        #
        # So the ask is damped rather than dropped. Past `retry_at` the identity
        # is asked once more, and under a *new* key: the wall-clock bucket of the
        # ask is mixed into `infrastructureIdempotencyKey`, because re-asking
        # under the old key would only fetch the replay. Renewal-window changes
        # move the key on their own -- the previous certificate's expiry is mixed
        # in too -- and the bucket moves with the clock, so successive hours are
        # keys nothing has answered rather than a walk back over answered ones.
        #
        # This dict is in memory only, and deliberately need not survive a
        # restart: a new process re-asks once under the un-suffixed key and pays
        # one replay for it, then `PROFILE_REFUSAL_FIRST_RETRY_SECONDS` later
        # asks under the current hour bucket. That key is new unless the
        # previous process was refused inside this same hour, in which case one
        # more replay is paid and the next hour's bucket is new; either way
        # recovery is bounded by one bucket width. The residual is a
        # process that lives less than `PROFILE_REFUSAL_FIRST_RETRY_SECONDS`:
        # it never reaches its second ask, and nothing this class can remember
        # would help it.
        self._profileRefusals: dict[str, _ProfileRefusal] = {}

        # The `(site, principal)` pairs already reported as unreadable under
        # this binary's wrap scheme, owned here and passed to `unwrapInPass`.
        # The certifier revisits every referenced identity on every pass, and
        # an identity a peer binary wrote stays unreadable for as long as that
        # binary is around -- so without this the same ERROR is emitted once
        # per identity per poll, forever, and the log stops being somewhere an
        # operator can find anything. One record per identity is what an
        # operator acts on; the condition itself is visible from the
        # `SKIPPED_UNKNOWN_WRAP_SCHEME` outcome the pass keeps returning.
        #
        # Never cleared: the only ways out are a re-wrap migration or a new
        # binary, and both replace this process.
        self._unwrapDamper: set[tuple[str, str]] = set()

    async def async_certifyOnce(self, principal: str) -> CertificationOutcome:
        """Certify or re-certify one identity's key, and report what happened.

        Raises `IdentityMissing` when the cluster holds no row for `principal`:
        a caller asking for a certificate over a key that was never committed is
        a bug in the caller, not a state to retry through.

        A key wrapped under a scheme this binary does not implement is the one
        unusable row that is reported rather than raised, because both passes
        walk many identities and a single such row would otherwise end the pass
        for all of them. It is not a state this Security Controller can fix:
        the row is another binary's, the certificate it holds keeps working
        until it expires, and the two scheme names are logged once.

        That holds for the *Security Controller's own* key as well, which is
        read here to sign the request rather than to be certified. Unreadable,
        it reports `NOT_ENROLLED` -- there is no credential -- instead of
        escaping, so the identities behind this one in the pass still get their
        own skip and their own ERROR.
        """
        # The identity's own row is read *before* the credential this call
        # would be made with, and the order is deliberate. Both can be
        # unreadable at once -- they are rows in two different tables, written
        # at different times, possibly by different binaries -- and if the
        # credential were checked first, a pass over a cluster whose own key is
        # unreadable would answer `NOT_ENROLLED` for every identity and never
        # tell an operator that half those identities are individually
        # unreadable too. Nothing here touches the network, so paying for the
        # row read on a pass that cannot mint costs one query per identity,
        # once, before the pass stops.
        record = await self._store.async_loadIdentity(principal=principal)
        if record is None:
            raise IdentityMissing(
                f"no workload identity is held for {principal}; it cannot be "
                f"certified before admission commits its key"
            )
        if record.incarnation_ended_at is not None:
            # Design §8.3 *End*: an ended row is never certified or retried
            # again. Neither pass lists one; this covers a direct caller.
            return CertificationOutcome.SKIPPED_INCARNATION_ENDED

        workloadKey = unwrapInPass(
            self._wrapper,
            wrapped_private_key=record.wrapped_private_key,
            wrap_scheme=record.wrap_scheme,
            site=_WORKLOAD_KEY_SITE,
            principal=principal,
            damper=self._unwrapDamper,
            on_blocked=lambda error: self._reportWorkloadKeyBlocked(
                principal=principal, error=error
            ),
        )
        if workloadKey is None:
            return CertificationOutcome.SKIPPED_UNKNOWN_WRAP_SCHEME

        identity = await self._async_ownIdentity()
        if identity is None:
            return CertificationOutcome.NOT_ENROLLED

        # The Security Controller's own key, read through the same helper for
        # the same reason: a mismatch here used to escape `mintAccessToken` and
        # end the pass, taking with it every identity behind this one --
        # including the skip-and-ERROR each unreadable one is owed. It cannot
        # be recovered from either, so it reports `NOT_ENROLLED`, which is
        # already this module's name for "no credential to certify with" and
        # which `async_runForever` already treats as the end of the loop.
        controllerPrincipal = securityControllerPrincipal(self._clusterId)
        controllerKey = unwrapInPass(
            self._wrapper,
            wrapped_private_key=identity.wrapped_private_key,
            wrap_scheme=identity.wrap_scheme,
            site=_CONTROLLER_KEY_SITE,
            principal=controllerPrincipal,
            damper=self._unwrapDamper,
            on_blocked=lambda error: self._reportControllerKeyBlocked(
                principal=controllerPrincipal, error=error
            ),
        )
        if controllerKey is None:
            return CertificationOutcome.NOT_ENROLLED

        # The incarnation every request for this identity names (design §8.3,
        # *Pin*). Determined after the credential checks, so a cluster that
        # cannot mint asks SIM nothing, and before the request is built.
        pinOrOutcome = await self._async_pin(record)
        if isinstance(pinOrOutcome, CertificationOutcome):
            return pinOrOutcome
        pin = pinOrOutcome

        # The same generation rule as infrastructure keys: the generation names
        # one renewal, so every retry of it is deduplicated. Imported from
        # `flow_server_identity.py` rather than copied -- two implementations of
        # an idempotency rule is two chances to disagree with the frontend.
        refusal = self._profileRefusals.get(principal)
        if refusal is not None and self._clock() < refusal.retry_at:
            # Already answered with something that is not a delegation leaf, and
            # the re-ask deadline has not arrived. Checked before the mint as
            # well as before the call, because minting is the expensive half and
            # neither is worth paying for an answer that is already known.
            return CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE

        refusalBucket = (
            None
            if refusal is None
            else int(self._clock().timestamp() // PROFILE_REFUSAL_RETRY_SECONDS)
        )
        # A renewal, and every re-ask after a refused certificate, certifies a
        # fresh key through the pending slot: SIM certifies a key only once, so
        # the key on the row -- certified already, or answered with an unusable
        # certificate -- cannot be asked for again. Only the first ask for an
        # identity certifies the key admission generated.
        usePendingSlot = record.certificate_der is not None or refusal is not None
        if usePendingSlot:
            record = await self._async_ensurePendingKey(record)
            assert record.pending_wrapped_private_key is not None
            assert record.pending_wrap_scheme is not None
            assert record.pending_csr_der is not None
            # Read under the slot's own scheme. A slot this binary cannot read
            # is skipped like any unreadable row and never regenerated (§5).
            certifiedKey = unwrapInPass(
                self._wrapper,
                wrapped_private_key=record.pending_wrapped_private_key,
                wrap_scheme=record.pending_wrap_scheme,
                site=_WORKLOAD_PENDING_KEY_SITE,
                principal=principal,
                damper=self._unwrapDamper,
                on_blocked=lambda error: self._reportWorkloadKeyBlocked(
                    principal=principal, error=error
                ),
            )
            if certifiedKey is None:
                return CertificationOutcome.SKIPPED_UNKNOWN_WRAP_SCHEME
            csrDer = record.pending_csr_der
        else:
            certifiedKey = workloadKey
            csrDer = buildCsr(private_key=workloadKey, subject_principal=principal)
        idempotencyKey = infrastructureIdempotencyKey(
            csr_der=csrDer,
            previous_certificate_expires_at=record.certificate_expires_at,
            refusal_bucket=refusalBucket,
        )

        minted = mintOperationalSimToken(
            minter=self._minter,
            controller_key=controllerKey,
            controller_certificate_der=identity.certificate_der,
            cluster_id=self._clusterId,
            services_audience=self._servicesAudience,
        )
        try:
            issued = await self._simApi.async_certifyWorkloadKey(
                bearer_token=minted.token,
                request=CertifyWorkloadKeyRequest(
                    workload_principal=principal,
                    csr_der=csrDer,
                    idempotency_key=idempotencyKey,
                    # The selector, on the first certification and on every
                    # renewal: the live incarnation must be the pinned one.
                    expected_identity_uuid=pin,
                ),
            )
        except WorkloadIncarnationEnded as error:
            # Before `SimApiError`, which it subclasses. The incarnation the
            # row serves is deleted or replaced; nothing a retry does changes
            # that (design §8.3, *End*). The pending slot, if any, is left for
            # the release that deletes the row.
            return await self._async_endIncarnation(
                principal=principal, pin=pin, error=error
            )
        except (TransientSimApiError, Unauthorized) as error:
            # Either the identity has hours of certificate left or it has none
            # and no pod is running under it yet; both make this a retry rather
            # than a failure.
            structuredLogger.info(
                "certifying a workload identity key failed; retrying",
                event=WORKLOAD_RETRY_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "principal": principal,
                    "reason": type(error).__name__,
                },
            )
            return CertificationOutcome.RETRY_LATER
        except NotEnrolled:
            structuredLogger.error(
                "the Service Identity Manager reports this cluster is not enrolled, "
                "but it holds an operational certificate",
                event=WORKLOAD_NOT_ENROLLED_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "principal": principal,
                    "reason": "not_enrolled",
                },
            )
            return CertificationOutcome.NOT_ENROLLED
        except (AlreadyCertifiedDifferentCsr, KeyAlreadyCertified) as error:
            if not usePendingSlot:
                # A first certification of the key admission generated: the
                # unretriable answer below, as before fresh-key renewal.
                return self._reportUnretriable(principal=principal, error=error)
            # The backend will never certify the pending key for this
            # generation. Only the slot is regenerated (design §6): the live
            # key and certificate are untouched and keep minting until a
            # successful swap, and the next pass certifies the new slot.
            try:
                await self._async_regeneratePendingKey(record, reason=error)
            except PendingKeyReplaced:
                return self._pendingKeyMoved(principal=principal)
            return CertificationOutcome.SKIPPED_UNRETRIABLE
        except SimApiError as error:
            # Any other answer is about this request, not about the cluster or
            # the frontend's health, so it must not end the pass: escaping here
            # would cost every identity behind this one its certificate, and the
            # supervisor's restart would put this identity first again. Nothing
            # is stored and nothing is remembered; the next pass asks again.
            return self._reportUnretriable(principal=principal, error=error)

        certificateRefusal = delegationCertificateRefusal(
            certificate_der=issued.certificate_der, private_key=certifiedKey
        )
        if certificateRefusal == CERTIFICATE_KEY_MISMATCH_REASON:
            raise WorkloadCertificationIntegrityError(
                f"the certificate returned for {principal} does not certify the "
                f"persisted {'pending ' if usePendingSlot else ''}workload key"
            )
        if certificateRefusal is not None:
            # Skipped rather than raised, because raising ends the whole pass:
            # a Service Identity Manager that does not meet SIM design §8
            # produces this for every principal, and one identity's unusable
            # answer must not stop the identities behind it in the list from
            # being renewed. Nothing is stored, so the row keeps whatever
            # certificate it already had.
            #
            # Recorded against the principal with a deadline, so the next pass
            # does not ask again immediately and the pass after the deadline
            # asks under a new key. The ERROR below is therefore one per identity
            # per `PROFILE_REFUSAL_RETRY_SECONDS` rather than one per identity
            # per pass -- except for the first refusal this process sees, which
            # waits only `PROFILE_REFUSAL_FIRST_RETRY_SECONDS`, because that ask
            # may well have been a replay of an answer given to an earlier
            # process and is worth re-asking under the next bucket promptly.
            retryAfterSeconds = (
                PROFILE_REFUSAL_FIRST_RETRY_SECONDS
                if refusal is None
                else PROFILE_REFUSAL_RETRY_SECONDS
            )
            self._profileRefusals[principal] = _ProfileRefusal(
                retry_at=self._clock() + timedelta(seconds=retryAfterSeconds),
            )
            # When this request carried the slot's key, SIM has now certified
            # it, unusably, and will not certify it again: the slot is emptied
            # so the re-ask brings a fresh key (design §6). A request made with
            # the admission key leaves any slot alone.
            if usePendingSlot and record.pending_csr_der is not None:
                await self._store.async_clearPendingKey(
                    principal=principal, csr_der=record.pending_csr_der
                )
            structuredLogger.error(
                "the Service Identity Manager returned a certificate that is "
                "not a usable delegation leaf; nothing was stored for this "
                "identity",
                event=WORKLOAD_CERTIFICATE_PROFILE_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "principal": principal,
                    "reason": certificateRefusal,
                    "refusal_bucket": refusalBucket,
                    "retry_after_seconds": retryAfterSeconds,
                },
            )
            return CertificationOutcome.SKIPPED_CERTIFICATE_PROFILE

        if usePendingSlot:
            # One write: the pending key becomes the live key under its own
            # scheme, the certificate is stored, the slot is cleared and the
            # old private key is gone. Tokens minted under the old key carry
            # their certificate and stay verifiable until they expire.
            try:
                await self._store.async_promotePendingKey(
                    principal=principal,
                    csr_der=csrDer,
                    certificate_der=issued.certificate_der,
                    issued_at=issued.issued_at,
                    expires_at=issued.expires_at,
                )
            except PendingKeyReplaced:
                return self._pendingKeyMoved(principal=principal)
        else:
            await self._store.async_storeCertificate(
                principal=principal,
                certificate_der=issued.certificate_der,
                issued_at=issued.issued_at,
                expires_at=issued.expires_at,
            )
        # The frontend answered this principal correctly, so nothing is damped:
        # the next ask is on the ordinary generation rule again.
        self._profileRefusals.pop(principal, None)
        outcome = (
            CertificationOutcome.CERTIFIED
            if record.certificate_der is None
            else CertificationOutcome.RENEWED
        )
        structuredLogger.info(
            "the Security Controller certified a workload identity key",
            event=WORKLOAD_CERTIFIED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "outcome": outcome.value,
                "certificate_expires_at": issued.expires_at.isoformat(),
            },
        )
        return outcome

    async def async_issueOnce(self) -> list[tuple[str, CertificationOutcome]]:
        """Certify every identity that holds a key and no certificate.

        The work list is unfiltered by reference count on purpose: an identity
        that was just admitted always has a reference, so filtering in SQL would
        buy nothing and would hide the one case worth naming. That case -- a job
        admitted and released before its first certificate landed -- is skipped
        here explicitly as `SKIPPED_UNREFERENCED`, because the identity is on
        its way to removal (§8.3, 24 hours) and a certificate it will never
        present is a request the frontend does not need to serve.
        """
        outcomes: list[tuple[str, CertificationOutcome]] = []
        for record in await self._store.async_listIdentitiesNeedingCertificate():
            outcomes.append((record.principal, await self._async_issue(record)))
        return outcomes

    async def async_renewOnce(self) -> list[tuple[str, CertificationOutcome]]:
        """Re-certify every referenced identity past its certificate's midpoint.

        The reference gate is the store query's, not this method's: design §8.3
        makes "referenced" part of what *due for renewal* means, and keeping the
        two together is what stops a second caller from asking the same question
        without it.
        """
        due = await self._store.async_listIdentitiesDueForRenewal(
            now=self._clock(), fraction=self._config.renew_at_fraction
        )
        outcomes: list[tuple[str, CertificationOutcome]] = []
        for record in due:
            outcomes.append(
                (record.principal, await self.async_certifyOnce(record.principal))
            )
        return outcomes

    async def async_runForever(self) -> None:
        """Run both passes on the design's cadence until they become impossible.

        Same policy as `FlowServerIdentityManager.async_runForever`, for the
        same reason: on a terminal outcome the loop returns and the process
        stays alive, so an operator sees a Security Controller that is up rather
        than a pod restarting forever. A `RETRY_LATER` anywhere in a pass
        shortens the next wait to the doubling backoff; a pass with none resets
        it. `WorkloadCertificationIntegrityError` propagates: the binary logs it
        and keeps the process running, exactly as it does for Flow Server.
        Only `NOT_ENROLLED` ends the loop: `INCARNATION_ENDED` and
        `SKIPPED_INCARNATION_ENDED` are one identity's answer, not the cluster's.
        """
        backoffSeconds = self._config.initial_backoff_seconds
        while True:
            outcomes = await self.async_issueOnce()
            outcomes.extend(await self.async_renewOnce())
            values = [outcome for _, outcome in outcomes]
            if CertificationOutcome.NOT_ENROLLED in values:
                structuredLogger.error(
                    "workload identity certification is blocked: the Security "
                    "Controller has no usable operational certificate",
                    event=WORKLOAD_NOT_ENROLLED_EVENT,
                    attrs={"cluster_id": str(self._clusterId)},
                )
                return
            if CertificationOutcome.RETRY_LATER in values:
                await self._sleep(backoffSeconds)
                backoffSeconds = min(
                    backoffSeconds * 2.0, self._config.max_backoff_seconds
                )
                continue
            backoffSeconds = self._config.initial_backoff_seconds
            await self._sleep(self._config.poll_interval_seconds)

    # ----------------------------------------------------------------- private

    def _reportWorkloadKeyBlocked(
        self, *, principal: str, error: WrapSchemeMismatchError
    ) -> None:
        """The once-per-identity ERROR for a workload row this binary cannot read."""
        structuredLogger.error(
            "skipping a workload identity whose key is wrapped under a "
            "scheme this Security Controller does not implement; this "
            "is reported once per identity, and the identity is skipped "
            "on every pass until a re-wrap migration runs",
            event=WORKLOAD_UNKNOWN_WRAP_SCHEME_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "found_wrap_scheme": error.found,
                "expected_wrap_scheme": error.expected,
            },
        )

    def _reportUnretriable(
        self, *, principal: str, error: Exception
    ) -> CertificationOutcome:
        """The one ERROR for an answer that is about this request only."""
        structuredLogger.error(
            "the identity authority answered the workload certification "
            "with something that is not retriable; skipping this identity "
            "for the pass",
            event=WORKLOAD_UNRETRIABLE_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "reason": type(error).__name__,
                "detail": str(error),
            },
        )
        return CertificationOutcome.SKIPPED_UNRETRIABLE

    async def _async_pin(
        self, record: WorkloadIdentityRecord
    ) -> uuid.UUID | CertificationOutcome:
        """The row's pinned incarnation, pinning it first if it has none.

        A pinned row answers its pin. A row with a certificate and no pin --
        certified by a Security Controller that predates pinning -- is pinned
        from its certificate's URI SAN, never by resolving the live incarnation
        (*Rows that predate pinning*). A row with neither -- admitted by an
        older Security Controller and not yet certified -- is resolved through
        SIM and pinned (*Pin*). The store never overwrites a pin, so what is
        returned is the UUID the row holds after the write.

        Answers an outcome instead of a UUID when no pin can be determined
        now: a resolution SIM refuses for the name (`NOT_FOUND`, `NOT_ACTIVE`,
        a `403`) or answers unusably, or a certificate that names no
        incarnation, is `SKIPPED_UNRETRIABLE` -- nothing is pinned and nothing
        ended, since only a pinned row can end, and the next pass asks again;
        a resolution SIM cannot answer now -- a transient fault, or a `401`
        refusing this Security Controller's own operational token -- is
        `RETRY_LATER`.
        """
        if record.identity_uuid is not None:
            return record.identity_uuid
        principal = record.principal
        try:
            if record.certificate_der is not None:
                determined = certifiedIdentityUuid(
                    principal=principal, certificate_der=record.certificate_der
                )
            else:
                resolved = await self._incarnationResolver.async_resolve([principal])
                determined = resolved[principal]
        except IncarnationResolutionUnavailable as error:
            structuredLogger.info(
                "resolving a workload identity's incarnation failed; retrying",
                event=WORKLOAD_RETRY_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "principal": principal,
                    "reason": type(error).__name__,
                },
            )
            return CertificationOutcome.RETRY_LATER
        except (IncarnationNotGranted, IncarnationResolutionFailed) as error:
            return self._reportUnretriable(principal=principal, error=error)
        pinned = await self._store.async_pinIdentity(
            principal=principal, identity_uuid=determined
        )
        if pinned == determined:
            structuredLogger.info(
                "pinned a workload identity to its incarnation before certifying it",
                attrs={
                    "cluster_id": str(self._clusterId),
                    "principal": principal,
                    "identity_uuid": str(pinned),
                    "source": (
                        "certificate" if record.certificate_der is not None else "sim"
                    ),
                },
            )
        else:
            # Another writer -- a concurrent admission -- pinned the row between
            # the read above and this write, and the store never overwrites a
            # pin: the request names the stored one, not what was determined.
            structuredLogger.info(
                "a workload identity was already pinned by another writer; "
                "certifying under the stored pin, and the incarnation determined "
                "here was not stored",
                attrs={
                    "cluster_id": str(self._clusterId),
                    "principal": principal,
                    "identity_uuid": str(pinned),
                    "determined_identity_uuid": str(determined),
                },
            )
        return pinned

    async def _async_endIncarnation(
        self,
        *,
        principal: str,
        pin: uuid.UUID,
        error: WorkloadIncarnationEnded,
    ) -> CertificationOutcome:
        """End the row's pinned incarnation and say so once (design §8.3, *End*).

        The store ends the row only if it still holds `pin` and is not ended.
        When it did not -- the row was deleted, repinned or ended by a peer in
        the meantime -- nothing was ended here, so no end is reported: the
        outcome is `RETRY_LATER`, and the next pass reloads the row as it is.
        """
        ended = await self._store.async_endIncarnation(
            principal=principal, identity_uuid=pin
        )
        # Either way, the refusal damps nothing: an ended row is never asked
        # again, and a row that changed under this call is a different ask.
        self._profileRefusals.pop(principal, None)
        if not ended:
            structuredLogger.info(
                "the Service Identity Manager refused the workload identity's "
                "pinned incarnation, but the row no longer holds that pin, so "
                "nothing was ended; the next pass reloads the row",
                event=WORKLOAD_RETRY_EVENT,
                attrs={
                    "cluster_id": str(self._clusterId),
                    "principal": principal,
                    "reason": "incarnation_end_not_applied",
                    "identity_uuid": str(pin),
                    "code": error.code,
                },
            )
            return CertificationOutcome.RETRY_LATER
        structuredLogger.warning(
            "the Service Identity Manager refused the workload identity's pinned "
            "incarnation; the row is ended and will not be certified again",
            event=WORKLOAD_INCARNATION_ENDED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "identity_uuid": str(pin),
                "code": error.code,
                "detail": error.detail,
            },
        )
        return CertificationOutcome.INCARNATION_ENDED

    def _pendingKeyMoved(self, *, principal: str) -> CertificationOutcome:
        """One WARNING for a slot that moved under this pass; the pass goes on."""
        structuredLogger.warning(
            "the pending key slot of a workload identity changed while it was "
            "being certified; nothing was swapped, and the next pass certifies "
            "the slot as it is then",
            event=WORKLOAD_PENDING_KEY_MOVED_EVENT,
            attrs={"cluster_id": str(self._clusterId), "principal": principal},
        )
        return CertificationOutcome.SKIPPED_PENDING_KEY_MOVED

    async def _async_ensurePendingKey(
        self, record: WorkloadIdentityRecord
    ) -> WorkloadIdentityRecord:
        """The fresh key and CSR to certify, made durable before any network call.

        A filled slot is reused as it is: it is an ask already in flight -- a
        crash before the call, a transient failure -- and certifying it rather
        than a second key keeps the generation's idempotency key naming one
        request. An empty slot is filled with a key generated here, wrapped
        under this binary's scheme, and its CSR.
        """
        if record.pending_csr_der is not None:
            return record
        principal = record.principal
        privateKey = generateOperationalKey()
        await self._store.async_fillPendingKey(
            principal=principal,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            csr_der=buildCsr(private_key=privateKey, subject_principal=principal),
        )
        structuredLogger.info(
            "the Security Controller generated a fresh key for a workload identity",
            event=WORKLOAD_PENDING_KEY_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "current_certificate_expires_at": (
                    None
                    if record.certificate_expires_at is None
                    else record.certificate_expires_at.isoformat()
                ),
            },
        )
        # Re-read rather than assumed: a slot a peer filled first is the one
        # to certify.
        reloaded = await self._store.async_loadIdentity(principal=principal)
        if reloaded is None or reloaded.pending_csr_der is None:
            raise IdentityMissing(
                f"no pending workload key for {principal} immediately after "
                f"storing one"
            )
        return reloaded

    async def _async_regeneratePendingKey(
        self, record: WorkloadIdentityRecord, *, reason: SimApiError
    ) -> None:
        """Replace a pending key the backend refused, leaving the live key alone."""
        assert record.pending_csr_der is not None  # a slot was certified
        privateKey = generateOperationalKey()
        replaced = await self._store.async_replacePendingKey(
            principal=record.principal,
            previous_csr_der=record.pending_csr_der,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            csr_der=buildCsr(
                private_key=privateKey, subject_principal=record.principal
            ),
        )
        if not replaced:
            # The slot no longer carries the refused CSR: a peer moved it.
            raise PendingKeyReplaced(
                f"the pending key slot for {record.principal} moved before it "
                f"could be regenerated"
            )
        structuredLogger.error(
            "the Service Identity Manager refused the pending workload key; it "
            "was regenerated and the next pass certifies the new one, while the "
            "current key and certificate stay in use",
            event=WORKLOAD_UNRETRIABLE_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": record.principal,
                "reason": type(reason).__name__,
                "detail": str(reason),
            },
        )

    def _reportControllerKeyBlocked(
        self, *, principal: str, error: WrapSchemeMismatchError
    ) -> None:
        """The once-per-process ERROR for the credential this module signs with.

        Reported under the not-enrolled event rather than the workload one,
        because that is what it means: the cluster holds an operational
        certificate it cannot mint with, so no identity gets certified until a
        re-wrap migration runs or the peer binary that owns the row does the
        work. The two scheme names are the whole diagnosis and are attributes
        rather than prose, so an operator can find them without parsing.
        """
        structuredLogger.error(
            "the Security Controller cannot certify workload identity keys: its "
            "own operational key is wrapped under a scheme it does not implement",
            event=WORKLOAD_NOT_ENROLLED_EVENT,
            attrs={
                "cluster_id": str(self._clusterId),
                "principal": principal,
                "reason": "wrap_scheme_mismatch",
                "found_wrap_scheme": error.found,
                "expected_wrap_scheme": error.expected,
            },
        )

    async def _async_issue(
        self, record: WorkloadIdentityRecord
    ) -> CertificationOutcome:
        """One identity's turn in the issuance pass."""
        if record.unreferenced_since is not None:
            return CertificationOutcome.SKIPPED_UNREFERENCED
        return await self.async_certifyOnce(record.principal)

    async def _async_ownIdentity(self) -> Optional[IdentityRecord]:
        """The Security Controller's own identity, if it can authenticate with it.

        `None` -- reported as `NOT_ENROLLED` -- covers the three states in which
        there is nothing to present: no identity row, a row with no certificate,
        and a certificate that has expired. The last belongs here rather than in
        a retry path for the reason `renewal.py` gives: minting with an expired
        certificate raises rather than producing a token, and the state is not
        recoverable without reprovisioning (design §4).
        """
        identity = await self._securityStore.async_loadIdentity(
            cluster_id=self._clusterId
        )
        reason: Optional[str] = None
        if identity is None:
            reason = "no_identity"
        elif identity.certificate_der is None:
            reason = "no_certificate"
        else:
            expiresAt = identity.certificate_expires_at
            assert expiresAt is not None  # written with the certificate
            if self._clock() >= expiresAt:
                reason = "certificate_expired"
        if reason is None:
            return identity
        structuredLogger.error(
            "the Security Controller cannot certify workload identity keys without "
            "a usable operational certificate of its own",
            event=WORKLOAD_NOT_ENROLLED_EVENT,
            attrs={"cluster_id": str(self._clusterId), "reason": reason},
        )
        return None
