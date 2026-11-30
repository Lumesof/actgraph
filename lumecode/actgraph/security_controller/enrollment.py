"""Initial enrollment of a cluster's Security Controller identity.

This implements `//lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md`
section 3 and the Security Controller's half of identity design section 6.2.
The three invariants of section 3 are the whole point of the ordering below:

1. **Persist before the network call.** The wrapped operational key and the
   exact CSR bytes are committed to the Security database before the first
   enrollment request, so a crash between sending and receiving still leaves
   enough state to retry identically.
2. **Retry with the exact persisted CSR.** Every attempt reads
   `enrollment_csr_der` back from the store. The CSR generated in this process
   is never used directly; the Service Identity Manager keys idempotency on a
   hash of those bytes and a regenerated CSR is rejected permanently. The one
   carve-out is corruption: if the persisted bytes are *provably* not a CSR for
   the persisted key, replaying them can never succeed, so the identity is
   replaced once per process start while no certificate exists.
3. **Verify before trusting.** A returned certificate is checked against the
   persisted private key before it is stored.

Enrollment stops at the persisted certificate. Minting an operational token
with it and reporting authenticated health is `health_report.py`'s job, and the
binary calls it next.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Awaitable, Callable, Optional, Tuple
import logging
import uuid

from cryptography.hazmat.primitives.asymmetric import ed25519

from lumecode.iam.service_identity_manager.api.contract import (
    AlreadyCertifiedDifferentCsr,
    EnrollSecurityControllerRequest,
    SimApi,
    TransientSimApiError,
    Unauthorized,
)
from lumecode.actgraph.security_controller.custody.keys import (
    KeyUnwrapError,
    KeyWrapper,
    WrapSchemeMismatchError,
    buildCsr,
    delegationCertificateRefusal,
    csrMatchesKey,
    generateOperationalKey,
    securityControllerPrincipal,
    unwrapRecord,
)
from lumecode.actgraph.security_controller.custody.store import (
    EnrollmentRowReplaced,
    IdentityAlreadyExists,
    IdentityMissing,
    IdentityRecord,
    SecurityStore,
)

logger = logging.getLogger(__name__)


class EnrollmentIntegrityError(Exception):
    """Enrollment cannot proceed without a human looking at it.

    Raised bare, it is **retryable**: the one state that reaches it directly is
    the identity row being replaced under this process while a certificate for
    the old row was in flight, and the row the peer committed is one the next
    attempt enrolls against or reads as already enrolled. `async_run` classifies
    it `RETRY` for exactly that reason.

    The states no attempt can change are subclasses, and each says why:
    `EnrollmentCertificateMismatch`, `EnrollmentDifferentCsrCommitted`,
    `EnrollmentRegenerationExhausted` and `EnrollmentWrapSchemeMismatch`. The
    classifier catches those above this one; adding a subclass without adding
    it there makes it retryable by default, which is the safe direction.
    """


class EnrollmentCertificateMismatch(EnrollmentIntegrityError):
    """The Service Identity Manager answered with an unusable certificate.

    Terminal, and the split from the base class is the whole point: the base
    class is retried, because its remaining case -- the identity row replaced
    under this process by a peer -- is one the next attempt reads differently.
    This one is not. The bytes came back over a CSR this cluster sent, and a
    backend that answers a CSR with a certificate over some *other* key, or
    with something that is not the delegation leaf profile of identity design
    §4.1, answers the next identical request the same way. Retrying is one
    ERROR a minute and one certify call a minute against a backend that has
    already given its answer.

    Nothing is stored either way, so the row keeps a `NULL` certificate and the
    same CSR stays replayable for whoever fixes the backend.
    """


class EnrollmentDifferentCsrCommitted(EnrollmentIntegrityError):
    """SIM holds a certificate for a CSR this cluster no longer has.

    The terminal half of `ALREADY_CERTIFIED_DIFFERENT_CSR`. That code means the
    Service Identity Manager has already certified some *other* key for this
    cluster, and there are two very different ways to reach it:

    - a peer Security Controller for the same cluster won the enrollment race.
      Its row is committed and readable, so the next attempt reads
      `ALREADY_ENROLLED` and the cluster is fine. That case is `RETRY` and is
      not this exception -- the enroller re-reads the row and finds it changed.
    - the row is unchanged, still uncertified, and still carries the CSR this
      process sent. Then nobody won: the key SIM certified is one this cluster
      does not hold and cannot regenerate its way back to, because the backend
      is already committed. No attempt changes that, and the cluster has to be
      reprovisioned.
    """


class EnrollmentRegenerationExhausted(EnrollmentIntegrityError):
    """This process already replaced one unreadable, uncertified identity row.

    Regeneration is bounded to **one per process**, not one per call, and this
    is what the second attempt gets. The bound has to span attempts because the
    thing that makes regeneration dangerous spans them: two pods holding
    different cluster secrets each find the other's row unreadable, each
    replaces it with a row wrapped under its own secret, and neither ever
    enrolls. Per-call bounding does not see that at all -- each call regenerates
    once, legitimately, and the pair churn a new operational key per attempt
    forever, every one of them a key the Service Identity Manager may have
    certified and nobody can read.

    Stopping instead costs nothing that was not already lost. The row is
    uncertified, so no certificate is being invalidated, and the states that
    produce it -- a corrupted column, a mismatched cluster secret, a peer under
    another secret -- are all fixed by a human, not by another key. Terminal, so
    the pod stays up and NOT_SERVING with one ERROR naming the cluster.
    """


class EnrollmentWrapSchemeMismatch(EnrollmentIntegrityError):
    """The identity row is wrapped under a scheme this binary cannot unwrap.

    Terminal for this process, and deliberately *not* a reason to regenerate.
    The row is not corrupt: the bytes are perfectly good and some other binary
    can read them. That is the whole point -- a wrap scheme changes by rolling
    a new binary out beside the old one, or by rolling one back, and during
    that window both binaries see the same row and only one of them can unwrap
    it.

    Regenerating here is what makes that window destructive. The binary that
    cannot read the key would mint a new one and send its CSR, and the peer
    that *could* read the old key would then be answered
    `ALREADY_CERTIFIED_DIFFERENT_CSR` -- terminal, unrecoverable, for a cluster
    whose key was fine. The binary that cannot read the row must instead stop
    and say so, stay NOT_SERVING, and let the peer that can read it carry the
    cluster. Changing the wrap scheme needs a re-wrap migration first (design
    §5); this exception is what happens when one was skipped.
    """

    def __init__(self, *, cluster_id, expected: str, found: str) -> None:
        super().__init__(
            f"the identity row for cluster {cluster_id} is wrapped under "
            f"scheme {found!r}, but this Security Controller wraps under "
            f"{expected!r}; it cannot unwrap the key, and regenerating one "
            f"would commit this cluster to a key its peers cannot use. A "
            f"re-wrap migration must run before a wrap scheme changes."
        )
        self.expected = expected
        self.found = found


@dataclass(frozen=True)
class EnrollmentConfig:
    """Everything enrollment needs that is not a collaborator."""

    cluster_id: uuid.UUID
    bootstrap_token_path: Path  # the mounted Secret file
    initial_backoff_seconds: float = 1.0
    max_backoff_seconds: float = 60.0


class EnrollmentOutcome(Enum):
    """How `Enroller.async_ensureEnrolled` finished."""

    ENROLLED = "enrolled"  # a certificate is persisted by this run
    # As ENROLLED, but the persisted key/CSR were corrupt and were replaced
    # first. Distinct so the caller can log it: it means something damaged the
    # Security database, which is worth noticing even though it recovered.
    ENROLLED_AFTER_REGENERATION = "enrolled_after_regeneration"
    ALREADY_ENROLLED = "already_enrolled"
    BOOTSTRAP_TOKEN_EXPIRED = "bootstrap_token_expired"
    # The Service Identity Manager has certified a different key for this
    # cluster *and* the identity row has moved on -- a peer Security Controller
    # won the enrollment race. Retryable: the next attempt reads the row the
    # winner committed. The other half of that refusal, where the row has not
    # moved, is `EnrollmentDifferentCsrCommitted` and is terminal.
    REJECTED_DIFFERENT_CSR = "rejected_different_csr"


class Enroller:
    """Drives a cluster from "no identity" to "certificate persisted"."""

    def __init__(
        self,
        *,
        config: EnrollmentConfig,
        store: SecurityStore,
        wrapper: KeyWrapper,
        sim_api: SimApi,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]],
    ) -> None:
        self._config = config
        self._store = store
        self._wrapper = wrapper
        self._simApi = sim_api
        self._clock = clock
        self._sleep = sleep
        #: Whether this process has already replaced an unreadable, uncertified
        #: identity row. Set once and never cleared, because the bound is one
        #: regeneration per *process*: the caller retries enrollment on a
        #: backoff and constructs no second `Enroller`, so a per-call flag would
        #: let two pods under different cluster secrets mint a fresh operational
        #: key each, on every attempt, indefinitely. Set only once the
        #: replacement UPDATE has returned, so a write that failed does not
        #: spend the budget it never used.
        self._regeneratedIdentity = False

    async def async_ensureEnrolled(self) -> EnrollmentOutcome:
        """Make the cluster's operational certificate durable, or say why not.

        Idempotent: safe to call on every start, and safe to call again after a
        crash at any point inside it.

        A row whose key or CSR is corrupt *and* which has no certificate yet is
        recovered here, once, by replacing the identity: see
        `_async_loadEnrollableMaterial`. A row whose key is corrupt but which
        does have a certificate is deliberately left alone -- the cluster UUID
        is already committed to that key, regenerating would be terminal rather
        than a recovery, and this call still returns `ALREADY_ENROLLED`.
        Renewal and token minting will then fail on `unwrap` with the existing
        errors, which is where that damage belongs.
        """
        clusterId = self._config.cluster_id

        identity = await self._store.async_loadIdentity(cluster_id=clusterId)
        if identity is None:
            await self._async_createIdentity()
            identity = await self._store.async_loadIdentity(cluster_id=clusterId)
            if identity is None:
                raise IdentityMissing(
                    f"cluster {clusterId} has no identity row immediately after "
                    f"creating one"
                )

        if identity.certificate_der is not None:
            logger.info("cluster %s is already enrolled", clusterId)
            return EnrollmentOutcome.ALREADY_ENROLLED

        privateKey, csrDer, regenerated = await self._async_loadEnrollableMaterial(
            identity
        )
        enrolledOutcome = (
            EnrollmentOutcome.ENROLLED_AFTER_REGENERATION
            if regenerated
            else EnrollmentOutcome.ENROLLED
        )

        backoffSeconds = self._config.initial_backoff_seconds
        while True:
            # Re-read every attempt: Cluster Manager may replace the Secret
            # while no initial certificate exists, and the mounted file changes
            # underneath a running process.
            bearerToken = self._readBootstrapToken()
            try:
                issued = await self._simApi.async_enrollSecurityController(
                    bearer_token=bearerToken,
                    request=EnrollSecurityControllerRequest(
                        cluster_id=clusterId, csr_der=csrDer
                    ),
                )
            except TransientSimApiError as error:
                # No attempt limit: design section 3 retries until the token
                # expires or the process is torn down by Cluster Manager.
                logger.info(
                    "enrollment of cluster %s hit a transient failure (%s); "
                    "retrying in %.3fs",
                    clusterId,
                    error,
                    backoffSeconds,
                )
                await self._sleep(backoffSeconds)
                backoffSeconds = min(
                    backoffSeconds * 2.0, self._config.max_backoff_seconds
                )
                continue
            except Unauthorized:
                logger.info(
                    "the bootstrap token for cluster %s was rejected; waiting for a "
                    "refreshed Secret is the caller's decision",
                    clusterId,
                )
                return EnrollmentOutcome.BOOTSTRAP_TOKEN_EXPIRED
            except AlreadyCertifiedDifferentCsr:
                # Two very different states share this one code, and the row
                # tells them apart. Read it again *now*, after the refusal,
                # because the whole question is whether something changed while
                # this request was in flight.
                current = await self._store.async_loadIdentity(
                    cluster_id=clusterId
                )
                if current is None or (
                    current.certificate_der is None
                    and current.enrollment_csr_der == csrDer
                ):
                    # Nobody won. The row is still uncertified and still
                    # carries the bytes this process sent, so the key the
                    # Service Identity Manager has certified is one this
                    # cluster does not hold and cannot get back: the backend is
                    # already committed. No attempt changes that.
                    raise EnrollmentDifferentCsrCommitted(
                        f"the Service Identity Manager holds a certificate for "
                        f"a CSR cluster {clusterId} no longer has, and this "
                        f"cluster's identity row is unchanged and still "
                        f"uncertified, so no attempt can recover it; the "
                        f"cluster must be reprovisioned"
                    )
                # A peer Security Controller for this cluster won the race: the
                # row now holds a certificate, or holds a different CSR the
                # peer is enrolling. Either way the next attempt reads the
                # winner's row, so this is retryable and not an operator's
                # problem.
                logger.info(
                    "cluster %s was certified against another CSR; the identity "
                    "row has moved on and the next attempt reads it",
                    clusterId,
                )
                return EnrollmentOutcome.REJECTED_DIFFERENT_CSR

            # Invariant 3: verify before trusting, and before storing. Both
            # halves of usable -- the leaf profile identity design 4.1 requires
            # and the key it certifies -- because a certificate stored here is
            # one health reporting mints with immediately afterwards, and one
            # that is not a delegation leaf fails there instead, as a
            # `ValueError` out of the minter naming nothing about who has to
            # fix it.
            refusal = delegationCertificateRefusal(
                certificate_der=issued.certificate_der, private_key=privateKey
            )
            if refusal is not None:
                raise EnrollmentCertificateMismatch(
                    f"the certificate returned for cluster {clusterId} is not "
                    f"usable ({refusal}); it certifies a key this cluster does "
                    f"not hold, or it is not the delegation leaf profile of "
                    f"identity design 4.1 that SIM design §8 obliges the "
                    f"Service Identity Manager to issue. Nothing was stored"
                )

            # `csrDer` is the bytes this certificate was requested for, and the
            # store writes only to the row still carrying them: a row replaced
            # while this request was in flight is a different identity, and this
            # certificate does not certify its key.
            try:
                await self._store.async_storeCertificate(
                    cluster_id=clusterId,
                    certificate_der=issued.certificate_der,
                    issued_at=issued.issued_at,
                    expires_at=issued.expires_at,
                    enrollment_csr_der=csrDer,
                )
            except EnrollmentRowReplaced as error:
                # Terminal for this process, and correctly so. Another Security
                # Controller for this cluster replaced the row while this
                # request was in flight, which means the certificate in hand
                # certifies a key the row no longer holds. Storing it would
                # produce a row that looks enrolled and cannot prove possession
                # of anything. Dropping it costs nothing: the CSR now on the row
                # has never been sent, so whichever process owns it enrolls it.
                raise EnrollmentIntegrityError(
                    f"the certificate issued for cluster {clusterId} was "
                    f"discarded: {error}"
                ) from error
            logger.info(
                "cluster %s is enrolled; its certificate expires at %s",
                clusterId,
                issued.expires_at,
            )
            return enrolledOutcome

    # ----------------------------------------------------------------- private

    async def _async_loadEnrollableMaterial(
        self, identity: IdentityRecord
    ) -> Tuple[ed25519.Ed25519PrivateKey, bytes, bool]:
        """The key and CSR bytes to enroll with, replacing them if they are junk.

        Returns `(private_key, csr_der, regenerated)`. `csr_der` is always the
        bytes on the row -- invariant 2 -- never a CSR this process built and
        kept in memory.

        The check is local and runs before the first request because the
        alternative is a crash loop: the Service Identity Manager answers a
        corrupt CSR with a plain rejection, which is indistinguishable from a
        contract bug, and every restart replays the same bytes to the same
        answer.

        Regeneration is bounded to one attempt per **process**, not per call.
        A second unreadable uncertified row -- whether it is the row this method
        just wrote, or a row a later enrollment attempt finds unreadable again
        -- raises `EnrollmentRegenerationExhausted`, which the binary treats as
        terminal. Something outside this process is making the row unreadable,
        and a stream of new keys is the one response that makes it worse.
        """
        clusterId = self._config.cluster_id

        material = self._enrollableMaterial(identity)
        if material is not None:
            return material[0], material[1], False

        if self._regeneratedIdentity:
            raise EnrollmentRegenerationExhausted(
                f"the operational key and CSR persisted for cluster {clusterId} "
                f"are unusable again after this process already replaced them "
                f"once; whatever is making the row unreadable -- a corrupted "
                f"column, or a peer Security Controller holding a different "
                f"cluster secret -- is still doing it, and minting a second key "
                f"would churn this cluster's identity instead of fixing it"
            )
        await self._async_regenerateIdentity()
        # After the write returns, never before it. The budget exists to bound
        # the number of operational keys this process *commits* for the
        # cluster, and a `replaceUnenrolledIdentity` that raised committed
        # nothing -- a dropped connection, a timeout, a peer that certified the
        # row first. Spending the budget on it burned the one recovery this
        # process had on an attempt that never touched the row, and left the
        # pod terminal at `EnrollmentRegenerationExhausted` reporting a
        # replacement that did not happen. Setting it here keeps the bound
        # exactly what it claims to be: one replacement per process, counted in
        # replacements rather than in attempts to make one.
        self._regeneratedIdentity = True
        replaced = await self._store.async_loadIdentity(cluster_id=clusterId)
        if replaced is None:
            raise IdentityMissing(
                f"cluster {clusterId} has no identity row immediately after "
                f"replacing one"
            )
        material = self._enrollableMaterial(replaced)
        if material is None:
            raise EnrollmentRegenerationExhausted(
                f"the operational key and CSR persisted for cluster {clusterId} "
                f"are still unusable after this process replaced them once; the "
                f"Security database is corrupting them faster than enrollment "
                f"can regenerate them"
            )
        return material[0], material[1], True

    def _enrollableMaterial(
        self, identity: IdentityRecord
    ) -> Optional[Tuple[ed25519.Ed25519PrivateKey, bytes]]:
        """Unwrap the key and check the CSR against it; `None` if either fails.

        Only two things answer `None`, and both mean the bytes are unusable to
        *everyone*: an unwrap that failed, and a CSR that does not match the
        key it is stored beside. Nothing was ever certified over them -- this
        method only runs before enrollment completes -- so a fresh key and CSR
        is the only way forward.

        A key wrapped under a scheme this binary does not implement is not one
        of those, and it raises `EnrollmentWrapSchemeMismatch` instead. Those
        bytes are fine; a peer binary can read them. Regenerating would mint a
        second key for a cluster that already has a good one, and the peer's
        enrollment would then be refused with `ALREADY_CERTIFIED_DIFFERENT_CSR`
        -- terminal for a cluster that had nothing wrong with it. This binary
        stops instead.

        The ERROR log names the column that failed and the cluster, and nothing
        else: no key bytes, no wrapped bytes, no CSR bytes. For a scheme
        mismatch it also names both schemes, because those two names are the
        whole diagnosis.
        """
        clusterId = self._config.cluster_id
        try:
            privateKey = unwrapRecord(
                self._wrapper,
                wrapped_private_key=identity.wrapped_private_key,
                wrap_scheme=identity.wrap_scheme,
            )
        except WrapSchemeMismatchError as error:
            logger.error(
                "the identity row for cluster %s is wrapped under scheme %s but "
                "this Security Controller wraps under %s; it cannot enroll and "
                "will not regenerate, because those bytes are usable by a peer "
                "binary and a second key would refuse that peer permanently",
                clusterId,
                error.found,
                error.expected,
            )
            raise EnrollmentWrapSchemeMismatch(
                cluster_id=clusterId,
                expected=error.expected,
                found=error.found,
            ) from error
        except KeyUnwrapError as error:
            logger.error(
                "the wrapped_private_key column for cluster %s does not unwrap "
                "(%s); the identity cannot enroll with it",
                clusterId,
                error,
            )
            return None
        if not csrMatchesKey(
            csr_der=identity.enrollment_csr_der, private_key=privateKey
        ):
            logger.error(
                "the enrollment_csr_der column for cluster %s is not a valid CSR "
                "for the persisted key; the identity cannot enroll with it",
                clusterId,
            )
            return None
        return privateKey, identity.enrollment_csr_der

    async def _async_regenerateIdentity(self) -> None:
        """Replace an uncertified, unusable identity with a fresh key and CSR.

        Safe only because the Service Identity Manager keys enrollment on a
        hash of the CSR and has committed nothing while `certificate_der` is
        `NULL`; the store enforces that predicate in the UPDATE itself. If a
        certificate did get committed for the old CSR without reaching us, the
        new CSR is answered with `ALREADY_CERTIFIED_DIFFERENT_CSR`, and because
        the row this process just wrote is its own and uncertified, that lands
        on the terminal half -- `EnrollmentDifferentCsrCommitted`, the same
        answer the cluster would have received anyway once its bytes were
        destroyed.
        """
        clusterId = self._config.cluster_id
        privateKey = generateOperationalKey()
        csrDer = buildCsr(
            private_key=privateKey,
            subject_principal=securityControllerPrincipal(clusterId),
        )
        await self._store.async_replaceUnenrolledIdentity(
            cluster_id=clusterId,
            wrapped_private_key=self._wrapper.wrap(privateKey),
            wrap_scheme=self._wrapper.scheme,
            enrollment_csr_der=csrDer,
        )
        logger.error(
            "replaced the corrupt, uncertified operational identity of cluster "
            "%s with a freshly generated key and CSR",
            clusterId,
        )

    async def _async_createIdentity(self) -> None:
        """Generate the operational key and commit it with its exact CSR.

        Losing the insert race is normal, not an error. A Deployment rolling
        update runs the new pod alongside the old one, so two Security
        Controllers can reach this line for the same never-enrolled cluster.
        The insert is the arbiter: whoever wins owns the key, and the loser
        must adopt that row rather than raise, because its own generated key is
        worthless -- the cluster UUID is already committed to the winner's CSR.
        The caller reloads afterwards either way, so nothing here has to return
        which branch happened.
        """
        clusterId = self._config.cluster_id
        privateKey = generateOperationalKey()
        csrDer = buildCsr(
            private_key=privateKey,
            subject_principal=securityControllerPrincipal(clusterId),
        )
        try:
            await self._store.async_createIdentity(
                cluster_id=clusterId,
                wrapped_private_key=self._wrapper.wrap(privateKey),
                wrap_scheme=self._wrapper.scheme,
                enrollment_csr_der=csrDer,
            )
        except IdentityAlreadyExists:
            logger.info(
                "another process created the operational identity for cluster %s "
                "first; enrolling with the key it persisted",
                clusterId,
            )
            return
        logger.info(
            "generated an operational key for cluster %s before contacting the "
            "Service Identity Manager",
            clusterId,
        )

    def _readBootstrapToken(self) -> str:
        """Read the mounted bootstrap-token Secret.

        A missing file is not handled here: the Secret is a deployment
        precondition, and inventing a retry for it would hide a broken mount
        behind an enrollment that never finishes.
        """
        token = self._config.bootstrap_token_path.read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError(
                f"the bootstrap token file {self._config.bootstrap_token_path} is empty"
            )
        return token
