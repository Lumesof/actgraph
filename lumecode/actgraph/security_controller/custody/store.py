"""Persistence for Security Controller key custody.

`SecurityStore` is the only code that touches the Security database ORM. It
exists so the rest of the Security Controller talks in records and never in
SQLAlchemy, and so the ordering guarantees of the design live in one place:

- the operational key and the exact CSR bytes are written before any network
  call, and `async_createIdentity` never updates an existing row, because a
  cluster UUID is permanently committed to its first key (design §3). The one
  narrow exception is `async_replaceUnenrolledIdentity`, which replaces a row
  only while `certificate_der IS NULL` -- that is, only while nothing has been
  committed for the cluster;
- promotion of a replacement key is one transaction, so a crash can never leave
  an identity row holding a key whose replacement row has already been dropped
  (design §4).

Log lines here name a cluster or a principal. They never carry key material,
wrapped bytes, or CSR bytes.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Optional, Sequence
import logging
import uuid

from sqlalchemy import delete, func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.base.python.sqldb import crdb_async_utils as sqldb_utils
from lumecode.crdb.schemas.security_controller.db_orm_models import (
    TabInfrastructureIdentities,
    TabOriginIdentities,
    TabSecurityControllerIdentity,
    TabSecurityControllerReplacement,
)

logger = logging.getLogger(__name__)

#: The primary key of `tab_security_controller_replacement`, one row per
#: cluster. PostgreSQL names an unnamed primary key `<table>_pkey`, and the
#: schema declares it unnamed; this constant is what tells a genuine
#: renewal-in-flight race apart from any other constraint on that table.
REPLACEMENT_PRIMARY_KEY_CONSTRAINT = "tab_security_controller_replacement_pkey"

#: `tab_origin_identities`' partial unique index allowing at most one PENDING
#: or ISSUED row per cluster (design §6.1).
ORIGIN_IN_FLIGHT_CONSTRAINT = "uq__origin_identities__in_flight"

#: The `state` values of `tab_origin_identities`, in lifecycle order.
ORIGIN_STATE_PENDING = "PENDING"
ORIGIN_STATE_ISSUED = "ISSUED"
ORIGIN_STATE_INSTALLED = "INSTALLED"
ORIGIN_STATE_RETIRED = "RETIRED"
ORIGIN_IN_FLIGHT_STATES = (ORIGIN_STATE_PENDING, ORIGIN_STATE_ISSUED)


class SecurityStoreError(Exception):
    """Base for every failure `SecurityStore` reports."""


class IdentityAlreadyExists(SecurityStoreError):
    """The cluster already has an operational identity row.

    Terminal. The cluster UUID is committed to the key already stored; a second
    key would produce a CSR the Service Identity Manager permanently rejects.
    """


class IdentityMissing(SecurityStoreError):
    """An operation expected an identity row for this cluster and found none."""


class IdentityNotReplaceable(SecurityStoreError):
    """The identity row could not be replaced because it is already certified.

    Replacing an unenrolled identity is only safe while the Service Identity
    Manager has committed nothing for the cluster, which locally is exactly the
    state `certificate_der IS NULL` describes. Once a certificate exists the
    cluster UUID is bound to that key forever, so this is terminal: the caller
    must not retry, and must not fall back to writing the row unconditionally.
    """


class EnrollmentRowReplaced(SecurityStoreError):
    """A certificate came back for a CSR the identity row no longer carries.

    Enrollment replaces an unenrolled row's key and CSR when the stored bytes
    are unusable, and that can happen while a certificate request for the old
    bytes is in flight. Writing the certificate anyway would bind it to a row
    whose key it does not certify. The certificate is dropped instead; the CSR
    now on the row has never been sent, so the next pass enrolls it normally.
    """


class ReplacementAlreadyExists(SecurityStoreError):
    """A renewal is already in flight for this cluster."""


class ReplacementMissing(SecurityStoreError):
    """Promotion was asked for a replacement row that does not exist."""


class ReplacementRowReplaced(SecurityStoreError):
    """A rotation came back for a replacement row that is no longer there.

    The replacement row is discarded and regenerated whenever its bytes are
    provably unusable -- a key that will not unwrap, a CSR that is not a CSR
    for that key, a row wrapped under a scheme this binary does not implement
    -- and that discard can happen in a peer process while a rotation for the
    old bytes is in flight. Copying the returned certificate onto the identity
    row anyway would bind a certificate over one key to a row now holding
    another, which is an identity that cannot prove possession of anything.
    Nothing is promoted; the response is dropped and the next tick re-evaluates
    whatever replacement is on the row then.
    """


class PendingKeyReplaced(SecurityStoreError):
    """A certificate came back for a pending key the row no longer carries.

    The pending key slot of fresh-key renewal (design §6) is regenerated on a
    conflict, and a peer can do that while a certification of the old slot is
    in flight. Swapping the returned certificate in anyway would put a
    certificate over one key beside another. Nothing is swapped; the next tick
    certifies whatever slot the row holds then.
    """


class OriginIdentityInFlight(SecurityStoreError):
    """The cluster already has an origin key in flight (PENDING or ISSUED).

    The partial unique index `uq__origin_identities__in_flight` refused the
    insert. The caller resumes the row already there rather than adding one.
    """


class OriginIdentityMissing(SecurityStoreError):
    """No origin row with this CSR hash is in the state the write requires."""


@dataclass(frozen=True)
class IdentityRecord:
    """One row of `tab_security_controller_identity`."""

    cluster_id: uuid.UUID
    wrapped_private_key: bytes
    wrap_scheme: str
    enrollment_csr_der: bytes
    certificate_der: Optional[bytes]
    certificate_issued_at: Optional[datetime]
    certificate_expires_at: Optional[datetime]
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ReplacementRecord:
    """One row of `tab_security_controller_replacement`."""

    cluster_id: uuid.UUID
    wrapped_private_key: bytes
    wrap_scheme: str
    csr_der: bytes
    created_at: datetime


@dataclass(frozen=True)
class InfrastructureRecord:
    """One row of `tab_infrastructure_identities`."""

    principal: str
    wrapped_private_key: bytes
    wrap_scheme: str
    certificate_der: Optional[bytes]
    certificate_issued_at: Optional[datetime]
    certificate_expires_at: Optional[datetime]
    created_at: datetime
    updated_at: datetime
    #: The pending key slot of fresh-key renewal (design §6): the next key, its
    #: wrap scheme and its CSR, written before the certify call and moved into
    #: the live columns by the swap. All three set together, or all `None`.
    pending_wrapped_private_key: Optional[bytes] = None
    pending_wrap_scheme: Optional[str] = None
    pending_csr_der: Optional[bytes] = None


@dataclass(frozen=True)
class OriginIdentityRecord:
    """One row of `tab_origin_identities`."""

    csr_hash: str
    cluster_id: uuid.UUID
    wrapped_private_key: bytes
    wrap_scheme: str
    key_algorithm: str
    csr_der: bytes
    state: str
    chain_pem: Optional[str]
    certificate_issued_at: Optional[datetime]
    certificate_expires_at: Optional[datetime]
    submitted_at: Optional[datetime]
    last_polled_at: Optional[datetime]
    installed_at: Optional[datetime]
    created_at: datetime
    updated_at: datetime


class SecurityStore:
    """Reads and writes the Security database."""

    def __init__(self, *, session_maker: async_sessionmaker[AsyncSession]) -> None:
        self._sessionMaker = session_maker

    # ------------------------------------------------- Security Controller key

    async def async_loadIdentity(
        self, *, cluster_id: uuid.UUID
    ) -> Optional[IdentityRecord]:
        """The cluster's operational identity row, or `None` before enrollment."""
        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabSecurityControllerIdentity).where(
                        TabSecurityControllerIdentity.cluster_id == cluster_id
                    )
                )
            ).scalar_one_or_none()
        return None if row is None else _identityRecord(row)

    async def async_createIdentity(
        self,
        *,
        cluster_id: uuid.UUID,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        enrollment_csr_der: bytes,
    ) -> None:
        """Insert the operational key and the exact enrollment CSR bytes.

        Insert only: a second call for the same cluster raises
        `IdentityAlreadyExists` and leaves the stored key untouched.
        """
        try:
            async with sqldb_utils.async_transactionContext(
                self._sessionMaker
            ) as txContext:
                await txContext.session.execute(
                    insert(TabSecurityControllerIdentity).values(
                        cluster_id=cluster_id,
                        wrapped_private_key=wrapped_private_key,
                        wrap_scheme=wrap_scheme,
                        enrollment_csr_der=enrollment_csr_der,
                    )
                )
        except sqldb_utils.IntegrityError as error:
            raise IdentityAlreadyExists(
                f"cluster {cluster_id} already has an operational identity"
            ) from error
        logger.info("created the operational identity for cluster %s", cluster_id)

    async def async_replaceUnenrolledIdentity(
        self,
        *,
        cluster_id: uuid.UUID,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        enrollment_csr_der: bytes,
    ) -> None:
        """Swap a not-yet-certified identity for a freshly generated one.

        The recovery half of design §3, invariant 2. `async_createIdentity`
        refuses to touch an existing row on purpose; this is the one narrow
        exception, for a row whose persisted bytes are provably unusable and
        which the Service Identity Manager has therefore never certified.

        The `certificate_der IS NULL` predicate is part of the UPDATE, not a
        read followed by a write, so a certificate committed concurrently
        cannot be overwritten by a racing recovery. Zero rows updated means
        either a certificate appeared or the row is gone; both raise
        `IdentityNotReplaceable` and neither is retried.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                update(TabSecurityControllerIdentity)
                .where(TabSecurityControllerIdentity.cluster_id == cluster_id)
                .where(TabSecurityControllerIdentity.certificate_der.is_(None))
                .values(
                    wrapped_private_key=wrapped_private_key,
                    wrap_scheme=wrap_scheme,
                    enrollment_csr_der=enrollment_csr_der,
                    updated_at=func.now(),
                )
            )
            if result.rowcount == 0:
                raise IdentityNotReplaceable(
                    f"cluster {cluster_id} has no uncertified identity row to "
                    f"replace: it is already certified, or the row is missing"
                )
        logger.info(
            "replaced the uncertified operational identity for cluster %s",
            cluster_id,
        )

    async def async_storeCertificate(
        self,
        *,
        cluster_id: uuid.UUID,
        certificate_der: bytes,
        issued_at: datetime,
        expires_at: datetime,
        enrollment_csr_der: bytes,
    ) -> None:
        """Record the certificate the Service Identity Manager issued.

        Predicated on `enrollment_csr_der` -- the exact bytes the certificate
        was requested for -- and not on `cluster_id` alone. Enrollment can
        replace an unenrolled row's key and CSR between the moment a
        certificate is requested and the moment it comes back, and a write
        keyed only on the cluster would land that certificate on the *new* row:
        a certificate over a key the row no longer holds, and an identity that
        cannot prove possession of anything. The row would look enrolled, and
        every use of it would fail somewhere further away.

        A rowcount of zero therefore means the row moved under this enrollment,
        not that the cluster is missing, and it raises rather than passing
        silently: the certificate is discarded, the CSR that is now on the row
        stays replayable, and the next pass enrolls it.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                update(TabSecurityControllerIdentity)
                .where(
                    (TabSecurityControllerIdentity.cluster_id == cluster_id)
                    & (
                        TabSecurityControllerIdentity.enrollment_csr_der
                        == enrollment_csr_der
                    )
                )
                .values(
                    certificate_der=certificate_der,
                    certificate_issued_at=issued_at,
                    certificate_expires_at=expires_at,
                    updated_at=func.now(),
                )
            )
            if result.rowcount == 0:
                # Two different failures land here, and an operator needs them
                # apart: no row at all is a cluster that was never created, a
                # row carrying other CSR bytes is a row that moved under an
                # enrollment in flight. Read inside the same transaction, so
                # the answer describes the state the UPDATE just failed against.
                present = (
                    await txContext.session.execute(
                        select(TabSecurityControllerIdentity.cluster_id).where(
                            TabSecurityControllerIdentity.cluster_id == cluster_id
                        )
                    )
                ).scalar_one_or_none()
                if present is None:
                    raise IdentityMissing(
                        f"cluster {cluster_id} has no operational identity to "
                        f"certify"
                    )
                raise EnrollmentRowReplaced(
                    f"the identity row for cluster {cluster_id} no longer "
                    f"carries the CSR this certificate was issued for; it was "
                    f"replaced while enrollment was in flight, so the "
                    f"certificate is discarded"
                )
        logger.info("stored the operational certificate for cluster %s", cluster_id)

    # ------------------------------------------------------------- replacement

    async def async_loadReplacement(
        self, *, cluster_id: uuid.UUID
    ) -> Optional[ReplacementRecord]:
        """The renewal in flight for this cluster, or `None`."""
        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabSecurityControllerReplacement).where(
                        TabSecurityControllerReplacement.cluster_id == cluster_id
                    )
                )
            ).scalar_one_or_none()
        return None if row is None else _replacementRecord(row)

    async def async_createReplacement(
        self,
        *,
        cluster_id: uuid.UUID,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        csr_der: bytes,
    ) -> None:
        """Persist a replacement key and its CSR before the rotation call."""
        try:
            async with sqldb_utils.async_transactionContext(
                self._sessionMaker
            ) as txContext:
                await txContext.session.execute(
                    insert(TabSecurityControllerReplacement).values(
                        cluster_id=cluster_id,
                        wrapped_private_key=wrapped_private_key,
                        wrap_scheme=wrap_scheme,
                        csr_der=csr_der,
                    )
                )
        except sqldb_utils.IntegrityError as error:
            if not _isReplacementPrimaryKeyConflict(error):
                # Not a race. `tab_security_controller_replacement` also
                # carries a check constraint on `wrap_scheme`, and any future
                # constraint on it lands here too; reporting one of those as
                # "a renewal is already in flight" would send the caller to
                # look for a concurrent renewal that never existed, and the
                # renewal loop's own handling of the race would swallow the
                # real defect. The constraint name is the whole test, exactly
                # as `WorkloadStore._isNamespaceNameConflict` does it.
                raise
            raise ReplacementAlreadyExists(
                f"cluster {cluster_id} already has a replacement key in flight"
            ) from error
        logger.info("created a replacement key for cluster %s", cluster_id)

    async def async_deleteReplacement(self, *, cluster_id: uuid.UUID) -> bool:
        """Drop the renewal in flight. Returns whether a row was there.

        The renewal counterpart of `async_replaceUnenrolledIdentity`: a
        replacement row whose key or CSR is provably unusable can only ever
        produce a rotation the Service Identity Manager rejects, so it is
        discarded and the next attempt generates a fresh one. Unlike the
        identity row this is safe by construction -- rotation is not one-shot,
        the current certificate is still the credential, and nothing is
        committed to a replacement CSR until it is promoted.

        Idempotent: deleting a row that is not there is not an error.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                delete(TabSecurityControllerReplacement).where(
                    TabSecurityControllerReplacement.cluster_id == cluster_id
                )
            )
            deleted = result.rowcount > 0
        if deleted:
            logger.info("deleted the replacement key for cluster %s", cluster_id)
        return deleted

    async def async_promoteReplacement(
        self,
        *,
        cluster_id: uuid.UUID,
        certificate_der: bytes,
        issued_at: datetime,
        expires_at: datetime,
        csr_der: bytes,
    ) -> None:
        """Make the replacement key the operational key, in one transaction.

        Copies the replacement's key and CSR onto the identity row, stores the
        new certificate, and deletes the replacement row. Either all three
        happen or none do: a partial promotion would leave the identity row
        holding a key with no certificate and no way to retry the rotation with
        the same CSR.

        Predicated on `csr_der` -- the exact replacement CSR the rotation was
        issued for -- and not on `cluster_id` alone, for the same reason
        `async_storeCertificate` is predicated on the enrollment CSR. A
        replacement row can be discarded and regenerated by a peer while a
        rotation for the old bytes is in flight, and a promotion keyed only on
        the cluster would copy *whatever replacement row exists now* onto the
        identity: the certificate returned for the old key, over a row holding
        the new one. That row would look renewed and could prove possession of
        nothing.

        No row carrying these bytes therefore raises rather than promoting:
        `ReplacementRowReplaced` when some other replacement is in flight, and
        `ReplacementMissing` when there is none at all.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            session = txContext.session
            replacement = (
                await session.execute(
                    select(TabSecurityControllerReplacement).where(
                        (TabSecurityControllerReplacement.cluster_id == cluster_id)
                        & (TabSecurityControllerReplacement.csr_der == csr_der)
                    )
                )
            ).scalar_one_or_none()
            if replacement is None:
                # Read inside the same transaction, so the answer describes the
                # state this promotion just failed against: no row at all is a
                # rotation with no replacement behind it, a row carrying other
                # CSR bytes is a replacement that moved under a rotation in
                # flight, and the caller reacts differently to each.
                present = (
                    await session.execute(
                        select(TabSecurityControllerReplacement.cluster_id).where(
                            TabSecurityControllerReplacement.cluster_id == cluster_id
                        )
                    )
                ).scalar_one_or_none()
                if present is None:
                    raise ReplacementMissing(
                        f"cluster {cluster_id} has no replacement key to promote"
                    )
                raise ReplacementRowReplaced(
                    f"the replacement row for cluster {cluster_id} no longer "
                    f"carries the CSR this certificate was issued for; it was "
                    f"discarded while the rotation was in flight, so the "
                    f"certificate is not promoted"
                )
            result = await session.execute(
                update(TabSecurityControllerIdentity)
                .where(TabSecurityControllerIdentity.cluster_id == cluster_id)
                .values(
                    wrapped_private_key=replacement.wrapped_private_key,
                    wrap_scheme=replacement.wrap_scheme,
                    enrollment_csr_der=replacement.csr_der,
                    certificate_der=certificate_der,
                    certificate_issued_at=issued_at,
                    certificate_expires_at=expires_at,
                    updated_at=func.now(),
                )
            )
            if result.rowcount == 0:
                raise IdentityMissing(
                    f"cluster {cluster_id} has no operational identity to promote into"
                )
            await session.execute(
                delete(TabSecurityControllerReplacement).where(
                    (TabSecurityControllerReplacement.cluster_id == cluster_id)
                    & (TabSecurityControllerReplacement.csr_der == csr_der)
                )
            )
        logger.info("promoted the replacement key for cluster %s", cluster_id)

    # -------------------------------------------------- infrastructure identity

    async def async_loadInfrastructureIdentity(
        self, *, principal: str
    ) -> Optional[InfrastructureRecord]:
        """The delegated key held for `principal`, or `None`."""
        async with self._sessionMaker() as session:
            row = (
                await session.execute(
                    select(TabInfrastructureIdentities).where(
                        TabInfrastructureIdentities.principal == principal
                    )
                )
            ).scalar_one_or_none()
        return None if row is None else _infrastructureRecord(row)

    async def async_upsertInfrastructureKey(
        self, *, principal: str, wrapped_private_key: bytes, wrap_scheme: str
    ) -> None:
        """Store a freshly generated key for an infrastructure principal.

        Replacing the key clears the certificate columns: the certificate on
        file was issued over the previous public key and is unusable with the
        new one, and leaving it would let a caller present a certificate it
        cannot prove possession of.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            session = txContext.session
            result = await session.execute(
                update(TabInfrastructureIdentities)
                .where(TabInfrastructureIdentities.principal == principal)
                .values(
                    wrapped_private_key=wrapped_private_key,
                    wrap_scheme=wrap_scheme,
                    certificate_der=None,
                    certificate_issued_at=None,
                    certificate_expires_at=None,
                    updated_at=func.now(),
                )
            )
            if result.rowcount == 0:
                await session.execute(
                    insert(TabInfrastructureIdentities).values(
                        principal=principal,
                        wrapped_private_key=wrapped_private_key,
                        wrap_scheme=wrap_scheme,
                    )
                )
        logger.info("stored an infrastructure key for %s", principal)

    async def async_storeInfrastructureCertificate(
        self,
        *,
        principal: str,
        certificate_der: bytes,
        issued_at: datetime,
        expires_at: datetime,
    ) -> None:
        """Record the certificate issued for an infrastructure principal."""
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                update(TabInfrastructureIdentities)
                .where(TabInfrastructureIdentities.principal == principal)
                .values(
                    certificate_der=certificate_der,
                    certificate_issued_at=issued_at,
                    certificate_expires_at=expires_at,
                    updated_at=func.now(),
                )
            )
            if result.rowcount == 0:
                raise IdentityMissing(
                    f"no infrastructure key is held for {principal}"
                )
        logger.info("stored an infrastructure certificate for %s", principal)

    async def async_fillInfrastructurePendingKey(
        self,
        *,
        principal: str,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        csr_der: bytes,
    ) -> bool:
        """Persist a renewal's fresh key and CSR in an empty pending slot.

        Written before the certify call (design §6, "Fresh-key renewal"), so a
        crash between the two resumes with this key rather than generating
        another. Only an empty slot is filled: a filled one is a renewal
        already in flight -- crashed, blocked or retried -- and is reused, not
        overwritten. Returns whether this call filled it.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                update(TabInfrastructureIdentities)
                .where(
                    (TabInfrastructureIdentities.principal == principal)
                    & TabInfrastructureIdentities.pending_csr_der.is_(None)
                )
                .values(
                    pending_wrapped_private_key=wrapped_private_key,
                    pending_wrap_scheme=wrap_scheme,
                    pending_csr_der=csr_der,
                    updated_at=func.now(),
                )
            )
            filled = result.rowcount > 0
        if filled:
            logger.info("stored a pending infrastructure key for %s", principal)
        return filled

    async def async_replaceInfrastructurePendingKey(
        self,
        *,
        principal: str,
        previous_csr_der: bytes,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        csr_der: bytes,
    ) -> bool:
        """Regenerate the pending slot after a conflict, leaving the live key alone.

        Predicated on the CSR the conflict answered, so a slot a peer already
        regenerated is not overwritten a second time. The live key and
        certificate are untouched and keep minting (design §6). Returns
        whether the slot was replaced.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                update(TabInfrastructureIdentities)
                .where(
                    (TabInfrastructureIdentities.principal == principal)
                    & (TabInfrastructureIdentities.pending_csr_der == previous_csr_der)
                )
                .values(
                    pending_wrapped_private_key=wrapped_private_key,
                    pending_wrap_scheme=wrap_scheme,
                    pending_csr_der=csr_der,
                    updated_at=func.now(),
                )
            )
            replaced = result.rowcount > 0
        if replaced:
            logger.info("regenerated the pending infrastructure key for %s", principal)
        return replaced

    async def async_promoteInfrastructurePendingKey(
        self,
        *,
        principal: str,
        csr_der: bytes,
        certificate_der: bytes,
        issued_at: datetime,
        expires_at: datetime,
    ) -> None:
        """Swap the pending key in with its certificate, in one write.

        The pending key and scheme become the live ones, the certificate is
        stored, and the slot is cleared, in a single UPDATE: the old private key
        is discarded by it (design §6). Predicated on `csr_der`, the exact CSR
        the certificate was issued for, as `async_promoteReplacement` is; a slot
        that no longer carries it raises `PendingKeyReplaced`.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                update(TabInfrastructureIdentities)
                .where(
                    (TabInfrastructureIdentities.principal == principal)
                    & (TabInfrastructureIdentities.pending_csr_der == csr_der)
                )
                .values(
                    wrapped_private_key=TabInfrastructureIdentities.pending_wrapped_private_key,
                    wrap_scheme=TabInfrastructureIdentities.pending_wrap_scheme,
                    certificate_der=certificate_der,
                    certificate_issued_at=issued_at,
                    certificate_expires_at=expires_at,
                    pending_wrapped_private_key=None,
                    pending_wrap_scheme=None,
                    pending_csr_der=None,
                    updated_at=func.now(),
                )
            )
            if result.rowcount == 0:
                raise PendingKeyReplaced(
                    f"the pending key slot for {principal} no longer carries the "
                    f"CSR this certificate was issued for; nothing was swapped"
                )
        logger.info("swapped in the renewed infrastructure key for %s", principal)


    # ---------------------------------------------------------- origin identity

    async def async_loadOriginIdentities(
        self, *, cluster_id: uuid.UUID
    ) -> list[OriginIdentityRecord]:
        """Every origin row for the cluster, oldest first."""
        async with self._sessionMaker() as session:
            rows = (
                (
                    await session.execute(
                        select(TabOriginIdentities)
                        .where(TabOriginIdentities.cluster_id == cluster_id)
                        .order_by(TabOriginIdentities.created_at)
                    )
                )
                .scalars()
                .all()
            )
        return [_originIdentityRecord(row) for row in rows]

    async def async_createOriginIdentity(
        self,
        *,
        csr_hash: str,
        cluster_id: uuid.UUID,
        wrapped_private_key: bytes,
        wrap_scheme: str,
        key_algorithm: str,
        csr_der: bytes,
    ) -> None:
        """Persist a fresh origin key and its CSR as PENDING, before submission.

        Refuses with `OriginIdentityInFlight` when the cluster already has a
        PENDING or ISSUED row: the partial unique index decides, so two
        processes cannot both start a key. Any other integrity error -- a CHECK
        on the scheme or algorithm -- propagates unchanged.
        """
        try:
            async with sqldb_utils.async_transactionContext(
                self._sessionMaker
            ) as txContext:
                await txContext.session.execute(
                    insert(TabOriginIdentities).values(
                        csr_hash=csr_hash,
                        cluster_id=cluster_id,
                        wrapped_private_key=wrapped_private_key,
                        wrap_scheme=wrap_scheme,
                        key_algorithm=key_algorithm,
                        csr_der=csr_der,
                        state=ORIGIN_STATE_PENDING,
                    )
                )
        except sqldb_utils.IntegrityError as error:
            if not _isConstraintConflict(error, ORIGIN_IN_FLIGHT_CONSTRAINT):
                raise
            raise OriginIdentityInFlight(
                f"cluster {cluster_id} already has an origin key in flight"
            ) from error
        logger.info("created an origin key for cluster %s", cluster_id)

    async def async_markOriginSubmitted(
        self, *, csr_hash: str, submitted_at: datetime
    ) -> None:
        """Record that `SubmitOriginCsr` acknowledged this PENDING row's CSR."""
        await self._async_updateOrigin(
            csr_hash=csr_hash,
            states=(ORIGIN_STATE_PENDING,),
            values={"submitted_at": submitted_at},
        )

    async def async_storeOriginChain(
        self,
        *,
        csr_hash: str,
        chain_pem: str,
        issued_at: datetime,
        expires_at: datetime,
    ) -> None:
        """Store the verified chain on a PENDING row, which becomes ISSUED."""
        await self._async_updateOrigin(
            csr_hash=csr_hash,
            states=(ORIGIN_STATE_PENDING,),
            values={
                "state": ORIGIN_STATE_ISSUED,
                "chain_pem": chain_pem,
                "certificate_issued_at": issued_at,
                "certificate_expires_at": expires_at,
            },
        )

    async def async_markOriginInstalled(
        self, *, csr_hash: str, installed_at: datetime
    ) -> None:
        """Record that the origin Secret now holds this row's key and chain.

        An ISSUED row becomes INSTALLED and the cluster's previous INSTALLED
        row, if any, becomes RETIRED, in one transaction: the retirement runs
        first because the partial unique index admits one INSTALLED row per
        cluster. Any other state raises `OriginIdentityMissing`.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            session = txContext.session
            row = (
                await session.execute(
                    select(TabOriginIdentities)
                    .where(TabOriginIdentities.csr_hash == csr_hash)
                    .with_for_update()
                )
            ).scalar_one_or_none()
            if row is None or row.state != ORIGIN_STATE_ISSUED:
                raise OriginIdentityMissing(
                    f"no ISSUED origin row {csr_hash} to mark installed"
                )
            await session.execute(
                update(TabOriginIdentities)
                .where(TabOriginIdentities.cluster_id == row.cluster_id)
                .where(TabOriginIdentities.state == ORIGIN_STATE_INSTALLED)
                .values(state=ORIGIN_STATE_RETIRED, updated_at=func.now())
            )
            await session.execute(
                update(TabOriginIdentities)
                .where(TabOriginIdentities.csr_hash == csr_hash)
                .values(
                    state=ORIGIN_STATE_INSTALLED,
                    installed_at=installed_at,
                    updated_at=func.now(),
                )
            )
        logger.info("marked origin key %s installed", csr_hash)

    async def async_retireInstalledOriginIdentity(self, *, cluster_id: uuid.UUID) -> bool:
        """Mark the cluster's INSTALLED row RETIRED. Returns whether one was.

        For the definitive "not reachable" refusal, whose cleared Secret no
        longer holds that row's chain. The row keeps its chain, so it is reaped
        by `async_deleteRetiredOriginIdentities` at expiry like any other
        retired row. In-flight rows are untouched.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                update(TabOriginIdentities)
                .where(TabOriginIdentities.cluster_id == cluster_id)
                .where(TabOriginIdentities.state == ORIGIN_STATE_INSTALLED)
                .values(state=ORIGIN_STATE_RETIRED, updated_at=func.now())
            )
            retired = result.rowcount > 0
        if retired:
            logger.info("retired the installed origin key of cluster %s", cluster_id)
        return retired

    async def async_discardOriginIdentity(self, *, csr_hash: str) -> bool:
        """Delete an in-flight (PENDING or ISSUED) row. Returns whether one was.

        A DELETE, never a retirement: RETIRED is only ever a formerly INSTALLED
        row, and always carries a chain. A discarded key was
        never in the Secret, so nothing about it is worth keeping.
        """
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                delete(TabOriginIdentities)
                .where(TabOriginIdentities.csr_hash == csr_hash)
                .where(TabOriginIdentities.state.in_(ORIGIN_IN_FLIGHT_STATES))
            )
            deleted = result.rowcount > 0
        if deleted:
            logger.info("discarded origin key %s", csr_hash)
        return deleted

    async def async_deleteRetiredOriginIdentities(self, *, before: datetime) -> int:
        """Delete RETIRED rows whose certificate expired before `before`."""
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                delete(TabOriginIdentities)
                .where(TabOriginIdentities.state == ORIGIN_STATE_RETIRED)
                .where(TabOriginIdentities.certificate_expires_at < before)
            )
            deleted = int(result.rowcount)
        if deleted:
            logger.info("deleted %d expired retired origin keys", deleted)
        return deleted

    async def _async_updateOrigin(
        self, *, csr_hash: str, states: Sequence[str], values: dict
    ) -> None:
        async with sqldb_utils.async_transactionContext(
            self._sessionMaker
        ) as txContext:
            result = await txContext.session.execute(
                update(TabOriginIdentities)
                .where(TabOriginIdentities.csr_hash == csr_hash)
                .where(TabOriginIdentities.state.in_(tuple(states)))
                .values(**values, updated_at=func.now())
            )
            if result.rowcount == 0:
                raise OriginIdentityMissing(
                    f"no origin row {csr_hash} in state {', '.join(states)}"
                )


def _identityRecord(row: TabSecurityControllerIdentity) -> IdentityRecord:
    return IdentityRecord(
        cluster_id=row.cluster_id,
        wrapped_private_key=row.wrapped_private_key,
        wrap_scheme=row.wrap_scheme,
        enrollment_csr_der=row.enrollment_csr_der,
        certificate_der=row.certificate_der,
        certificate_issued_at=row.certificate_issued_at,
        certificate_expires_at=row.certificate_expires_at,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _replacementRecord(row: TabSecurityControllerReplacement) -> ReplacementRecord:
    return ReplacementRecord(
        cluster_id=row.cluster_id,
        wrapped_private_key=row.wrapped_private_key,
        wrap_scheme=row.wrap_scheme,
        csr_der=row.csr_der,
        created_at=row.created_at,
    )


def _infrastructureRecord(row: TabInfrastructureIdentities) -> InfrastructureRecord:
    return InfrastructureRecord(
        principal=row.principal,
        wrapped_private_key=row.wrapped_private_key,
        wrap_scheme=row.wrap_scheme,
        certificate_der=row.certificate_der,
        certificate_issued_at=row.certificate_issued_at,
        certificate_expires_at=row.certificate_expires_at,
        created_at=row.created_at,
        updated_at=row.updated_at,
        pending_wrapped_private_key=row.pending_wrapped_private_key,
        pending_wrap_scheme=row.pending_wrap_scheme,
        pending_csr_der=row.pending_csr_der,
    )


def _originIdentityRecord(row: TabOriginIdentities) -> OriginIdentityRecord:
    return OriginIdentityRecord(
        csr_hash=row.csr_hash,
        cluster_id=row.cluster_id,
        wrapped_private_key=row.wrapped_private_key,
        wrap_scheme=row.wrap_scheme,
        key_algorithm=row.key_algorithm,
        csr_der=row.csr_der,
        state=row.state,
        chain_pem=row.chain_pem,
        certificate_issued_at=row.certificate_issued_at,
        certificate_expires_at=row.certificate_expires_at,
        submitted_at=row.submitted_at,
        last_polled_at=row.last_polled_at,
        installed_at=row.installed_at,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _isReplacementPrimaryKeyConflict(error: Exception) -> bool:
    """Whether this integrity error is the replacement primary key."""
    return _isConstraintConflict(error, REPLACEMENT_PRIMARY_KEY_CONSTRAINT)


def _isConstraintConflict(error: Exception, constraint_name: str) -> bool:
    """Whether this integrity error names `constraint_name`.

    asyncpg raises `UniqueViolationError` carrying the offending constraint in
    `constraint_name`; SQLAlchemy wraps it, so the attribute is looked for on
    the wrapper's `orig` and then along the `__cause__` chain, which is what
    makes this survive a driver that nests one more level. Same walk, and same
    reasoning, as `workload/store.py`'s `_isNamespaceNameConflict`.
    """
    seen: set[int] = set()
    candidate: Optional[BaseException] = error
    while candidate is not None and id(candidate) not in seen:
        seen.add(id(candidate))
        if getattr(candidate, "constraint_name", None) == constraint_name:
            return True
        nextCandidate = getattr(candidate, "orig", None)
        if nextCandidate is None or nextCandidate is candidate:
            nextCandidate = candidate.__cause__
        candidate = nextCandidate
    return False
