"""Constants and value types for Lumesof job capability tokens.

The job capability token is the third and last Lumesof token kind (identity
design §4.2). It is a time-bound, Ed25519-signed bearer proof that a user may
schedule one particular job on one particular cluster using one particular set
of workload identities. The Capability Token Service mints it (§10.7); the named
cluster's Security Controller is its only audience and its only verifier.

This module mirrors `//lumecode/iam/service_identity_tokens/contract.py` in
structure and naming, and re-exports its `ServicePrincipal` parsing together
with the user token library's `VerificationFailureReason`, size, lifetime, and
skew limits rather than redefining any of them, so the three libraries cannot
drift apart. The differences are the token type, the header set (neither `x5c`
nor `key_version`), the user `sub`, the `cluster_id`, `submission_hash`,
`service_principals` and `actions` claims, and the audience, which names the verifier rather
than the Lumesof-wide `lumesof.dev`.

It also holds every read of a token that does *not* check a signature -- the
job-submission hash, `readJobCapabilityKeyReference`,
`readUnverifiedSubmissionBinding`. Those belong to the contract and not to
`verifier.py` because they need no asymmetric crypto, and this module
deliberately declares no PyPI requirements: Flow Server and the submit CLI only
ever use them to *refuse* a token, and the SDK wheel that embeds Flow Server
must not acquire `cryptography` for a check that verifies nothing.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Mapping, Optional
import hashlib
import json
import re
import uuid

from lumecode.iam.service_identity_tokens.contract import (
    SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE as _SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE,
    ServicePrincipal,
    parseServicePrincipal,
)
# The issuer has no constant here: it is the Capability Token Service's
# `LUMESOF_CTS_ISSUER`, read through `readTokenEnv` and passed to every mint and
# verify (unified design §4.5).
from lumecode.iam.common.jose_codec import decodeJsonObject
from lumecode.iam.common.token_contract import (
    MAX_CLOCK_SKEW_SECONDS,
    MAX_TOKEN_BYTES,
    MAX_TOKEN_LIFETIME_SECONDS,
    InvalidTokenError,
    VerificationFailureReason,
    parseUntrustedTokenType,
)

__all__ = [
    "CLUSTER_READ",
    "DEFAULT_LIFETIME",
    "JOBS_CANCEL",
    "JOBS_READ",
    "JOBS_SUBMIT",
    "JOB_CAPABILITY_TOKEN_TYPE",
    "MAX_CLOCK_SKEW_SECONDS",
    "MAX_TOKEN_BYTES",
    "JOB_SUBMISSION_HASH_DOMAIN_PREFIX",
    "LAUNCH_ACTIONS",
    "MAX_TOKEN_LIFETIME_SECONDS",
    "REQUIRED_CLAIM_NAMES",
    "REQUIRED_HEADER_NAMES",
    "REUSABLE_ACTIONS",
    "REUSABLE_CLAIM_NAMES",
    "REUSABLE_LIFETIME",
    "CapabilityTokenVerifierConfig",
    "InvalidCapabilityTokenError",
    "MintedCapabilityToken",
    "ServicePrincipal",
    "UnverifiedSubmissionBinding",
    "VerificationFailureReason",
    "VerifiedClusterCapability",
    "VerifiedJobCapability",
    "canonicalOperatorInitArgsOverrides",
    "jobSubmissionHash",
    "jobSubmissionHashHex",
    "parseServicePrincipal",
    "readJobCapabilityKeyReference",
    "readUnverifiedSubmissionBinding",
    "SERVICE_SUBJECT_RE",
    "capabilitySubject",
    "parseCapabilitySubject",
    "parseServiceIdentityEntry",
    "securityControllerPrincipal",
]

JOB_CAPABILITY_TOKEN_TYPE = "lumesof-job-capability+jwt"
# Identity design §4.2: the lifetime covers submission latency, not job
# duration. The hard ceiling is the shared `MAX_TOKEN_LIFETIME_SECONDS`.
DEFAULT_LIFETIME = timedelta(minutes=15)

REQUIRED_HEADER_NAMES = frozenset(("alg", "typ", "kid"))
REQUIRED_CLAIM_NAMES = frozenset(
    (
        "iss",
        "aud",
        "sub",
        "cluster_id",
        "submission_hash",
        "service_principals",
        "actions",
        "iat",
        "exp",
        "jti",
    )
)

# The action names of identity design §4.2. What a token permits is its
# `actions`, never its `typ`. `jobs.submit` is the launch form's one action and
# is never part of a reusable token.
JOBS_SUBMIT = "jobs.submit"
JOBS_READ = "jobs.read"
JOBS_CANCEL = "jobs.cancel"
CLUSTER_READ = "cluster.read"

#: The launch form's `actions` claim, exactly: the one action it permits. The
#: verifier refuses a launch token whose claim is anything else, so the
#: Security Controller's admission requires `jobs.submit`.
LAUNCH_ACTIONS = (JOBS_SUBMIT,)

#: The actions a reusable cluster capability may carry: a non-empty subset.
REUSABLE_ACTIONS = frozenset((JOBS_READ, JOBS_CANCEL, CLUSTER_READ))

#: The reusable form's exact claim set: the launch set without the two
#: submission claims.
REUSABLE_CLAIM_NAMES = frozenset(
    ("iss", "aud", "sub", "cluster_id", "actions", "iat", "exp", "jti")
)

#: The reusable form lives one hour, and never past the expiry of the user
#: token presented at mint (identity design §4.2). Valid for its whole
#: lifetime: there is no `jti` to burn and no revocation list.
REUSABLE_LIFETIME = timedelta(hours=1)

# The same `user:<uuid>` subject form user identity tokens carry (§3). Spelled
# as a canonical lowercase UUID: the e-mail form a user token's `email` claim
# holds is not a subject and is rejected here.
USER_SUBJECT_RE = re.compile(
    r"^user:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)

# A WORKLOAD accessor's subject, `service:<identity UUID>`, as its service
# access token spells it (unified design §4.1, §4.2). Never a CLUSTER or
# CONNECTION principal: the Capability Token Service mints only for a USER or a
# WORKLOAD accessor, and the form is the same for every kind, so the kind is
# the minter's to check.
SERVICE_SUBJECT_RE = re.compile(
    r"^service:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)


def parseServiceIdentityEntry(entry: object) -> uuid.UUID | None:
    """The identity UUID of a `service:<identity UUID>` string, else None.

    One rule for both places the form occurs: a WORKLOAD accessor's `sub`
    (`parseCapabilitySubject`) and an identity-UUID entry of a launch token's
    `service_principals` (unified design §4.2). Canonical lowercase only:
    `uuid.UUID` would also read upper case, braces and `urn:uuid:`, and two
    spellings of one identity would let a signed list name it twice.
    """
    if isinstance(entry, str) and SERVICE_SUBJECT_RE.fullmatch(entry) is not None:
        return uuid.UUID(entry[len("service:") :])
    return None


def parseCapabilitySubject(subject: object) -> tuple[uuid.UUID | None, uuid.UUID | None]:
    """`(user_id, service_identity_uuid)` from a `sub`: exactly one is set.

    Raises `InvalidCapabilityTokenError` (`INVALID_CLAIMS`) for anything but
    `user:<uuid>` or `service:<uuid>` in canonical lowercase.
    """
    if isinstance(subject, str) and USER_SUBJECT_RE.fullmatch(subject) is not None:
        return uuid.UUID(subject[len("user:") :]), None
    serviceIdentityUuid = parseServiceIdentityEntry(subject)
    if serviceIdentityUuid is not None:
        return None, serviceIdentityUuid
    raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)


def capabilitySubject(user_id: uuid.UUID | None, service_identity_uuid: uuid.UUID | None) -> str:
    """The `sub` for one of the two accessor kinds."""
    if user_id is not None:
        return f"user:{user_id}"
    return f"service:{service_identity_uuid}"

# The `submission_hash` claim: lowercase hex of a SHA-256 digest, so 64
# characters. Lowercase and fixed-length rather than "any hex": the claim is
# compared for equality against a hash Flow Server computes, and two spellings
# of one digest would make an identical submission look like a different one.
SUBMISSION_HASH_RE = re.compile(r"^[0-9a-f]{64}$")

# Identity design §4.2: the domain separator the job-submission hash is taken
# under. It is a prefix rather than a bare SHA-256 so that this digest can never
# collide with a SHA-256 taken over the same bytes for any other purpose in
# this system -- a certificate thumbprint, a namespace suffix, an image digest.
# The trailing NUL terminates the prefix, so no submission body can extend it
# into another valid prefix.
JOB_SUBMISSION_HASH_DOMAIN_PREFIX = b"lumesof-job-submission-v1\0"

#: Separates the two parts of the hashed submission. A NUL cannot occur in the
#: canonical JSON of the overrides (JSON escapes it), so the two fields cannot
#: be slid into one another: a DAG whose trailing bytes look like an override
#: map cannot be re-cut as a different (dag, overrides) pair with the same
#: digest.
_SUBMISSION_FIELD_SEPARATOR = b"\x00"


def canonicalOperatorInitArgsOverrides(
    operator_init_args_overrides: Optional[Mapping[str, Mapping[str, str]]],
) -> bytes:
    """The overrides as the canonical JSON the submission hash covers.

    Sorted keys, no whitespace, UTF-8. A plain mapping rather than the
    `SubmitJobRequest` submessage, because this module declares no PyPI
    requirements and must not import protobuf: the two callers that hold a
    request -- the submit CLI and Flow Server -- convert their map field to
    `{operator: {key: value}}` and pass that.
    """
    normalized: dict[str, dict[str, str]] = {}
    for operatorName, values in (operator_init_args_overrides or {}).items():
        if not isinstance(operatorName, str):
            raise ValueError("operator_init_args_overrides keys must be strings")
        entry: dict[str, str] = {}
        for key, value in (values or {}).items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise ValueError(
                    "operator_init_args_overrides values must map string to string"
                )
            entry[key] = value
        normalized[operatorName] = entry
    return json.dumps(
        normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def jobSubmissionHash(
    *,
    serialized_dag: bytes,
    operator_init_args_overrides: Optional[Mapping[str, Mapping[str, str]]] = None,
) -> bytes:
    """The 32-byte digest of everything a capability token authorizes.

    Identity design §4.2. The token binds a submission, not just a graph, and
    the difference is a real hole: overrides replace an operator's init args,
    so a token bound to the graph alone would authorize that graph with *any*
    init args. Both are hashed together, under one domain separator. A job
    names no node pool (cluster shapes design §9), so none is hashed.

    `serialized_dag` are the exact bytes the submitter puts in
    `SubmitJobRequest.serialized_dag`, hashed as bytes and never re-serialized
    from a parsed message: protobuf map fields serialize in a per-process
    random order, so a minter that re-encoded a parsed graph would produce a
    digest the receiver cannot reproduce as soon as an operator carries two
    init args. Hashing the bytes is also what makes unknown fields and every
    other encoding choice part of what the token is bound to.
    """
    if not isinstance(serialized_dag, (bytes, bytearray, memoryview)):
        raise ValueError("serialized_dag must be bytes")
    return hashlib.sha256(
        JOB_SUBMISSION_HASH_DOMAIN_PREFIX
        + bytes(serialized_dag)
        + _SUBMISSION_FIELD_SEPARATOR
        + canonicalOperatorInitArgsOverrides(operator_init_args_overrides)
    ).digest()


def jobSubmissionHashHex(
    *,
    serialized_dag: bytes,
    operator_init_args_overrides: Optional[Mapping[str, Mapping[str, str]]] = None,
) -> str:
    """`jobSubmissionHash` as the lowercase hex the claim carries."""
    return jobSubmissionHash(
        serialized_dag=serialized_dag,
        operator_init_args_overrides=operator_init_args_overrides,
    ).hex()


# The audience names the verifier (identity design §4.2): the Security
# Controller of the cluster the token names, which makes a token minted for one
# cluster useless on any other.
#
# This is deliberately a second spelling of
# `SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE` in
# `//lumecode/actgraph/security_controller/custody/keys.py`, not an import of
# it: IAM libraries must not depend on Lumeflow. `tests/test_contract.py`
# spells the expected string as a literal for a fixed UUID so the two cannot
# drift silently.
# Re-exported, not redeclared: the template lives in
# `//lumecode/iam/service_identity_tokens:contract`, which is where the
# bootstrap minter that uses the same principal reads it from.
SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE = _SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE


def securityControllerPrincipal(cluster_id: uuid.UUID) -> str:
    """The principal a cluster's Security Controller authenticates as."""
    if not isinstance(cluster_id, uuid.UUID):
        raise ValueError("cluster_id must be a uuid.UUID")
    return SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE.format(cluster_id=cluster_id)


class InvalidCapabilityTokenError(InvalidTokenError):
    """A job capability token could not be verified.

    Subclasses the shared `InvalidTokenError` so a caller that accepts several
    credential kinds catches one type and reads one `.reason`.

    `token_id` is the verified `jti`, and it is set on exactly one failure:
    `INVALID_TIME`, which the verifier checks last, after the signature and
    every other claim. That ordering is what makes the value trustworthy --
    nothing here is read out of an unauthenticated payload -- and it is what
    the Security Controller needs, because a token whose `jti` was already
    burnt has to answer `ALREADY_ADMITTED` rather than `REJECTED_TOKEN` even
    after it expires: otherwise a submitter who lost the response to a
    SubmitJob could never learn the id of the job their token produced.
    """

    def __init__(
        self,
        reason: VerificationFailureReason,
        *,
        token_id: Optional[uuid.UUID] = None,
    ) -> None:
        super().__init__(reason, "job capability token is not valid")
        self.token_id = token_id


@dataclass(frozen=True)
class CapabilityTokenVerifierConfig:
    """Who the verifier is, which is what binds a token to one cluster.

    `expected_cluster_id` is required and is the verifier's own cluster.
    `expected_audience` is derived from it when the caller leaves it unset; the
    parameter is kept because a call site that spells the audience out is
    easier to read than one that only names a UUID, but the pair is validated
    here so the two can never disagree. Before this field existed the audience
    was the only thing a caller supplied, and a token whose `cluster_id` claim
    named a different cluster than its `aud` verified on the cluster it was not
    minted for.
    """

    expected_cluster_id: uuid.UUID
    # The one issuer of capability tokens this verifier accepts: required, with
    # no default (unified design §4.5).
    issuer: str
    expected_audience: str = ""

    def __post_init__(self) -> None:
        if not self.issuer:
            raise ValueError("issuer must be provided")
        derivedAudience = securityControllerPrincipal(self.expected_cluster_id)
        if not self.expected_audience:
            object.__setattr__(self, "expected_audience", derivedAudience)
        elif self.expected_audience != derivedAudience:
            raise ValueError(
                f"expected_audience {self.expected_audience!r} does not name the "
                f"Security Controller of cluster {self.expected_cluster_id}"
            )


@dataclass(frozen=True)
class MintedCapabilityToken:
    """A freshly minted token and the facts the minter chose for it."""

    token: str
    token_id: uuid.UUID
    issued_at_unix: int
    expires_at_unix: int


@dataclass(frozen=True)
class VerifiedJobCapability:
    """What a verified job capability token proves.

    `issuer` and `audience` are named and shaped to satisfy the common
    `VerifiedToken` protocol, so this result can come back from the shared
    `typ` dispatcher alongside `VerifiedPrincipal` and
    `VerifiedServicePrincipal` without the caller casting. `audience` is a
    `frozenset` holding the single verified `aud` for the same reason: the user
    token library's `aud` may be a list, and one shape across the three keeps
    every caller's audience check identical.
    """

    # The accessor the token was minted for (unified design §4.2): a user's id,
    # or None when the subject is a WORKLOAD's `service:<identity UUID>`, which
    # `service_identity_uuid` then holds. `subject` is the `sub` as minted.
    user_id: uuid.UUID | None
    cluster_id: uuid.UUID
    # Lowercase hex of `jobSubmissionHash` over the DAG bytes and the init-args
    # overrides the token was minted for. There is no job id here and cannot
    # be one: the job does not exist when the token is minted, and its id is
    # generated by the flow database at submission. The submission is what the
    # token is bound to instead.
    submission_hash: str
    # The WORKLOAD identities the job may resolve to (unified design §4.2), in
    # one of two forms and never both: the readable principals of a token
    # whose entries are `service:<name>@<domain>`, or the identity UUIDs of
    # one whose entries are `service:<identity UUID>`. Exactly one of
    # `service_principals` and `service_identity_uuids` is non-empty, and
    # `__post_init__` enforces it, so no instance can claim both forms or
    # neither. The readable form is accepted for the rollout until CTS mints
    # only identity UUIDs (§15.8).
    service_principals: frozenset[ServicePrincipal]
    issuer: str
    audience: frozenset[str]
    issuedAtUnix: int
    expiresAtUnix: int
    tokenId: uuid.UUID
    keyId: str
    service_identity_uuid: uuid.UUID | None = None
    service_identity_uuids: frozenset[uuid.UUID] = frozenset()

    def __post_init__(self) -> None:
        if bool(self.service_principals) == bool(self.service_identity_uuids):
            raise ValueError(
                "exactly one of service_principals and service_identity_uuids "
                "must be non-empty"
            )

    @property
    def subject(self) -> str:
        return capabilitySubject(self.user_id, self.service_identity_uuid)


@dataclass(frozen=True)
class VerifiedClusterCapability:
    """What a verified reusable cluster capability proves.

    `actions` is the whole signed set, already known to contain the action the
    verifier required. There is no submission and no principal: the reusable
    form names neither.
    """

    # The accessor the token was minted for, as for the launch form: a user's
    # id, or None when the subject is a WORKLOAD's `service:<identity UUID>`,
    # which `service_identity_uuid` then holds.
    user_id: uuid.UUID | None
    cluster_id: uuid.UUID
    actions: frozenset[str]
    token_id: uuid.UUID
    issued_at_unix: int
    expires_at_unix: int
    key_id: str
    service_identity_uuid: uuid.UUID | None = None

    @property
    def subject(self) -> str:
        return capabilitySubject(self.user_id, self.service_identity_uuid)


# --------------------------------------------------------------------------------------
# Unverified reads
#
# These parse a token's header and payload without checking a signature, so
# they live here rather than in `verifier.py` and need no asymmetric crypto.
# That placement is what keeps `cryptography` out of anything that only has to
# *refuse* a token: Flow Server and the submit CLI compare a token's submission
# against the request they hold, they never accept anything on the strength of
# it, and the SDK wheel that embeds Flow Server must not gain a crypto wheel for
# a check that verifies nothing. `verifier.py` re-exports both names so callers
# that do verify keep importing them from one place.
# --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class UnverifiedSubmissionBinding:
    """What an **unverified** token says it authorizes, and for whom.

    Two values and no more, because both are used only to refuse. Adding a
    third claim here is how this stops being a refusal helper and starts being
    a verifier bypass.
    """

    submission_hash: str
    # Exactly one of the two, as `VerifiedJobCapability`'s; `subject` is the
    # `sub` the token names.
    user_id: uuid.UUID | None
    service_identity_uuid: uuid.UUID | None = None

    @property
    def subject(self) -> str:
        return capabilitySubject(self.user_id, self.service_identity_uuid)


def readJobCapabilityKeyReference(token: str) -> str:
    """The untrusted `kid` of a job capability token, for key lookup only."""
    return _readUnverifiedHeader(token)[3]["kid"]


def readUnverifiedSubmissionBinding(token: str) -> UnverifiedSubmissionBinding:
    """The `submission_hash` and `sub` of an **unverified** token, to refuse on.

    Flow Server holds the request and the token but none of the Capability
    Token Service's public keys, so it cannot verify. It still has to compare
    the submission it is about to store against the submission the token names,
    and the owner it is about to record against the user the token was minted
    for -- and it has to do so *before* asking the Security Controller to
    admit -- an admission burns the `jti`, and burning it over a mismatch would
    cost a submitter a token they cannot re-present.

    That comparison is sound even though these values are unauthenticated, but
    only because it is one half of a pair. The Security Controller verifies the
    signature over these same claims, so a token whose claims were chosen by an
    attacker never admits; this function decides only whether to *stop* early.
    Using it to accept anything, or reading any other claim through it, is a
    verifier bypass -- which is why it returns exactly two claims and is named
    for the fact that nothing here is verified.

    Raises `InvalidCapabilityTokenError` when the token is not a well-formed
    job capability token or carries no usable `submission_hash` or `sub`.
    """
    _, payloadSegment, _, _ = _readUnverifiedHeader(token)
    claims = decodeJsonObject(
        payloadSegment,
        VerificationFailureReason.INVALID_CLAIMS,
        InvalidCapabilityTokenError,
    )
    submissionHash = claims.get("submission_hash")
    if (
        not isinstance(submissionHash, str)
        or SUBMISSION_HASH_RE.fullmatch(submissionHash) is None
    ):
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_CLAIMS)
    userId, serviceIdentityUuid = parseCapabilitySubject(claims.get("sub"))
    return UnverifiedSubmissionBinding(
        submission_hash=submissionHash,
        user_id=userId,
        service_identity_uuid=serviceIdentityUuid,
    )


def _readUnverifiedHeader(token: str) -> tuple[str, str, str, dict[str, Any]]:
    """Split a token and return its structurally valid, unauthenticated header.

    Shared with `verifier.py`, which calls it as the first step of a real
    verification. Nothing it returns is trusted; every check here is structural.
    """
    tokenType = _parseTokenType(token)
    if tokenType != JOB_CAPABILITY_TOKEN_TYPE:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_HEADER)
    headerSegment, payloadSegment, signatureSegment = token.split(".")
    header = decodeJsonObject(
        headerSegment,
        VerificationFailureReason.INVALID_HEADER,
        InvalidCapabilityTokenError,
    )
    # An exact set, not a superset: this is what rejects `crit`, `b64`, `jwk`,
    # `jku`, `x5u`, `x5t`, the service token's `x5c`, and the user token's
    # `key_version` without naming any of them.
    if set(header) != REQUIRED_HEADER_NAMES:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_HEADER)
    if header.get("alg") != "EdDSA":
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_HEADER)
    keyId = header.get("kid")
    if not isinstance(keyId, str) or len(keyId) != 43:
        raise InvalidCapabilityTokenError(VerificationFailureReason.INVALID_HEADER)
    return headerSegment, payloadSegment, signatureSegment, header


def _parseTokenType(token: str) -> str:
    """Size, segment, and `typ` checks, shared with the user token library."""
    try:
        return parseUntrustedTokenType(token)
    except InvalidTokenError as error:
        raise InvalidCapabilityTokenError(error.reason) from None
