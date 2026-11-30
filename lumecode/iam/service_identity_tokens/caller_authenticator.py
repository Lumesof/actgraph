"""Authenticate a caller that presents a service access token.

The service-token counterpart of `//lumecode/iam/user_tokens/caller_authenticator.py`
(tokens design §4). A server that accepts a service access token -- the
Service Identity Manager frontend's five cluster routes, SIM design §5, and
Cluster Manager's gRPC `x-service-token` -- authenticates it here rather than
with code of its own, so one verifier call sits between every such route and
`verifyServiceAccessToken`.

It takes the bare token, never a header value: transport parsing belongs to
the transport. The FastAPI adapter (`fastapi_adapter.py`) reads the
`Authorization` header, `_token` Basic or `Bearer` (HTTP token transport
design §2), and a gRPC server passes its metadata token unwrapped.

It is smaller than its user-token namesake because a service access token has
no session: no cookie, no exchange, no liveness check. What is left is
verification against anchors the server supplies, and the scope routing of SIM
design §8.

**Anchors are read, never fetched.** `anchors_source` is called on every
`authenticate`, so a server that refreshes its anchors -- the frontend refreshes
them every `ANCHORS_REFRESH_INTERVAL_SECONDS` (15 min) from `GetTrustBundle` --
is honoured on the very next request, and this module performs no I/O.
`anchors_source` may raise `TrustAnchorsUnavailableError` when the server
holds no anchors it may trust now; that is not a verdict on the token, so it
propagates unchanged rather than becoming a refusal. A token is never logged,
nor anything derived from it; a refusal logs its reason alone, at `DEBUG`.

**Certificate validity** (unified design §10.8). A server that verifies
against SIM's anchors also holds a `CertificateValidity` -- the cache of
`//lumecode/iam/service_identity_manager:certificate_validity` -- and verifies
through `async_verifyServiceAccessToken` (or `async_authenticate`): the leaf
certificate is read and checked against the anchors, its serial is asked of
the cache, which may ask SIM, and only then does the synchronous verifier run,
its `is_revoked_serial` answering from the verdict the cache just gave. A
revoked or unknown certificate is `InvalidServiceTokenError(UNKNOWN_KEY)`, a
refusal like any other; no answer from SIM on a miss is
`CertificateStatusUnavailableError`, a `TrustAnchorsUnavailableError`, so every
server already answering an anchors outage `503` / `UNAVAILABLE` answers this
one the same way. A token whose certificate does not load against the anchors
is not looked up: the verifier refuses it exactly as without a cache.

**Policy violations** (unified design §10.8). A token that verified in every
respect but the audience table (`AudiencePolicyViolationError`) is evidence
that a key was misused. With a `report_violation` -- the service's SIM client's
`ReportPolicyViolation`, or SIM's own core inside auth-sim -- the refusal is
raised at once and the token is reported on a background task: the caller's
answer never waits on the report. At most
`MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT` reports run at a time in a process;
one beyond that is dropped and logged. A report that fails is logged and
swallowed. Only this refusal is reported, never another, and never the token
in a log line.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
import logging
from typing import Protocol

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    AudiencePolicyViolationError,
    DEFAULT_SCOPE,
    InvalidServiceTokenError,
    ServiceTokenVerifierConfig,
    VerificationFailureReason,
    VerifiedServicePrincipal,
    scopeImplies,
)
from lumecode.iam.service_identity_tokens.verifier import (
    readServiceTokenCertificate,
    verifyServiceAccessToken,
)

__all__ = [
    "MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT",
    "CertificateStatusUnavailableError",
    "CertificateValidity",
    "PolicyViolationReporter",
    "ServiceTokenAuthenticationError",
    "ServiceTokenCallerAuthenticator",
    "ServiceTokenScopeError",
    "TrustAnchorsUnavailableError",
    "async_verifyServiceAccessToken",
    "requireScope",
]

_LOG = logging.getLogger(__name__)

#: Unified design §10.8: reports in flight at once, per process.
MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT = 16

#: Reports a token refused under the audience table to SIM. Its result, if
#: any, is ignored; it may raise, which is logged.
PolicyViolationReporter = Callable[[str], Awaitable[object]]

# Every report in flight in this process, held so none is collected mid-call.
_reportsInFlight: set[asyncio.Task[None]] = set()


def _reportPolicyViolation(report: PolicyViolationReporter, token: str) -> None:
    """Start `report(token)` on a background task, or drop it at the bound."""
    if len(_reportsInFlight) >= MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT:
        _LOG.warning(
            f"policy violation report dropped: {len(_reportsInFlight)} reports "
            "already in flight"
        )
        return
    task = asyncio.get_running_loop().create_task(_async_sendReport(report, token))
    _reportsInFlight.add(task)
    task.add_done_callback(_reportsInFlight.discard)


async def _async_sendReport(report: PolicyViolationReporter, token: str) -> None:
    try:
        await report(token)
    except Exception as error:
        _LOG.warning(f"policy violation report failed: {type(error).__name__}")
class ServiceTokenAuthenticationError(Exception):
    """No service caller was established.

    `reason` is the verifier's reason when a token was examined and refused,
    and `None` when there was no token to examine -- absent or empty -- so
    nothing was verified and no verifier reason is true. It is
    for logs and tests; a server answers every instance with the same generic
    `401`, so the reason never reaches the caller.
    """

    def __init__(self, reason: VerificationFailureReason | None) -> None:
        super().__init__("service caller authentication failed")
        self.reason = reason


class TrustAnchorsUnavailableError(Exception):
    """`anchors_source` holds no anchors it may trust now; retry later.

    Raised by a server's `anchors_source`, never by this module, and never a
    verdict on the token: nothing was verified. It is deliberately not a
    `ServiceTokenAuthenticationError`, so `requireServiceCaller` answers it
    `503 UNAVAILABLE` rather than `401`. The SIM frontend's `AnchorsCache`
    raises it once its bundle is past its maximum age (SIM design §5).
    """


class CertificateStatusUnavailableError(TrustAnchorsUnavailableError):
    """No validity answer could be had for the token's certificate; retry later.

    Raised by a `CertificateValidity` when its cache holds no live entry for
    the serial and SIM's `GetCertificateStatus` could not answer (unified
    design §10.8: fail closed). Like its base it is not a verdict on the
    token, so a server answers it as it answers an anchors outage.
    """


class CertificateValidity(Protocol):
    """Whether a certificate SIM issued is still valid (unified design §10.8)."""

    async def async_check(self, serial: int, not_after_unix: int) -> None:
        """Return when the certificate with `serial` is valid.

        Raises `InvalidServiceTokenError(UNKNOWN_KEY)` when it is revoked or
        unknown to SIM, and `CertificateStatusUnavailableError` when no answer
        could be had. `not_after_unix` is the certificate's own expiry, how
        long a REVOKED answer may be kept.
        """
        ...


async def async_verifyServiceAccessToken(
    token: str,
    *,
    trust_anchors: Sequence[Ed25519PublicKey],
    nowUnix: int,
    config: ServiceTokenVerifierConfig,
    certificate_validity: CertificateValidity | None,
    is_revoked_serial: Callable[[int], bool] | None = None,
    report_violation: PolicyViolationReporter | None = None,
) -> VerifiedServicePrincipal:
    """`verifyServiceAccessToken`, preceded by the certificate-validity check.

    With `certificate_validity` None -- a service running without SIM, on
    static anchors -- this is exactly `verifyServiceAccessToken`. Otherwise
    the leaf certificate is read and loaded against `trust_anchors`
    (`readServiceTokenCertificate`); one that does not load goes straight to
    the verifier, which refuses it as it always has, so nothing is looked up
    for a certificate SIM's anchors did not sign. A loaded certificate's serial
    is checked with `certificate_validity.async_check`, which raises for a
    revoked or unknown certificate and when SIM cannot answer. The verifier
    then runs with an `is_revoked_serial` that admits exactly the serial just
    checked, so the synchronous step answers from memory and from the same
    verdict, and also consults `is_revoked_serial` when one is given.

    A refusal under the audience table alone (`AudiencePolicyViolationError`)
    is raised unchanged and, with `report_violation`, the token is reported
    on a background task (see the module docstring); no other refusal is.
    """
    try:
        return await _async_verify(
            token,
            trust_anchors=trust_anchors,
            nowUnix=nowUnix,
            config=config,
            certificate_validity=certificate_validity,
            is_revoked_serial=is_revoked_serial,
        )
    except AudiencePolicyViolationError:
        _LOG.info(
            "service token refused under the audience rule"
            + ("; reporting it to SIM" if report_violation is not None else "")
        )
        if report_violation is not None:
            _reportPolicyViolation(report_violation, token)
        raise


async def _async_verify(
    token: str,
    *,
    trust_anchors: Sequence[Ed25519PublicKey],
    nowUnix: int,
    config: ServiceTokenVerifierConfig,
    certificate_validity: CertificateValidity | None,
    is_revoked_serial: Callable[[int], bool] | None,
) -> VerifiedServicePrincipal:
    if certificate_validity is None:
        return verifyServiceAccessToken(
            token,
            trust_anchors=trust_anchors,
            nowUnix=nowUnix,
            config=config,
            is_revoked_serial=is_revoked_serial,
        )
    checkedSerial: int | None = None
    try:
        certificate = readServiceTokenCertificate(
            token, trust_anchors=trust_anchors, nowUnix=nowUnix
        )
    except InvalidServiceTokenError:
        # Never look up what the anchors did not sign; the verifier below
        # refuses it with its own reason.
        certificate = None
    if certificate is not None:
        await certificate_validity.async_check(
            certificate.serialNumber, certificate.notAfterUnix
        )
        checkedSerial = certificate.serialNumber

    def _isRevokedSerial(serial: int) -> bool:
        if serial != checkedSerial:
            return True
        return is_revoked_serial is not None and is_revoked_serial(serial)

    return verifyServiceAccessToken(
        token,
        trust_anchors=trust_anchors,
        nowUnix=nowUnix,
        config=config,
        is_revoked_serial=_isRevokedSerial,
    )


class ServiceTokenScopeError(Exception):
    """The caller is authenticated, but its token's scope does not admit it here.

    Distinct from `ServiceTokenAuthenticationError` because it is a different
    verdict: the token is genuine. SIM design §12 answers it `403 FORBIDDEN`,
    not `401`.
    """


def _isBootstrapToken(verified: VerifiedServicePrincipal) -> bool:
    """A bootstrap token carries `BOOTSTRAP_SCOPE`, and carries it alone."""
    return verified.scopes == frozenset({BOOTSTRAP_SCOPE})


def _isOperationalToken(verified: VerifiedServicePrincipal) -> bool:
    """An operational token carries a scope implying `DEFAULT_SCOPE`.

    The bootstrap scope is excluded outright rather than left to
    `scopeImplies`, as `core/service_token_principal.py` in Service Identity
    Manager excludes it, so the two readings of one token cannot differ.
    """
    return BOOTSTRAP_SCOPE not in verified.scopes and any(
        scopeImplies(scope, DEFAULT_SCOPE) for scope in verified.scopes
    )


def requireScope(
    verified: VerifiedServicePrincipal,
    *,
    allow_bootstrap: bool,
) -> None:
    """Admit the token on a route, or raise `ServiceTokenScopeError`.

    SIM design §8, as Service Identity Manager states it: a token carrying
    `BOOTSTRAP_SCOPE` (which it carries alone) is a bootstrap token, accepted by
    enroll and nothing else, so `allow_bootstrap` is true on that one route; a
    token whose scopes imply `DEFAULT_SCOPE` is operational and accepted on
    every route. Anything else -- which the closed vocabulary makes impossible
    today -- is refused on every route, so a future narrower scope does not
    silently gain enrollment authority.
    """
    if _isBootstrapToken(verified):
        if allow_bootstrap:
            return
        raise ServiceTokenScopeError(
            "a bootstrap-scoped token is accepted by enrollment only"
        )
    if _isOperationalToken(verified):
        return
    raise ServiceTokenScopeError(
        "the token carries neither the bootstrap nor an operational scope"
    )


class ServiceTokenCallerAuthenticator:
    def __init__(
        self,
        *,
        anchors_source: Callable[[], Sequence[Ed25519PublicKey]],
        clock: Callable[[], int],
        config: ServiceTokenVerifierConfig,
        certificate_validity: CertificateValidity | None,
        report_violation: PolicyViolationReporter | None = None,
    ) -> None:
        """Build the component.

        `anchors_source` returns the anchors to verify against *now*. It is
        called once per `authenticate` and its result is not kept, so it must
        answer from memory: it runs on the request path, like the verifier's
        `is_revoked_serial` hook. It may raise `TrustAnchorsUnavailableError`
        when it holds no anchors it may trust now; `authenticate` lets that
        propagate. `clock` returns Unix seconds.

        `certificate_validity` is the server's validity cache when its anchors
        come from SIM; None runs without the check (static anchors, no SIM).
        It is required, with no default, so a server cannot drop the check by
        omission: every construction says which it is.
        With one, only `async_authenticate` may be called: the synchronous
        `authenticate` cannot ask it and refuses rather than skip the check.

        `report_violation` reports a token refused under the audience table to
        SIM (`async_authenticate` only; see the module docstring); None
        reports nothing (static anchors, no SIM).
        """
        self._anchorsSource = anchors_source
        self._clock = clock
        self._config = config
        self._certificateValidity = certificate_validity
        self._reportViolation = report_violation

    def authenticate(
        self,
        token: str | None,
    ) -> VerifiedServicePrincipal:
        """Verify one bare service access token.

        `token` is the token itself, already taken out of its transport: never
        an `Authorization` header value. `None` or an empty string is a request
        that presented no token, refused with no verifier reason. A
        `TrustAnchorsUnavailableError` from `anchors_source` propagates
        unchanged: it is not an `InvalidServiceTokenError`, so it is never a
        `ServiceTokenAuthenticationError`.
        """
        if self._certificateValidity is not None or self._reportViolation is not None:
            raise RuntimeError(
                "this authenticator checks certificate validity or reports policy "
                "violations; call async_authenticate"
            )
        token = _requireToken(token)
        try:
            return verifyServiceAccessToken(
                token,
                trust_anchors=self._anchorsSource(),
                nowUnix=self._clock(),
                config=self._config,
            )
        except InvalidServiceTokenError as error:
            _LOG.debug(f"service caller refused: {error.reason.value}")
            raise ServiceTokenAuthenticationError(error.reason) from None

    async def async_authenticate(
        self,
        token: str | None,
    ) -> VerifiedServicePrincipal:
        """`authenticate`, with the certificate-validity check when configured.

        `token` is the bare token, as for `authenticate`. Refusals are
        `authenticate`'s; a revoked or unknown certificate is a
        `ServiceTokenAuthenticationError` with reason `UNKNOWN_KEY`. A
        `CertificateStatusUnavailableError` propagates unchanged, as a
        `TrustAnchorsUnavailableError` from `anchors_source` does.
        """
        token = _requireToken(token)
        try:
            return await async_verifyServiceAccessToken(
                token,
                trust_anchors=self._anchorsSource(),
                nowUnix=self._clock(),
                config=self._config,
                certificate_validity=self._certificateValidity,
                report_violation=self._reportViolation,
            )
        except InvalidServiceTokenError as error:
            _LOG.debug(f"service caller refused: {error.reason.value}")
            raise ServiceTokenAuthenticationError(error.reason) from None


def _requireToken(token: str | None) -> str:
    if not isinstance(token, str) or not token:
        _LOG.debug("service caller refused: no token")
        raise ServiceTokenAuthenticationError(None)
    return token
