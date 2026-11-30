"""Mint an operational access token and report authenticated health.

This closes the last two lines of `on_start` in
`//lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md` §3:

```
operational_token = mint_sc_access_token(key, cert)
report_authenticated_health_to_cluster_manager(C, operational_token)
```

and the Security Controller's half of `on_security_controller_health` in
identity design §6.1. Until this succeeds, bootstrap is *not* complete and
Cluster Manager may tear the cluster down; the design says so in as many words.

Three things here are deliberate and are the reason the module exists at all
rather than four lines inside the binary:

- **A fresh token on every attempt.** The retry loop re-mints before each call
  instead of minting once and replaying. A token minted before a long outage
  would arrive near or past its one-hour expiry, and Cluster Manager would
  reject the very report that proves the cluster works.
- **`TokenMinter` is a seam, not a fake.** The only implementation is
  `ServiceIdentityTokenMinter`, which is a thin adapter over the real
  `mintServiceAccessToken`; renewal and Flow Server certification reuse the
  protocol. Tests mint for real -- a recording stand-in would prove nothing
  about a token Cluster Manager has to verify.
- **The minter returns its metadata; nothing parses the token.** A minted token
  is still an unverified token, and code that reads claims out of one is the
  pattern that becomes a verifier bypass the moment it is copied somewhere the
  signature was never checked. `MintedAccessToken` carries the `jti` and the
  two timestamps the minter already chose, so the log line needs no decoding.
- **`audience` is the ordinary audience, `issuer` is SIM's issuer**, both the
  environment's (`LUMESOF_ORDINARY_AUDIENCE`, `LUMESOF_SIM_ISSUER`; unified
  design §4.5), passed in by the binary: the minter has no default for either.

Nothing in this module logs the token, any segment of it, or key material. The
success record carries the cluster and the token's `jti`, which is the handle
an operator correlates against Cluster Manager without holding a credential.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Awaitable, Callable, Protocol
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from lumecode.base.python.logging import lumesof_logging
from lumecode.iam.service_identity_tokens.contract import InvalidServiceTokenError
from lumecode.iam.service_identity_tokens.delegation import (
    parseDelegationCertificate,
)
from lumecode.iam.service_identity_tokens.minter import mintServiceAccessToken
from lumecode.actgraph.security_controller.custody.keys import (
    KeyWrapper,
    securityControllerPrincipal,
    unwrapRecord,
)
from lumecode.actgraph.security_controller.custody.store import (
    IdentityMissing,
    SecurityStore,
)

HEALTH_REPORTED_EVENT = "lumesof.security_controller.health_reported"
HEALTH_REPORT_LOGGED_EVENT = "lumesof.security_controller.health_report_logged"
HEALTH_REPORT_RETRY_EVENT = "lumesof.security_controller.health_report_retry"

#: Identity design §4: an access token is short-lived and re-minted on demand.
OPERATIONAL_TOKEN_LIFETIME = timedelta(hours=1)

structuredLogger = lumesof_logging.getLogger(__name__)


class OperationalCertificateRejected(Exception):
    """The stored certificate is not a delegation leaf this cluster can mint with.

    Permanent, and not this process's fault. The certificate came from the
    Service Identity Manager, and SIM design §8 obliges it to issue through
    `//lumecode/iam/service_identity_tokens`; a certificate that fails the leaf
    profile means SIM does not meet §8, and nothing the Security Controller can
    do will make the next mint succeed.

    It exists so that fault arrives as a sentence naming the profile rather than
    as `ValueError: certificate_der is not a usable delegation certificate:
    invalid_header`, which is what the minter raises and which tells an operator
    nothing about what is wrong or who has to fix it. `security_controller_main`
    classifies it as terminal: readiness stays NOT_SERVING, the pod stays up to
    be inspected, and no further attempt is made.
    """


class TransientHealthReportError(Exception):
    """The report did not reach Cluster Manager, and retrying may work.

    A reporter raises this for a connection failure, a timeout, or a 5xx. Every
    other exception is treated as permanent and propagates: a token Cluster
    Manager rejects will be rejected again on the next attempt, and retrying it
    forever would hide the rejection behind a pod that looks busy.
    """


@dataclass(frozen=True)
class MintedAccessToken:
    """A token and the facts the minter chose while producing it.

    The three non-token fields are inputs to minting, not readings taken from
    the result, which is the whole point: a caller that wants the `jti` or the
    expiry gets them from the minter rather than by decoding a token nothing
    has verified.
    """

    token: str
    token_id: uuid.UUID
    issued_at_unix: int
    expires_at_unix: int


class TokenMinter(Protocol):
    """Mints a service access token with a delegated key and its certificate.

    The seam exists so renewal and Flow Server certification mint the same way,
    and so the clock stays injectable. It is satisfied by
    `ServiceIdentityTokenMinter`; there is no fake implementation.
    """

    def mintAccessToken(
        self,
        *,
        private_key: Ed25519PrivateKey,
        certificate_der: bytes,
        subject: str,
        audience: str,
        lifetime: timedelta,
    ) -> MintedAccessToken: ...


class ClusterManagerHealthReporter(Protocol):
    """Delivers `on_security_controller_health` to Cluster Manager."""

    async def async_reportAuthenticatedHealth(
        self, *, cluster_id: uuid.UUID, operational_token: str
    ) -> None: ...


class ServiceIdentityTokenMinter:
    """The real minter: `mintServiceAccessToken` over an injected clock.

    Scopes stay at the library default (`DEFAULT_SCOPE`, which is
    `https://lumesof.dev/auth/all`); identity design §4 makes a service access
    token broad by default and narrows it at the verifier. `issuer`, required,
    is the `iss` of every token it mints: SIM's, `LUMESOF_SIM_ISSUER`, because
    SIM certified every key this process mints with (unified design §4.5).
    """

    def __init__(self, clock: Callable[[], datetime], *, issuer: str) -> None:
        if not issuer:
            raise ValueError("issuer must be provided")
        self._clock = clock
        self._issuer = issuer

    def mintAccessToken(
        self,
        *,
        private_key: Ed25519PrivateKey,
        certificate_der: bytes,
        subject: str,
        audience: str,
        lifetime: timedelta,
    ) -> MintedAccessToken:
        tokenId = uuid.uuid4()
        # Read the clock once: the value returned must be the value the token
        # was minted with, or a caller comparing the two would be comparing a
        # token to a moment it was not issued at.
        issuedAtUnix = int(self._clock().timestamp())
        token = mintServiceAccessToken(
            private_key=private_key,
            certificate_der=certificate_der,
            subject=subject,
            audience=audience,
            lifetime=lifetime,
            now_unix=issuedAtUnix,
            token_id=tokenId,
            issuer=self._issuer,
        )
        return MintedAccessToken(
            token=token,
            token_id=tokenId,
            issued_at_unix=issuedAtUnix,
            expires_at_unix=issuedAtUnix + int(lifetime.total_seconds()),
        )


class LoggingHealthReporter:
    """The reporter used until Cluster Manager exposes the endpoint.

    Cluster Manager has no `on_security_controller_health` surface yet
    (identity design §6.1 describes the call, not a wire protocol). Minting
    successfully is the half of the design's "bootstrap completes" bar that
    this component owns, and this reporter records that it happened. The token
    is not logged -- not its value, not its length, which is why nothing about
    it appears below.

    The record carries `delivered=False`, always. This reporter accepts a
    report; it does not deliver one, and the difference is invisible to
    readiness, which flips SERVING either way (design §3). An operator reading
    the log, or a query counting delivered reports, must be able to tell the
    shipped intermediate mode from the eventual delivery path without knowing
    which reporter the process was wired with, so the distinction is an
    attribute rather than a fact about which class ran.
    """

    async def async_reportAuthenticatedHealth(
        self, *, cluster_id: uuid.UUID, operational_token: str
    ) -> None:
        del operational_token  # never logged, never inspected
        structuredLogger.info(
            "Security Controller health report (no Cluster Manager endpoint yet)",
            event=HEALTH_REPORT_LOGGED_EVENT,
            attrs={"cluster_id": str(cluster_id), "delivered": False},
        )


async def async_reportEnrolledHealth(
    *,
    store: SecurityStore,
    wrapper: KeyWrapper,
    minter: TokenMinter,
    reporter: ClusterManagerHealthReporter,
    cluster_id: uuid.UUID,
    audience: str,
    clock: Callable[[], datetime],
    sleep: Callable[[float], Awaitable[None]],
    initial_backoff_seconds: float = 1.0,
    max_backoff_seconds: float = 60.0,
) -> None:
    """Mint an operational token for `cluster_id` and report health with it.

    `audience` is the token's `aud`: the environment's ordinary audience,
    `LUMESOF_ORDINARY_AUDIENCE`, the one Cluster Manager verifies.

    Preconditions are the caller's: the cluster must be enrolled. A missing
    identity row raises `IdentityMissing` and an identity with no certificate
    raises `ValueError`, because both mean this was called before enrollment
    finished, which is a wiring bug rather than a transient condition.

    Retries `TransientHealthReportError` forever with the same deterministic
    doubling, capped backoff `Enroller` uses. Every attempt mints a new token.
    """
    identity = await store.async_loadIdentity(cluster_id=cluster_id)
    if identity is None:
        raise IdentityMissing(
            f"cluster {cluster_id} has no identity to report health for"
        )
    if identity.certificate_der is None:
        raise ValueError(
            f"cluster {cluster_id} holds no operational certificate; health cannot "
            f"be reported before enrollment completes"
        )

    privateKey = unwrapRecord(
        wrapper,
        wrapped_private_key=identity.wrapped_private_key,
        wrap_scheme=identity.wrap_scheme,
    )
    certificateDer = identity.certificate_der
    subject = securityControllerPrincipal(cluster_id)

    # Checked once, before the loop, with the parser the minter itself uses --
    # not with a second copy of the profile rules, which would be a rule set
    # that can disagree with the one that decides. The minter would reject this
    # certificate on every iteration anyway; catching it here is what turns
    # "invalid_header" into a reason that names the profile and the requirement
    # the Service Identity Manager owns.
    try:
        parseDelegationCertificate(certificateDer)
    except InvalidServiceTokenError as error:
        raise OperationalCertificateRejected(
            f"cluster {cluster_id}'s operational certificate is not a valid "
            f"delegation leaf ({error.reason.value}): identity design 4.1 "
            f"requires a critical BasicConstraints(ca=false) and a critical "
            f"KeyUsage asserting digitalSignature and no other bit. The "
            f"certificate was issued by the Service Identity Manager, which "
            f"SIM design §8 obliges to issue this profile, so no token can be "
            f"minted for this cluster until SIM reissues one"
        ) from error

    backoffSeconds = initial_backoff_seconds
    while True:
        # Minted inside the loop on purpose: see the module docstring. A token
        # is valid for an hour and a retry loop can outlive that.
        minted = minter.mintAccessToken(
            private_key=privateKey,
            certificate_der=certificateDer,
            subject=subject,
            audience=audience,
            lifetime=OPERATIONAL_TOKEN_LIFETIME,
        )
        try:
            await reporter.async_reportAuthenticatedHealth(
                cluster_id=cluster_id, operational_token=minted.token
            )
        except TransientHealthReportError as error:
            structuredLogger.info(
                "reporting Security Controller health failed transiently; retrying",
                event=HEALTH_REPORT_RETRY_EVENT,
                attrs={
                    "cluster_id": str(cluster_id),
                    "reason": str(error),
                    "backoff_seconds": backoffSeconds,
                    "retry_after": (
                        clock() + timedelta(seconds=backoffSeconds)
                    ).isoformat(),
                },
            )
            await sleep(backoffSeconds)
            backoffSeconds = min(backoffSeconds * 2.0, max_backoff_seconds)
            continue

        structuredLogger.info(
            "Security Controller reported authenticated health",
            event=HEALTH_REPORTED_EVENT,
            attrs={
                "cluster_id": str(cluster_id),
                "jti": str(minted.token_id),
                "expires_at_unix": minted.expires_at_unix,
            },
        )
        return

