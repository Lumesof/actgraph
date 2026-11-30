"""`ServiceTokenCallerAuthenticator` against real tokens (tokens design §4).

Everything is real: delegation roots are real Ed25519 keys, every token is
minted by this library's own bootstrap sequence, the anchors reach the
authenticator through the PEM reader the Service Identity Manager frontend
uses on its `GetTrustBundle` answer, and verification is
`verifyServiceAccessToken`. Only the clock is injected.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
import logging
import unittest
import uuid

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

from lumecode.iam.service_identity_tokens.anchors import (
    parsePemPublicKeys,
    renderPemPublicKeys,
)
from lumecode.iam.service_identity_tokens.bootstrap import (
    mintBootstrapSecurityControllerToken,
    mintSelfIssuedServiceAccessToken,
    securityControllerPrincipal,
)
from lumecode.iam.service_identity_tokens.caller_authenticator import (
    MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT,
    CertificateStatusUnavailableError,
    ServiceTokenAuthenticationError,
    ServiceTokenCallerAuthenticator,
    ServiceTokenScopeError,
    TrustAnchorsUnavailableError,
    async_verifyServiceAccessToken,
    requireScope,
)
from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    DEFAULT_SCOPE,
    MAX_CLOCK_SKEW_SECONDS,
    CertifiedIdentity,
    AudiencePolicy,
    AudiencePolicyViolationError,
    InvalidServiceTokenError,
    ServiceTokenVerifierConfig,
    VerificationFailureReason,
)
from lumecode.iam.service_identity_tokens.verifier import (
    verifyServiceAccessToken,
    verifyServiceAccessTokenForViolationReport,
)
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

_CLUSTER_ID = uuid.UUID("5e3c2a1b-7d4f-4c8e-9a6b-1f2e3d4c5b6a")
_ISSUER_COMMON_NAME = "test-service-identity-manager"
# The Security Controller's identity profile (OIDC design §16.4), certified on
# every token below: the only token form a verifier accepts.
_SECURITY_CONTROLLER_IDENTITY = CertifiedIdentity(
    identityUuid=uuid.UUID("2d4f6a8c-1e3b-4d5f-8a7c-9e0b1d2f3a4c"),
    organizationId=uuid.UUID("6b8d0f2a-4c6e-4a1c-9e3b-5d7f9b1d3f5a"),
)
# The identity audience, for federation only (unified design §4.4).
_IDENTITY_AUDIENCE = "identity.test.lumesof.dev"
# The services audience SIM's cluster routes verify (tokens design §4; unified
# design §4.4): the one a Security Controller token carries. Not
# `TEST_AUDIENCE`, so a test that forgot to thread it through fails.
_SERVICES_AUDIENCE = "services.test.lumesof.dev"
_NOW = datetime(2026, 10, 6, 9, 0, 0, tzinfo=timezone.utc)
_NOW_UNIX = int(_NOW.timestamp())
_ONE_HOUR = timedelta(hours=1)


class _Clock:
    """Unix seconds a test moves by hand."""

    def __init__(self, nowUnix: int) -> None:
        self.nowUnix = nowUnix

    def __call__(self) -> int:
        return self.nowUnix


class _PemAnchors:
    """The frontend's anchor holder: a PEM bundle, re-read on rotation.

    It keeps what the frontend keeps -- the parsed `GetTrustBundle` PEM -- and
    counts how often the authenticator asks, so a test can see the source
    consulted per call rather than once.
    """

    def __init__(self, keys: Sequence[Ed25519PublicKey]) -> None:
        self.calls = 0
        self.replace(keys)

    def replace(self, keys: Sequence[Ed25519PublicKey]) -> None:
        self._anchors = parsePemPublicKeys(renderPemPublicKeys(keys))

    def __call__(self) -> tuple[Ed25519PublicKey, ...]:
        self.calls += 1
        return self._anchors


def _mintOperational(rootKey: Ed25519PrivateKey) -> str:
    return mintSelfIssuedServiceAccessToken(
        root_key=rootKey,
        principal=securityControllerPrincipal(_CLUSTER_ID),
        issuer_common_name=_ISSUER_COMMON_NAME,
        certified_identity=_SECURITY_CONTROLLER_IDENTITY,
        audience=_SERVICES_AUDIENCE,
        scopes=(DEFAULT_SCOPE,),
        lifetime=_ONE_HOUR,
        now=_NOW,
        issuer=TEST_ISSUER,
    ).token


def _mintBootstrap(rootKey: Ed25519PrivateKey) -> str:
    return mintBootstrapSecurityControllerToken(
        root_key=rootKey,
        cluster_id=_CLUSTER_ID,
        issuer_common_name=_ISSUER_COMMON_NAME,
        certified_identity=_SECURITY_CONTROLLER_IDENTITY,
        audience=_SERVICES_AUDIENCE,
        now=_NOW,
        issuer=TEST_ISSUER,
    )


class AuthenticateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.rootKey = Ed25519PrivateKey.generate()
        self.anchors = _PemAnchors([self.rootKey.public_key()])
        self.clock = _Clock(_NOW_UNIX)
        self.authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=self.anchors,
            clock=self.clock,
            config=ServiceTokenVerifierConfig(
                audience=_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_AUDIENCE,
                    services=_SERVICES_AUDIENCE,
                ),
                issuer=TEST_ISSUER,
            ),
            certificate_validity=None,
        )

    def _refusalReason(
        self, token: str | None
    ) -> VerificationFailureReason | None:
        with self.assertRaises(ServiceTokenAuthenticationError) as raised:
            self.authenticator.authenticate(token)
        return raised.exception.reason

    def test_aValidOperationalTokenYieldsItsPrincipal(self) -> None:
        token = _mintOperational(self.rootKey)

        verified = self.authenticator.authenticate(token)

        self.assertEqual(
            str(verified.principal), securityControllerPrincipal(_CLUSTER_ID)
        )
        self.assertEqual(verified.principal.namespaceId, _CLUSTER_ID)
        self.assertEqual(verified.scopes, frozenset({DEFAULT_SCOPE}))
        self.assertEqual(verified.expiresAtUnix, _NOW_UNIX + 3600)

    def test_noTokenIsRefusedWithNoVerifierReason(self) -> None:
        for token in (None, ""):
            with self.subTest(token=token):
                self.assertIsNone(self._refusalReason(token))
        # Nothing was presented, so nothing was verified and the anchors were
        # never needed.
        self.assertEqual(self.anchors.calls, 0)

    def test_aHeaderValueIsNotAToken(self) -> None:
        """A caller that still wraps the token is refused, not unwrapped.

        Parsing the transport is the transport's job (the FastAPI adapter, or
        a gRPC server's metadata read); a header value reaching here is a
        call-site bug and must fail closed.
        """
        token = _mintOperational(self.rootKey)
        for wrapped in (f"Bearer {token}", f"Basic {token}"):
            with self.subTest(scheme=wrapped.split(" ")[0]):
                with self.assertRaises(ServiceTokenAuthenticationError):
                    self.authenticator.authenticate(wrapped)

    def test_aTamperedSignatureIsInvalidSignature(self) -> None:
        header, payload, signature = _mintOperational(self.rootKey).split(".")
        middle = len(signature) // 2
        flipped = "A" if signature[middle] != "A" else "B"
        tampered = (
            f"{header}.{payload}."
            f"{signature[:middle]}{flipped}{signature[middle + 1:]}"
        )

        self.assertIs(
            self._refusalReason(tampered),
            VerificationFailureReason.INVALID_SIGNATURE,
        )

    def test_anExpiredTokenIsInvalidTime(self) -> None:
        token = _mintOperational(self.rootKey)
        self.clock.nowUnix = _NOW_UNIX + 3600 + MAX_CLOCK_SKEW_SECONDS + 1

        self.assertIs(
            self._refusalReason(token),
            VerificationFailureReason.INVALID_TIME,
        )

    def test_aTokenUnderAnotherRootIsUnknownKey(self) -> None:
        token = _mintOperational(Ed25519PrivateKey.generate())

        self.assertIs(
            self._refusalReason(token),
            VerificationFailureReason.UNKNOWN_KEY,
        )

    def test_theAnchorsAreReadOnEveryCall(self) -> None:
        """A rotation is honoured on the next request, in both directions."""
        oldToken = _mintOperational(self.rootKey)
        newRoot = Ed25519PrivateKey.generate()
        newToken = _mintOperational(newRoot)

        self.authenticator.authenticate(oldToken)
        with self.assertRaises(ServiceTokenAuthenticationError):
            self.authenticator.authenticate(newToken)

        self.anchors.replace([newRoot.public_key()])

        self.authenticator.authenticate(newToken)
        self.assertIs(
            self._refusalReason(oldToken),
            VerificationFailureReason.UNKNOWN_KEY,
        )
        self.assertEqual(self.anchors.calls, 4)

    def test_aRefusalLogsItsReasonAndNeverTheToken(self) -> None:
        token = _mintOperational(Ed25519PrivateKey.generate())
        logger = "lumecode.iam.service_identity_tokens.caller_authenticator"

        with self.assertLogs(logger, level=logging.DEBUG) as logs:
            with self.assertRaises(ServiceTokenAuthenticationError):
                self.authenticator.authenticate(token)

        output = "\n".join(logs.output)
        self.assertIn(VerificationFailureReason.UNKNOWN_KEY.value, output)
        for segment in token.split("."):
            self.assertNotIn(segment, output)


class RequireScopeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.rootKey = Ed25519PrivateKey.generate()
        self.authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=_PemAnchors([self.rootKey.public_key()]),
            clock=_Clock(_NOW_UNIX),
            config=ServiceTokenVerifierConfig(
                audience=_SERVICES_AUDIENCE,
                audience_policy=AudiencePolicy(
                    ordinary=TEST_AUDIENCE,
                    services=_SERVICES_AUDIENCE,
                ),
                issuer=TEST_ISSUER,
            ),
            certificate_validity=None,
        )

    def test_aBootstrapTokenIsAdmittedOnlyWhereTheRouteAllowsIt(self) -> None:
        verified = self.authenticator.authenticate(_mintBootstrap(self.rootKey))
        self.assertEqual(verified.scopes, frozenset({BOOTSTRAP_SCOPE}))

        requireScope(verified, allow_bootstrap=True)
        with self.assertRaises(ServiceTokenScopeError):
            requireScope(verified, allow_bootstrap=False)

    def test_anOperationalTokenIsAdmittedEverywhere(self) -> None:
        verified = self.authenticator.authenticate(_mintOperational(self.rootKey))

        requireScope(verified, allow_bootstrap=True)
        requireScope(verified, allow_bootstrap=False)


class _Validity:
    """A `CertificateValidity` answering from a table, recording each check.

    The protocol's whole contract: return for a valid serial, raise the
    library's revoked refusal for a revoked one, and the unavailable error
    when no answer can be had. The real cache, which asks SIM, is tested in
    `//lumecode/iam/service_identity_manager:certificate_validity_test`.
    """

    def __init__(self) -> None:
        self.revoked: set[int] = set()
        self.unavailable = False
        self.checks: list[tuple[int, int]] = []

    async def async_check(self, serial: int, not_after_unix: int) -> None:
        self.checks.append((serial, not_after_unix))
        if self.unavailable:
            raise CertificateStatusUnavailableError("SIM is unreachable")
        if serial in self.revoked:
            raise InvalidServiceTokenError(VerificationFailureReason.UNKNOWN_KEY)


def _mintIssued(rootKey: Ed25519PrivateKey):
    return mintSelfIssuedServiceAccessToken(
        root_key=rootKey,
        principal=securityControllerPrincipal(_CLUSTER_ID),
        issuer_common_name=_ISSUER_COMMON_NAME,
        certified_identity=_SECURITY_CONTROLLER_IDENTITY,
        audience=_SERVICES_AUDIENCE,
        scopes=(DEFAULT_SCOPE,),
        lifetime=_ONE_HOUR,
        now=_NOW,
        issuer=TEST_ISSUER,
    )


class CertificateValidityTests(unittest.IsolatedAsyncioTestCase):
    """Unified design §10.8: the validity check before the synchronous verifier."""

    def setUp(self) -> None:
        self.rootKey = Ed25519PrivateKey.generate()
        self.anchors = _PemAnchors([self.rootKey.public_key()])
        self.clock = _Clock(_NOW_UNIX)
        self.validity = _Validity()
        self.config = ServiceTokenVerifierConfig(
            audience=_SERVICES_AUDIENCE,
            audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE, services=_SERVICES_AUDIENCE),
            issuer=TEST_ISSUER,
        )
        self.authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=self.anchors,
            clock=self.clock,
            config=self.config,
            certificate_validity=self.validity,
        )

    async def test_aValidCertificateIsCheckedByItsSerialAndExpiryThenVerified(self) -> None:
        issued = _mintIssued(self.rootKey)

        verified = await self.authenticator.async_authenticate(issued.token)

        self.assertEqual(
            self.validity.checks, [(issued.serial_number, issued.expires_at_unix)]
        )
        self.assertEqual(verified.certificateSerial, issued.serial_number)

    async def test_aRevokedCertificateIsUnknownKey(self) -> None:
        issued = _mintIssued(self.rootKey)
        self.validity.revoked.add(issued.serial_number)

        with self.assertRaises(ServiceTokenAuthenticationError) as raised:
            await self.authenticator.async_authenticate(issued.token)

        self.assertIs(raised.exception.reason, VerificationFailureReason.UNKNOWN_KEY)

    async def test_noAnswerPropagatesAsAnAnchorsOutage(self) -> None:
        issued = _mintIssued(self.rootKey)
        self.validity.unavailable = True

        with self.assertRaises(CertificateStatusUnavailableError) as raised:
            await self.authenticator.async_authenticate(issued.token)

        # Servers already answer the base class 503 / UNAVAILABLE.
        self.assertIsInstance(raised.exception, TrustAnchorsUnavailableError)
        self.assertNotIsInstance(raised.exception, ServiceTokenAuthenticationError)

    async def test_aCertificateNoAnchorSignedIsNeverLookedUp(self) -> None:
        foreign = _mintIssued(Ed25519PrivateKey.generate())
        self.validity.unavailable = True

        with self.assertRaises(ServiceTokenAuthenticationError) as raised:
            await self.authenticator.async_authenticate(foreign.token)

        self.assertIs(raised.exception.reason, VerificationFailureReason.UNKNOWN_KEY)
        self.assertEqual(self.validity.checks, [])

    async def test_anExpiredCertificateIsNeverLookedUp(self) -> None:
        issued = _mintIssued(self.rootKey)
        self.clock.nowUnix = issued.expires_at_unix + MAX_CLOCK_SKEW_SECONDS + 1

        with self.assertRaises(ServiceTokenAuthenticationError) as raised:
            await self.authenticator.async_authenticate(issued.token)

        self.assertIs(raised.exception.reason, VerificationFailureReason.INVALID_TIME)
        self.assertEqual(self.validity.checks, [])

    async def test_aGivenRevocationHookIsStillConsulted(self) -> None:
        issued = _mintIssued(self.rootKey)

        with self.assertRaises(InvalidServiceTokenError) as raised:
            await async_verifyServiceAccessToken(
                issued.token,
                trust_anchors=self.anchors(),
                nowUnix=_NOW_UNIX,
                config=self.config,
                certificate_validity=self.validity,
                is_revoked_serial=frozenset({issued.serial_number}).__contains__,
            )

        self.assertIs(raised.exception.reason, VerificationFailureReason.UNKNOWN_KEY)
        self.assertEqual(len(self.validity.checks), 1)

    async def test_withoutACacheNothingIsChecked(self) -> None:
        authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=self.anchors, clock=self.clock, config=self.config,
            certificate_validity=None,
        )
        issued = _mintIssued(self.rootKey)

        verified = await authenticator.async_authenticate(issued.token)

        self.assertEqual(verified.certificateSerial, issued.serial_number)
        self.assertEqual(self.validity.checks, [])

    def test_theSynchronousCallRefusesRatherThanSkipTheCheck(self) -> None:
        issued = _mintIssued(self.rootKey)

        with self.assertRaises(RuntimeError):
            self.authenticator.authenticate(issued.token)


# Unified design §4.4: the `services` row, which a workload may never hold.
_WORKLOAD_ORGANIZATION = uuid.UUID("9c1e3a5b-7d9f-4b1d-8f3a-5c7e9a1b3d5f")
_WORKLOAD_PRINCIPAL = f"service:etl@{_WORKLOAD_ORGANIZATION}-workloads.lumesof.dev"
_WORKLOAD_IDENTITY = CertifiedIdentity(
    identityUuid=uuid.UUID("4e6a8c0e-2b4d-4f6a-8c0e-2b4d6f8a0c2e"),
    organizationId=_WORKLOAD_ORGANIZATION,
)
_SERVICES_POLICY = AudiencePolicy(
    ordinary=TEST_AUDIENCE,
    identity=_IDENTITY_AUDIENCE,
    services=_SERVICES_AUDIENCE,
)
# A generous hang guard: the refusal must not wait on a report that never ends.
_HANG_GUARD_SECONDS = 60


def _mintWorkload(rootKey: Ed25519PrivateKey, audience: str):
    return mintSelfIssuedServiceAccessToken(
        root_key=rootKey,
        principal=_WORKLOAD_PRINCIPAL,
        issuer_common_name=_ISSUER_COMMON_NAME,
        certified_identity=_WORKLOAD_IDENTITY,
        audience=audience,
        scopes=(DEFAULT_SCOPE,),
        lifetime=_ONE_HOUR,
        now=_NOW,
        issuer=TEST_ISSUER,
    )


class _Reporter:
    """A `report_violation` that records each token; while `gate` is unset,
    each report stays in flight."""

    def __init__(self, *, failure: Exception | None = None) -> None:
        self.started: list[str] = []
        self.finished = 0
        self.gate = asyncio.Event()
        self.gate.set()
        self._failure = failure

    async def __call__(self, token: str) -> None:
        self.started.append(token)
        try:
            await self.gate.wait()
            if self._failure is not None:
                raise self._failure
        finally:
            self.finished += 1


async def _async_settle(predicate) -> None:
    """Let background tasks run until `predicate()` holds (hang-guarded)."""
    async def _async_poll() -> None:
        while not predicate():
            await asyncio.sleep(0)

    await asyncio.wait_for(_async_poll(), timeout=_HANG_GUARD_SECONDS)


class PolicyViolationReportTests(unittest.IsolatedAsyncioTestCase):
    """Unified design §10.8: a refusal under the audience table alone is
    reported to SIM after the refusal, on a bounded background task."""

    def setUp(self) -> None:
        self.rootKey = Ed25519PrivateKey.generate()
        self.anchors = _PemAnchors([self.rootKey.public_key()])
        self.clock = _Clock(_NOW_UNIX)
        self.validity = _Validity()
        self.reporter = _Reporter()
        self.authenticator = self._authenticator(self.reporter)

    def _authenticator(self, reporter) -> ServiceTokenCallerAuthenticator:
        return ServiceTokenCallerAuthenticator(
            anchors_source=self.anchors,
            clock=self.clock,
            config=ServiceTokenVerifierConfig(
                audience=_SERVICES_AUDIENCE, audience_policy=_SERVICES_POLICY,
                issuer=TEST_ISSUER,
            ),
            certificate_validity=self.validity,
            report_violation=reporter,
        )

    async def _async_refusal(self, token: str) -> ServiceTokenAuthenticationError:
        with self.assertRaises(ServiceTokenAuthenticationError) as raised:
            await asyncio.wait_for(
                self.authenticator.async_authenticate(token),
                timeout=_HANG_GUARD_SECONDS,
            )
        return raised.exception

    async def test_anAudienceRuleRefusalIsReportedOnceWithoutWaitingForTheReport(self) -> None:
        # The report never ends while the gate is unset; the refusal does.
        self.reporter.gate.clear()
        violating = _mintWorkload(self.rootKey, _SERVICES_AUDIENCE)

        refusal = await self._async_refusal(violating.token)

        self.assertIs(refusal.reason, VerificationFailureReason.INVALID_CLAIMS)
        # The certificate was checked first: the token was otherwise genuine.
        self.assertEqual(
            self.validity.checks, [(violating.serial_number, violating.expires_at_unix)]
        )
        await _async_settle(lambda: len(self.reporter.started) == 1)
        self.assertEqual(self.reporter.started, [violating.token])
        self.assertEqual(self.reporter.finished, 0)
        self.reporter.gate.set()
        await _async_settle(lambda: self.reporter.finished == 1)

        # Each refusal is its own report.
        await self._async_refusal(violating.token)
        await _async_settle(lambda: self.reporter.finished == 2)
        self.assertEqual(self.reporter.started, [violating.token, violating.token])

    async def test_noOtherRefusalIsReported(self) -> None:
        securityController = mintSelfIssuedServiceAccessToken(
            root_key=self.rootKey,
            principal=securityControllerPrincipal(_CLUSTER_ID),
            issuer_common_name=_ISSUER_COMMON_NAME,
            certified_identity=_SECURITY_CONTROLLER_IDENTITY,
            audience=_SERVICES_AUDIENCE,
            scopes=(DEFAULT_SCOPE,),
            lifetime=_ONE_HOUR,
            now=_NOW,
            issuer=TEST_ISSUER,
        )
        # The Security Controller may hold `services`: admitted, not reported.
        verified = await self.authenticator.async_authenticate(
            securityController.token
        )
        self.assertEqual(verified.certificateSerial, securityController.serial_number)

        violating = _mintWorkload(self.rootKey, _SERVICES_AUDIENCE).token
        tampered = violating[:-2] + ("AA" if violating[-2:] != "AA" else "BB")
        otherAudience = _mintWorkload(self.rootKey, _IDENTITY_AUDIENCE).token
        foreignRoot = _mintWorkload(Ed25519PrivateKey.generate(), _SERVICES_AUDIENCE).token
        revoked = _mintWorkload(self.rootKey, _SERVICES_AUDIENCE)
        self.validity.revoked.add(revoked.serial_number)
        cases = {
            "tampered signature": (tampered, VerificationFailureReason.INVALID_SIGNATURE),
            "another audience": (otherAudience, VerificationFailureReason.INVALID_CLAIMS),
            "foreign root": (foreignRoot, VerificationFailureReason.UNKNOWN_KEY),
            "revoked certificate": (revoked.token, VerificationFailureReason.UNKNOWN_KEY),
        }
        for name, (token, reason) in cases.items():
            with self.subTest(case=name):
                self.assertIs((await self._async_refusal(token)).reason, reason)
        self.clock.nowUnix = _NOW_UNIX + 2 * 3600
        with self.subTest(case="expired"):
            self.assertIs(
                (await self._async_refusal(violating)).reason,
                VerificationFailureReason.INVALID_TIME,
            )
        for _ in range(10):
            await asyncio.sleep(0)
        self.assertEqual(self.reporter.started, [])

    async def test_atMostSixteenReportsRunAtOnceAndTheRestAreDropped(self) -> None:
        self.reporter.gate.clear()
        violating = _mintWorkload(self.rootKey, _SERVICES_AUDIENCE).token
        extra = 4

        with self.assertLogs(
            "lumecode.iam.service_identity_tokens.caller_authenticator", level="WARNING"
        ) as logs:
            for _ in range(MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT + extra):
                await self._async_refusal(violating)
            await _async_settle(
                lambda: len(self.reporter.started) == MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT
            )
            for _ in range(10):
                await asyncio.sleep(0)

        self.assertEqual(MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT, 16)
        self.assertEqual(len(self.reporter.started), MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT)
        dropped = [line for line in logs.output if "policy violation report dropped" in line]
        self.assertEqual(len(dropped), extra)
        self.assertTrue(all(violating not in line for line in logs.output))

        # Once the reports in flight finish, the next refusal is reported again.
        self.reporter.gate.set()
        await _async_settle(
            lambda: self.reporter.finished == MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT
        )
        await self._async_refusal(violating)
        await _async_settle(
            lambda: self.reporter.finished == MAX_POLICY_VIOLATION_REPORTS_IN_FLIGHT + 1
        )

    async def test_aFailingReportIsLoggedAndSwallowed(self) -> None:
        failing = _Reporter(failure=RuntimeError("SIM said no"))
        self.authenticator = self._authenticator(failing)
        violating = _mintWorkload(self.rootKey, _SERVICES_AUDIENCE).token

        with self.assertLogs(
            "lumecode.iam.service_identity_tokens.caller_authenticator", level="WARNING"
        ) as logs:
            refusal = await self._async_refusal(violating)
            await _async_settle(lambda: failing.finished == 1)
            for _ in range(10):
                await asyncio.sleep(0)

        self.assertIs(refusal.reason, VerificationFailureReason.INVALID_CLAIMS)
        self.assertIn("policy violation report failed: RuntimeError", "\n".join(logs.output))

    async def test_withoutACacheTheRefusalIsStillReported(self) -> None:
        violating = _mintWorkload(self.rootKey, _SERVICES_AUDIENCE).token

        with self.assertRaises(AudiencePolicyViolationError):
            await async_verifyServiceAccessToken(
                violating,
                trust_anchors=self.anchors(),
                nowUnix=_NOW_UNIX,
                config=ServiceTokenVerifierConfig(
                    audience=_SERVICES_AUDIENCE, audience_policy=_SERVICES_POLICY,
                    issuer=TEST_ISSUER,
                ),
                certificate_validity=None,
                report_violation=self.reporter,
            )
        await _async_settle(lambda: self.reporter.finished == 1)
        self.assertEqual(self.reporter.started, [violating])

    def test_theSynchronousCallRefusesWhenItWouldNotReport(self) -> None:
        authenticator = ServiceTokenCallerAuthenticator(
            anchors_source=self.anchors,
            clock=self.clock,
            config=ServiceTokenVerifierConfig(
                audience=_SERVICES_AUDIENCE, audience_policy=_SERVICES_POLICY,
                issuer=TEST_ISSUER,
            ),
            certificate_validity=None,
            report_violation=self.reporter,
        )
        with self.assertRaises(RuntimeError):
            authenticator.authenticate(
                _mintWorkload(self.rootKey, _SERVICES_AUDIENCE).token
            )


class ViolationReportVerificationTests(unittest.TestCase):
    """The verifier side: the audience refusal has its own type, and SIM's
    reading of a report checks everything but the audience."""

    def setUp(self) -> None:
        self.rootKey = Ed25519PrivateKey.generate()
        self.config = ServiceTokenVerifierConfig(
            audience=_SERVICES_AUDIENCE, audience_policy=_SERVICES_POLICY,
            issuer=TEST_ISSUER,
        )

    def test_onlyTheAudienceTableRefusalIsAnAudiencePolicyViolation(self) -> None:
        violating = _mintWorkload(self.rootKey, _SERVICES_AUDIENCE).token
        with self.assertRaises(AudiencePolicyViolationError) as raised:
            verifyServiceAccessToken(
                violating, trust_anchors=[self.rootKey.public_key()], nowUnix=_NOW_UNIX,
                config=self.config,
            )
        self.assertIs(raised.exception.reason, VerificationFailureReason.INVALID_CLAIMS)

        otherAudience = _mintWorkload(self.rootKey, _IDENTITY_AUDIENCE).token
        with self.assertRaises(InvalidServiceTokenError) as raised:
            verifyServiceAccessToken(
                otherAudience, trust_anchors=[self.rootKey.public_key()], nowUnix=_NOW_UNIX,
                config=self.config,
            )
        self.assertNotIsInstance(raised.exception, AudiencePolicyViolationError)

    def test_aReportedTokenVerifiesWhateverItsAudienceAndNothingElseIsWaived(self) -> None:
        for audience in (_SERVICES_AUDIENCE, _IDENTITY_AUDIENCE, "anything.example"):
            with self.subTest(audience=audience):
                issued = _mintWorkload(self.rootKey, audience)
                verified = verifyServiceAccessTokenForViolationReport(
                    issued.token, trust_anchors=[self.rootKey.public_key()], nowUnix=_NOW_UNIX,
                    issuer=TEST_ISSUER,
                )
                self.assertEqual(verified.audience, frozenset({audience}))
                self.assertEqual(str(verified.principal), _WORKLOAD_PRINCIPAL)
                self.assertEqual(verified.certificateSerial, issued.serial_number)

        token = _mintWorkload(self.rootKey, _SERVICES_AUDIENCE).token
        tampered = token[:-2] + ("AA" if token[-2:] != "AA" else "BB")
        refusals = {
            "foreign root": (
                lambda: verifyServiceAccessTokenForViolationReport(
                    token, trust_anchors=[Ed25519PrivateKey.generate().public_key()],
                    nowUnix=_NOW_UNIX,
                    issuer=TEST_ISSUER,
                ),
                VerificationFailureReason.UNKNOWN_KEY,
            ),
            "tampered": (
                lambda: verifyServiceAccessTokenForViolationReport(
                    tampered, trust_anchors=[self.rootKey.public_key()], nowUnix=_NOW_UNIX,
                    issuer=TEST_ISSUER,
                ),
                VerificationFailureReason.INVALID_SIGNATURE,
            ),
            "expired": (
                lambda: verifyServiceAccessTokenForViolationReport(
                    token, trust_anchors=[self.rootKey.public_key()],
                    nowUnix=_NOW_UNIX + 2 * 3600,
                    issuer=TEST_ISSUER,
                ),
                VerificationFailureReason.INVALID_TIME,
            ),
            "another issuer": (
                lambda: verifyServiceAccessTokenForViolationReport(
                    token, trust_anchors=[self.rootKey.public_key()], nowUnix=_NOW_UNIX,
                    issuer="https://elsewhere.example",
                ),
                VerificationFailureReason.INVALID_CLAIMS,
            ),
        }
        for name, (call, reason) in refusals.items():
            with self.subTest(case=name):
                with self.assertRaises(InvalidServiceTokenError) as raised:
                    call()
                self.assertIs(raised.exception.reason, reason)



class CallerAuthenticatorNoDefaultTest(unittest.TestCase):
    """Unified design §4.5: the async verifier and the authenticator take a config."""

    def _assertRequires(self, call, name: str) -> None:
        # The call binds every other argument, so the only TypeError possible
        # is the missing one: a default would let it run on.
        with self.assertRaises(TypeError) as caught:
            call()
        self.assertIn(f"'{name}'", str(caught.exception))

    def test_asyncVerifyServiceAccessTokenHasNoDefaultConfig(self) -> None:
        from lumecode.iam.service_identity_tokens.caller_authenticator import (
            async_verifyServiceAccessToken,
        )

        self._assertRequires(
            lambda: async_verifyServiceAccessToken(
                "token", trust_anchors=[], nowUnix=0, certificate_validity=None
            ),
            "config",
        )

    def test_serviceTokenCallerAuthenticatorHasNoDefaultConfig(self) -> None:
        from lumecode.iam.service_identity_tokens.caller_authenticator import (
            ServiceTokenCallerAuthenticator,
        )

        self._assertRequires(
            lambda: ServiceTokenCallerAuthenticator(
                anchors_source=lambda: [], clock=lambda: 0, certificate_validity=None
            ),
            "config",
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
