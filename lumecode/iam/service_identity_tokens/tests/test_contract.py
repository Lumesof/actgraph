from __future__ import annotations

import logging
import unittest
import uuid

from lumecode.iam.common import token_contract as common_contract
from lumecode.iam.service_identity_tokens.contract import (
    BOOTSTRAP_SCOPE,
    CONNECTION_PRINCIPAL_NAME,
    DEFAULT_SCOPE,
    IMAGE_PULLER_PRINCIPAL_TEMPLATE,
    MAX_CLOCK_SKEW_SECONDS,
    MAX_TOKEN_BYTES,
    MAX_TOKEN_LIFETIME_SECONDS,
    REQUIRED_CLAIM_NAMES,
    REQUIRED_HEADER_NAMES,
    SCOPE_PREFIX,
    SCOPE_RE,
    SCOPE_VOCABULARY,
    SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE,
    SERVICE_ACCESS_TOKEN_TYPE,
    InvalidServiceTokenError,
    NamespaceKind,
    ServicePrincipal,
    ServiceTokenVerifierConfig,
    VerificationFailureReason,
    parseServicePrincipal,
    scopeImplies,
)
from lumecode.iam.common.token_contract import AudiencePolicy
from lumecode.iam.common.testing.token_env_fixture import TEST_AUDIENCE, TEST_ISSUER

_CLUSTER_ID = "0d1f9a1c-3a24-4f4c-9a1b-5c7a2b4d6e8f"
_ORGANIZATION_ID = "8ac4df1e-6977-40b8-8ff0-cc9e8f413b53"


class ServiceTokenContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_pinnedConstantsMatchTheDesign(self) -> None:
        # Literals, not the constants, so that a revert of any one of these
        # values is visible here rather than silently agreeing with itself.
        self.assertEqual(SERVICE_ACCESS_TOKEN_TYPE, "lumesof-service-access+jwt")
        self.assertEqual(SCOPE_PREFIX, "https://lumesof.dev/auth/")
        self.assertEqual(DEFAULT_SCOPE, "https://lumesof.dev/auth/all")
        self.assertEqual(
            BOOTSTRAP_SCOPE,
            "https://lumesof.dev/auth/security-controller.bootstrap",
        )
        self.assertEqual(
            SCOPE_VOCABULARY,
            frozenset(
                (
                    "https://lumesof.dev/auth/all",
                    "https://lumesof.dev/auth/security-controller.bootstrap",
                )
            ),
        )
        self.assertEqual(
            REQUIRED_HEADER_NAMES,
            frozenset(("alg", "typ", "kid", "x5c")),
        )
        self.assertEqual(
            REQUIRED_CLAIM_NAMES,
            frozenset(("iss", "aud", "sub", "iat", "exp", "jti", "scope")),
        )

    def test_clusterPrincipalTemplatesNameTheClustersServices(self) -> None:
        # Literals for a fixed cluster: the Security Controller certifies these
        # subjects and Cluster Manager compares verified principals against them.
        self.assertEqual(
            IMAGE_PULLER_PRINCIPAL_TEMPLATE.format(cluster_id=_CLUSTER_ID),
            f"service:image-puller@{_CLUSTER_ID}-cluster.lumesof.dev",
        )
        self.assertEqual(
            SECURITY_CONTROLLER_PRINCIPAL_TEMPLATE.format(cluster_id=_CLUSTER_ID),
            f"service:security-controller@{_CLUSTER_ID}-cluster.lumesof.dev",
        )
        principal = parseServicePrincipal(
            IMAGE_PULLER_PRINCIPAL_TEMPLATE.format(cluster_id=_CLUSTER_ID)
        )
        self.assertEqual(principal.name, "image-puller")
        self.assertIs(principal.namespaceKind, NamespaceKind.CLUSTER)
        self.assertEqual(str(principal.namespaceId), _CLUSTER_ID)

    def test_noIssuerOrAudienceConstantIsExported(self) -> None:
        # Unified design §4.5: every issuer and audience is the environment's.
        from lumecode.iam.service_identity_tokens import contract

        for name in (
            "DEFAULT_ISSUER",
            "DEFAULT_AUDIENCE",
            "ordinaryAudienceOf",
            "servicesAudienceOf",
            "validateServicesAudience",
        ):
            with self.subTest(name=name):
                self.assertFalse(hasattr(contract, name))

    def test_limitsAreTheSharedLimitsNotCopies(self) -> None:
        self.assertIs(MAX_TOKEN_BYTES, common_contract.MAX_TOKEN_BYTES)
        self.assertIs(
            MAX_TOKEN_LIFETIME_SECONDS, common_contract.MAX_TOKEN_LIFETIME_SECONDS
        )
        self.assertIs(MAX_CLOCK_SKEW_SECONDS, common_contract.MAX_CLOCK_SKEW_SECONDS)
        self.assertIs(
            VerificationFailureReason, common_contract.VerificationFailureReason
        )

    def test_invalidServiceTokenErrorIsASharedInvalidTokenError(self) -> None:
        error = InvalidServiceTokenError(VerificationFailureReason.INVALID_CLAIMS)

        self.assertIsInstance(error, common_contract.InvalidTokenError)
        self.assertEqual(error.reason, VerificationFailureReason.INVALID_CLAIMS)
        self.assertEqual(str(error), "service token is not valid")

    def test_parseServicePrincipalRoundTrips(self) -> None:
        # The expected kind comes from the suffix, never from the parse.
        kindBySuffix = {
            "cluster": NamespaceKind.CLUSTER,
            "workloads": NamespaceKind.WORKLOAD,
        }
        for raw in (
            f"service:security-controller@{_CLUSTER_ID}-cluster.lumesof.dev",
            f"service:flow-server@{_CLUSTER_ID}-cluster.lumesof.dev",
            f"service:billing@{_ORGANIZATION_ID}-workloads.lumesof.dev",
            f"service:a@{_ORGANIZATION_ID}-workloads.lumesof.dev",
        ):
            suffix = raw[raw.index("@") + 1 :][37:].removesuffix(".lumesof.dev")
            with self.subTest(raw=raw):
                principal = parseServicePrincipal(raw)
                self.assertEqual(str(principal), raw)
                self.assertEqual(
                    principal,
                    ServicePrincipal(
                        name=raw[len("service:") : raw.index("@")],
                        domain=raw[raw.index("@") + 1 :],
                        namespaceKind=kindBySuffix[suffix],
                        namespaceId=uuid.UUID(raw[raw.index("@") + 1 :][:36]),
                    ),
                )

    def test_parseServicePrincipalExposesNamespaceKindAndId(self) -> None:
        expected = (
            ("workloads", NamespaceKind.WORKLOAD),
            ("cluster", NamespaceKind.CLUSTER),
            ("connection", NamespaceKind.CONNECTION),
        )
        for suffix, kind in expected:
            raw = f"service:impersonator@{_ORGANIZATION_ID}-{suffix}.lumesof.dev"
            with self.subTest(suffix=suffix):
                principal = parseServicePrincipal(raw)
                self.assertIs(principal.namespaceKind, kind)
                self.assertIsInstance(principal.namespaceId, uuid.UUID)
                self.assertEqual(principal.namespaceId, uuid.UUID(_ORGANIZATION_ID))
                self.assertEqual(principal.name, "impersonator")
                self.assertEqual(
                    principal.domain, f"{_ORGANIZATION_ID}-{suffix}.lumesof.dev"
                )
                self.assertEqual(str(principal), raw)

    def test_connectionPrincipalNameMustBeImpersonator(self) -> None:
        self.assertEqual(CONNECTION_PRINCIPAL_NAME, "impersonator")
        principal = parseServicePrincipal(
            f"service:impersonator@{_ORGANIZATION_ID}-connection.lumesof.dev"
        )
        self.assertIs(principal.namespaceKind, NamespaceKind.CONNECTION)
        self.assertEqual(principal.namespaceId, uuid.UUID(_ORGANIZATION_ID))

        for name in ("other", "security-controller", "impersonators"):
            raw = f"service:{name}@{_ORGANIZATION_ID}-connection.lumesof.dev"
            with self.subTest(raw=raw):
                with self.assertRaises(InvalidServiceTokenError) as errorContext:
                    parseServicePrincipal(raw)
                self.assertEqual(
                    errorContext.exception.reason,
                    VerificationFailureReason.INVALID_CLAIMS,
                )

    def test_malformedServicePrincipalsAreRejected(self) -> None:
        longName = "a" * 64
        invalid = (
            "",
            "security-controller@x-cluster.lumesof.dev",
            f"user:{_CLUSTER_ID}",
            f"group:members@{_ORGANIZATION_ID}-groups.lumesof.dev",
            f"service:security-controller@{_CLUSTER_ID}-groups.lumesof.dev",
            # The corporate domain hosts no service principal (§3).
            f"service:security-controller@{_CLUSTER_ID}-cluster.lumesof.com",
            f"service:security-controller@{_CLUSTER_ID.upper()}-cluster.lumesof.dev",
            f"service:Security-Controller@{_CLUSTER_ID}-cluster.lumesof.dev",
            f"service:-leading@{_CLUSTER_ID}-cluster.lumesof.dev",
            f"service:trailing-@{_CLUSTER_ID}-cluster.lumesof.dev",
            f"service:{longName}@{_CLUSTER_ID}-cluster.lumesof.dev",
            f"service:@{_CLUSTER_ID}-cluster.lumesof.dev",
            f"service:name@{_CLUSTER_ID}-cluster.lumesof.dev ",
            f"service:name@{_CLUSTER_ID}-cluster.lumesof.dev\n",
            f"service:na me@{_CLUSTER_ID}-cluster.lumesof.dev",
            "service:name@not-a-uuid-cluster.lumesof.dev",
            # The namespace suffixes are exact words: no singular, no plural.
            f"service:billing@{_ORGANIZATION_ID}-workload.lumesof.dev",
            f"service:impersonator@{_ORGANIZATION_ID}-connections.lumesof.dev",
            # The pre-MVP workload spelling no longer parses; there is no alias.
            f"service:billing@{_ORGANIZATION_ID}-services.lumesof.dev",
            # Only the lowercase canonical UUID, under every suffix.
            f"service:billing@{_ORGANIZATION_ID.upper()}-workloads.lumesof.dev",
        )
        for raw in invalid:
            with self.subTest(raw=raw):
                with self.assertRaises(InvalidServiceTokenError) as errorContext:
                    parseServicePrincipal(raw)
                self.assertEqual(
                    errorContext.exception.reason,
                    VerificationFailureReason.INVALID_CLAIMS,
                )
                self.assertEqual(
                    str(errorContext.exception), "service token is not valid"
                )
                if raw:
                    self.assertNotIn(raw, str(errorContext.exception))

    def test_nonStringPrincipalIsRejected(self) -> None:
        for raw in (None, 1, uuid.uuid4(), b"service:a@x"):
            with self.subTest(raw=raw):
                with self.assertRaises(InvalidServiceTokenError):
                    parseServicePrincipal(raw)

    def test_scopeSyntaxAcceptsOnlyTheLumesofPrefix(self) -> None:
        for scope in (
            DEFAULT_SCOPE,
            BOOTSTRAP_SCOPE,
            f"{SCOPE_PREFIX}flow",
            f"{SCOPE_PREFIX}flow.jobs",
            f"{SCOPE_PREFIX}flow.jobs.submit",
            f"{SCOPE_PREFIX}a-b.c-d",
        ):
            with self.subTest(scope=scope):
                self.assertIsNotNone(SCOPE_RE.fullmatch(scope))

        outside = (
            # The retired flat spellings.
            "lumesof:all",
            "lumesof:sc-bootstrap",
            # A URL in someone else's namespace: the whole reason the prefix is
            # part of the syntax and not a separate vocabulary lookup.
            "https://accounts.example.com/auth/all",
            "https://lumesof.dev.example.com/auth/all",
            "https://lumesof.dev/auth/",
            "http://lumesof.dev/auth/all",
            "https://lumesof.dev/scopes/all",
            f"{SCOPE_PREFIX}All",
            f"{SCOPE_PREFIX}flow..jobs",
            f"{SCOPE_PREFIX}flow.",
            f"{SCOPE_PREFIX}.flow",
            f"{SCOPE_PREFIX}flow jobs",
            f"{SCOPE_PREFIX}flow_jobs",
            f"{DEFAULT_SCOPE}\n",
            "",
        )
        for scope in outside:
            with self.subTest(scope=scope):
                self.assertIsNone(SCOPE_RE.fullmatch(scope))

    def test_scopeImpliesFollowsTheHierarchy(self) -> None:
        jobs = f"{SCOPE_PREFIX}flow.jobs"
        submit = f"{SCOPE_PREFIX}flow.jobs.submit"
        sibling = f"{SCOPE_PREFIX}flow.jobsx"
        flow = f"{SCOPE_PREFIX}flow"
        cases = (
            # The root scope implies everything, including the bootstrap scope.
            (DEFAULT_SCOPE, DEFAULT_SCOPE, True),
            (DEFAULT_SCOPE, jobs, True),
            (DEFAULT_SCOPE, submit, True),
            (DEFAULT_SCOPE, BOOTSTRAP_SCOPE, True),
            # A coarse grant implies its descendants, never its ancestors.
            (jobs, jobs, True),
            (jobs, submit, True),
            (flow, submit, True),
            (submit, jobs, False),
            (jobs, flow, False),
            (jobs, DEFAULT_SCOPE, False),
            # The separator is part of the comparison: a sibling whose name
            # merely starts with the held scope is not implied.
            (jobs, sibling, False),
            (flow, f"{SCOPE_PREFIX}flowx", False),
            # The bootstrap scope implies itself and nothing else.
            (BOOTSTRAP_SCOPE, BOOTSTRAP_SCOPE, True),
            (BOOTSTRAP_SCOPE, DEFAULT_SCOPE, False),
            (BOOTSTRAP_SCOPE, jobs, False),
            (BOOTSTRAP_SCOPE, f"{SCOPE_PREFIX}security-controller", False),
        )
        for held, required, expected in cases:
            with self.subTest(held=held, required=required):
                self.assertEqual(scopeImplies(held, required), expected)

    def test_scopeImpliesRejectsMalformedScopes(self) -> None:
        # A malformed `required` must never reach the root-scope shortcut and
        # be answered `True`; a malformed `held` must not be answered `False`
        # and read as a clean denial either. Both are programming errors.
        for held, required in (
            (DEFAULT_SCOPE, "lumesof:all"),
            (DEFAULT_SCOPE, "https://accounts.example.com/auth/all"),
            ("lumesof:all", DEFAULT_SCOPE),
            (DEFAULT_SCOPE, ""),
            (DEFAULT_SCOPE, None),
            (None, DEFAULT_SCOPE),
        ):
            with self.subTest(held=held, required=required):
                with self.assertRaises(ValueError):
                    scopeImplies(held, required)

    def test_verifierConfigHasNoDefaultIssuerAudienceOrPolicy(self) -> None:
        # Unified design §4.5: each is configured, none defaulted.
        complete = {
            "issuer": TEST_ISSUER,
            "audience": TEST_AUDIENCE,
            "audience_policy": AudiencePolicy(ordinary=TEST_AUDIENCE),
        }
        for missing in complete:
            with self.subTest(missing=missing):
                arguments = {k: v for k, v in complete.items() if k != missing}
                with self.assertRaises(TypeError):
                    ServiceTokenVerifierConfig(**arguments)

    def test_verifierConfigRejectsEmptyValues(self) -> None:
        config = ServiceTokenVerifierConfig(
            issuer=TEST_ISSUER,
            audience=TEST_AUDIENCE,
            audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE),
        )
        self.assertEqual(config.issuer, TEST_ISSUER)
        self.assertEqual(config.audience, TEST_AUDIENCE)
        with self.assertRaises(ValueError):
            ServiceTokenVerifierConfig(
                issuer="",
                audience=TEST_AUDIENCE,
                audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE),
            )
        with self.assertRaises(ValueError):
            ServiceTokenVerifierConfig(
                audience="",
                issuer=TEST_ISSUER,
                audience_policy=AudiencePolicy(ordinary=TEST_AUDIENCE),
            )


if __name__ == "__main__":
    unittest.main()
