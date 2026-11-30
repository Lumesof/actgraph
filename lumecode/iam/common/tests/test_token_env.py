"""`readTokenEnv`: every variable required, every value checked, nothing derived."""

from __future__ import annotations

import logging
import unittest

from lumecode.iam.common.token_contract import AudiencePolicy
from lumecode.iam.common.token_env import (
    CTS_ISSUER_ENV,
    EXTERNAL_ISSUER_ENV,
    IDENTITY_AUDIENCE_ENV,
    ORDINARY_AUDIENCE_ENV,
    SERVICES_AUDIENCE_ENV,
    SIM_ISSUER_ENV,
    USER_ISSUER_ENV,
    TokenEnv,
    TokenEnvError,
    readTokenEnv,
)

# Unified design §4.5. The fake set has no external issuer: a fake-mode
# cluster renders none (SC design §8.7).
_PRODUCTION = {
    USER_ISSUER_ENV: "https://auth.api.lumesof.dev",
    SIM_ISSUER_ENV: "https://sim.api.lumesof.dev",
    CTS_ISSUER_ENV: "https://cts.api.lumesof.dev",
    EXTERNAL_ISSUER_ENV: "https://identity.api.lumesof.dev",
    ORDINARY_AUDIENCE_ENV: "lumesof.dev",
    IDENTITY_AUDIENCE_ENV: "identity.lumesof.dev",
    SERVICES_AUDIENCE_ENV: "services.lumesof.dev",
}
_STAGING = {
    USER_ISSUER_ENV: "https://auth.api.lumesof-staging.dev",
    SIM_ISSUER_ENV: "https://sim.api.lumesof-staging.dev",
    CTS_ISSUER_ENV: "https://cts.api.lumesof-staging.dev",
    EXTERNAL_ISSUER_ENV: "https://identity.api.lumesof-staging.dev",
    ORDINARY_AUDIENCE_ENV: "lumesof-staging.dev",
    IDENTITY_AUDIENCE_ENV: "identity.lumesof-staging.dev",
    SERVICES_AUDIENCE_ENV: "services.lumesof-staging.dev",
}
_FAKE = {
    USER_ISSUER_ENV: "https://auth.api.fake.lumesof.dev",
    SIM_ISSUER_ENV: "https://sim.api.fake.lumesof.dev",
    CTS_ISSUER_ENV: "https://cts.api.fake.lumesof.dev",
    ORDINARY_AUDIENCE_ENV: "fake.lumesof.dev",
    IDENTITY_AUDIENCE_ENV: "identity.fake.lumesof.dev",
    SERVICES_AUDIENCE_ENV: "services.fake.lumesof.dev",
}

_ALL = dict(
    userIssuer=True,
    simIssuer=True,
    ctsIssuer=True,
    externalIssuer=True,
    ordinary=True,
    identity=True,
    services=True,
)
_FAKE_ALL = {**_ALL, "externalIssuer": False}

_KEYWORD_OF = {
    USER_ISSUER_ENV: "userIssuer",
    SIM_ISSUER_ENV: "simIssuer",
    CTS_ISSUER_ENV: "ctsIssuer",
    EXTERNAL_ISSUER_ENV: "externalIssuer",
    ORDINARY_AUDIENCE_ENV: "ordinary",
    IDENTITY_AUDIENCE_ENV: "identity",
    SERVICES_AUDIENCE_ENV: "services",
}
_ISSUERS = (USER_ISSUER_ENV, SIM_ISSUER_ENV, CTS_ISSUER_ENV, EXTERNAL_ISSUER_ENV)
_AUDIENCES = (ORDINARY_AUDIENCE_ENV, IDENTITY_AUDIENCE_ENV, SERVICES_AUDIENCE_ENV)


class ReadTokenEnvTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_variableNamesMatchTheDesign(self) -> None:
        self.assertEqual(
            (
                USER_ISSUER_ENV,
                SIM_ISSUER_ENV,
                CTS_ISSUER_ENV,
                EXTERNAL_ISSUER_ENV,
                ORDINARY_AUDIENCE_ENV,
                IDENTITY_AUDIENCE_ENV,
                SERVICES_AUDIENCE_ENV,
            ),
            (
                "LUMESOF_USER_ISSUER",
                "LUMESOF_SIM_ISSUER",
                "LUMESOF_CTS_ISSUER",
                "LUMESOF_EXTERNAL_ISSUER",
                "LUMESOF_ORDINARY_AUDIENCE",
                "LUMESOF_IDENTITY_AUDIENCE",
                "LUMESOF_SERVICES_AUDIENCE",
            ),
        )

    def test_readsProductionValues(self) -> None:
        env = readTokenEnv(_PRODUCTION, **_ALL)
        self.assertEqual(
            env,
            TokenEnv(
                userIssuer="https://auth.api.lumesof.dev",
                simIssuer="https://sim.api.lumesof.dev",
                ctsIssuer="https://cts.api.lumesof.dev",
                externalIssuer="https://identity.api.lumesof.dev",
                ordinaryAudience="lumesof.dev",
                identityAudience="identity.lumesof.dev",
                servicesAudience="services.lumesof.dev",
            ),
        )

    def test_readsStagingValues(self) -> None:
        env = readTokenEnv(_STAGING, **_ALL)
        self.assertEqual(env.simIssuer, "https://sim.api.lumesof-staging.dev")
        self.assertEqual(env.ordinaryAudience, "lumesof-staging.dev")
        self.assertEqual(env.servicesAudience, "services.lumesof-staging.dev")

    def test_readsFakeValues(self) -> None:
        env = readTokenEnv(_FAKE, **_FAKE_ALL)
        self.assertEqual(env.userIssuer, "https://auth.api.fake.lumesof.dev")
        self.assertEqual(env.identityAudience, "identity.fake.lumesof.dev")
        self.assertIsNone(env.externalIssuer)

    def test_readsOnlyRequestedVariables(self) -> None:
        env = readTokenEnv(_STAGING, simIssuer=True, ordinary=True)
        self.assertEqual(
            env,
            TokenEnv(
                simIssuer="https://sim.api.lumesof-staging.dev",
                ordinaryAudience="lumesof-staging.dev",
            ),
        )

    def test_requestingNothingReadsNothing(self) -> None:
        self.assertEqual(readTokenEnv({}), TokenEnv())

    def test_everyRequestedVariableIsRequired(self) -> None:
        for name, keyword in _KEYWORD_OF.items():
            with self.subTest(name=name):
                environ = {k: v for k, v in _PRODUCTION.items() if k != name}
                with self.assertRaises(TokenEnvError) as caught:
                    readTokenEnv(environ, **{keyword: True})
                self.assertIn(name, str(caught.exception))
                self.assertIn("is required", str(caught.exception))

    def test_blankIsMissing(self) -> None:
        for blank in ("", "   "):
            with self.subTest(blank=blank):
                with self.assertRaises(TokenEnvError) as caught:
                    readTokenEnv({ORDINARY_AUDIENCE_ENV: blank}, ordinary=True)
                self.assertIn(ORDINARY_AUDIENCE_ENV, str(caught.exception))
                self.assertIn("is required", str(caught.exception))

    def test_everyMissingVariableIsNamed(self) -> None:
        with self.assertRaises(TokenEnvError) as caught:
            readTokenEnv({}, **_ALL)
        for name in _KEYWORD_OF:
            self.assertIn(name, str(caught.exception))

    def test_noAudienceIsDerivedFromTheOrdinaryOne(self) -> None:
        environ = {ORDINARY_AUDIENCE_ENV: "lumesof.dev"}
        for keyword, name in (("identity", IDENTITY_AUDIENCE_ENV), ("services", SERVICES_AUDIENCE_ENV)):
            with self.subTest(name=name):
                with self.assertRaises(TokenEnvError) as caught:
                    readTokenEnv(environ, ordinary=True, **{keyword: True})
                self.assertIn(name, str(caught.exception))

    def test_malformedIssuersAreRefused(self) -> None:
        for value in (
            "http://sim.api.lumesof.dev",
            "sim.api.lumesof.dev",
            "https://SIM.api.lumesof.dev",
            "https://sim.api.lumesof.dev/",
            "https://sim.api.lumesof.dev/path",
            "https://sim.api.lumesof.dev:443",
            "https://sim.api.lumesof.dev?x=1",
            "https://sim.api.lumesof.dev#frag",
            "https://user@sim.api.lumesof.dev",
            "https://localhost",
            "https://sim.api.lumesof.dev.",
            " https://sim.api.lumesof.dev",
            "https://sim.api.lumesof.dev ",
            "https://",
        ):
            for name in _ISSUERS:
                with self.subTest(value=value, name=name):
                    with self.assertRaises(TokenEnvError) as caught:
                        readTokenEnv({name: value}, **{_KEYWORD_OF[name]: True})
                    self.assertIn(name, str(caught.exception))

    def test_malformedAudiencesAreRefused(self) -> None:
        for value in (
            "https://lumesof.dev",
            "Lumesof.dev",
            "lumesof.dev/",
            "lumesof.dev:443",
            "lumesof",
            "lumesof.dev.",
            " lumesof.dev",
            "-lumesof.dev",
        ):
            for name in _AUDIENCES:
                with self.subTest(value=value, name=name):
                    with self.assertRaises(TokenEnvError) as caught:
                        readTokenEnv({name: value}, **{_KEYWORD_OF[name]: True})
                    self.assertIn(name, str(caught.exception))

    def test_identityAudienceMustBeIdentityDotOrdinary(self) -> None:
        environ = {**_STAGING, IDENTITY_AUDIENCE_ENV: "identity.lumesof.dev"}
        with self.assertRaises(TokenEnvError) as caught:
            readTokenEnv(environ, ordinary=True, identity=True)
        self.assertIn(IDENTITY_AUDIENCE_ENV, str(caught.exception))
        self.assertIn(ORDINARY_AUDIENCE_ENV, str(caught.exception))

    def test_servicesAudienceMustBeServicesDotOrdinary(self) -> None:
        for value in ("services.lumesof.dev", "identity.lumesof-staging.dev", "lumesof-staging.dev"):
            with self.subTest(value=value):
                environ = {**_STAGING, SERVICES_AUDIENCE_ENV: value}
                with self.assertRaises(TokenEnvError) as caught:
                    readTokenEnv(environ, ordinary=True, services=True)
                self.assertIn(SERVICES_AUDIENCE_ENV, str(caught.exception))

    def test_consistencyIsCheckedOnlyAmongValuesRead(self) -> None:
        # Without the ordinary audience the pair is still checked against
        # itself: both must name the same environment after their prefixes.
        environ = {
            IDENTITY_AUDIENCE_ENV: "identity.lumesof.dev",
            SERVICES_AUDIENCE_ENV: "services.lumesof-staging.dev",
        }
        with self.assertRaises(TokenEnvError) as caught:
            readTokenEnv(environ, identity=True, services=True)
        self.assertIn(IDENTITY_AUDIENCE_ENV, str(caught.exception))
        self.assertIn(SERVICES_AUDIENCE_ENV, str(caught.exception))
        env = readTokenEnv(
            {**environ, SERVICES_AUDIENCE_ENV: "services.lumesof.dev"},
            identity=True,
            services=True,
        )
        self.assertEqual(env.identityAudience, "identity.lumesof.dev")
        self.assertEqual(env.servicesAudience, "services.lumesof.dev")
        # An inconsistent value that is not read does not matter.
        environ = {**_STAGING, IDENTITY_AUDIENCE_ENV: "identity.lumesof.dev"}
        self.assertEqual(
            readTokenEnv(environ, ordinary=True, services=True).servicesAudience,
            "services.lumesof-staging.dev",
        )

    def test_prefixIsRequiredWithoutTheOrdinaryAudience(self) -> None:
        for name, keyword in (
            (IDENTITY_AUDIENCE_ENV, "identity"),
            (SERVICES_AUDIENCE_ENV, "services"),
        ):
            with self.subTest(name=name):
                with self.assertRaises(TokenEnvError) as caught:
                    readTokenEnv({name: "foo.a.dev"}, **{keyword: True})
                self.assertIn(name, str(caught.exception))
                self.assertIn("must start with", str(caught.exception))

    def test_theRemainderAfterThePrefixMustBeAHostWithoutTheOrdinaryAudience(
        self,
    ) -> None:
        # `identity.dev` and `services.dev` pass the host check as a whole,
        # but name the environment `dev`, a single label: refused as `dev` is.
        with self.assertRaises(TokenEnvError):
            readTokenEnv({ORDINARY_AUDIENCE_ENV: "dev"}, ordinary=True)
        for name, keyword, value in (
            (IDENTITY_AUDIENCE_ENV, "identity", "identity.dev"),
            (SERVICES_AUDIENCE_ENV, "services", "services.dev"),
        ):
            with self.subTest(name=name, alone=True):
                with self.assertRaises(TokenEnvError) as caught:
                    readTokenEnv({name: value}, **{keyword: True})
                self.assertIn(name, str(caught.exception))
                self.assertIn("'dev'", str(caught.exception))
        # Read together, each faulty one is named.
        with self.assertRaises(TokenEnvError) as caught:
            readTokenEnv(
                {IDENTITY_AUDIENCE_ENV: "identity.dev", SERVICES_AUDIENCE_ENV: "services.dev"},
                identity=True,
                services=True,
            )
        self.assertIn(IDENTITY_AUDIENCE_ENV, str(caught.exception))
        self.assertIn(SERVICES_AUDIENCE_ENV, str(caught.exception))
        # A two-label environment passes.
        self.assertEqual(
            readTokenEnv({IDENTITY_AUDIENCE_ENV: "identity.fake.dev"}, identity=True).identityAudience,
            "identity.fake.dev",
        )

    def test_issuerWithAnythingButAHostAfterTheSchemeIsRefused(self) -> None:
        # Values a URL parser would split or strip, leaving a host that passes.
        for value in (
            "https://sim.api.lumesof.dev\n",
            "https://sim.api.lumesof.dev\r\n",
            "https://sim.api\t.lumesof.dev",
            "https://[x",
            "https://]",
            "https://sim.api.lumesof.dev[",
            "https://sim\u2100.lumesof.dev",
        ):
            for name in _ISSUERS:
                with self.subTest(value=value, name=name):
                    with self.assertRaises(TokenEnvError) as caught:
                        readTokenEnv({name: value}, **{_KEYWORD_OF[name]: True})
                    self.assertIn(name, str(caught.exception))

    def test_everyMalformedVariableIsNamedTogether(self) -> None:
        environ = {
            USER_ISSUER_ENV: "https://auth.api.lumesof.dev\n",
            SIM_ISSUER_ENV: "https://[x",
        }
        with self.assertRaises(TokenEnvError) as caught:
            readTokenEnv(environ, userIssuer=True, simIssuer=True)
        self.assertIn(USER_ISSUER_ENV, str(caught.exception))
        self.assertIn(SIM_ISSUER_ENV, str(caught.exception))

    def test_issuersMustBeDistinct(self) -> None:
        for first, second in (
            (USER_ISSUER_ENV, SIM_ISSUER_ENV),
            (SIM_ISSUER_ENV, CTS_ISSUER_ENV),
            (CTS_ISSUER_ENV, EXTERNAL_ISSUER_ENV),
            (USER_ISSUER_ENV, EXTERNAL_ISSUER_ENV),
        ):
            with self.subTest(first=first, second=second):
                environ = {**_PRODUCTION, second: _PRODUCTION[first]}
                with self.assertRaises(TokenEnvError) as caught:
                    readTokenEnv(environ, **_ALL)
                self.assertIn(first, str(caught.exception))
                self.assertIn(second, str(caught.exception))
                self.assertIn("distinct", str(caught.exception))

    def test_unreadIssuersAreNotCompared(self) -> None:
        environ = {**_PRODUCTION, CTS_ISSUER_ENV: _PRODUCTION[SIM_ISSUER_ENV]}
        env = readTokenEnv(environ, simIssuer=True)
        self.assertEqual(env.simIssuer, "https://sim.api.lumesof.dev")

    def test_tokenEnvErrorIsAValueError(self) -> None:
        self.assertTrue(issubclass(TokenEnvError, ValueError))

    def test_audiencePolicyOverTheAudiencesRead(self) -> None:
        self.assertEqual(
            readTokenEnv(_STAGING, ordinary=True, services=True).audiencePolicy(),
            AudiencePolicy(
                ordinary="lumesof-staging.dev",
                services="services.lumesof-staging.dev",
            ),
        )
        self.assertEqual(
            readTokenEnv(_PRODUCTION, **_ALL).audiencePolicy(),
            AudiencePolicy(
                ordinary="lumesof.dev",
                identity="identity.lumesof.dev",
                services="services.lumesof.dev",
            ),
        )

    def test_asEnvironmentRoundTripsThroughTheReader(self) -> None:
        """What a renderer writes is what the rendered process reads back."""
        for environ, keywords in ((_PRODUCTION, _ALL), (_STAGING, _ALL), (_FAKE, _FAKE_ALL)):
            env = readTokenEnv(environ, **keywords)
            self.assertEqual(env.asEnvironment(), environ)
            self.assertEqual(readTokenEnv(env.asEnvironment(), **keywords), env)

    def test_asEnvironmentNamesOnlyTheVariablesRead(self) -> None:
        env = readTokenEnv(_STAGING, simIssuer=True, services=True)
        self.assertEqual(
            env.asEnvironment(),
            {
                SIM_ISSUER_ENV: "https://sim.api.lumesof-staging.dev",
                SERVICES_AUDIENCE_ENV: "services.lumesof-staging.dev",
            },
        )

    def test_audiencePolicyRequiresTheOrdinaryAudience(self) -> None:
        env = readTokenEnv(_STAGING, identity=True)
        with self.assertRaises(TokenEnvError) as caught:
            env.audiencePolicy()
        self.assertIn(ORDINARY_AUDIENCE_ENV, str(caught.exception))


if __name__ == "__main__":
    unittest.main()
