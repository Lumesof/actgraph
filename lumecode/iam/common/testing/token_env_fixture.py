"""Token values for tests: one test-shaped environment, read like a deployed one.

Production code has no issuer or audience constant: every value is the
environment's, read through `readTokenEnv` (unified design §4.5). Tests still
need values, and this module is the one place they come from.

`TEST_TOKEN_ENVIRONMENT` is a complete §4.5 environment of test-shaped values:
each signer its own issuer, and the identity and `services` audiences
`identity.` and `services.` followed by the ordinary one, so every value a
harness reads is distinct and none is a real environment's. `testTokenEnv`
reads it through `readTokenEnv`, as a binary reads its environment, so a
harness is held to the same rules a deployed process is. The SIM suites'
audience fixture (`identity_audience_fixture`) re-exports these audiences.

`TEST_ISSUER` and `TEST_AUDIENCE` are for token-library unit tests, which take
an issuer and an audience as configuration and care about neither value: SIM's
test issuer and the test ordinary audience, so a library test and a harness
agree when one feeds the other.
"""

from __future__ import annotations

from lumecode.iam.common.token_env import (
    CTS_ISSUER_ENV,
    EXTERNAL_ISSUER_ENV,
    IDENTITY_AUDIENCE_ENV,
    ORDINARY_AUDIENCE_ENV,
    SERVICES_AUDIENCE_ENV,
    SIM_ISSUER_ENV,
    USER_ISSUER_ENV,
    TokenEnv,
    readTokenEnv,
)

__all__ = [
    "TEST_AUDIENCE",
    "TEST_CTS_ISSUER",
    "TEST_EXTERNAL_ISSUER",
    "TEST_IDENTITY_AUDIENCE",
    "TEST_ISSUER",
    "TEST_ORDINARY_AUDIENCE",
    "TEST_SERVICES_AUDIENCE",
    "TEST_SIM_ISSUER",
    "TEST_TOKEN_ENVIRONMENT",
    "TEST_USER_ISSUER",
    "testTokenEnv",
]

TEST_USER_ISSUER = "https://auth.api.test.lumesof.dev"
TEST_SIM_ISSUER = "https://sim.api.test.lumesof.dev"
TEST_CTS_ISSUER = "https://cts.api.test.lumesof.dev"
TEST_EXTERNAL_ISSUER = "https://identity.api.test.lumesof.dev"
TEST_ORDINARY_AUDIENCE = "test.lumesof.dev"
TEST_IDENTITY_AUDIENCE = f"identity.{TEST_ORDINARY_AUDIENCE}"
TEST_SERVICES_AUDIENCE = f"services.{TEST_ORDINARY_AUDIENCE}"

#: The whole test environment, by the unified design §4.5 variable names.
TEST_TOKEN_ENVIRONMENT: dict[str, str] = {
    USER_ISSUER_ENV: TEST_USER_ISSUER,
    SIM_ISSUER_ENV: TEST_SIM_ISSUER,
    CTS_ISSUER_ENV: TEST_CTS_ISSUER,
    EXTERNAL_ISSUER_ENV: TEST_EXTERNAL_ISSUER,
    ORDINARY_AUDIENCE_ENV: TEST_ORDINARY_AUDIENCE,
    IDENTITY_AUDIENCE_ENV: TEST_IDENTITY_AUDIENCE,
    SERVICES_AUDIENCE_ENV: TEST_SERVICES_AUDIENCE,
}

#: An issuer for token-library unit tests: SIM's test issuer.
TEST_ISSUER = TEST_SIM_ISSUER
#: An audience for token-library unit tests: the test ordinary audience.
TEST_AUDIENCE = TEST_ORDINARY_AUDIENCE

_EVERY_VARIABLE = dict(
    userIssuer=True,
    simIssuer=True,
    ctsIssuer=True,
    externalIssuer=True,
    ordinary=True,
    identity=True,
    services=True,
)


def testTokenEnv(**keywords: bool) -> TokenEnv:
    """The test environment read through `readTokenEnv`: the variables the
    keywords name, or every one when none is named."""
    return readTokenEnv(TEST_TOKEN_ENVIRONMENT, **(keywords or _EVERY_VARIABLE))
