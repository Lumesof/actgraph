"""The token environment of a `fake`-mode cluster, and nothing else.

Separate from `fake_authority_bootstrap` because the render path imports it and
must stay free of `cryptography`, which that module imports at module scope.
"""

from lumecode.iam.common.token_env import (
    CTS_ISSUER_ENV,
    IDENTITY_AUDIENCE_ENV,
    ORDINARY_AUDIENCE_ENV,
    SERVICES_AUDIENCE_ENV,
    SIM_ISSUER_ENV,
    readTokenEnv,
)

__all__ = [
    "FAKE_AUTHORITY_CTS_ISSUER",
    "FAKE_AUTHORITY_IDENTITY_AUDIENCE",
    "FAKE_AUTHORITY_ORDINARY_AUDIENCE",
    "FAKE_AUTHORITY_SERVICES_AUDIENCE",
    "FAKE_AUTHORITY_SIM_ISSUER",
    "FAKE_TOKEN_ENV",
]

#: The ordinary audience of a `fake`-mode cluster (unified design §4.4, §4.5):
#: the `aud` of the health, Flow Server and `image-puller` tokens, and of a
#: workload's token when it asks for no audience.
FAKE_AUTHORITY_ORDINARY_AUDIENCE = "fake.lumesof.dev"

#: The identity audience of a `fake`-mode cluster (unified design §4.4): the
#: `aud` the Security Controller's `MintAccessToken` gives a workload that asks
#: for it, for federation only.
FAKE_AUTHORITY_IDENTITY_AUDIENCE = "identity.fake.lumesof.dev"

#: The services audience of a `fake`-mode cluster (SIM design §5; unified
#: design §4.4; Security Controller design §8.7): the one `aud` the fake
#: identity authority's five cluster routes accept, the `aud` the Security
#: Controller mints its calls to them with, and the `aud` of the bootstrap
#: token the deploy path mints.
FAKE_AUTHORITY_SERVICES_AUDIENCE = "services.fake.lumesof.dev"

#: The `iss` of every service access token in a `fake`-mode cluster: the
#: bootstrap token the deploy path mints and every token the Security
#: Controller mints under the fake authority's certificates.
FAKE_AUTHORITY_SIM_ISSUER = "https://sim.api.fake.lumesof.dev"

#: The capability-token issuer a `fake`-mode Security Controller is configured
#: with. No capability token is minted in `fake` mode (it admits with its fixed
#: token), but the Security Controller reads the variable in every mode.
FAKE_AUTHORITY_CTS_ISSUER = "https://cts.api.fake.lumesof.dev"

#: The consistent fake set of unified design §4.5, as the five variables the
#: Security Controller reads. Constants rather than configuration: the renderer
#: passes these values to the Security Controller and to the fake identity
#: authority beside it, and that is the whole guarantee that the two agree.
#: Read through `readTokenEnv`, so the set is held to the same rules a deployed
#: process holds it to.
FAKE_TOKEN_ENV = readTokenEnv(
    {
        SIM_ISSUER_ENV: FAKE_AUTHORITY_SIM_ISSUER,
        CTS_ISSUER_ENV: FAKE_AUTHORITY_CTS_ISSUER,
        ORDINARY_AUDIENCE_ENV: FAKE_AUTHORITY_ORDINARY_AUDIENCE,
        IDENTITY_AUDIENCE_ENV: FAKE_AUTHORITY_IDENTITY_AUDIENCE,
        SERVICES_AUDIENCE_ENV: FAKE_AUTHORITY_SERVICES_AUDIENCE,
    },
    simIssuer=True,
    ctsIssuer=True,
    ordinary=True,
    identity=True,
    services=True,
)
