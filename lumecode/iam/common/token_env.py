"""The token environment: every issuer and audience a service reads (unified design §4.5).

Each Lumesof signer is its own issuer, and the ordinary, identity and
`services` audiences are per-environment values. All of them are environment
variables, named the same in every service. A service reads exactly the
variables for what it mints or verifies, through `readTokenEnv`, naming them;
each one it names is required. Nothing has a code default and no value is
derived from another: startup only checks the values it read for consistency
and stops, naming every variable at fault, on a missing, malformed or
inconsistent value. The rule:

- the identity and `services` audiences always start with `identity.` and
  `services.`;
- with the ordinary audience read, each is its prefix followed by it;
- without it, the remainder after the prefix must itself be a valid audience
  host, and with both read the two remainders must be the same environment;
- the issuers read are distinct.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import re

from lumecode.iam.common.token_contract import AudiencePolicy

__all__ = [
    "CTS_ISSUER_ENV",
    "EXTERNAL_ISSUER_ENV",
    "IDENTITY_AUDIENCE_ENV",
    "ORDINARY_AUDIENCE_ENV",
    "SERVICES_AUDIENCE_ENV",
    "SIM_ISSUER_ENV",
    "USER_ISSUER_ENV",
    "TokenEnv",
    "TokenEnvError",
    "readTokenEnv",
]

USER_ISSUER_ENV = "LUMESOF_USER_ISSUER"
SIM_ISSUER_ENV = "LUMESOF_SIM_ISSUER"
CTS_ISSUER_ENV = "LUMESOF_CTS_ISSUER"
EXTERNAL_ISSUER_ENV = "LUMESOF_EXTERNAL_ISSUER"
ORDINARY_AUDIENCE_ENV = "LUMESOF_ORDINARY_AUDIENCE"
IDENTITY_AUDIENCE_ENV = "LUMESOF_IDENTITY_AUDIENCE"
SERVICES_AUDIENCE_ENV = "LUMESOF_SERVICES_AUDIENCE"

_IDENTITY_PREFIX = "identity."
_SERVICES_PREFIX = "services."
_HTTPS_PREFIX = "https://"

# A lower-case DNS host name of at least two labels. An audience is compared
# byte for byte with a token's `aud`, and an issuer with its `iss`, so only the
# one canonical spelling is accepted: no upper case, no trailing dot.
_HOST_RE = re.compile(
    r"^(?=.{1,253}\Z)[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
    r"(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+\Z"
)


class TokenEnvError(ValueError):
    """A token variable is missing, malformed or inconsistent; the message names it."""


@dataclass(frozen=True)
class TokenEnv:
    """The token variables one service read; `None` means it did not ask for one."""

    userIssuer: str | None = None
    simIssuer: str | None = None
    ctsIssuer: str | None = None
    externalIssuer: str | None = None
    ordinaryAudience: str | None = None
    identityAudience: str | None = None
    servicesAudience: str | None = None

    def asEnvironment(self) -> dict[str, str]:
        """The variables read, by their unified design §4.5 names: what a
        renderer writes as another process's container environment, for that
        process to read back with `readTokenEnv`. A field not read is left out."""
        named = (
            (USER_ISSUER_ENV, self.userIssuer),
            (SIM_ISSUER_ENV, self.simIssuer),
            (CTS_ISSUER_ENV, self.ctsIssuer),
            (EXTERNAL_ISSUER_ENV, self.externalIssuer),
            (ORDINARY_AUDIENCE_ENV, self.ordinaryAudience),
            (IDENTITY_AUDIENCE_ENV, self.identityAudience),
            (SERVICES_AUDIENCE_ENV, self.servicesAudience),
        )
        return {name: value for name, value in named if value is not None}

    def audiencePolicy(self) -> AudiencePolicy:
        """The audience table of unified design §4.4 over the audiences read.

        The ordinary audience is required: every verifier's policy names it.
        The identity and `services` rows are present only if they were read.
        """
        if self.ordinaryAudience is None:
            raise TokenEnvError(
                f"{ORDINARY_AUDIENCE_ENV} was not read, and every audience policy names it"
            )
        return AudiencePolicy(
            ordinary=self.ordinaryAudience,
            identity=self.identityAudience,
            services=self.servicesAudience,
        )


def _issuerProblem(value: str) -> str | None:
    if not value.startswith(_HTTPS_PREFIX):
        return "must start with https://"
    # No URL parser: whatever follows the scheme must be exactly a host name,
    # so a port, path, query, fragment, user info, whitespace, control
    # character or non-ASCII letter is refused rather than normalized away.
    if _HOST_RE.fullmatch(value[len(_HTTPS_PREFIX):]) is None:
        return (
            "must be https:// followed by a lower-case host name, with no port, "
            "path, query or fragment"
        )
    return None


def _audienceProblem(value: str) -> str | None:
    if _HOST_RE.fullmatch(value) is None:
        return "must be a lower-case bare host name, with no scheme, port or path"
    return None


def readTokenEnv(
    environ: Mapping[str, str],
    *,
    userIssuer: bool = False,
    simIssuer: bool = False,
    ctsIssuer: bool = False,
    externalIssuer: bool = False,
    ordinary: bool = False,
    identity: bool = False,
    services: bool = False,
) -> TokenEnv:
    """Read the named token variables from `environ`, each one required.

    A keyword set to `True` names a variable the service reads. Every named
    variable must be set and non-blank and well formed: an issuer is
    `https://` and a lower-case host, an audience a lower-case bare host. Among
    the variables read, the identity and `services` audiences must start
    with `identity.` and `services.`. With the ordinary audience read they
    must be those prefixes followed by it. Without it, the remainder after
    each prefix must itself be a valid audience host, and with both read the
    two remainders must be equal. The issuers must be distinct. Nothing is
    filled in from another value.

    Raises `TokenEnvError` naming every variable at fault.
    """
    requested = (
        (userIssuer, USER_ISSUER_ENV, _issuerProblem),
        (simIssuer, SIM_ISSUER_ENV, _issuerProblem),
        (ctsIssuer, CTS_ISSUER_ENV, _issuerProblem),
        (externalIssuer, EXTERNAL_ISSUER_ENV, _issuerProblem),
        (ordinary, ORDINARY_AUDIENCE_ENV, _audienceProblem),
        (identity, IDENTITY_AUDIENCE_ENV, _audienceProblem),
        (services, SERVICES_AUDIENCE_ENV, _audienceProblem),
    )
    values: dict[str, str] = {}
    problems: list[str] = []
    for wanted, name, problemOf in requested:
        if not wanted:
            continue
        raw = environ.get(name)
        if raw is None or not raw.strip():
            problems.append(f"{name} is required and is not set")
            continue
        problem = problemOf(raw)
        if problem is not None:
            problems.append(f"{name}={raw!r} {problem}")
            continue
        values[name] = raw
    if problems:
        raise TokenEnvError("; ".join(problems))

    # The identity and `services` audiences always carry their prefix. With
    # the ordinary audience read, each must be its prefix followed by it;
    # without it, the remainder must be a valid audience host itself, and the
    # two remainders must name the same environment.
    ordinaryValue = values.get(ORDINARY_AUDIENCE_ENV)
    remainders: dict[str, str] = {}
    for name, prefix in (
        (IDENTITY_AUDIENCE_ENV, _IDENTITY_PREFIX),
        (SERVICES_AUDIENCE_ENV, _SERVICES_PREFIX),
    ):
        value = values.get(name)
        if value is None:
            continue
        if ordinaryValue is not None:
            if value != f"{prefix}{ordinaryValue}":
                problems.append(
                    f"{name}={value!r} must be {prefix!r} followed by "
                    f"{ORDINARY_AUDIENCE_ENV}={ordinaryValue!r}"
                )
        elif not value.startswith(prefix):
            problems.append(f"{name}={value!r} must start with {prefix!r}")
        else:
            remainder = value[len(prefix):]
            problem = _audienceProblem(remainder)
            if problem is not None:
                problems.append(
                    f"{name}={value!r}: the environment after {prefix!r}, "
                    f"{remainder!r}, {problem}"
                )
            else:
                remainders[name] = remainder
    if len(remainders) == 2 and len(set(remainders.values())) != 1:
        problems.append(
            f"{IDENTITY_AUDIENCE_ENV}={values[IDENTITY_AUDIENCE_ENV]!r} and "
            f"{SERVICES_AUDIENCE_ENV}={values[SERVICES_AUDIENCE_ENV]!r} must name "
            "the same environment after their 'identity.' and 'services.' prefixes"
        )

    issuerNames = (USER_ISSUER_ENV, SIM_ISSUER_ENV, CTS_ISSUER_ENV, EXTERNAL_ISSUER_ENV)
    byIssuer: dict[str, list[str]] = {}
    for name in issuerNames:
        if name in values:
            byIssuer.setdefault(values[name], []).append(name)
    for value, names in byIssuer.items():
        if len(names) > 1:
            problems.append(
                f"{' and '.join(names)} must be distinct issuers, but each is {value!r}"
            )
    if problems:
        raise TokenEnvError("; ".join(problems))

    return TokenEnv(
        userIssuer=values.get(USER_ISSUER_ENV),
        simIssuer=values.get(SIM_ISSUER_ENV),
        ctsIssuer=values.get(CTS_ISSUER_ENV),
        externalIssuer=values.get(EXTERNAL_ISSUER_ENV),
        ordinaryAudience=values.get(ORDINARY_AUDIENCE_ENV),
        identityAudience=values.get(IDENTITY_AUDIENCE_ENV),
        servicesAudience=values.get(SERVICES_AUDIENCE_ENV),
    )
