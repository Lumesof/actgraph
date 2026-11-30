"""The product environment `lumectl` talks to: its dev domain and the hosts under it.

`LUMESOF_DEV_DOMAIN`, overridden by the global flag `--dev-domain`, names the
environment's base domain `<d>`: `lumesof.dev` by default,
`lumesof-staging.dev` for staging (`LUMECTL_DESIGN.md`, *Environments*).
Every Lumesof service host `lumectl` derives is built here, from that one
value; `--auth-url`, `--app-url`, `--cluster-api-url`, `--cts-api-url` and
`jobs push --lore-url` stay explicit overrides for local servers and tests.

The name says `DEV`: Lumesof has several domains, and only the `.dev` product
domain is meant. Accounts are kept per dev domain in the local state database,
so signing in to staging does not sign production out.

Standard library only (plus `lumectl`'s error model), so `lumectl auth` can use
it without a lock.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping
import re

from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError

__all__ = [
    "DEFAULT_DEV_DOMAIN",
    "DEV_DOMAIN_ENV_VAR",
    "appUrl",
    "authUrl",
    "clusterManagerUrl",
    "connectionGatewayUrl",
    "ctsApiUrl",
    "loreUrl",
    "parseDevDomain",
    "resolveDevDomain",
    "identityApiUrl",
    "simApiUrl",
]

DEV_DOMAIN_ENV_VAR = "LUMESOF_DEV_DOMAIN"
DEFAULT_DEV_DOMAIN = "lumesof.dev"

# One DNS label: letters, digits and inner hyphens, at most 63 characters.
_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
# At least two labels (a bare top-level domain names no environment).
_DEV_DOMAIN_PATTERN = re.compile(rf"{_LABEL}(?:\.{_LABEL})+")
_MAX_DOMAIN_LENGTH = 253


def parseDevDomain(value: str, *, source: str) -> str:
    """`value` as a dev domain: a bare DNS name, lower-cased.

    `source` names where the value came from (`--dev-domain` or the
    environment variable) for the message.

    Raises:
        LumeCliError: validation (exit `10`) when `value` is not a bare DNS
            name -- a scheme, a port, a path, a trailing dot, an empty or
            over-long label, or a single label.
    """
    candidate = (value or "").strip().lower()
    if len(candidate) > _MAX_DOMAIN_LENGTH or _DEV_DOMAIN_PATTERN.fullmatch(candidate) is None:
        raise makeError(
            ErrorType.validation,
            f"{source} must be a bare DNS name such as {DEFAULT_DEV_DOMAIN} or "
            f"lumesof-staging.dev, got {value!r}.",
            details={"dev_domain": value},
        )
    return candidate


def resolveDevDomain(args: argparse.Namespace | None, environ: Mapping[str, str]) -> str:
    """The current dev domain: `--dev-domain`, else `$LUMESOF_DEV_DOMAIN`, else `lumesof.dev`.

    `args` is the parsed command line (its `dev_domain`, set by the root
    parser) or `None` when there is none. A blank environment variable counts
    as unset; a blank `--dev-domain` is refused, as the root parser refuses it
    on every command.

    Raises:
        LumeCliError: validation (exit `10`) when the value used is not a bare
            DNS name, or `--dev-domain` is given blank.
    """
    flagValue = getattr(args, "dev_domain", None) if args is not None else None
    if flagValue is not None:
        return parseDevDomain(flagValue, source="--dev-domain")
    envValue = (environ.get(DEV_DOMAIN_ENV_VAR, "") or "").strip()
    if envValue:
        return parseDevDomain(envValue, source=f"${DEV_DOMAIN_ENV_VAR}")
    return DEFAULT_DEV_DOMAIN


def authUrl(devDomain: str) -> str:
    """The Auth API Server: `https://auth.api.<d>`."""
    return f"https://auth.api.{devDomain}"


def loreUrl(devDomain: str) -> str:
    """LORe, the registry `jobs push` stores jobs in: `https://lore.api.<d>`."""
    return f"https://lore.api.{devDomain}"


def appUrl(devDomain: str) -> str:
    """The web app: `https://app.<d>`."""
    return f"https://app.{devDomain}"


def clusterManagerUrl(devDomain: str) -> str:
    """Cluster Manager's gateway: `https://cmgr.api.<d>`."""
    return f"https://cmgr.api.{devDomain}"


def connectionGatewayUrl(devDomain: str) -> str:
    """Connection Gateway: `https://conngw.api.<d>`, for a caller that has no
    user session to derive it from (`connections/client.py`, `gatewayOriginFor`)."""
    return f"https://conngw.api.{devDomain}"


def ctsApiUrl(devDomain: str) -> str:
    """The Capability Token Service's HTTPS API (route namespace `cts`): `https://cts.api.<d>`."""
    return f"https://cts.api.{devDomain}"


def simApiUrl(devDomain: str) -> str:
    """Service Identity Manager's HTTPS frontend (`sim-api`): `https://sim.api.<d>`."""
    return f"https://sim.api.{devDomain}"


def identityApiUrl(devDomain: str) -> str:
    """The OIDC services' HTTPS API (`oidc-api`, the Grant routes): `https://identity.api.<d>`."""
    return f"https://identity.api.{devDomain}"
