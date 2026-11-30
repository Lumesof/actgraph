"""The one rule for a browser origin this repository will serve.

Every HTTP service that answers a browser needs the same three decisions: read a
comma-separated list from configuration, insist the entries are exact origins,
and refuse a wildcard. Handrolling that per service is how one of them ends up
shipping `allow_origins=["*"]` next to an API-key header, so the rule lives here
once and each service states only which variable carries it and whether the
service can run without one.

What an exact origin is has exactly one definition here,
`validateConfiguredOrigin`. It is what `parseAllowedOrigins` applies to every
entry it reads out of `AUTH_API_ALLOWED_ORIGINS`, `LORE_API_ALLOWED_ORIGINS`,
`ABOUT_API_ALLOWED_ORIGINS`, `SIMAPI_ALLOWED_ORIGINS` and
`OIDCAPI_ALLOWED_ORIGINS`, and it is what
`RequestOriginPolicy.__post_init__` in
`//lumecode/iam/user_tokens:request_origin_policy` applies to the allowlist it
enforces per request. One definition on purpose: a config parser that is more
lenient than the security control accepts a value at config-parse time and
crashes the service at startup. Six callers read origins through
`parseAllowedOrigins` -- `iam/auth_api_server/config.py`,
`iam/auth_api_server/auth_api_server_main.py`,
`lumesof/lore/v1/runtime/config.py`,
`service_src/about/api/about_api_main.py`,
`iam/service_identity_manager/frontend/config.py` (sim-api) and
`iam/oidc/oidc_api/oidc_api_main.py` (oidc-api) -- and auth-api and LORe are
the two that also enforce `RequestOriginPolicy`, so they are the two that stood
at that startup crash before. about-api, sim-api and oidc-api configure no
policy, so for them this is only the wildcard and exact-origin rule. The dependency runs one way -- IAM may
import base, base never imports IAM, because `request_origin_policy` pulls
cryptography and PyJWT in behind it and a service that only wanted CORS should
not acquire them.
"""

from __future__ import annotations

import string
from urllib.parse import urlsplit

_ALLOWED_ORIGIN_SCHEMES = frozenset({"http", "https"})

# The port a browser omits from the origin it serializes. An entry that states
# it explicitly can therefore never match.
_DEFAULT_PORT_BY_SCHEME = {"http": 80, "https": 443}

# Everything a host may contain in a configured entry. Deliberately narrow: no
# punycode conversion, no IPv6 literal, no underscore. Every origin any
# deployment configures today is a plain ASCII domain name, and a character
# outside this set is a typo rather than a host a browser could send.
_HOST_CHARACTERS = frozenset(string.ascii_letters + string.digits + "-.")


class AllowedOriginsError(ValueError):
    """Configuration named an origin list this process will not serve."""


def validateConfiguredOrigin(origin: str) -> None:
    """Refuse anything that is not a bare, lowercase, serialized origin.

    Checked field by field off `urlsplit` rather than with one regex over the
    whole string, so each refusal names the part that is wrong and so that port
    parsing is the standard library's job.

    Strict because the failure it prevents is silent: a configured
    `https://app.lumesof.dev/`, or one that states the scheme's default port,
    matches no `Origin` header a browser ever sends, so every real request is
    refused and the outcome looks like a browser bug rather than a typo.
    Refusing the value where it is read turns that into a startup failure that
    names the entry.

    Raises `AllowedOriginsError`, which is a `ValueError`.
    """
    if not isinstance(origin, str) or not origin:
        raise AllowedOriginsError("a configured origin must be a non-empty string")
    if origin != origin.lower():
        raise AllowedOriginsError(
            f"configured origin {origin!r} must be lowercase; the Origin header"
            " is compared after lowercasing and an uppercase entry can never"
            " match"
        )
    try:
        parts = urlsplit(origin)
    except ValueError as exc:
        raise AllowedOriginsError(
            f"configured origin {origin!r} is unparseable"
        ) from exc
    if parts.scheme not in _ALLOWED_ORIGIN_SCHEMES:
        raise AllowedOriginsError(
            f"configured origin {origin!r} must have scheme http or https"
        )
    if not parts.netloc:
        raise AllowedOriginsError(f"configured origin {origin!r} has no host")
    if "@" in parts.netloc:
        raise AllowedOriginsError(
            f"configured origin {origin!r} must carry no userinfo"
        )
    if parts.path:
        raise AllowedOriginsError(
            f"configured origin {origin!r} must carry no path and no trailing"
            " slash"
        )
    if parts.query or parts.fragment:
        raise AllowedOriginsError(
            f"configured origin {origin!r} must carry no query and no fragment"
        )
    try:
        # Parsing is the point; an out-of-range or non-numeric port raises.
        parts.port
    except ValueError as exc:
        raise AllowedOriginsError(
            f"configured origin {origin!r} has an invalid port"
        ) from exc
    hostname = parts.hostname
    if not hostname:
        raise AllowedOriginsError(f"configured origin {origin!r} has no host")
    if origin != f"{parts.scheme}://{parts.netloc}":
        raise AllowedOriginsError(
            f"configured origin {origin!r} must be exactly scheme://host or"
            " scheme://host:port"
        )
    # The checks above accept several shapes no browser can ever send, and each
    # of them would silently refuse every real request rather than fail at
    # startup -- the exact "looks like a browser bug rather than a typo"
    # outcome this validation exists to prevent.
    if (
        set(hostname) - _HOST_CHARACTERS
        or hostname[0] in "-."
        or hostname[-1] in "-."
        or any(not label for label in hostname.split("."))
    ):
        # One check over the whole host rather than a case per bad character.
        # It covers the backslash, which is not legal in a host, and the
        # trailing dot of an absolute domain name, which a browser never sends.
        raise AllowedOriginsError(
            f"configured origin {origin!r} has host {hostname!r}, which is not"
            " a plain domain name; a host may hold only ASCII letters, digits,"
            " '-' and '.', may not begin or end with '-' or '.', and may not"
            " contain an empty label"
        )
    defaultPort = _DEFAULT_PORT_BY_SCHEME[parts.scheme]
    if parts.port == defaultPort:
        raise AllowedOriginsError(
            f"configured origin {origin!r} states port {defaultPort}, the"
            f" default for {parts.scheme}; a browser omits the default port"
            " from the Origin header, so this entry can never match -- write"
            f" {parts.scheme}://{hostname} instead"
        )
    if parts.netloc.endswith(":"):
        raise AllowedOriginsError(
            f"configured origin {origin!r} ends in ':' with no port; an empty"
            " port is not a serialized origin"
        )
    if parts.port == 0:
        raise AllowedOriginsError(
            f"configured origin {origin!r} states port 0, which no server"
            " listens on and no browser ever sends; this entry can never match"
        )


def parseAllowedOrigins(
    name: str,
    raw: str | None,
    *,
    required: bool = False,
) -> tuple[str, ...]:
    """Read exact browser origins from one configuration value.

    `name` names the variable so a rejection says which one was wrong. `raw` is
    its value; absent or blank yields an empty tuple, which callers treat as
    "add no CORS middleware" -- the right answer for a service whose clients are
    other services, and a safer default than a wildcard for one that guessed
    wrong. Pass `required` when the browser is a primary client, so an instance
    that would serve nothing refuses to start instead.

    A wildcard is rejected in every case, credentialed or not. A credentialed
    service cannot use one: the browser does not honor `*` with credentials.
    An uncredentialed service still needs CORS once a page sends a token in
    `Authorization`, since that header forces a preflight; a wildcard there
    would let any site's page drive the API with a token it holds, so exact
    origins are the rule there too.

    Every surviving entry goes through `validateConfiguredOrigin`, so what this
    parser accepts is exactly what `RequestOriginPolicy` accepts.
    """
    origins = tuple(
        origin.strip() for origin in (raw or "").split(",") if origin.strip()
    )
    if required and not origins:
        raise AllowedOriginsError(f"{name} must list at least one origin")
    for origin in origins:
        if origin == "*":
            raise AllowedOriginsError(
                f"{name} must contain exact http or https origins, not a"
                " wildcard"
            )
        try:
            validateConfiguredOrigin(origin)
        except AllowedOriginsError as error:
            # Re-raised rather than allowed to propagate: the validator names
            # the entry, and only this layer knows which variable carried it.
            raise AllowedOriginsError(f"{name}: {error}") from error
    return origins
