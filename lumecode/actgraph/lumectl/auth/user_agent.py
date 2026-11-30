"""The `User-Agent` lumectl sends to the Auth API Server.

`lumectl/<version> (<os> <arch>)`. It names lumectl to the server and to
anything in front of it: Cloudflare's Browser Integrity Check refuses urllib's
default `Python-urllib/<version>`. Each part is kept to a small character set
and at most 32 characters, so a stamped version or an unusual platform string
still yields a well-formed header that splits back into its three parts.

Pure: the stamped `VERSION` and this machine's platform are supplied by
`core/user_agent.py` in `:lumectl_lib`, so this library (and the tests that
link it) does not depend on a stamped input that changes with every commit.
"""

from __future__ import annotations

import re

__all__ = ["buildUserAgent"]

# The parser's limits: each part is 1 to 32 characters; the version may also
# carry `+`, the platform parts may not.
_MAX_PART_LENGTH = 32
_VERSION_DISALLOWED = re.compile(r"[^0-9A-Za-z.+_-]")
_PLATFORM_DISALLOWED = re.compile(r"[^0-9A-Za-z_.-]")
_UNKNOWN_PART = "unknown"


def buildUserAgent(version: str, system: str, machine: str) -> str:
    """`lumectl/<version> (<system> <machine>)`, each part parser-safe."""
    return (
        f"lumectl/{_sanitize(version, _VERSION_DISALLOWED)} "
        f"({_sanitize(system, _PLATFORM_DISALLOWED)} {_sanitize(machine, _PLATFORM_DISALLOWED)})"
    )


def _sanitize(value: str, disallowed: re.Pattern[str]) -> str:
    """Disallowed characters become `_`; truncated; `unknown` when empty."""
    cleaned = disallowed.sub("_", (value or "").strip())[:_MAX_PART_LENGTH]
    return cleaned or _UNKNOWN_PART
