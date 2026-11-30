"""This `lumectl` build's `User-Agent`: the stamped `VERSION` on this machine.

Lives in `:lumectl_lib`, which is already stamped, so `:lumectl_auth_lib` stays
free of the stamped `VERSION`; `cli_root.buildParser` hands the value to
`addAuthParsers`.
"""

from __future__ import annotations

import platform

from lumecode.actgraph.lumectl.auth.user_agent import buildUserAgent
from lumecode.actgraph.lumectl.core.version import VERSION

__all__ = ["lumectlUserAgent"]


def lumectlUserAgent() -> str:
    """`lumectl/<VERSION> (<os> <arch>)` for this process, parser-safe."""
    return buildUserAgent(VERSION, platform.system(), platform.machine())
