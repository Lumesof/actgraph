"""Checks that the installed LangGraph and langgraph-checkpoint are versions the adapter supports.

The adapter uses private LangGraph integration points that change between
minor versions. On an unsupported version it refuses to load. It never falls
back to running the graph in process.
"""

from __future__ import annotations

import importlib.metadata

LANGGRAPH_DISTRIBUTION = "langgraph"
CHECKPOINT_DISTRIBUTION = "langgraph-checkpoint"

# The (major, minor) of each distribution the adapter is tested against.
SUPPORTED_LANGGRAPH_MINOR = (1, 2)
SUPPORTED_CHECKPOINT_MINOR = (4, 3)


class UnsupportedLangGraphVersionError(ImportError):
    """The installed LangGraph or langgraph-checkpoint version is outside the
    supported minor."""


def _parseMinor(version: str) -> tuple[int, int] | None:
    parts = version.split(".")
    if len(parts) < 2:
        return None
    try:
        return int(parts[0]), int(parts[1])
    except ValueError:
        return None


def _installedVersion(distribution: str) -> str | None:
    try:
        return importlib.metadata.version(distribution)
    except importlib.metadata.PackageNotFoundError:
        return None


def checkLangGraphVersion() -> str:
    """Returns the installed LangGraph version, or raises if LangGraph or
    langgraph-checkpoint is not on its supported minor."""
    supported = (
        f"{LANGGRAPH_DISTRIBUTION} {SUPPORTED_LANGGRAPH_MINOR[0]}."
        f"{SUPPORTED_LANGGRAPH_MINOR[1]}.x and {CHECKPOINT_DISTRIBUTION} "
        f"{SUPPORTED_CHECKPOINT_MINOR[0]}.{SUPPORTED_CHECKPOINT_MINOR[1]}.x"
    )
    langgraph = _installedVersion(LANGGRAPH_DISTRIBUTION)
    checkpoint = _installedVersion(CHECKPOINT_DISTRIBUTION)
    if (
        langgraph is None
        or checkpoint is None
        or _parseMinor(langgraph) != SUPPORTED_LANGGRAPH_MINOR
        or _parseMinor(checkpoint) != SUPPORTED_CHECKPOINT_MINOR
    ):
        raise UnsupportedLangGraphVersionError(
            f"{LANGGRAPH_DISTRIBUTION} {langgraph or 'not installed'} and "
            f"{CHECKPOINT_DISTRIBUTION} {checkpoint or 'not installed'} are "
            f"installed; the ActGraph adapter supports only {supported}"
        )
    return langgraph
