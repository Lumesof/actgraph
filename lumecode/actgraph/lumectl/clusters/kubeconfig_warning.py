"""The kubeconfig provider's dedicated-cluster warning (lumectl design, Clusters; #7989 R2).

Every `kubeconfig` mutation -- `create`, `redeploy`, `delete` -- prints it on
stderr, unconditionally and before it changes anything. It is yellow on a
terminal and uncoloured off one or under `NO_COLOR`
(https://no-color.org: any non-empty value). It asks no confirmation of its
own; the shapes compatibility prompt is separate.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TextIO

PROVIDER_KUBECONFIG = "kubeconfig"

KUBECONFIG_DEDICATED_CLUSTER_WARNING = (
    "This Kubernetes cluster must be dedicated exclusively to one single-owner ActGraph "
    "deployment. Conflicting workloads or administration can cause nondeterministic "
    "behavior, including data loss."
)

_YELLOW = "\033[33m"
_RESET = "\033[0m"


def isTty(stream: TextIO) -> bool:
    """Whether `stream` is a terminal; a stream that cannot say is not one."""
    isatty = getattr(stream, "isatty", None)
    try:
        return bool(isatty()) if callable(isatty) else False
    except (OSError, ValueError):
        return False


def writeKubeconfigWarning(
    *, provider: str, stream: TextIO, environ: Mapping[str, str]
) -> None:
    """Print the warning on `stream` when `provider` is kubeconfig; nothing otherwise."""
    if str(provider or "").strip().lower() != PROVIDER_KUBECONFIG:
        return
    writeWarning(KUBECONFIG_DEDICATED_CLUSTER_WARNING, stream=stream, environ=environ)


def writeWarning(text: str, *, stream: TextIO, environ: Mapping[str, str]) -> None:
    """`WARNING: <text>` on `stream`: yellow on a terminal, uncoloured off one or under `NO_COLOR`.

    The colour rule of every lumectl warning on stderr: this one, and `clusters
    list`'s when Cluster Manager's clusters cannot be listed.
    """
    coloured = isTty(stream) and not str(environ.get("NO_COLOR", ""))
    line = f"{_YELLOW}WARNING: {text}{_RESET}" if coloured else f"WARNING: {text}"
    stream.write(f"{line}\n")
    stream.flush()
