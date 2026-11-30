"""What each setup-code class means, as `lumectl connections validate` explains it.

`LUMECTL_DESIGN.md`, `### Connections`, "The setup-code classes": the
`What it means` column, one entry per class of Connection Gateway's table
(`connection_gateway/gateway/setup_code.py`, `SETUP_CODE_CLASSES`). The table
only explains a class; what to do is always the gateway's `detail`, which
lumectl prints beside it, so nothing here is advice.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

__all__ = ["CLASS_MEANINGS", "meaningOf"]

CLASS_MEANINGS: Mapping[str, str] = MappingProxyType(
    {
        "COMPLETE": "every step succeeded; Lumesof's checks decide the validation",
        "SA_NAME_COLLISION": (
            "an account with the connection's name already exists in the project and was not made by Lumesof"
        ),
        "TRANSIENT": "gcloud hit a rate limit, a server error or a network failure",
        "NOT_AUTHENTICATED": "gcloud has no active account, or gcloud is not installed",
        "PROJECT_NOT_FOUND": "the project does not resolve",
        "PERMISSION_DENIED": "your account lacks IAM or Service Usage admin on the project",
        "API_ENABLE_FAILED": "a required API could not be enabled",
        "ORG_POLICY_DENIED": "an organization policy forbids service-account creation or custom roles",
        "ROLE_CREATE_FAILED": "no longer produced; a code from the retired v2 script",
        "BINDING_FAILED": "a role binding could not be made",
        "WIF_SETUP_FAILED": (
            "the workload identity pool, its provider or this connection's grant could not be made"
        ),
    }
)


def meaningOf(setupCodeClass: str) -> str | None:
    """The class's meaning, or `None` for a class this lumectl does not know."""
    return CLASS_MEANINGS.get(setupCodeClass)
