"""An organization's default workload identity, the one `default-wp` principal.

Cluster Manager registers it as every cluster's `default_workload_identity`
(boundary design §7.1, step 1) and configures Flow Server with it, and lumectl
asks the Capability Token Service for it when a graph names no identity: the
two must agree to the character, or a job lumectl minted for is refused at
admission. This module is the one place it is built.

Standard library plus `:contract` and SIM's `enums`, both pure, so a caller
gains no PyPI requirement.
"""

from __future__ import annotations

import uuid

from lumecode.iam.service_identity_manager.core.enums import DEFAULT_WORKLOAD_IDENTITY_NAME
from lumecode.iam.service_identity_tokens.contract import (
    NamespaceKind,
    ServicePrincipal,
    parseServicePrincipal,
)

__all__ = ["defaultWorkloadIdentity"]

# A WORKLOAD principal's domain is `<organization-uuid>-workloads.lumesof.dev`.
# The token contract keeps its suffix table private and exposes no public
# constant for it, so the suffix is spelled here; the parse-back check below
# fails on any drift from the contract's grammar.
_WORKLOAD_DOMAIN_SUFFIX = "-workloads.lumesof.dev"


def defaultWorkloadIdentity(organization_id: uuid.UUID) -> str:
    """The organization's `default-wp` principal.

    Rendered through the token contract's `ServicePrincipal` and read back
    through its `parseServicePrincipal`, the parser SIM applies to a
    registration and CTS to a mint, so a principal either would refuse is a
    `ValueError` here.

    Raises:
        ValueError: `organization_id` is not a `uuid.UUID`.
    """
    if not isinstance(organization_id, uuid.UUID):
        raise ValueError("organization_id must be a uuid.UUID")
    principal = str(
        ServicePrincipal(
            name=DEFAULT_WORKLOAD_IDENTITY_NAME,
            domain=f"{organization_id}{_WORKLOAD_DOMAIN_SUFFIX}",
            namespaceKind=NamespaceKind.WORKLOAD,
            namespaceId=organization_id,
        )
    )
    parsed = parseServicePrincipal(principal)
    if (
        parsed.namespaceKind is not NamespaceKind.WORKLOAD
        or parsed.namespaceId != organization_id
        or parsed.name != DEFAULT_WORKLOAD_IDENTITY_NAME
    ):
        raise ValueError(f"{principal} is not the default workload of {organization_id}")
    return principal
