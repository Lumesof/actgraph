"""Provider compatibility adjustments (CLUSTER_SHAPES_DESIGN.md section 8.1).

Each provider declares, once, how it adjusts a shape it cannot run as written;
this module is that one mechanism. The caller applies it after loading a shape
and before storing it (section 4.4): the adjusted document is the one stored,
by its hash, under the requested shape's name, and every deploy renders it.

| Provider | Shape values adjusted | Placement adjustments, listed and not stored |
| --- | --- | --- |
| GKE (`gke`, and Cluster Manager's `lumesof`) | none | none |
| Kubeconfig | an `ha` or `durable` Flow DB becomes `single` | the substrate's zone spread is stripped |
| Local | every component's and the default operator resources become `test`'s; a `durable` Flow DB becomes `single` | no identity anti-affinity; no zone spread |

The adjusted document is the requested one with the adjusted values replaced;
nothing else in it changes, its `metadata.name` included. It works on the
symbolic shape (CLUSTER_SHAPE_SCHEMA_DESIGN.md section 6): a decision reads
the resolved view (`cluster_shape.resolveShape`), and an adjusted value is
written as a literal, so the stored document keeps every other reference and
declaration as the user wrote them. The placement
adjustments are not shape values: they reach the renderer as deploy
configuration the provider sets on every deploy (`providers.py` strips the
zone spread, `kubernetes_executor_provisioning.resolveIdentityAntiAffinity`
turns the anti-affinity off), and are listed here only so a user sees them.

A shape the provider runs as written lists nothing, so a create asks nothing.
`test` is that shape on both providers: its Flow DB is `single`, its resources
are the ones the local simulation renders, and its one zone has no spread to
strip; the local simulation's missing anti-affinity is what it was built to
show for `test`, so it is listed only beside another local adjustment.
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass

from lumecode.actgraph.cluster.cluster_shape import (
    DEFAULT_SHAPE_NAME,
    ClusterShape,
    loadBuiltinShape,
    resolveShape,
)

PROVIDER_LOCAL = "local"
PROVIDER_KUBECONFIG = "kubeconfig"

FLOW_DB_PROFILE_HA = "ha"
FLOW_DB_PROFILE_DURABLE = "durable"
FLOW_DB_PROFILE_SINGLE = "single"

#: Why a `durable` Flow DB becomes `single` on kubeconfig and local.
_DURABLE_REASON = (
    "The durable profile needs provider-replicated storage, which this provider "
    "does not provide (cluster shape schema design section 9.4)."
)

#: The flag that skips the confirmation (only the confirmation: the listing is
#: always printed). Named here so the refusal and the parser agree.
SUPPRESS_COMPATIBILITY_WARNINGS_FLAG = "--suppress-compatibility-warnings"


@dataclass(frozen=True)
class ShapeAdjustment:
    """A shape as a provider runs it, and what changed on the way.

    `requested` is the loaded shape; `adjusted` the one to store and render;
    `adjustments` one human-readable line per adjustment, empty when the
    provider runs the shape as written.
    """

    providerId: str
    requested: ClusterShape
    adjusted: ClusterShape
    adjustments: tuple[str, ...]

    def isAdjusted(self) -> bool:
        return bool(self.adjustments)


def adjustShapeForProvider(*, providerId: str, shape: ClusterShape) -> ShapeAdjustment:
    """Adjust `shape` for `providerId` (CLUSTER_SHAPES_DESIGN.md section 8.1).

    Idempotent: adjusting an adjusted shape changes nothing more. Every other
    provider (GKE, Lumesof) runs every shape as written.
    """
    provider = str(providerId).strip().lower()
    if provider == PROVIDER_KUBECONFIG:
        return _adjustForKubeconfig(shape)
    if provider == PROVIDER_LOCAL:
        return _adjustForLocal(shape)
    return ShapeAdjustment(providerId=provider, requested=shape, adjusted=shape, adjustments=())


def formatAdjustments(adjustment: ShapeAdjustment) -> str:
    """The listing `lumectl clusters create` prints before it asks anything."""
    lines = [
        f"--shape={adjustment.requested.metadata.name} cannot run as written with "
        f"--provider={adjustment.providerId}; it is adjusted (cluster shapes design "
        "section 8.1):"
    ]
    lines.extend(f"  - {line}" for line in adjustment.adjustments)
    lines.append(
        f"The adjusted shape is the one stored and deployed, under the name "
        f"{adjustment.requested.metadata.name}."
    )
    return "\n".join(lines)


def _spansZones(shape: ClusterShape) -> bool:
    """Whether the shape's substrate spreads over more than one zone on GKE."""
    return resolveShape(shape).spec.controlPool.zones > 1


def _withSingleFlowDb(shape: ClusterShape) -> ClusterShape:
    """`shape` with the literal `single` Flow DB profile; nothing else changes."""
    return dataclasses.replace(
        shape,
        spec=dataclasses.replace(
            shape.spec,
            flowDb=dataclasses.replace(shape.spec.flowDb, profile=FLOW_DB_PROFILE_SINGLE),
        ),
    )


def _durableAdjustment() -> str:
    return f"Flow DB profile: {FLOW_DB_PROFILE_DURABLE} becomes {FLOW_DB_PROFILE_SINGLE}. {_DURABLE_REASON}"


def _adjustForKubeconfig(shape: ClusterShape) -> ShapeAdjustment:
    adjusted = shape
    adjustments: list[str] = []
    profile = resolveShape(shape).spec.flowDb.profile
    if profile == FLOW_DB_PROFILE_HA:
        adjusted = _withSingleFlowDb(adjusted)
        adjustments.append(
            f"Flow DB profile: {FLOW_DB_PROFILE_HA} becomes {FLOW_DB_PROFILE_SINGLE}. The "
            f"{FLOW_DB_PROFILE_HA} profile runs on CloudNativePG, which ActGraph does not "
            "install on a cluster it did not create."
        )
    elif profile == FLOW_DB_PROFILE_DURABLE:
        adjusted = _withSingleFlowDb(adjusted)
        adjustments.append(_durableAdjustment())
    if _spansZones(shape):
        adjustments.append(
            "OpNet substrate zone spread: stripped. A kubeconfig cluster is not promised "
            "to label its nodes with topology.kubernetes.io/zone."
        )
    return ShapeAdjustment(
        providerId=PROVIDER_KUBECONFIG,
        requested=shape,
        adjusted=adjusted,
        adjustments=tuple(adjustments),
    )


def _adjustForLocal(shape: ClusterShape) -> ShapeAdjustment:
    test = loadBuiltinShape(DEFAULT_SHAPE_NAME)
    adjusted = dataclasses.replace(
        shape,
        spec=dataclasses.replace(
            shape.spec,
            components=test.spec.components,
            operators=dataclasses.replace(
                shape.spec.operators, defaultResources=test.spec.operators.defaultResources
            ),
        ),
    )
    adjustments: list[str] = []
    if adjusted != shape:
        adjustments.append(
            f"Component and default operator resources: {DEFAULT_SHAPE_NAME}'s. Local is a "
            "fixed three-node simulation on one machine."
        )
    if resolveShape(shape).spec.flowDb.profile == FLOW_DB_PROFILE_DURABLE:
        adjusted = _withSingleFlowDb(adjusted)
        adjustments.append(_durableAdjustment())
    if _spansZones(shape):
        adjustments.append(
            "OpNet substrate zone spread: none. Minikube's nodes are in one zone."
        )
    if adjustments:
        adjustments.append(
            "Identity anti-affinity: not rendered. Two operator nodes cannot keep every "
            "identity's operators apart."
        )
    return ShapeAdjustment(
        providerId=PROVIDER_LOCAL,
        requested=shape,
        adjusted=adjusted,
        adjustments=tuple(adjustments),
    )
