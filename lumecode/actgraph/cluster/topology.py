from __future__ import annotations


def sortZonesDeterministically(zones: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    cleanedZones: list[str] = []
    for zone in zones:
        cleanedZone = str(zone).strip()
        if cleanedZone:
            cleanedZones.append(cleanedZone)
    return tuple(sorted(set(cleanedZones)))


ZONE_SPREAD_STRICT = "strict"
ZONE_SPREAD_RELAXED = "relaxed"


def zoneSpreadPolicyForProvider(providerId: str) -> str:
    """The substrate's zone spread on `providerId`: no caller input sets it.

    Strict on GKE, over the shape's zones (CLUSTER_SHAPES_DESIGN.md sections
    6.1 and 9). Relaxed on local and kubeconfig, which are not promised to
    label their nodes with `topology.kubernetes.io/zone`; a strict spread over
    a key no node carries would leave the substrate Pending.
    """
    return ZONE_SPREAD_STRICT if str(providerId).strip().lower() == "gke" else ZONE_SPREAD_RELAXED


def validateStrictPlacementCapacity(
    *,
    replicaCount: int,
    resolvedZones: tuple[str, ...],
    zoneSpreadPolicy: str,
) -> None:
    normalizedPolicy = str(zoneSpreadPolicy).strip().lower()
    if normalizedPolicy not in (ZONE_SPREAD_STRICT, ZONE_SPREAD_RELAXED):
        raise ValueError(f"zone spread policy must be one of: strict, relaxed; got {zoneSpreadPolicy!r}.")
    if normalizedPolicy != ZONE_SPREAD_STRICT:
        return
    if replicaCount <= 0:
        raise ValueError("replicaCount must be greater than 0.")
    if len(resolvedZones) >= replicaCount:
        return
    raise ValueError(
        "strict zone spread cannot be satisfied: "
        f"replica_count={replicaCount}, resolved_zone_count={len(resolvedZones)}. "
        "The shape's OpNet quorum needs one zone per replica; choose a region with "
        "more zones or a shape whose control pool spans as many zones as its quorum has replicas."
    )
