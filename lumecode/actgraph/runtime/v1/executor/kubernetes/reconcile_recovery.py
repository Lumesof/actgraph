"""The restart-recovery ladder, as a pure total function.

Because the intended resource identity is persisted before reconciliation,
recovery needs no cluster scan: the durable reconciliation state plus one read of
the object at the deterministic name decides the outcome.

The design states the seven cases as *evaluated in order, first match wins*, and
also gives each its full predicate so the list reads the same either way. This
module keeps that property mechanically: `classifyRecovery` is a pure function of
four inputs, the branches appear in the design's order, and the case enum has
exactly seven members. Three distinctions in it are load-bearing and must not be
collapsed:

1. cases 4 and 5 -- a lost response stays retryable, a deletion after existence
   is terminal. Only the reconciliation state separates them, and treating either
   as the other breaks something: launch retry, or the operator who deleted it;
2. case 3 -- created-but-never-launched is launchable, not a failure. Read as
   case 5 every such executor would be reported failed;
3. case 2 precedes cases 6 and 7, so an interrupted Destroy is never
   re-diagnosed as a spec conflict.
"""

from __future__ import annotations

import enum

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2


class RecoveryCase(enum.Enum):
    """The seven outcomes of the design's recovery ladder, in its order."""

    #: 1. No metadata; there is nothing to recover. A Deployment at this name
    #: with no metadata behind it is an orphan.
    NO_METADATA = "no_metadata"
    #: 2. Metadata at RECONCILE_DESTROYING, whatever the Deployment's presence or
    #: hash: a Destroy was interrupted. Resume and complete it.
    RESUME_DESTROY = "resume_destroy"
    #: 3. Metadata at RECONCILE_UNKNOWN: Create succeeded and Launch never ran.
    #: Not a failure; the executor remains launchable.
    LAUNCHABLE = "launchable"
    #: 4. RECONCILE_INTENDED with the Deployment absent: the create never landed.
    #: The lost-response case, and it stays retryable.
    RETRYABLE_CREATE = "retryable_create"
    #: 5. RECONCILE_OBSERVED with the Deployment absent: removed after it
    #: existed. Terminal; the Deployment is not silently recreated.
    TERMINAL_DELETED = "terminal_deleted"
    #: 6. INTENDED or OBSERVED, Deployment present, hash matches: adopt it.
    ADOPT = "adopt"
    #: 7. INTENDED or OBSERVED, Deployment present, hash differs: the immutable
    #: conflict path.
    SPEC_CONFLICT = "spec_conflict"


def recoveryNeedsDeploymentRead(
    *,
    hasMetadata: bool,
    reconcileState: int,
) -> bool:
    """Whether classifying this row requires observing the Deployment.

    Cases 1 through 3 match on metadata alone. Case 2 in particular is matched
    *before* the hash is consulted, because a divergent hash on an object already
    being torn down is not a conflict to resolve.
    """
    if not hasMetadata:
        return False
    if reconcileState == executor_control_service_pb2.RECONCILE_DESTROYING:
        return False
    if reconcileState == executor_control_service_pb2.RECONCILE_UNKNOWN:
        return False
    return True


def classifyRecovery(
    *,
    hasMetadata: bool,
    reconcileState: int,
    deploymentPresent: bool | None = None,
    hashMatches: bool | None = None,
) -> RecoveryCase:
    """Classify one executor row into exactly one recovery case.

    `deploymentPresent` and `hashMatches` may be `None` for the cases that do not
    consult them; they are required for the states that do, and their absence
    there is a programming error rather than a silent default.
    """
    # Case 1.
    if not hasMetadata:
        return RecoveryCase.NO_METADATA
    # Case 2, before the hash is consulted.
    if reconcileState == executor_control_service_pb2.RECONCILE_DESTROYING:
        return RecoveryCase.RESUME_DESTROY
    # Case 3, which must not be collapsed into case 4 or case 5.
    if reconcileState == executor_control_service_pb2.RECONCILE_UNKNOWN:
        return RecoveryCase.LAUNCHABLE
    if reconcileState not in (
        executor_control_service_pb2.RECONCILE_INTENDED,
        executor_control_service_pb2.RECONCILE_OBSERVED,
    ):
        raise ValueError(f"unknown reconcile state: {reconcileState}")
    if deploymentPresent is None:
        raise ValueError(
            "deploymentPresent must be observed for RECONCILE_INTENDED and "
            "RECONCILE_OBSERVED rows."
        )
    if not deploymentPresent:
        # Cases 4 and 5. Same predicate but for the state, and deliberately
        # different outcomes.
        if reconcileState == executor_control_service_pb2.RECONCILE_INTENDED:
            return RecoveryCase.RETRYABLE_CREATE
        return RecoveryCase.TERMINAL_DELETED
    if hashMatches is None:
        raise ValueError(
            "hashMatches must be observed when the Deployment is present."
        )
    # Cases 6 and 7.
    return RecoveryCase.ADOPT if hashMatches else RecoveryCase.SPEC_CONFLICT
