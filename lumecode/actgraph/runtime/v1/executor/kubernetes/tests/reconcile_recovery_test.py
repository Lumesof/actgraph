"""Tests for the restart-recovery ladder.

The design declares the ladder total and evaluated in order. These tests assert
both properties: every state resolves to exactly one case, and the three ordering
distinctions the design calls load-bearing are checked by constructing the input
that would collapse them.
"""

from __future__ import annotations

import logging
import unittest

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes.reconcile_recovery import (
    RecoveryCase,
    classifyRecovery,
    recoveryNeedsDeploymentRead,
)

logging.basicConfig(level=logging.INFO)

UNKNOWN = executor_control_service_pb2.RECONCILE_UNKNOWN
INTENDED = executor_control_service_pb2.RECONCILE_INTENDED
OBSERVED = executor_control_service_pb2.RECONCILE_OBSERVED
DESTROYING = executor_control_service_pb2.RECONCILE_DESTROYING


class RecoveryLadderTests(unittest.TestCase):
    def test_case1NoMetadataIsNothingToRecover(self) -> None:
        self.assertIs(
            classifyRecovery(hasMetadata=False, reconcileState=OBSERVED),
            RecoveryCase.NO_METADATA,
        )

    def test_case2DestroyingResumesTheDestroy(self) -> None:
        self.assertIs(
            classifyRecovery(hasMetadata=True, reconcileState=DESTROYING),
            RecoveryCase.RESUME_DESTROY,
        )

    def test_case2PrecedesTheHashComparison(self) -> None:
        """A divergent hash on an object already being torn down is not a
        conflict to resolve, so case 2 must win over cases 6 and 7."""
        self.assertIs(
            classifyRecovery(
                hasMetadata=True,
                reconcileState=DESTROYING,
                deploymentPresent=True,
                hashMatches=False,
            ),
            RecoveryCase.RESUME_DESTROY,
        )
        self.assertIs(
            classifyRecovery(
                hasMetadata=True,
                reconcileState=DESTROYING,
                deploymentPresent=True,
                hashMatches=True,
            ),
            RecoveryCase.RESUME_DESTROY,
        )
        self.assertIs(
            classifyRecovery(
                hasMetadata=True,
                reconcileState=DESTROYING,
                deploymentPresent=False,
            ),
            RecoveryCase.RESUME_DESTROY,
        )

    def test_case3UnknownIsLaunchableRatherThanFailed(self) -> None:
        self.assertIs(
            classifyRecovery(hasMetadata=True, reconcileState=UNKNOWN),
            RecoveryCase.LAUNCHABLE,
        )

    def test_case4IntendedAndAbsentStaysRetryable(self) -> None:
        self.assertIs(
            classifyRecovery(
                hasMetadata=True,
                reconcileState=INTENDED,
                deploymentPresent=False,
            ),
            RecoveryCase.RETRYABLE_CREATE,
        )

    def test_case5ObservedAndAbsentIsTerminal(self) -> None:
        self.assertIs(
            classifyRecovery(
                hasMetadata=True,
                reconcileState=OBSERVED,
                deploymentPresent=False,
            ),
            RecoveryCase.TERMINAL_DELETED,
        )

    def test_cases4And5DifferOnlyByTheReconcileState(self) -> None:
        """The distinction that makes launch retry and deletion respect coexist.

        Collapsing it either way breaks something: retry, or the operator who
        deleted the Deployment.
        """
        retryable = classifyRecovery(
            hasMetadata=True, reconcileState=INTENDED, deploymentPresent=False
        )
        terminal = classifyRecovery(
            hasMetadata=True, reconcileState=OBSERVED, deploymentPresent=False
        )
        self.assertNotEqual(retryable, terminal)

    def test_case6PresentAndMatchingIsAdopted(self) -> None:
        for state in (INTENDED, OBSERVED):
            with self.subTest(state=state):
                self.assertIs(
                    classifyRecovery(
                        hasMetadata=True,
                        reconcileState=state,
                        deploymentPresent=True,
                        hashMatches=True,
                    ),
                    RecoveryCase.ADOPT,
                )

    def test_case7PresentAndDivergentIsAConflict(self) -> None:
        for state in (INTENDED, OBSERVED):
            with self.subTest(state=state):
                self.assertIs(
                    classifyRecovery(
                        hasMetadata=True,
                        reconcileState=state,
                        deploymentPresent=True,
                        hashMatches=False,
                    ),
                    RecoveryCase.SPEC_CONFLICT,
                )

    def test_ladderIsTotalOverEveryDeclaredState(self) -> None:
        observations = ((None, None), (False, None), (True, True), (True, False))
        for state in (UNKNOWN, INTENDED, OBSERVED, DESTROYING):
            for present, matches in observations:
                if state in (INTENDED, OBSERVED) and present is None:
                    continue
                if state in (INTENDED, OBSERVED) and present and matches is None:
                    continue
                with self.subTest(state=state, present=present, matches=matches):
                    case = classifyRecovery(
                        hasMetadata=True,
                        reconcileState=state,
                        deploymentPresent=present,
                        hashMatches=matches,
                    )
                    self.assertIsInstance(case, RecoveryCase)

    def test_thereAreExactlySevenCases(self) -> None:
        self.assertEqual(len(list(RecoveryCase)), 7)

    def test_unrecognizedStateIsRejectedRatherThanDefaulted(self) -> None:
        with self.assertRaises(ValueError):
            classifyRecovery(hasMetadata=True, reconcileState=97)

    def test_missingObservationIsRejectedRatherThanAssumed(self) -> None:
        with self.assertRaises(ValueError):
            classifyRecovery(hasMetadata=True, reconcileState=INTENDED)
        with self.assertRaises(ValueError):
            classifyRecovery(
                hasMetadata=True,
                reconcileState=OBSERVED,
                deploymentPresent=True,
            )


class RecoveryReadPredicateTests(unittest.TestCase):
    def test_casesOneThroughThreeNeedNoClusterRead(self) -> None:
        self.assertFalse(
            recoveryNeedsDeploymentRead(hasMetadata=False, reconcileState=OBSERVED)
        )
        self.assertFalse(
            recoveryNeedsDeploymentRead(hasMetadata=True, reconcileState=DESTROYING)
        )
        self.assertFalse(
            recoveryNeedsDeploymentRead(hasMetadata=True, reconcileState=UNKNOWN)
        )

    def test_intendedAndObservedRequireAnObservation(self) -> None:
        self.assertTrue(
            recoveryNeedsDeploymentRead(hasMetadata=True, reconcileState=INTENDED)
        )
        self.assertTrue(
            recoveryNeedsDeploymentRead(hasMetadata=True, reconcileState=OBSERVED)
        )


if __name__ == "__main__":
    unittest.main()
