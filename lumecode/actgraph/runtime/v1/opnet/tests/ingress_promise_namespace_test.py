"""The ingress Promise namespace id (Promise state design section 3).

OpNet Manager and the gateway's sync client each derive it from the job id, so
the value is pinned: changing the base or the derivation would strand every
root created under the old id.
"""

import logging
import unittest
import uuid

from lumecode.actgraph.runtime.v1.opnet.ingress_promise_namespace import (
    INGRESS_PROMISE_NAMESPACE_BASE,
    ingressPromiseNamespaceId,
)

_JOB_ID = uuid.UUID("6f1c2a3e-8d4b-4c7a-9e21-3b5f0d7a1c94")
_JOB_NAMESPACE_ID = uuid.UUID("3c0c91ff-0664-518f-9b87-83646975a652")


class IngressPromiseNamespaceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_baseIsPinned(self) -> None:
        self.assertEqual(INGRESS_PROMISE_NAMESPACE_BASE, uuid.UUID("789284f0-23bc-4e12-af6f-d55443659645"))

    def test_namespaceIdOfAJobIsPinned(self) -> None:
        self.assertEqual(ingressPromiseNamespaceId(_JOB_ID), _JOB_NAMESPACE_ID)

    def test_textAndUpperCaseJobIdsNameTheSameNamespace(self) -> None:
        self.assertEqual(ingressPromiseNamespaceId(str(_JOB_ID)), _JOB_NAMESPACE_ID)
        self.assertEqual(ingressPromiseNamespaceId(str(_JOB_ID).upper()), _JOB_NAMESPACE_ID)

    def test_differsFromAnOperatorNamespaceOfTheSameJob(self) -> None:
        self.assertNotEqual(ingressPromiseNamespaceId(_JOB_ID), uuid.uuid5(_JOB_ID, "__sync_ingress__"))

    def test_differentJobsGetDifferentNamespaces(self) -> None:
        self.assertNotEqual(ingressPromiseNamespaceId(_JOB_ID), ingressPromiseNamespaceId(uuid.uuid4()))


if __name__ == "__main__":
    unittest.main()
