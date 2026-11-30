"""Fixed wire number of the node bind token on the operator workload.

Kubernetes execution design §10.6, §14.4; the cross-operator calls plan's
wire-number table. Later changes must not renumber it.
"""

import logging
import unittest

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2


class OperatorWorkloadNodeBindTokenNumberTest(unittest.TestCase):
    def test_operatorWorkloadCarriesNodeBindToken(self) -> None:
        field = executor_control_service_pb2.OperatorWorkload.DESCRIPTOR.fields_by_name["node_bind_token"]
        self.assertEqual(field.number, 8)
        self.assertEqual(field.type, field.TYPE_STRING)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
