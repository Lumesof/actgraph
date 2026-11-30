from __future__ import annotations

import unittest

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2


class ProtoSchemaTests(unittest.TestCase):
    def test_protoMessagesExposeExpectedDescriptors(self) -> None:
        self.assertEqual(
            scatter_gather_smoketest_pb2.NumberPair.DESCRIPTOR.full_name,
            "lumecode.apps.scatter_gather_smoketest.NumberPair",
        )
        self.assertEqual(
            scatter_gather_smoketest_pb2.LcmResult.DESCRIPTOR.full_name,
            "lumecode.apps.scatter_gather_smoketest.LcmResult",
        )
        self.assertEqual(
            scatter_gather_smoketest_pb2.GcdResult.DESCRIPTOR.full_name,
            "lumecode.apps.scatter_gather_smoketest.GcdResult",
        )
        self.assertEqual(
            scatter_gather_smoketest_pb2.ProductResult.DESCRIPTOR.full_name,
            "lumecode.apps.scatter_gather_smoketest.ProductResult",
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
