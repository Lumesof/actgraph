"""`validateDagKvStores`, the SubmitJob check of declared KV stores (dataflow model section 6.1)."""

import logging
import unittest

from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.dag_kv_stores import validateDagKvStores

logging.basicConfig(level=logging.INFO)


def _dag(*kvStores: list[str]) -> dag_pb2.Dag:
    dag = dag_pb2.Dag()
    for index, names in enumerate(kvStores):
        dag.operators.add(name=f"op{index}", image_url="image://op", kv_stores=names)
    return dag


class ValidateDagKvStoresTest(unittest.TestCase):
    def test_validNamesAreAccepted(self):
        validateDagKvStores(dag=_dag(["threads", "check.points-1", "a_b", "x" * 128], [], ["threads"]))

    def test_invalidOrRepeatedNamesAreRefused(self):
        for names, expected in (
            (["threads", "threads"], 'declares KV store "threads" more than once'),
            (["not a name"], "declares KV store 'not a name'"),
            ([""], "declares KV store ''"),
            (["x" * 129], "1 to 128"),
            (["a/b"], "declares KV store 'a/b'"),
        ):
            with self.subTest(names=names):
                with self.assertRaisesRegex(ValueError, expected):
                    validateDagKvStores(dag=_dag(["ok"], names))


if __name__ == "__main__":
    unittest.main()
