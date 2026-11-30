import logging
import threading
import unittest

from lumecode.base.python.blob.checkpoint_blob_store import (
    CheckpointBlobStore,
    InMemoryCheckpointBlobStore,
)
from lumecode.base.python.blob.tests.checkpoint_blob_store_cases import CheckpointBlobStoreCases


class InMemoryCheckpointBlobStoreTest(CheckpointBlobStoreCases, unittest.TestCase):
    def setUp(self) -> None:
        self.store = InMemoryCheckpointBlobStore()

    def test_concurrentPutsOfOneKeyStoreOneValue(self) -> None:
        results: list[object] = []
        resultsLock = threading.Lock()

        def putValue(value: bytes) -> None:
            try:
                result: object = self.store.put("t/a", value)
            except CheckpointBlobStore.ConflictError as e:
                result = e
            with resultsLock:
                results.append(result)

        threads = [threading.Thread(target=putValue, args=(f"v{i}".encode(),)) for i in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        winners = [result for result in results if not isinstance(result, Exception)]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(results), 16)
        self.assertEqual(self.store.list("t/"), winners)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
