"""LangGraph's checkpointer conformance suite against `OpNetCheckpointSaver` on
`InMemoryThreadKv`, the saver's standalone path.

The first tier keeps only the latest checkpoint of each thread namespace
(LangGraph design §7, §14), so the suite's tests that read or list an older
checkpoint, or a parent config, fail by design; `_HISTORY_TESTS` names them,
and every other test must pass. The run-scoped path, where T is written through
the claimed run, is covered by `checkpoint_saver_test` and
`langgraph_operator_test`."""

from __future__ import annotations

import logging
import unittest

from langgraph.checkpoint.conformance import checkpointer_test, validate
from langgraph.checkpoint.conformance.capabilities import (
    BASE_CAPABILITIES,
    EXTENDED_CAPABILITIES,
)
from langgraph.checkpoint.conformance.report import ProgressCallbacks

from lumecode.lumesof.langgraph.v1.checkpoint_saver import OpNetCheckpointSaver
from lumecode.lumesof.langgraph.v1.thread_kv import InMemoryThreadKv

# Capabilities the saver does not implement, with the reason. LangGraph design
# §8 lists the saver's methods: put, put_writes, get_tuple, list and
# delete_thread. The suite skips a capability whose method is not overridden.
_NOT_IMPLEMENTED = {
    "delete_for_runs": "not a saver method in LangGraph design §8",
    "copy_thread": "not a saver method in LangGraph design §8",
    "prune": "not a saver method in LangGraph design §8",
}


# The suite's tests that need checkpoint history, which the first tier does
# not keep: each puts several checkpoints on one thread and reads, lists, or
# follows the parent of one that is not the latest.
_HISTORY_TESTS = {
    "put.test_put_multiple_checkpoints_same_thread",
    "put.test_put_parent_config",
    "put.test_put_incremental_channel_update",
    "get_tuple.test_get_tuple_specific_checkpoint_id",
    "get_tuple.test_get_tuple_parent_config",
    "list.test_list_all",
    "list.test_list_by_thread",
    "list.test_list_ordering",
    "list.test_list_metadata_filter_single_key",
    "list.test_list_metadata_filter_step",
    "list.test_list_metadata_custom_keys",
    "list.test_list_before",
    "list.test_list_limit",
    "list.test_list_limit_plus_before",
    "list.test_list_combined_thread_and_filter",
}


@checkpointer_test(name="OpNetCheckpointSaver")
async def _opNetSaver():
    yield OpNetCheckpointSaver(kv=InMemoryThreadKv())


class CheckpointSaverConformanceTest(unittest.IsolatedAsyncioTestCase):
    async def test_conformanceSuitePasses(self) -> None:
        results: list[tuple[str, str, bool]] = []

        def onTestResult(capability: str, name: str, passed: bool, error: str | None) -> None:
            results.append((capability, name, passed))
            logging.info(f"{'PASS' if passed else 'FAIL'} {capability}.{name}")
            if error:
                logging.info(error)

        report = await validate(_opNetSaver, progress=ProgressCallbacks(on_test_result=onTestResult))
        for capability, result in sorted(report.results.items()):
            logging.info(
                f"capability {capability}: detected={result.detected} passed={result.passed} "
                f"tests passed={result.tests_passed} failed={result.tests_failed} "
                f"skipped={result.tests_skipped}"
            )

        failed = {f"{capability}.{name}" for capability, name, passed in results if not passed}
        self.assertEqual(failed, _HISTORY_TESTS)
        for capability in sorted(c.value for c in BASE_CAPABILITIES):
            with self.subTest(capability=capability):
                result = report.results[capability]
                self.assertTrue(result.detected)
                self.assertGreater(result.tests_passed, 0)
        self.assertEqual(sorted(c.value for c in EXTENDED_CAPABILITIES), sorted(_NOT_IMPLEMENTED))
        for capability in _NOT_IMPLEMENTED:
            with self.subTest(capability=capability):
                self.assertFalse(report.results[capability].detected)
        self.assertGreater(len(results), len(_HISTORY_TESTS))

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
