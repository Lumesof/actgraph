"""`async_runScenario` turns a sync call that raises into a failed check."""

from __future__ import annotations

import logging
import unittest
from typing import Any

from lumecode.test_apps.langgraph_smoketest.smoke_flow import async_runScenario


class _FailingSyncClient:
    """A sync client whose every call times out, as the cluster's does when no reply comes."""

    def __init__(self) -> None:
        self.calls = 0

    async def async_call(self, **kwargs: Any) -> bytes:
        self.calls += 1
        raise TimeoutError(f"no reply after {kwargs['timeoutMs']} ms")


class SmokeFlowTests(unittest.IsolatedAsyncioTestCase):
    async def test_callThatRaisesFailsItsCheckAndTheChecksThatNeedItsReply(self) -> None:
        syncClient = _FailingSyncClient()

        result = await async_runScenario(syncClient, threadPrefix="failing", timeoutMs=5)

        failures = {check.name: check.failures for check in result.checks}
        logging.info(f"failures: {failures}")
        self.assertTrue(all(failures.values()), failures)
        (first,) = failures["input that interrupts is answered INTERRUPTED with the in-process interrupt"]
        self.assertEqual(first, "first: call failed: TimeoutError: no reply after 5 ms")
        self.assertEqual(
            failures["of two requests at once on one thread, each completes or gets CONFLICT, one completes"],
            [
                "conflict request 1: call failed: TimeoutError: no reply after 5 ms",
                "conflict request 2: call failed: TimeoutError: no reply after 5 ms",
            ],
        )
        # The resume and the later input need the first reply, so they are not sent.
        self.assertEqual(syncClient.calls, 3)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
