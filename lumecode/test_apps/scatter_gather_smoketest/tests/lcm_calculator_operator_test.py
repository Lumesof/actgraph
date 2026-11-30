from __future__ import annotations

import unittest
from unittest.mock import AsyncMock

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.lcm_calculator_operator import LcmCalculatorOperator


class LcmCalculatorOperatorTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_handleInputEmitsLcmResult(self) -> None:
        operator = LcmCalculatorOperator()
        operator.async_emit = AsyncMock()

        response = await operator.async_handleInput(
            input_port="input",
            message=scatter_gather_smoketest_pb2.NumberPair(m=12, n=18),
        )

        self.assertTrue(response.ok)
        operator.async_emit.assert_awaited_once()
        kwargs = operator.async_emit.await_args.kwargs
        self.assertEqual(kwargs["output_port"], "output")
        self.assertEqual(kwargs["message"].pair.m, 12)
        self.assertEqual(kwargs["message"].pair.n, 18)
        self.assertEqual(kwargs["message"].lcm, 36)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
