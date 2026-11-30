from __future__ import annotations

import unittest
from unittest.mock import AsyncMock

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.gcd_calculator_operator import GcdCalculatorOperator


class GcdCalculatorOperatorTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_handleInputEmitsGcdResult(self) -> None:
        operator = GcdCalculatorOperator()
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
        self.assertEqual(kwargs["message"].gcd, 6)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
