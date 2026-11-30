from __future__ import annotations

import unittest
from unittest.mock import AsyncMock

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.product_calculator_operator import ProductCalculatorOperator


class ProductCalculatorOperatorTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_handleGatherEmitsProductResult(self) -> None:
        operator = ProductCalculatorOperator()
        operator.async_emit = AsyncMock()

        response = await operator.async_handleGather(
            input_port="inputs",
            message={
                "lcm": scatter_gather_smoketest_pb2.LcmResult(
                    pair=scatter_gather_smoketest_pb2.NumberPair(m=12, n=18),
                    lcm=36,
                ),
                "gcd": scatter_gather_smoketest_pb2.GcdResult(
                    pair=scatter_gather_smoketest_pb2.NumberPair(m=12, n=18),
                    gcd=6,
                ),
            },
        )

        self.assertTrue(response.ok)
        operator.async_emit.assert_awaited_once()
        kwargs = operator.async_emit.await_args.kwargs
        self.assertEqual(kwargs["output_port"], "output")
        self.assertEqual(kwargs["message"].pair.m, 12)
        self.assertEqual(kwargs["message"].pair.n, 18)
        self.assertEqual(kwargs["message"].lcm, 36)
        self.assertEqual(kwargs["message"].gcd, 6)
        self.assertEqual(kwargs["message"].product, 216)
        self.assertTrue(kwargs["message"].identity_holds)

    async def test_async_handleGatherRejectsMismatchedPairs(self) -> None:
        operator = ProductCalculatorOperator()

        with self.assertRaises(ValueError):
            await operator.async_handleGather(
                input_port="inputs",
                message={
                    "lcm": scatter_gather_smoketest_pb2.LcmResult(
                        pair=scatter_gather_smoketest_pb2.NumberPair(m=12, n=18),
                        lcm=36,
                    ),
                    "gcd": scatter_gather_smoketest_pb2.GcdResult(
                        pair=scatter_gather_smoketest_pb2.NumberPair(m=6, n=9),
                        gcd=3,
                    ),
                },
            )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
