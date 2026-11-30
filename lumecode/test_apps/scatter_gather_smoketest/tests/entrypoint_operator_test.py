from __future__ import annotations

import unittest
from unittest.mock import AsyncMock

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.entrypoint_operator import EntrypointOperator


class EntrypointOperatorTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_handleInputFansOutMessages(self) -> None:
        operator = EntrypointOperator()
        operator.async_scatter = AsyncMock()

        response = await operator.async_handleInput(
            input_port="input",
            message=scatter_gather_smoketest_pb2.NumberPair(m=12, n=18),
        )

        self.assertTrue(response.ok)
        operator.async_scatter.assert_awaited_once()
        kwargs = operator.async_scatter.await_args.kwargs
        self.assertEqual(kwargs["output_port"], "fanout")
        self.assertEqual(set(kwargs["messages"].keys()), {"lcm", "gcd"})
        self.assertEqual(kwargs["messages"]["lcm"][1].m, 12)
        self.assertEqual(kwargs["messages"]["lcm"][1].n, 18)
        self.assertEqual(kwargs["messages"]["gcd"][1].m, 12)
        self.assertEqual(kwargs["messages"]["gcd"][1].n, 18)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
