import unittest
from typing import Any

from google.protobuf.message import Message

from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
from lumecode.actgraph.runtime.v1.operator.tests.even_odd_sync_sorter_operator import (
    EvenOddSyncSorterOperator,
)
from lumecode.actgraph.runtime.v1.operator.tests.even_odd_sync_verifier_operator import (
    EvenOddSyncVerifierOperator,
)


class EvenOddOperatorTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _setFakeEmit(
        *,
        operator: Any,
        emitted: list[tuple[str, Message]],
    ) -> None:
        async def fakeEmit(
            *,
            output_port: str,
            message: Message,
            message_context: Any = None,
        ) -> None:
            del message_context
            emitted.append((output_port, message))

        operator.async_emit = fakeEmit  # type: ignore[assignment]

    async def test_evenOddSorterRoutesEvenInput(self) -> None:
        operator = EvenOddSyncSorterOperator()
        emitted: list[tuple[str, Message]] = []
        self._setFakeEmit(operator=operator, emitted=emitted)
        await operator.handleInput(
            input_port="input",
            message=even_odd_operator_pb2.NumberMessage(number=2),
        )

        self.assertEqual(len(emitted), 1)
        outputPort, outputMessage = emitted[0]
        self.assertEqual(outputPort, "even_out")
        self.assertIsInstance(outputMessage, even_odd_operator_pb2.NumberMessage)
        typedMessage = outputMessage
        self.assertEqual(typedMessage.number, 2)

    async def test_evenOddSorterRoutesOddInput(self) -> None:
        operator = EvenOddSyncSorterOperator()
        emitted: list[tuple[str, Message]] = []
        self._setFakeEmit(operator=operator, emitted=emitted)
        await operator.handleInput(
            input_port="input",
            message=even_odd_operator_pb2.NumberMessage(number=7),
        )

        self.assertEqual(len(emitted), 1)
        outputPort, outputMessage = emitted[0]
        self.assertEqual(outputPort, "odd_out")
        self.assertIsInstance(outputMessage, even_odd_operator_pb2.NumberMessage)
        typedMessage = outputMessage
        self.assertEqual(typedMessage.number, 7)

    async def test_evenOddVerifierEmitsPassWhenParityMatchesPort(self) -> None:
        operator = EvenOddSyncVerifierOperator()
        emitted: list[tuple[str, Message]] = []
        self._setFakeEmit(operator=operator, emitted=emitted)

        await operator.handleEvenInput(
            input_port="even_in",
            message=even_odd_operator_pb2.NumberMessage(number=100),
        )
        await operator.handleOddInput(
            input_port="odd_in",
            message=even_odd_operator_pb2.NumberMessage(number=99),
        )

        self.assertEqual(len(emitted), 2)
        self.assertEqual(emitted[0][0], "output")
        self.assertEqual(emitted[1][0], "output")
        firstVerdict = emitted[0][1]
        secondVerdict = emitted[1][1]
        self.assertIsInstance(firstVerdict, even_odd_operator_pb2.VerdictMessage)
        self.assertIsInstance(secondVerdict, even_odd_operator_pb2.VerdictMessage)
        self.assertEqual(firstVerdict.verdict, "pass")
        self.assertEqual(secondVerdict.verdict, "pass")

    async def test_evenOddVerifierEmitsFailWhenParityMismatchesPort(self) -> None:
        operator = EvenOddSyncVerifierOperator()
        emitted: list[tuple[str, Message]] = []
        self._setFakeEmit(operator=operator, emitted=emitted)

        await operator.handleEvenInput(
            input_port="even_in",
            message=even_odd_operator_pb2.NumberMessage(number=9),
        )
        await operator.handleOddInput(
            input_port="odd_in",
            message=even_odd_operator_pb2.NumberMessage(number=8),
        )

        self.assertEqual(len(emitted), 2)
        firstVerdict = emitted[0][1]
        secondVerdict = emitted[1][1]
        self.assertIsInstance(firstVerdict, even_odd_operator_pb2.VerdictMessage)
        self.assertIsInstance(secondVerdict, even_odd_operator_pb2.VerdictMessage)
        self.assertEqual(firstVerdict.verdict, "fail")
        self.assertEqual(secondVerdict.verdict, "fail")


class EvenOddSorterThresholdTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _setFakeEmit(
        *,
        operator: Any,
        emitted: list[tuple[str, Any]],
    ) -> None:
        async def fakeEmit(
            *,
            output_port: str,
            message: Any,
            message_context: Any = None,
        ) -> None:
            del message_context
            emitted.append((output_port, message))

        operator.async_emit = fakeEmit  # type: ignore[assignment]

    async def test_threshold0RoutesAllNumbers(self) -> None:
        operator = EvenOddSyncSorterOperator(threshold=0)
        emitted: list[tuple[str, Any]] = []
        self._setFakeEmit(operator=operator, emitted=emitted)
        for n in range(1, 6):
            await operator.handleInput(
                input_port="input",
                message=even_odd_operator_pb2.NumberMessage(number=n),
            )
        self.assertEqual(len(emitted), 5)

    async def test_threshold3DropsNumbersBelowThreshold(self) -> None:
        operator = EvenOddSyncSorterOperator(threshold=3)
        emitted: list[tuple[str, Any]] = []
        self._setFakeEmit(operator=operator, emitted=emitted)
        for n in range(6):
            await operator.handleInput(
                input_port="input",
                message=even_odd_operator_pb2.NumberMessage(number=n),
            )
        routedNumbers = [m.number for _, m in emitted]
        self.assertNotIn(0, routedNumbers)
        self.assertNotIn(1, routedNumbers)
        self.assertNotIn(2, routedNumbers)
        self.assertIn(3, routedNumbers)
        self.assertIn(4, routedNumbers)
        self.assertIn(5, routedNumbers)

    async def test_defaultThresholdRoutesAllNumbers(self) -> None:
        operator = EvenOddSyncSorterOperator()
        emitted: list[tuple[str, Any]] = []
        self._setFakeEmit(operator=operator, emitted=emitted)
        for n in range(1, 6):
            await operator.handleInput(
                input_port="input",
                message=even_odd_operator_pb2.NumberMessage(number=n),
            )
        self.assertEqual(len(emitted), 5)


if __name__ == "__main__":
    unittest.main()
