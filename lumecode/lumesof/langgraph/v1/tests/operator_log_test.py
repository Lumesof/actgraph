"""Tests of the operator log reader the docker suites scrape with."""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
import unittest

from lumecode.lumesof.langgraph.v1.tests.operator_log import operatorLogEntries, operatorLogMessages, parseLogLine

logging.basicConfig(level=logging.INFO)


def _record(message: str, **extra: object) -> str:
    """One `operator.log` line as the operator writes it: the message, then
    the record's other fields."""
    return json.dumps(
        {
            "timestamp": "2026-11-25T10:00:00.000001Z",
            "severity": "INFO",
            "message": message,
            "service.name": "lumeflow-operator.LangGraphStreamSinkOperator",
            "logger": "lumecode.lumesof.langgraph.v1.tests.langgraph_test_operator",
            **extra,
        }
    )


class OperatorLogTest(unittest.TestCase):
    def setUp(self) -> None:
        self._root = tempfile.mkdtemp()

    def _writeLog(self, operator: str, lines: list[str]) -> None:
        os.makedirs(os.path.join(self._root, operator), exist_ok=True)
        with open(os.path.join(self._root, operator, "operator.log"), "w", encoding="utf-8") as logFile:
            logFile.write("\n".join(lines) + "\n")

    def test_sinkReadMatchesTheMessageOnly(self) -> None:
        # The integration test's conflict-thread pattern ends in `(.*)`: on the
        # raw line it reads the record's fields after the message too.
        self._writeLog("sink", [_record("LangGraph test sink read thread=thread-conflict found=False")])
        reads = re.findall(r"LangGraph test sink read thread=thread-conflict (.*)", operatorLogMessages(self._root))
        self.assertEqual(reads, ["found=False"])

    def test_everyOperatorLogIsRead(self) -> None:
        self._writeLog("langgraph", [_record("LangGraph claimed thread t1 request=r1 attempt=1")])
        sinkRecord = "langgraph smoke stream record thread=t1 claim_version=3 sequence=0 kind=terminal status=COMPLETED"
        self._writeLog("sink", [_record(sinkRecord)])
        self.assertEqual(
            operatorLogMessages(self._root).splitlines(),
            ["LangGraph claimed thread t1 request=r1 attempt=1", sinkRecord],
        )

    def test_exceptionIsAppendedToTheMessage(self) -> None:
        entry = parseLogLine(_record("leaf failed", exception={"type": "ValueError", "message": "boom"}))
        self.assertEqual(entry.message, "leaf failed exception=ValueError: boom")
        self.assertIsNotNone(entry.timestamp)

    def test_aLineThatIsNotARecordIsKeptWhole(self) -> None:
        self._writeLog("langgraph", ["Traceback (most recent call last):", '["not", "a", "record"]'])
        entries = operatorLogEntries(self._root)
        self.assertEqual(
            [entry.message for entry in entries], ["Traceback (most recent call last):", '["not", "a", "record"]']
        )
        self.assertEqual([entry.timestamp for entry in entries], [None, None])


if __name__ == "__main__":
    unittest.main()
