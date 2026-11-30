"""Reads the operator logs an ActGraph local run leaves under its instance root.

Each `operator.log` holds one JSON record per line; the logged text is the
record's `message` field, followed on the same line by the record's other
fields. A pattern matched against the raw line can therefore read past the
message into those fields, so every scraper matches the message alone.
"""

from __future__ import annotations

import glob
import json
import os
from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class LogEntry:
    """One operator log line: its `timestamp` (None when the line carries
    none) and its message text, with the exception's type and message appended
    when the record holds one."""

    timestamp: datetime | None
    message: str


def parseLogLine(line: str) -> LogEntry:
    """The message of one operator log line. A line that is not a JSON record
    with a `message` (a crash trace, a line written before logging was set up)
    is kept whole."""
    try:
        record = json.loads(line)
    except ValueError:
        return LogEntry(timestamp=None, message=line)
    if not isinstance(record, dict) or "message" not in record:
        return LogEntry(timestamp=None, message=line)
    message = str(record["message"])
    exception = record.get("exception")
    if isinstance(exception, dict):
        message += f" exception={exception.get('type')}: {exception.get('message')}"
    timestamp = None
    if "timestamp" in record:
        try:
            timestamp = datetime.fromisoformat(str(record["timestamp"]).replace("Z", "+00:00"))
        except ValueError:
            timestamp = None
    return LogEntry(timestamp=timestamp, message=message)


def operatorLogEntries(instanceRoot: str) -> list[LogEntry]:
    """Every line of every operator log under `instanceRoot`, parsed, in file order."""
    entries: list[LogEntry] = []
    for logPath in sorted(glob.glob(os.path.join(instanceRoot, "*", "operator.log"))):
        with open(logPath, encoding="utf-8", errors="replace") as logFile:
            entries.extend(parseLogLine(line) for line in logFile.read().splitlines())
    return entries


def operatorLogMessages(instanceRoot: str) -> str:
    """The message of every operator log line under `instanceRoot`, one per line."""
    return "\n".join(entry.message for entry in operatorLogEntries(instanceRoot))
