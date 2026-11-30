"""Tests that Operator.runMain configures root logging for every operator.

The assertions here deliberately inspect the root logger's own level and
handler set, and prove that a record emitted through the framework logger
actually reaches a handler.  Asserting that configureServiceLogging was called,
or that some level integer is INFO, would pass for a configuration that still
drops every framework record.

Root-logger state is process global and logging.basicConfig is a no-op once the
root logger owns a handler, so every test here restores the handler list and
level it found and starts from a root logger with no handlers.

The structured-destination tests assert on the bytes that reach stdout, parsed
back as JSON, rather than on the arguments handed to configureServiceLogging.
The handler binds whatever sys.stdout names when it is installed, so a test that
only checked the call would pass for a configuration writing nowhere.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import socket
import unittest
from unittest import mock

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.runtime.v1.operator import operator as operator_module
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports

_LOG_LEVEL_ENV = "LUMESOF_LOG_LEVEL"
_SERVICE_NAME_ENV = "LUMESOF_OTEL_SERVICE_NAME"
_FRAMEWORK_LOGGER_NAME = "lumecode.actgraph.runtime.v1.operator.operator"


class _RunAborted(Exception):
    """Raised by the probe operator so runMain never reaches a real sidecar."""


@operator_ports(
    {
        "ingress": [],
        "egress": [],
    }
)
class _AbortingOperator(Operator):
    """Operator whose run fails immediately, so no sidecar is needed."""

    async def async_runUntilStopped(self, uri: str) -> None:
        raise _RunAborted(uri)


@operator_ports(
    {
        "ingress": [],
        "egress": [],
    }
)
class EvenOddSorterProbeOperator(Operator):
    """A probe named the way an operator author really names a class.

    `_AbortingOperator` would work for the identity assertions too, but the
    derived `service.name` is built from the class name verbatim, and a leading
    underscore is not what any real operator's `service.name` looks like.
    """

    async def async_runUntilStopped(self, uri: str) -> None:
        raise _RunAborted(uri)


class _CapturingHandler(logging.Handler):
    """Handler that records everything the root logger passes to it.

    Its own level stays at NOTSET so the only gate on a record reaching it is
    the effective level of the logger that emitted it, which for the framework
    logger is inherited from root.
    """

    def __init__(self) -> None:
        super().__init__(level=logging.NOTSET)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class OperatorLoggingTest(unittest.TestCase):
    def setUp(self) -> None:
        # Pin the ambient environment: a LUMESOF_LOG_LEVEL inherited from the
        # runner would otherwise decide the level these tests assert on.
        envPatch = mock.patch.dict(os.environ, {}, clear=False)
        envPatch.start()
        self.addCleanup(envPatch.stop)
        os.environ.pop(_LOG_LEVEL_ENV, None)
        # Same reasoning for the service-name override: an ambient
        # LUMESOF_OTEL_SERVICE_NAME would replace the identity these tests
        # assert runMain derives.
        os.environ.pop(_SERVICE_NAME_ENV, None)

        rootLogger = logging.getLogger()
        self._savedHandlers = list(rootLogger.handlers)
        self._savedLevel = rootLogger.level
        self.addCleanup(self._restoreRootLogger)
        # Every test must start from an unconfigured root logger: basicConfig
        # silently does nothing when root already owns a handler, so a root
        # left configured by an earlier test would make these assertions pass
        # for the wrong reason.
        rootLogger.handlers.clear()
        rootLogger.setLevel(logging.WARNING)

    def _restoreRootLogger(self) -> None:
        rootLogger = logging.getLogger()
        rootLogger.handlers.clear()
        rootLogger.handlers.extend(self._savedHandlers)
        rootLogger.setLevel(self._savedLevel)

    def _runMainExpectingAbort(self) -> None:
        with self.assertRaises(_RunAborted):
            _AbortingOperator.runMain(["--sidecar-uri", "unix:///nonexistent/sidecar.sock"])

    def test_runMainConfiguresRootLoggerAtInfo(self) -> None:
        rootLogger = logging.getLogger()
        self.assertEqual(rootLogger.handlers, [], "precondition: root must start unconfigured")

        self._runMainExpectingAbort()

        self.assertEqual(rootLogger.level, logging.INFO)
        self.assertEqual(rootLogger.getEffectiveLevel(), logging.INFO)
        self.assertTrue(
            rootLogger.handlers,
            "runMain must leave the root logger owning a handler; without one every "
            "framework record is discarded",
        )

    def test_runMainEmitsFrameworkRecordsAtInfo(self) -> None:
        self.assertEqual(
            operator_module.LOG.name,
            _FRAMEWORK_LOGGER_NAME,
            "this test is only meaningful against the operator framework's own logger",
        )
        self._runMainExpectingAbort()

        capture = _CapturingHandler()
        rootLogger = logging.getLogger()
        rootLogger.addHandler(capture)
        self.addCleanup(rootLogger.removeHandler, capture)

        operator_module.LOG.info("Operator connected on initial attempt to %s", "sidecar")

        self.assertEqual(
            [record.getMessage() for record in capture.records],
            ["Operator connected on initial attempt to sidecar"],
        )
        self.assertEqual(capture.records[0].name, _FRAMEWORK_LOGGER_NAME)

    def test_runMainHonoursDebugFromEnvironment(self) -> None:
        self.assertNotIn(_LOG_LEVEL_ENV, os.environ)
        with mock.patch.dict(os.environ, {_LOG_LEVEL_ENV: "DEBUG"}):
            self._runMainExpectingAbort()
        self.assertNotIn(
            _LOG_LEVEL_ENV,
            os.environ,
            "the environment patch must be undone when the with block exits",
        )

        rootLogger = logging.getLogger()
        self.assertEqual(rootLogger.level, logging.DEBUG)
        capture = _CapturingHandler()
        rootLogger.addHandler(capture)
        self.addCleanup(rootLogger.removeHandler, capture)
        operator_module.LOG.debug("resolved sidecar socket path")
        self.assertEqual([record.levelno for record in capture.records], [logging.DEBUG])

    def test_runMainHonoursWarningFromEnvironment(self) -> None:
        with mock.patch.dict(os.environ, {_LOG_LEVEL_ENV: "WARNING"}):
            self._runMainExpectingAbort()

        rootLogger = logging.getLogger()
        self.assertEqual(rootLogger.level, logging.WARNING)
        capture = _CapturingHandler()
        rootLogger.addHandler(capture)
        self.addCleanup(rootLogger.removeHandler, capture)
        operator_module.LOG.info("Operator connected on initial attempt")
        operator_module.LOG.warning("publish stream reconnecting")
        self.assertEqual(
            [record.getMessage() for record in capture.records],
            ["publish stream reconnecting"],
            "WARNING in the environment must suppress the INFO record and keep the warning",
        )

    def test_runMainDegradesUnknownEnvironmentLevelToInfo(self) -> None:
        with mock.patch.dict(os.environ, {_LOG_LEVEL_ENV: "not-a-level"}):
            self._runMainExpectingAbort()

        rootLogger = logging.getLogger()
        self.assertEqual(
            rootLogger.level,
            logging.INFO,
            "an unparseable LUMESOF_LOG_LEVEL must degrade to the INFO default, not to silence",
        )
        self.assertTrue(rootLogger.handlers)

    def _runProbeCapturingStdout(
        self,
        *,
        jsonLogs: bool = True,
        message: str = "Operator connected on initial attempt",
    ) -> list[dict]:
        """Run the probe operator under a redirected stdout and parse what lands.

        The record is emitted inside the redirect because the JSON handler binds
        the stream object it is handed at install time, not `sys.stdout` by name.
        """
        capturedStdout = io.StringIO()
        with contextlib.redirect_stdout(capturedStdout):
            with self.assertRaises(_RunAborted):
                EvenOddSorterProbeOperator.runMain(
                    ["--sidecar-uri", "unix:///nonexistent/sidecar.sock"],
                    jsonLogs=jsonLogs,
                )
            operator_module.LOG.info(message)
        return [
            json.loads(line)
            for line in capturedStdout.getvalue().splitlines()
            if line.strip()
        ]

    def _findEmittedRecord(self, records: list[dict], *, message: str) -> dict:
        matching = [record for record in records if record.get("message") == message]
        self.assertEqual(
            len(matching),
            1,
            f"exactly one stdout record must carry {message!r}; got {records!r}",
        )
        return matching[0]

    def test_runMainWritesFrameworkRecordsAsJsonOnStdout(self) -> None:
        # The premise of collecting operator logs at all: a plain-text line
        # reaches the log agent as an opaque payload searchable only by
        # substring, so the fields have to be on the line itself.
        records = self._runProbeCapturingStdout()

        record = self._findEmittedRecord(
            records, message="Operator connected on initial attempt"
        )
        self.assertEqual(record["severity"], "INFO")
        self.assertEqual(record["logger"], _FRAMEWORK_LOGGER_NAME)
        self.assertIn("timestamp", record)

    def test_runMainStampsServiceNameDerivedFromTheOperatorClass(self) -> None:
        records = self._runProbeCapturingStdout()

        record = self._findEmittedRecord(
            records, message="Operator connected on initial attempt"
        )
        self.assertEqual(
            record["service.name"],
            "lumeflow-operator.EvenOddSorterProbeOperator",
            "service.name must name the operator, and must say it is an operator: "
            "a bare class name collides with unrelated services in one log sink",
        )

    def test_runMainStampsServiceInstanceIdThatSeparatesReplicas(self) -> None:
        records = self._runProbeCapturingStdout()

        record = self._findEmittedRecord(
            records, message="Operator connected on initial attempt"
        )
        instanceParts = record["service.instance.id"].split(":")
        self.assertEqual(len(instanceParts), 3, record["service.instance.id"])
        self.assertEqual(instanceParts[0], "lumeflow-operator.EvenOddSorterProbeOperator")
        # The hostname, not the pid, is what tells two replicas apart: an
        # operator is pid 1 in its own Pod, so a `<service>:<pid>` id in the
        # shape the platform services use would name every replica identically.
        self.assertEqual(instanceParts[1], socket.gethostname().strip())
        self.assertEqual(instanceParts[2], str(os.getpid()))

    def test_runMainHonoursServiceNameFromEnvironment(self) -> None:
        self.assertEqual(
            lumesof_logging.LUMESOF_OTEL_SERVICE_NAME_ENV,
            _SERVICE_NAME_ENV,
            "the override must be the variable the sidecar half of the Pod already "
            "reads for the same field, not a second name for it",
        )
        with mock.patch.dict(
            os.environ, {_SERVICE_NAME_ENV: "lumeflow-operator.even-odd-sorter"}
        ):
            records = self._runProbeCapturingStdout()

        record = self._findEmittedRecord(
            records, message="Operator connected on initial attempt"
        )
        self.assertEqual(record["service.name"], "lumeflow-operator.even-odd-sorter")
        self.assertTrue(
            record["service.instance.id"].startswith(
                "lumeflow-operator.even-odd-sorter:"
            ),
            record["service.instance.id"],
        )

    def test_runMainWithJsonLogsFalseKeepsPlainTextOnStderr(self) -> None:
        capturedStdout = io.StringIO()
        capturedStderr = io.StringIO()
        with contextlib.redirect_stdout(capturedStdout), contextlib.redirect_stderr(
            capturedStderr
        ):
            with self.assertRaises(_RunAborted):
                EvenOddSorterProbeOperator.runMain(
                    ["--sidecar-uri", "unix:///nonexistent/sidecar.sock"],
                    jsonLogs=False,
                )
            operator_module.LOG.info("Operator connected on initial attempt")

        self.assertEqual(
            capturedStdout.getvalue(),
            "",
            "jsonLogs=False must leave stdout untouched",
        )
        stderrText = capturedStderr.getvalue()
        self.assertIn("INFO", stderrText)
        self.assertIn("Operator connected on initial attempt", stderrText)
        self.assertNotIn(
            "service.name",
            stderrText,
            "the plain-text format has nowhere to put the identity fields",
        )

    def test_runMainKeepsAHandlerTheOperatorInstalledItself(self) -> None:
        # An operator author who called logging.basicConfig in their own main()
        # already owns the root logger.  runMain adds the JSON destination
        # beside that handler rather than replacing it, so every record is
        # emitted twice in two shapes, and says so in a warning.
        capturedStdout = io.StringIO()
        capturedStderr = io.StringIO()
        rootLogger = logging.getLogger()
        with contextlib.redirect_stdout(capturedStdout), contextlib.redirect_stderr(
            capturedStderr
        ):
            logging.basicConfig(format="operator-own %(levelname)s %(message)s")
            operatorOwnHandlers = list(rootLogger.handlers)
            self.assertEqual(
                len(operatorOwnHandlers),
                1,
                "precondition: basicConfig must install exactly one handler",
            )
            with self.assertRaises(_RunAborted):
                EvenOddSorterProbeOperator.runMain(
                    ["--sidecar-uri", "unix:///nonexistent/sidecar.sock"]
                )
            operator_module.LOG.info("Operator connected on initial attempt")

        self.assertIn(
            operatorOwnHandlers[0],
            rootLogger.handlers,
            "runMain must not detach a handler the operator installed itself",
        )
        self.assertEqual(len(rootLogger.handlers), 2)
        stderrText = capturedStderr.getvalue()
        self.assertIn(
            "operator-own INFO Operator connected on initial attempt", stderrText
        )
        self.assertIn(
            "Structured stdout logging installed alongside pre-existing root log handlers",
            stderrText,
            "the duplication must be named, not left for the author to discover",
        )
        jsonMessages = [
            json.loads(line)["message"]
            for line in capturedStdout.getvalue().splitlines()
            if line.strip()
        ]
        self.assertIn("Operator connected on initial attempt", jsonMessages)

    def test_constructingOperatorDirectlyLeavesRootLoggerAlone(self) -> None:
        # The library-use path: an operator constructed and driven directly,
        # without runMain, must not reconfigure the root logger of whatever
        # process imported it.  This is the third claim in runMain's docstring,
        # and it is what keeps the configuration in the entrypoint helper
        # rather than in __init__ or at module import.
        rootLogger = logging.getLogger()
        self.assertEqual(rootLogger.handlers, [], "precondition: root must start unconfigured")
        self.assertEqual(rootLogger.level, logging.WARNING)

        operator = _AbortingOperator()
        self.assertIsInstance(operator, Operator)

        self.assertEqual(
            rootLogger.handlers,
            [],
            "constructing an Operator must not attach a handler to the root logger; "
            "logging configuration belongs to runMain, not to __init__",
        )
        self.assertEqual(
            rootLogger.level,
            logging.WARNING,
            "constructing an Operator must not change the root logger's level",
        )

    def test_runMainConfiguresRootLoggerAtInfoSecondCopy(self) -> None:
        # A deliberate duplicate of the first test.  Whichever of the two runs
        # second starts from a root logger that the other already configured,
        # so this copy fails if setUp/tearDown isolation is broken.
        rootLogger = logging.getLogger()
        self.assertEqual(rootLogger.handlers, [], "precondition: root must start unconfigured")

        self._runMainExpectingAbort()

        self.assertEqual(rootLogger.level, logging.INFO)
        self.assertTrue(rootLogger.handlers)


if __name__ == "__main__":
    unittest.main()
