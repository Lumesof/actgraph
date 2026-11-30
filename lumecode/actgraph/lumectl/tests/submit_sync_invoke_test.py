"""`lumectl requests submit-sync` (synchronous mode) against the real gateway and a real synchronous job.

The fixtures are the gateway's own sync integration suite
(`SyncInvokeThroughTheGatewayTest` in `cluster_api/tests/test_sync_integration.py`),
as `//lumesof:actgraph_sdk_invoke_test` uses them: one synchronous even-odd job
under `StandaloneGraphTestDriver` -- the flow schema's in-memory PostgreSQL, a
real Flow Server, a real braft substrate, a real sidecar per operator and the
two real operator classes in this process -- and the gateway's own app under
uvicorn on a UDS. Only the operator containers are replaced
(`InProcessOperatorDockerApi`).

lumectl runs as a user runs it: `runCli` with a command line and
`--cluster-api-url unix://<the gateway's socket>`, in a worker thread because
it owns its own event loop.

`load_tests` keeps the inherited suite out of this target.
"""

from __future__ import annotations

import asyncio
import base64
import io
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout

import lumesof.actgraph

from lumecode.actgraph.lumectl.core.cli_root import runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode
from lumecode.actgraph.lumectl.requests import submit_sync
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests
from lumecode.actgraph.runtime.v1.cluster_api.tests import (
    test_sync_integration as sync_integration,
)
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import (
    RecordedBodies,
)
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2

_NUMBER_TYPE_URL = f"type.googleapis.com/{even_odd_operator_pb2.NumberMessage.DESCRIPTOR.full_name}"
_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
_INVOKE_ROUTE = "/v1/apps/{app_id}:invoke"
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")
#: lumectl as a user's shell runs it: its own process, `lumectl_main.main`.
_LUMECTL_PROCESS = (
    "import sys\n"
    "from lumecode.actgraph.lumectl.lumectl_main import main\n"
    "sys.exit(main(sys.argv[1:]))\n"
)


def setUpModule() -> None:
    sync_integration.setUpModule()


def tearDownModule() -> None:
    sync_integration.tearDownModule()


class LumectlSubmitSyncInvokeTest(sync_integration.SyncInvokeThroughTheGatewayTest):
    async def _async_lumectl(self, socketPath: str, *argv: str) -> tuple[int, dict]:
        commandLine = ["--output", "json", "--cluster-api-url", f"unix://{socketPath}", *argv]

        def _run() -> tuple[int, str]:
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                exitCode = runCli(commandLine)
            return exitCode, stdout.getvalue()

        exitCode, output = await asyncio.to_thread(_run)
        logging.info("lumectl %s -> %s %s", " ".join(argv), exitCode, output.strip())
        return exitCode, json.loads(output.strip().splitlines()[-1])

    def _invokeRecords(self) -> list[logging.LogRecord]:
        return [
            r
            for r in self.logs.records
            if r.name == _ACCESS_LOGGER and getattr(r, "route", None) == _INVOKE_ROUTE
        ]

    async def test_submitSyncInvokesTheAppsJobByAppIdAndPrintsTheReply(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())
            # A NumberMessage's serialized bytes, which are valid UTF-8 for a
            # small number: `--payload` is sent as its UTF-8 bytes.
            payload = even_odd_operator_pb2.NumberMessage(number=7).SerializeToString()

            exitCode, answered = await self._async_lumectl(
                gateway.socketPath,
                "requests",
                "submit-sync",
                "--app-id",
                run.appId,
                "--payload",
                payload.decode("utf-8"),
                "--payload-type-url",
                _NUMBER_TYPE_URL,
                "--timeout",
                "20",
            )

            self.assertEqual(exitCode, int(ExitCode.success), answered)
            data = answered["data"]
            self.assertEqual((data["appId"], data["mode"]), (run.appId, "sync"))
            self.assertEqual(data["responseEncoding"], "utf-8")
            verdict = even_odd_operator_pb2.VerdictMessage.FromString(
                data["response"].encode("utf-8")
            )
            self.assertEqual((verdict.number, verdict.verdict), (7, "pass"))
            self.assertIn(data["response"], answered["message"])
            self.assertEqual(run.gates.seen, [7])
            # One request through the gateway's invoke route.
            self.assertEqual(len(self._invokeRecords()), 1)

            # The mode must match the job's type: an inject into this
            # synchronous job is the gateway's precondition refusal.
            exitCode, refused = await self._async_lumectl(
                gateway.socketPath,
                "requests",
                "submit-sync",
                "--async-mode",
                "--app-id",
                run.appId,
                "--payload",
                payload.decode("utf-8"),
                "--payload-type-url",
                _NUMBER_TYPE_URL,
            )
            self.assertEqual(exitCode, int(ExitCode.rpcError), refused)
            self.assertEqual(refused["error"]["details"]["code"], "FAILED_PRECONDITION")
            self.assertEqual(run.gates.seen, [7])

        await self._async_runScenario(async_scenario)


    async def test_submitSyncSendsItsIdempotencyKeySoARepeatDoesNotRunAgain(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())
            payload = even_odd_operator_pb2.NumberMessage(number=13).SerializeToString()

            def submitSync(*extra: str) -> tuple[str, ...]:
                return (
                    "requests",
                    "submit-sync",
                    *extra,
                    "--app-id",
                    run.appId,
                    "--payload",
                    payload.decode("utf-8"),
                    "--payload-type-url",
                    _NUMBER_TYPE_URL,
                    "--timeout",
                    "20",
                )

            # Keys the cluster API would refuse are refused before any request,
            # in both modes.
            for key, expected in (
                ("", "--idempotency-key must be 1 to 256 bytes of UTF-8; it is 0."),
                ("k" * 257, "--idempotency-key must be 1 to 256 bytes of UTF-8; it is 257."),
                ("\udcff", "--idempotency-key must be valid UTF-8."),
            ):
                for mode in ((), ("--async-mode",)):
                    with self.subTest(key=len(key), mode=mode):
                        exitCode, refused = await self._async_lumectl(
                            gateway.socketPath, *submitSync(*mode, "--idempotency-key", key)
                        )
                        self.assertEqual(exitCode, int(ExitCode.validationError), refused)
                        self.assertEqual(refused["error"]["code"], "validation.error")
                        self.assertEqual(refused["error"]["message"], expected)
            self.assertEqual(self._invokeRecords(), [])
            self.assertEqual(run.gates.seen, [])

            exitCode, answered = await self._async_lumectl(
                gateway.socketPath, *submitSync("--idempotency-key", "order-13")
            )
            self.assertEqual(exitCode, int(ExitCode.success), answered)
            self.assertEqual(answered["data"]["idempotencyKey"], "order-13")
            verdict = even_odd_operator_pb2.VerdictMessage.FromString(
                answered["data"]["response"].encode("utf-8")
            )
            self.assertEqual((verdict.number, verdict.verdict), (13, "pass"))

            # The same command again, inside the first call's window: the
            # gateway replays the first call's reply, and nothing runs again.
            exitCode, repeated = await self._async_lumectl(
                gateway.socketPath, *submitSync("--idempotency-key", "order-13")
            )
            self.assertEqual(exitCode, int(ExitCode.success), repeated)
            self.assertEqual(repeated["data"]["response"], answered["data"]["response"])
            self.assertEqual(run.gates.seen, [13])
            self.assertEqual(len(self._invokeRecords()), 2)

            # Without the key the same command runs again.
            exitCode, unkeyed = await self._async_lumectl(gateway.socketPath, *submitSync())
            self.assertEqual(exitCode, int(ExitCode.success), unkeyed)
            self.assertNotIn("idempotencyKey", unkeyed["data"])
            self.assertEqual(run.gates.seen, [13, 13])

        await self._async_runScenario(async_scenario)

    async def test_submitSyncWithAKeySendsOneAbsoluteDeadlineFromItsTimeout(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())
            recorded = RecordedBodies(gateway)
            payload = even_odd_operator_pb2.NumberMessage(number=9).SerializeToString()

            def submitSync(*extra: str) -> tuple[str, ...]:
                return (
                    "requests",
                    "submit-sync",
                    *extra,
                    "--app-id",
                    run.appId,
                    "--payload",
                    payload.decode("utf-8"),
                    "--payload-type-url",
                    _NUMBER_TYPE_URL,
                    "--timeout",
                    "20",
                )

            # With a key: one absolute deadline, the SDK's, fixed when the
            # call is made as `--ready-wait-timeout` plus `--timeout`; it is
            # also the key's replay window.
            before = int(time.time() * 1000)
            exitCode, answered = await self._async_lumectl(
                gateway.socketPath,
                *submitSync("--ready-wait-timeout", "10", "--idempotency-key", "order-9"),
            )
            after = int(time.time() * 1000)
            self.assertEqual(exitCode, int(ExitCode.success), answered)
            ((path, keyed),) = recorded.bodies
            self.assertEqual(path, f"/v1/apps/{run.appId}:invoke")
            self.assertEqual(keyed["idempotency_key"], "order-9")
            # Only the time left to it travels, never the deadline itself
            # (boundary design §9).
            self.assertNotIn("deadline_unix_ms", keyed)
            self.assertLessEqual(keyed["timeout_ms"], 10_000 + 20_000)
            self.assertGreaterEqual(keyed["timeout_ms"], 10_000 + 20_000 - (after - before))

            # Without one: only the relative timeout, as before.
            recorded.bodies.clear()
            exitCode, unkeyed = await self._async_lumectl(gateway.socketPath, *submitSync())
            self.assertEqual(exitCode, int(ExitCode.success), unkeyed)
            ((_, sent),) = recorded.bodies
            self.assertNotIn("deadline_unix_ms", sent)
            self.assertEqual(sent["timeout_ms"], 20_000)
            self.assertEqual(run.gates.seen, [9, 9])

        await self._async_runScenario(async_scenario)

class _ClientConstructions:
    """Every `lumesof.actgraph.Client` lumectl builds while installed: the real class, counted.

    `core/cluster_api_client.py` imports `Client` from `lumesof.actgraph`
    when it runs a command, so the subclass installed there is the one it
    builds.
    """

    def __init__(self) -> None:
        self.baseUrls: list[str] = []
        original = lumesof.actgraph.Client
        constructions = self

        class _CountedClient(original):  # type: ignore[misc, valid-type]
            def __init__(self, baseUrl, *args, **kwargs) -> None:
                constructions.baseUrls.append(baseUrl)
                super().__init__(baseUrl, *args, **kwargs)

        self._original = original
        self._counted = _CountedClient

    def __enter__(self) -> "_ClientConstructions":
        lumesof.actgraph.Client = self._counted
        return self

    def __exit__(self, *excInfo) -> None:
        lumesof.actgraph.Client = self._original


class _CallsThatRaise:
    """While installed, the SDK's `SyncJobClient` raises `RuntimeError` for the given numbers.

    The real class, subclassed: `requests/submit_sync.py` imports
    `SyncJobClient` from `lumesof.actgraph` at each call, so the subclass is
    the one it uses. A raising number sends nothing; every other is the real
    call. It stands for an SDK defect -- an exception lumectl maps to no
    command error -- which nothing in the gateway can make the SDK raise.
    """

    def __init__(self, *numbers: int) -> None:
        original = lumesof.actgraph.SyncJobClient

        class _RaisingSyncJobClient(original):  # type: ignore[misc, valid-type]
            async def async_call(self, *, payload: bytes, **kwargs):  # type: ignore[no-untyped-def]
                number = even_odd_operator_pb2.NumberMessage.FromString(payload).number
                if number in numbers:
                    raise RuntimeError(f"no reply for {number}")
                return await super().async_call(payload=payload, **kwargs)

        self._original = original
        self._raising = _RaisingSyncJobClient

    def __enter__(self) -> "_CallsThatRaise":
        lumesof.actgraph.SyncJobClient = self._raising
        return self

    def __exit__(self, *excInfo) -> None:
        lumesof.actgraph.SyncJobClient = self._original


class _ObservedCalls:
    """While installed, the SDK's `SyncJobClient` is a real subclass that watches each call.

    `requests/submit_sync.py` imports `SyncJobClient` from `lumesof.actgraph`
    at each call, so the subclass is the one it uses. Every call is the real
    call; before sending, it samples the live asyncio tasks of lumectl's own
    event loop and the live parsed requests, and a number in `hold` waits
    until `release`. The hold is in lumectl, before the request is sent, not
    at the job: the job's sorter takes one message at a time, so a number
    held there would hold every later one with it.
    """

    def __init__(self, *, hold: tuple[int, ...] = ()) -> None:
        self._released = {number: threading.Event() for number in hold}
        self.entered = {number: threading.Event() for number in hold}
        #: `len(asyncio.all_tasks())` on lumectl's loop as each call starts.
        self.liveTasks: list[int] = []
        #: Requests parsed and not yet finished, as each call starts.
        self.liveRequests: list[int] = []
        self.finished = 0
        self._parsed = 0
        original = lumesof.actgraph.SyncJobClient
        originalParse = submit_sync._parsePayloadsLine
        observed = self

        class _ObservedSyncJobClient(original):  # type: ignore[misc, valid-type]
            async def async_call(self, *, payload: bytes, **kwargs):  # type: ignore[no-untyped-def]
                number = even_odd_operator_pb2.NumberMessage.FromString(payload).number
                observed.liveTasks.append(len(asyncio.all_tasks()))
                observed.liveRequests.append(observed._parsed - observed.finished)
                try:
                    released = observed._released.get(number)
                    if released is not None:
                        observed.entered[number].set()
                        await asyncio.to_thread(released.wait, 120.0)
                    return await super().async_call(payload=payload, **kwargs)
                finally:
                    observed.finished += 1

        def countedParse(*args, **kwargs):  # type: ignore[no-untyped-def]
            request = originalParse(*args, **kwargs)
            if request is not None:
                observed._parsed += 1
            return request

        self._original = original
        self._observed = _ObservedSyncJobClient
        self._originalParse = originalParse
        self._countedParse = countedParse

    def release(self, *numbers: int) -> None:
        for number in numbers:
            self._released[number].set()

    def __enter__(self) -> "_ObservedCalls":
        lumesof.actgraph.SyncJobClient = self._observed
        # The real parser, called through: it counts the requests parsed.
        submit_sync._parsePayloadsLine = self._countedParse
        return self

    def __exit__(self, *excInfo) -> None:
        self.release(*self._released)
        lumesof.actgraph.SyncJobClient = self._original
        submit_sync._parsePayloadsLine = self._originalParse


def _payloadLine(number: int, **extra: str) -> str:
    payload = even_odd_operator_pb2.NumberMessage(number=number).SerializeToString()
    return json.dumps({"payload_base64": base64.b64encode(payload).decode("ascii"), **extra})


def _verdictFromBase64(encoded: str) -> tuple[int, str]:
    verdict = even_odd_operator_pb2.VerdictMessage.FromString(base64.b64decode(encoded))
    return verdict.number, verdict.verdict


def _recordsIn(path: str) -> list[dict]:
    """The output file's records, in the order written; none when it does not exist."""
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as handle:
        return [json.loads(line) for line in handle.read().splitlines()]


def _recordsOnStdout(out: str) -> list[dict]:
    """lumectl's records on stdout: the redirect also holds the in-process substrate's log lines."""
    records = []
    for line in out.splitlines():
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict) and "latency_ms" in parsed:
            records.append(parsed)
    return records


class LumectlSubmitSyncPayloadsFileTest(LumectlSubmitSyncInvokeTest):
    """`requests submit-sync --payloads-file`: many calls from one process, through one `Client`."""

    def _scratchDir(self) -> str:
        directory = tempfile.mkdtemp(prefix="payloads-", dir=os.environ.get("TEST_TMPDIR"))
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        return directory

    def _payloadsFile(self, *lines: str) -> str:
        path = os.path.join(self._scratchDir(), "payloads.jsonl")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")
        return path

    def _outputPath(self) -> str:
        return os.path.join(self._scratchDir(), "out.jsonl")

    async def _async_lumectlRaw(
        self, socketPath: str, *argv: str, output: str = "text", stdin=None
    ) -> tuple[int, str, str]:
        """lumectl's exit code, stdout and stderr; stderr is not a terminal here.

        `stdin`, when given, is what lumectl reads from its standard input:
        text (as its UTF-8 bytes) or a stream with a `buffer`, such as a
        pipe's read end.

        The redirect is process-wide, so stdout also holds what the in-process
        substrate's log collector prints: `_lumectlJson` and
        `_recordsOnStdout` pick lumectl's own output out of it.
        """
        commandLine = ["--output", output, "--cluster-api-url", f"unix://{socketPath}", *argv]
        if isinstance(stdin, str):
            stdin = io.TextIOWrapper(io.BytesIO(stdin.encode("utf-8")), encoding="utf-8")

        def _run() -> tuple[int, str, str]:
            stdout, stderr = io.StringIO(), io.StringIO()
            previousStdin = sys.stdin
            if stdin is not None:
                sys.stdin = stdin
            try:
                with redirect_stdout(stdout), redirect_stderr(stderr):
                    exitCode = runCli(commandLine)
            finally:
                sys.stdin = previousStdin
            return exitCode, stdout.getvalue(), stderr.getvalue()

        exitCode, out, err = await asyncio.to_thread(_run)
        logging.info("lumectl %s -> %s\n%s%s", " ".join(argv), exitCode, out, err)
        return exitCode, out, err

    @staticmethod
    def _lumectlJson(out: str) -> dict:
        """lumectl's one JSON document: its last line."""
        return json.loads(out.strip().splitlines()[-1])

    @staticmethod
    def _batchError(err: str) -> dict:
        """A batch's command error, under `--output json`: on stderr, its last JSON line."""
        for line in reversed(err.splitlines()):
            try:
                parsed = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict) and "error" in parsed:
                return parsed["error"]
        raise AssertionError(f"no error document on stderr: {err!r}")

    async def _async_lumectlProcess(
        self,
        socketPath: str,
        *argv: str,
        output: str,
        stdinBytes: bytes | None = None,
        stdout: int | None = None,
    ) -> tuple[int, bytes, str]:
        """lumectl in its own process: exit code, stdout (when piped here) and stderr.

        Its stdout is only lumectl's, unlike the in-process runs' capture,
        which also holds the substrate's log lines. `stdout`, when given, is
        a pipe's write end the child writes to; it is closed here once the
        child holds its copy.
        """
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            _LUMECTL_PROCESS,
            "--output",
            output,
            "--cluster-api-url",
            f"unix://{socketPath}",
            *argv,
            stdin=asyncio.subprocess.PIPE if stdinBytes is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE if stdout is None else stdout,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        if stdout is not None:
            # The child holds its own copy; the reader alone holds the read end.
            os.close(stdout)
        out, err = await asyncio.wait_for(child.communicate(stdinBytes), timeout=300)
        errText = _ANSI_ESCAPE.sub("", err.decode("utf-8"))
        logging.info("lumectl process %s -> %s\n%s%s", " ".join(argv), child.returncode, out, errText)
        return child.returncode, out or b"", errText

    def _fileCommand(self, appId: str, path: str, *extra: str) -> tuple[str, ...]:
        return (
            "requests",
            "submit-sync",
            "--app-id",
            appId,
            "--payloads-file",
            path,
            "--payload-type-url",
            _NUMBER_TYPE_URL,
            "--timeout",
            "60",
            *extra,
        )

    async def test_payloadsFileRecordsEveryLineThroughOneClient(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())

            # A malformed last line is refused before any line is sent: the
            # whole file is validated first. The output is not created.
            malformed = self._payloadsFile(
                _payloadLine(21), _payloadLine(22), _payloadLine(23),
                '{"payload_base64": "not base64!"}',
            )
            outputPath = self._outputPath()
            exitCode, out, err = await self._async_lumectlRaw(
                gateway.socketPath,
                *self._fileCommand(run.appId, malformed, "--output-file", outputPath),
                output="json",
            )
            self.assertEqual(exitCode, int(ExitCode.validationError), err)
            refused = self._batchError(err)
            self.assertEqual(refused["code"], "validation.error")
            self.assertEqual(
                refused["message"],
                "--payloads-file line 4: payload_base64 is not standard base64.",
            )
            self.assertEqual(refused["details"], {"line": 4})
            self.assertFalse(os.path.exists(outputPath))
            self.assertEqual(self._invokeRecords(), [])
            self.assertEqual(run.gates.seen, [])

            # Five requests; a blank line is skipped and still counted, so the
            # lines are the file's own numbers.
            numbers = [31, 32, 33, 34, 35]
            path = self._payloadsFile(
                _payloadLine(31), _payloadLine(32), "", _payloadLine(33), _payloadLine(34),
                _payloadLine(35),
            )
            with _ClientConstructions() as constructions:
                exitCode, out, err = await self._async_lumectlRaw(
                    gateway.socketPath,
                    *self._fileCommand(
                        run.appId, path, "--parallelism", "1", "--output-file", outputPath
                    ),
                )
            self.assertEqual(exitCode, int(ExitCode.success), out)
            # Off a terminal, only the counts on stderr.
            self.assertEqual(err.splitlines(), ["sent=5 errors=0"], err)
            records = _recordsIn(outputPath)
            self.assertEqual([r["line"] for r in records], [1, 2, 4, 5, 6])
            for record, number in zip(records, numbers):
                self.assertEqual(set(record), {"line", "latency_ms", "reply_base64"})
                self.assertIsInstance(record["latency_ms"], int)
                self.assertGreaterEqual(record["latency_ms"], 0)
                self.assertEqual(_verdictFromBase64(record["reply_base64"]), (number, "pass"))
            # One at a time, in the file's order, all through one Client.
            self.assertEqual(run.gates.seen, numbers)
            self.assertEqual(len(self._invokeRecords()), 5)
            self.assertEqual(constructions.baseUrls, ["http://localhost"])

        await self._async_runScenario(async_scenario)

    async def test_payloadsFileKeepsAtMostParallelismCallsInFlight(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            # The gateway refuses a fourth concurrent call for the job (429,
            # RESOURCE_EXHAUSTED): more than three in flight fails a line.
            gateway = await run.async_startGateway(
                sync_integration._CountingSessionFactory(), max_inflight_invokes_per_job=3
            )
            adapter = gateway.app.state.sync_adapter
            numbers = [41, 42, 43, 44, 45, 46]
            path = self._payloadsFile(*(_payloadLine(number) for number in numbers))
            outputPath = self._outputPath()
            # Every number is held at the sorter, which takes one message at a
            # time: no call is answered until three are in flight together.
            run.gates.hold(*numbers)
            sending = asyncio.create_task(
                self._async_lumectlRaw(
                    gateway.socketPath,
                    *self._fileCommand(
                        run.appId, path, "--parallelism", "3", "--output-file", outputPath
                    ),
                )
            )
            try:
                await self._async_waitFor(lambda: adapter.inFlight() == 3, timeoutSeconds=60.0)
            finally:
                run.gates.release(*numbers)
            exitCode, out, err = await sending

            self.assertEqual(exitCode, int(ExitCode.success), out)
            self.assertEqual(err.splitlines(), ["sent=6 errors=0"], err)
            records = sorted(_recordsIn(outputPath), key=lambda r: r["line"])
            self.assertEqual([r["line"] for r in records], [1, 2, 3, 4, 5, 6])
            for record, number in zip(records, numbers):
                self.assertNotIn("error", record)
                self.assertEqual(_verdictFromBase64(record["reply_base64"]), (number, "pass"))
            self.assertEqual(sorted(run.gates.seen), numbers)

        await self._async_runScenario(async_scenario)

    async def test_payloadsFileSendsEachLinesKeyAndRecordsIt(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())
            recorded = RecordedBodies(gateway)
            # Line 3's call runs, but its reply is too large to retain under a
            # key: that line's record is the rpc error FAILED_PRECONDITION.
            run.gates.largeReplies.add(53)
            numbers = [51, 52, 53, 54]
            path = self._payloadsFile(*(_payloadLine(number) for number in numbers))
            outputPath = self._outputPath()

            exitCode, out, err = await self._async_lumectlRaw(
                gateway.socketPath,
                *self._fileCommand(
                    run.appId, path, "--parallelism", "2", "--idempotency-key-prefix", "k",
                    "--output-file", outputPath,
                ),
                output="json",
            )

            self.assertEqual(exitCode, int(ExitCode.success), out)
            self.assertEqual(err.splitlines(), ["sent=4 errors=1"], err)
            records = sorted(_recordsIn(outputPath), key=lambda r: r["line"])
            self.assertEqual([r["line"] for r in records], [1, 2, 3, 4])
            self.assertEqual([r["idempotency_key"] for r in records], ["k-1", "k-2", "k-3", "k-4"])
            for record, number in zip(records, numbers):
                if number == 53:
                    self.assertEqual(set(record), {"line", "latency_ms", "idempotency_key", "error"})
                    error = record["error"]
                    self.assertEqual(error["code"], "rpc.error")
                    self.assertFalse(error["retryable"])
                    self.assertEqual(error["details"]["code"], "FAILED_PRECONDITION")
                    self.assertIn("too large to retain", error["message"])
                else:
                    self.assertEqual(
                        set(record), {"line", "latency_ms", "idempotency_key", "reply_base64"}
                    )
                    self.assertEqual(_verdictFromBase64(record["reply_base64"]), (number, "pass"))
            # Each line's key, PREFIX-<line>, on the wire.
            self.assertEqual(
                sorted(body["idempotency_key"] for _, body in recorded.bodies),
                ["k-1", "k-2", "k-3", "k-4"],
            )
            self.assertEqual(sorted(run.gates.seen), numbers)

        await self._async_runScenario(async_scenario)

    async def test_failedLinesAreTheirRecordsAndTheBatchExitsZero(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())

            # A blank type URL on line 2, the SDK's rule, is refused before
            # line 1 is sent; the output is not created.
            blank = self._payloadsFile(
                _payloadLine(60), _payloadLine(60, payload_type_url="   ")
            )
            outputPath = self._outputPath()
            exitCode, out, err = await self._async_lumectlRaw(
                gateway.socketPath,
                *self._fileCommand(run.appId, blank, "--output-file", outputPath),
                output="json",
            )
            self.assertEqual(exitCode, int(ExitCode.validationError), err)
            self.assertEqual(
                self._batchError(err)["message"],
                "--payloads-file line 2: payload_type_url must be a non-empty string.",
            )
            self.assertFalse(os.path.exists(outputPath))
            self.assertEqual(self._invokeRecords(), [])
            self.assertEqual(run.gates.seen, [])

            # Line 2's call is refused, too large to retain under its key;
            # line 4's raises what lumectl maps to no command error. Each is
            # its line's record; every request was sent and recorded, so the
            # command exits 0.
            run.gates.largeReplies.add(62)
            numbers = [61, 62, 63, 64]
            path = self._payloadsFile(*(_payloadLine(number) for number in numbers))

            def checkRecords(records: list[dict]) -> None:
                self.assertEqual(len(records), 4, records)
                records = sorted(records, key=lambda r: r["line"])
                self.assertEqual([r["line"] for r in records], [1, 2, 3, 4])
                for index, number in ((0, 61), (2, 63)):
                    self.assertNotIn("error", records[index])
                    self.assertEqual(
                        _verdictFromBase64(records[index]["reply_base64"]), (number, "pass")
                    )
                self.assertEqual(records[1]["error"]["code"], "rpc.error")
                self.assertIn("too large to retain", records[1]["error"]["message"])
                self.assertNotIn("reply_base64", records[1])
                self.assertEqual(
                    records[3]["error"],
                    {
                        "code": "internal.error",
                        "message": "RuntimeError: no reply for 64",
                        "retryable": False,
                        "details": {"retryable": False},
                    },
                )

            with _CallsThatRaise(64):
                exitCode, out, err = await self._async_lumectlRaw(
                    gateway.socketPath,
                    *self._fileCommand(
                        run.appId, path, "--parallelism", "2", "--idempotency-key-prefix", "t",
                        "--output-file", outputPath,
                    ),
                )
            self.assertEqual(exitCode, int(ExitCode.success), out)
            self.assertEqual(err.splitlines()[-1], "sent=4 errors=2", err)
            checkRecords(_recordsIn(outputPath))
            # Line 4 sent nothing; the others reached the job.
            self.assertEqual(sorted(run.gates.seen), [61, 62, 63])
            self.assertEqual(len(self._invokeRecords()), 3)

            # The same on stdout (`--output-file -`), still JSON Lines under
            # `--output json`.
            with _CallsThatRaise(64):
                exitCode, out, err = await self._async_lumectlRaw(
                    gateway.socketPath,
                    *self._fileCommand(
                        run.appId, path, "--idempotency-key-prefix", "j", "--output-file", "-"
                    ),
                    output="json",
                )
            self.assertEqual(exitCode, int(ExitCode.success), out)
            self.assertEqual(err.splitlines()[-1], "sent=4 errors=2", err)
            checkRecords(_recordsOnStdout(out))

        await self._async_runScenario(async_scenario)

    async def test_payloadsFileDashReadsTheLinesFromStdin(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())
            outputPath = self._outputPath()
            exitCode, out, err = await self._async_lumectlRaw(
                gateway.socketPath,
                *self._fileCommand(run.appId, "-", "--output-file", outputPath),
                stdin=f"{_payloadLine(71)}\n{_payloadLine(72)}\n",
            )
            self.assertEqual(exitCode, int(ExitCode.success), out)
            self.assertEqual(err.splitlines(), ["sent=2 errors=0"], err)
            records = _recordsIn(outputPath)
            self.assertEqual([r["line"] for r in records], [1, 2])
            self.assertEqual(
                [_verdictFromBase64(r["reply_base64"]) for r in records], [(71, "pass"), (72, "pass")]
            )
            self.assertEqual(run.gates.seen, [71, 72])

            # A line that is not UTF-8 is refused at its line; a bare "\r" is
            # not a line break, so line 1 below is one line that is not JSON.
            good = _payloadLine(73).encode("utf-8")
            for data, expected in (
                (b'{"payload_base64": "\xff\xfe"}\n', "--payloads-file line 1: not UTF-8: "),
                (good + b"\r" + good + b"\n", "--payloads-file line 1: not JSON: Extra data."),
            ):
                with self.subTest(expected=expected):
                    exitCode, out, err = await self._async_lumectlRaw(
                        gateway.socketPath,
                        *self._fileCommand(run.appId, "-", "--output-file", outputPath),
                        output="json",
                        stdin=io.TextIOWrapper(io.BytesIO(data), encoding="utf-8"),
                    )
                    self.assertEqual(exitCode, int(ExitCode.validationError), err)
                    error = self._batchError(err)
                    self.assertTrue(error["message"].startswith(expected), error["message"])
                    self.assertEqual(error["details"], {"line": 1})
                    self.assertEqual(_recordsIn(outputPath), [])
            self.assertEqual(run.gates.seen, [71, 72])

        await self._async_runScenario(async_scenario)

    async def test_stdinIsSentAsItArrivesAndStopsAtTheFirstMalformedLine(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())

            # A live producer on a real pipe: line 1 is sent and recorded
            # before line 2 exists.
            outputPath = self._outputPath()
            readFd, writeFd = os.pipe()
            stdin = os.fdopen(readFd, "r", encoding="utf-8")
            self.addCleanup(stdin.close)
            writerOpen = True
            sending = asyncio.create_task(
                self._async_lumectlRaw(
                    gateway.socketPath,
                    *self._fileCommand(
                        run.appId, "-", "--parallelism", "2", "--output-file", outputPath
                    ),
                    stdin=stdin,
                )
            )
            try:
                os.write(writeFd, (_payloadLine(81) + "\n").encode("utf-8"))
                await self._async_waitFor(
                    lambda: [r["line"] for r in _recordsIn(outputPath)] == [1],
                    timeoutSeconds=60.0,
                )
                os.write(writeFd, (_payloadLine(82) + "\n").encode("utf-8"))
                os.close(writeFd)
                writerOpen = False
                exitCode, out, err = await sending
            finally:
                if writerOpen:
                    os.close(writeFd)
                    await sending
            self.assertEqual(exitCode, int(ExitCode.success), out)
            self.assertEqual(err.splitlines(), ["sent=2 errors=0"], err)
            records = _recordsIn(outputPath)
            self.assertEqual([r["line"] for r in records], [1, 2])
            self.assertEqual(
                [_verdictFromBase64(r["reply_base64"]) for r in records], [(81, "pass"), (82, "pass")]
            )
            self.assertEqual(run.gates.seen, [81, 82])

            # A malformed line 3 of 5 with line 2 in flight: the reading stops
            # at line 3, line 2 finishes and is recorded, then exit 10.
            self.logs.records.clear()
            stdinText = "\n".join(
                [_payloadLine(91), _payloadLine(92), "[3]", _payloadLine(94), _payloadLine(95)]
            ) + "\n"
            with _ObservedCalls(hold=(92,)) as observed:
                sending = asyncio.create_task(
                    self._async_lumectlRaw(
                        gateway.socketPath,
                        *self._fileCommand(
                            run.appId, "-", "--parallelism", "2", "--output-file", outputPath
                        ),
                        output="json",
                        stdin=stdinText,
                    )
                )
                # Line 1 recorded while line 2 is held in flight: the worker
                # that wrote line 1 has already read line 3.
                await self._async_waitFor(
                    lambda: observed.entered[92].is_set()
                    and [r["line"] for r in _recordsIn(outputPath)] == [1],
                    timeoutSeconds=60.0,
                )
                observed.release(92)
                exitCode, out, err = await sending
            self.assertEqual(exitCode, int(ExitCode.validationError), err)
            error = self._batchError(err)
            self.assertEqual(
                error["message"], "--payloads-file line 3: must be a JSON object with payload_base64."
            )
            self.assertEqual(error["details"], {"line": 3})
            # The counts, then the error, both on stderr.
            self.assertEqual(err.splitlines()[-2], "sent=2 errors=0", err)
            records = _recordsIn(outputPath)
            self.assertEqual([r["line"] for r in records], [1, 2])
            self.assertEqual(_verdictFromBase64(records[1]["reply_base64"]), (92, "pass"))
            # Lines 4 and 5 were never sent.
            self.assertEqual(run.gates.seen, [81, 82, 91, 92])
            self.assertEqual(len(self._invokeRecords()), 2)

        await self._async_runScenario(async_scenario)

    async def test_aBatchsStdoutIsRecordsOnlyAndAClosedStdoutEndsItWithExit10(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())

            # stdin with a malformed line 3, records on stdout: under either
            # --output, stdout is JSON Lines of records only and the error is
            # on stderr after the counts.
            for output, first in (("text", 201), ("json", 211)):
                with self.subTest(output=output):
                    stdinBytes = (
                        "\n".join(
                            [_payloadLine(first), _payloadLine(first + 1), "[3]",
                             _payloadLine(first + 3)]
                        )
                        + "\n"
                    ).encode("utf-8")
                    exitCode, out, err = await self._async_lumectlProcess(
                        gateway.socketPath,
                        *self._fileCommand(
                            run.appId, "-", "--parallelism", "1", "--output-file", "-"
                        ),
                        output=output,
                        stdinBytes=stdinBytes,
                    )
                    self.assertEqual(exitCode, int(ExitCode.validationError), err)
                    records = [json.loads(line) for line in out.decode("utf-8").splitlines()]
                    self.assertEqual([r["line"] for r in records], [1, 2], out)
                    for record in records:
                        self.assertEqual(set(record), {"line", "latency_ms", "reply_base64"})
                    message = "--payloads-file line 3: must be a JSON object with payload_base64."
                    lines = err.splitlines()
                    self.assertIn("sent=2 errors=0", lines, err)
                    if output == "json":
                        self.assertEqual(self._batchError(err)["message"], message)
                    else:
                        self.assertIn(f"[validation.error] {message} details={{'line': 3}}", lines, err)
            self.assertEqual(run.gates.seen, [201, 202, 211, 212])

            # stdout piped into a reader that closes after the first record:
            # the next write fails, nothing more is taken, and the process
            # exits 10 naming its output, without the interpreter's
            # "Exception ignored" at shutdown (exit 120).
            path = self._payloadsFile(_payloadLine(221), _payloadLine(222), _payloadLine(223))
            readEnd, writeEnd = os.pipe()
            # Line 2 waits at the sorter until the reader has gone.
            run.gates.hold(222)
            running = asyncio.create_task(
                self._async_lumectlProcess(
                    gateway.socketPath,
                    *self._fileCommand(run.appId, path, "--parallelism", "1", "--output-file", "-"),
                    output="json",
                    stdout=writeEnd,
                )
            )

            def readOneLine() -> bytes:
                data = b""
                while not data.endswith(b"\n"):
                    chunk = os.read(readEnd, 1)
                    if not chunk:
                        break
                    data += chunk
                return data

            try:
                firstLine = await asyncio.wait_for(asyncio.to_thread(readOneLine), timeout=300)
            finally:
                os.close(readEnd)
                run.gates.release(222)
            exitCode, _, err = await running
            self.assertEqual(json.loads(firstLine)["line"], 1)
            self.assertEqual(exitCode, int(ExitCode.validationError), err)
            self.assertIn("--output-file - (stdout) cannot be written", self._batchError(err)["message"])
            self.assertEqual(self._batchError(err)["details"], {"path": "-"})
            self.assertIn("sent=1 errors=0", err.splitlines(), err)
            self.assertNotIn("Exception ignored", err)
            self.assertNotIn("Traceback", err)
            # Line 3 was never taken.
            self.assertEqual(run.gates.seen[4:], [221, 222])

        await self._async_runScenario(async_scenario)

    async def test_payloadsFileRunsParallelismWorkersAndWritesInCompletionOrder(self) -> None:
        async def async_scenario(run: sync_integration._Run) -> None:
            gateway = await run.async_startGateway(sync_integration._CountingSessionFactory())

            # 50 requests through 2 workers: lumectl's loop never holds more
            # than its main task and the 2 workers, and never more than 2
            # parsed requests, whatever the file's length.
            numbers = list(range(100, 150))
            path = self._payloadsFile(*(_payloadLine(number) for number in numbers))
            outputPath = self._outputPath()
            with _ObservedCalls() as observed:
                exitCode, out, err = await self._async_lumectlRaw(
                    gateway.socketPath,
                    *self._fileCommand(
                        run.appId, path, "--parallelism", "2", "--output-file", outputPath
                    ),
                )
            self.assertEqual(exitCode, int(ExitCode.success), out)
            self.assertEqual(err.splitlines(), ["sent=50 errors=0"], err)
            self.assertEqual(sorted(r["line"] for r in _recordsIn(outputPath)), list(range(1, 51)))
            self.assertEqual(len(observed.liveTasks), 50)
            # Off a terminal there is no progress turner: main task + 2 workers.
            self.assertLessEqual(max(observed.liveTasks), 1 + 2, observed.liveTasks)
            # Pass 1 parses all 50 and holds none; pass 2 parses as workers take.
            self.assertLessEqual(max(observed.liveRequests) - 50, 2, observed.liveRequests)

            # Line 1 held in lumectl until line 2's record is written: the
            # first record in the file is line 2's.
            path = self._payloadsFile(_payloadLine(151), _payloadLine(152))
            with _ObservedCalls(hold=(151,)) as observed:
                sending = asyncio.create_task(
                    self._async_lumectlRaw(
                        gateway.socketPath,
                        *self._fileCommand(
                            run.appId, path, "--parallelism", "2", "--output-file", outputPath
                        ),
                    )
                )
                try:
                    await self._async_waitFor(
                        lambda: [r["line"] for r in _recordsIn(outputPath)] == [2],
                        timeoutSeconds=60.0,
                    )
                finally:
                    observed.release(151)
                exitCode, out, err = await sending
            self.assertEqual(exitCode, int(ExitCode.success), out)
            self.assertEqual([r["line"] for r in _recordsIn(outputPath)], [2, 1])

        await self._async_runScenario(async_scenario)


def load_tests(loader, tests, pattern):
    """Each class's own tests, not those it inherits."""
    del tests, pattern
    suite = unittest.TestSuite()
    for testCase in (LumectlSubmitSyncInvokeTest, LumectlSubmitSyncPayloadsFileTest):
        for test in loader.loadTestsFromTestCase(testCase):
            if test._testMethodName in vars(testCase):
                suite.addTest(test)
    return suite


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
