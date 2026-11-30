"""lumectl's `jobs` commands and `requests submit-sync --async-mode` against the real cluster API gateway.

(`requests submit-sync`'s synchronous mode needs a running synchronous job, a
real substrate; it is `submit_sync_invoke_test`.)

Nothing between lumectl and Flow Server is stubbed. The fixtures are the
gateway's own inject integration suite (`InjectThroughTheGatewayTest` in
`cluster_api/tests/test_jobs_integration.py`), as the SDK's gateway test uses
them: the binary's own app under uvicorn on a UDS, a real `FlowServerService`
over the flow schema's in-memory PostgreSQL admitting each submission at a
real Security Controller, and the real OpNet Manager, behind which the
substrate is Flow Server's fake node holding connections as braft does.
Capability tokens are minted by the real minter under the harness's test
signing key and handed to lumectl as a `--capability-token-file`, as a
Capability Token Service token would be.

lumectl runs as a user runs it: `runCli` with a command line, the real parser,
profile resolution and SDK `Client`, told where the gateway is by
`--cluster-api-url unix://<the gateway's socket>` (or the environment). It runs
in a worker thread because it owns its own event loop (`asyncio.run`) and the
gateway serves on this test's loop.

`jobs logs` runs a fake `kubectl` put first on `PATH`: a script that prints a
fixed log snapshot and records the command line it was given.

What the real gateway cannot be made to do on demand -- a proxy's error page,
a 503 `UNAVAILABLE`, a start refused as not startable, a submit that is
received and never answered -- is served
by `_CannedClusterApi`, a raw HTTP server on its own Unix socket, which lumectl
reaches through the same SDK and `httpx` transport.

`load_tests` keeps the inherited suites out of this target.
"""

from __future__ import annotations

import asyncio
import contextlib
import base64
import io
import json
import logging
import os
import re
import shutil
import socket
import sys
import tempfile
import time
import unittest
import uuid
import warnings
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

import httpx
from google.protobuf import json_format
from lumesof.actgraph import Client

from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.profiles import CLUSTER_API_URL_ENV_VAR, resolveRuntimeConfig
from lumecode.actgraph.lumectl.core.verbosity import REQUEST_LOGGERS
from lumecode.actgraph.lumectl.jobs.shared import (
    START_FOLLOW_SECONDS,
    START_REQUEST_TIMEOUT_SECONDS,
    PollClock,
)
from lumecode.actgraph.lumectl.jobs.start import _async_startJob
from lumecode.actgraph.lumectl.jobs.submit import (
    PreparedSubmission,
    SubmitProgress,
    async_sendSubmission,
)
from lumecode.actgraph.lumectl.jobs.wait import _async_waitForJob
from lumecode.actgraph.lumectl.requests.submit_sync import (
    _async_fileRequests,
    _async_sendFileRequests,
    _async_streamLines,
    _FileProgress,
    _RecordWriter,
)
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests
from lumecode.actgraph.runtime.v1.cluster_api.errors import renderErrorEnvelope
from lumecode.actgraph.runtime.v1.cluster_api.tests.cluster_api_test_harness import (
    ORIGIN,
    RecordedBodies,
)
from lumecode.actgraph.runtime.v1.cluster_api.tests import (
    test_jobs_integration as jobs_integration,
)
from lumecode.actgraph.runtime.v1.flow_server import dag_pb2
from lumecode.actgraph.runtime.v1.flow_server.tests.security_controller_harness import (
    DEFAULT_OWNER,
)

_ACCESS_LOGGER = "lumecode.actgraph.runtime.v1.cluster_api.request_context"
#: The loggers whose INFO records `jobs submit` keeps off the terminal at the
#: default `--verbosity`: one line per HTTP request, and its own mint lines.
_QUIET_LOGGERS = (
    "httpx",
    "httpcore",
    "lumecode.iam.capability_token_service.api.client",
    "lumecode.actgraph.lumectl.jobs.capability_token",
)
_TYPE_URL = "type.googleapis.com/lumecode.test.Message"
#: The columns `jobs list` reports for a job, as the cluster API serves them.
_LIST_COLUMNS = {
    "jobId",
    "status",
    "owner",
    "appId",
    "jobType",
    "createdAt",
    "updatedAt",
}


def setUpModule() -> None:
    jobs_integration.setUpModule()


def tearDownModule() -> None:
    jobs_integration.tearDownModule()


def _httpResponse(status: int, reason: str, contentType: str, body: bytes) -> bytes:
    return (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: {contentType}\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii") + body



def _jsonResponse(body: dict, status: int = 200, reason: str = "OK") -> bytes:
    return _httpResponse(status, reason, "application/json", json.dumps(body).encode("utf-8"))


def _envelopeResponse(status: int, reason: str, code: str, message: str, *, retryable: bool) -> bytes:
    """An error answer in the gateway's own envelope."""
    return _jsonResponse(
        renderErrorEnvelope(
            code=code, message=message, request_id=f"req-{code.lower()}", retryable=retryable
        ),
        status,
        reason,
    )


def _statusResponse(jobId: str, status: str) -> bytes:
    """The gateway's answer to `GET /v1/jobs/{job_id}`."""
    return _jsonResponse({"job_id": jobId, "status": status, "message": ""})


def _submittedResponses(jobId: str, appId: str) -> list[bytes]:
    """The gateway's answers to a submit and the SDK's read of the job after it."""
    return [
        _jsonResponse({"job_id": jobId, "state": "SUBMITTED"}),
        _jsonResponse(
            {
                "jobs": [
                    {
                        "job_id": jobId,
                        "status": "SUBMITTED",
                        "owner": DEFAULT_OWNER,
                        "app_id": appId,
                        "job_type": "async",
                    }
                ]
            }
        ),
    ]

def _deadlineExceededStartResponse() -> bytes:
    """The gateway's answer to a start its bound ran out on while Flow Server acted on it."""
    return _envelopeResponse(
        504, "Gateway Timeout", "DEADLINE_EXCEEDED", "the job did not start in time",
        retryable=True,
    )


def _startOutcomeUnknownAnswers() -> list[tuple[str, bytes]]:
    """Every answer to a start that leaves open whether the job was started."""
    return [
        (
            "the gateway's 504 OUTCOME_UNKNOWN",
            _envelopeResponse(
                504, "Gateway Timeout", "OUTCOME_UNKNOWN", "the start was not answered in time",
                retryable=False,
            ),
        ),
        ("the gateway's 504 DEADLINE_EXCEEDED", _deadlineExceededStartResponse()),
        ("a connection closed after the start was sent", _CLOSE_WITHOUT_ANSWERING),
    ]


#: A canned answer that never comes: the server reads the request whole and
#: closes the connection without a byte of response, as a gateway or proxy
#: that dropped the connection after taking the request would.
_CLOSE_WITHOUT_ANSWERING = b""


#: The text renderer's colours, which a terminal shows and the tests read past.
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")


@contextlib.contextmanager
def _keptLoggerLevels():
    """Restores the root and request loggers' levels: `runCli` sets them for the whole process."""
    names = ("", *REQUEST_LOGGERS)
    saved = {name: logging.getLogger(name).level for name in names}
    try:
        yield
    finally:
        for name, level in saved.items():
            logging.getLogger(name).setLevel(level)


class _RecordingHandler(logging.Handler):
    """Every record that reaches the root logger: what lumectl's stderr handler would print."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class _TerminalStream(io.StringIO):
    """A stderr that says it is a terminal, as a user's is."""

    def isatty(self) -> bool:
        return True


class _BrokenPipeStream(io.StringIO):
    """A stderr whose reader went away after its first write: every later write raises."""

    def __init__(self, *, terminal: bool) -> None:
        super().__init__()
        self._terminal = terminal
        self.writeAttempts = 0

    def isatty(self) -> bool:
        return self._terminal

    def write(self, text: str) -> int:
        self.writeAttempts += 1
        if self.writeAttempts > 1:
            raise BrokenPipeError(32, "Broken pipe")
        return super().write(text)


class _SteppedClock:
    """The time a polling loop runs on in a test: each sleep moves it by exactly what was asked.

    It starts at 0 and moves only when the loop sleeps, so the number of polls
    in a window is fixed by the window and the interval, not by how long each
    request takes on the machine. A sleep yields to the event loop once.
    """

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    async def async_sleep(self, seconds: float) -> None:
        self.now += seconds
        await asyncio.sleep(0)

    def pollClock(self) -> PollClock:
        return PollClock(monotonic=self.monotonic, sleep=self.async_sleep)


#: Status reads in a one-second window polled every 50 ms on a `_SteppedClock`:
#: a read at 0 s and after each of 20 sleeps, the last at 1.0 s (the 20 sleeps
#: add to 1.0000000000000002), when the window has run out.
_READS_IN_ONE_SECOND_AT_50_MS = 21


class _CannedClusterApi:
    """An HTTP server on a Unix socket, standing where a cluster API would.

    It reads each request whole and answers the n-th with the n-th of
    `responses` (the last one answering every request after it); a None
    answer never comes: the connection stays open with the request received,
    as a gateway that took a request and hung would leave it; an empty answer
    (`_CLOSE_WITHOUT_ANSWERING`) closes the connection unanswered. It stands in for
    what lumectl cannot reach through the real gateway -- a proxy's error
    page, a gateway that stops answering -- over the same `httpx` Unix-socket
    transport lumectl dials.
    """

    def __init__(self, socketPath: str, responses: list[bytes | None]) -> None:
        self.socketPath = socketPath
        self._responses = responses
        self.requestLines: list[str] = []
        #: Each request's header lines, lower-cased names, in order.
        self.requestHeaders: list[dict[str, str]] = []
        self._release = asyncio.Event()
        self._server: asyncio.AbstractServer | None = None

    async def async_start(self) -> None:
        self._server = await asyncio.start_unix_server(self._async_serve, path=self.socketPath)

    async def async_stop(self) -> None:
        self._release.set()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _async_serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            lines = head.decode("latin-1").split("\r\n")
            response = self._responses[min(len(self.requestLines), len(self._responses) - 1)]
            self.requestLines.append(lines[0])
            headers: dict[str, str] = {}
            for line in lines[1:]:
                name, _, value = line.partition(":")
                if name.strip():
                    headers[name.strip().lower()] = value.strip()
            self.requestHeaders.append(headers)
            length = int(headers.get("content-length", "0"))
            if length:
                await reader.readexactly(length)
            if response is None:
                await self._release.wait()
            else:
                writer.write(response)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


class LumectlThroughTheGatewayTest(jobs_integration.InjectThroughTheGatewayTest):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.workDir = tempfile.mkdtemp(prefix="lumectl_cluster_api_", dir="/tmp")
        self.addCleanup(shutil.rmtree, self.workDir, True)
        self.clusterApiUrl = f"unix://{self.injectGateway.socketPath}"
        # The environment is the URL's other source; no case inherits one.
        previous = os.environ.pop(CLUSTER_API_URL_ENV_VAR, None)
        if previous is not None:
            self.addCleanup(os.environ.__setitem__, CLUSTER_API_URL_ENV_VAR, previous)
        self.addCleanup(os.environ.pop, CLUSTER_API_URL_ENV_VAR, None)

    # ------------------------------------------------------------- helpers

    async def _async_lumectl(self, *argv: str, clusterApiUrl: str | None = "") -> tuple[int, dict]:
        """Run lumectl's command line; its exit code and its JSON output.

        `clusterApiUrl` defaults to this test's gateway; None passes no flag.
        """
        url = self.clusterApiUrl if clusterApiUrl == "" else clusterApiUrl
        commandLine = ["--output", "json"]
        if url is not None:
            commandLine += ["--cluster-api-url", url]
        commandLine += list(argv)

        def _run() -> tuple[int, str]:
            stdout = io.StringIO()
            with _keptLoggerLevels(), redirect_stdout(stdout):
                exitCode = runCli(commandLine)
            return exitCode, stdout.getvalue()

        exitCode, output = await asyncio.to_thread(_run)
        logging.info("lumectl %s -> %s %s", " ".join(argv), exitCode, output.strip())
        return exitCode, json.loads(output.strip().splitlines()[-1])

    async def _async_lumectlText(
        self, *argv: str, stderr: io.StringIO | None = None
    ) -> tuple[int, str, str, list[logging.LogRecord]]:
        """Run lumectl's command line as a user does, nothing added: its exit
        code, stdout, stderr and every log record the root logger saw."""
        stderr = stderr if stderr is not None else io.StringIO()
        recording = _RecordingHandler()

        def _run() -> tuple[int, str]:
            stdout = io.StringIO()
            # A `ResourceWarning` from a collection elsewhere in the process
            # (the gateway's, Flow Server's) would be printed on the
            # redirected stderr, which these tests read whole.
            with (
                _keptLoggerLevels(),
                warnings.catch_warnings(),
                redirect_stdout(stdout),
                redirect_stderr(stderr),
            ):
                warnings.simplefilter("ignore", ResourceWarning)
                exitCode = runCli(list(argv))
            return exitCode, stdout.getvalue()

        logging.getLogger().addHandler(recording)
        try:
            exitCode, output = await asyncio.to_thread(_run)
        finally:
            logging.getLogger().removeHandler(recording)
        logging.info(f"lumectl {' '.join(argv)} -> {exitCode} {output.strip()} | stderr {stderr.getvalue()!r}")
        return exitCode, output, stderr.getvalue(), recording.records

    def _recordCluster(self, name: str) -> str:
        """Record a `local` cluster `name` reached at this test's gateway, as a
        deploy does, in a config directory of this test's own."""
        configDir = os.path.join(self.workDir, "config")
        os.makedirs(configDir, exist_ok=True)
        previous = os.environ.get(local_state.CONFIG_DIR_ENV_VAR)
        os.environ[local_state.CONFIG_DIR_ENV_VAR] = configDir
        if previous is None:
            self.addCleanup(os.environ.pop, local_state.CONFIG_DIR_ENV_VAR, None)
        else:
            self.addCleanup(os.environ.__setitem__, local_state.CONFIG_DIR_ENV_VAR, previous)
        clusterUuid = str(uuid.uuid4())
        with local_state.LocalStateStore.open(Path(configDir)) as store:
            store.upsertClusterForDeploy(
                clusterUuid=clusterUuid,
                clusterName=name,
                provider="local",
                kubeContext="minikube",
                namespace="lumeflow",
                clusterApiUrl=self.clusterApiUrl,
                serviceIdentityAuthority="fake",
                provisionInputs={},
                deployInputs={},
                now=int(time.time()),
            )
        return clusterUuid

    def _submitByClusterArgv(self, appId: str, *globalFlags: str) -> list[str]:
        """`jobs submit --cluster dev --provider local` with a token file for its DAG."""
        dagFile, sentBytes = self._writeDagFile(self._dagBytes())
        return [
            *globalFlags,
            "jobs",
            "submit",
            "--cluster",
            "dev",
            "--provider",
            "local",
            "--app-id",
            appId,
            "--owner",
            DEFAULT_OWNER,
            "--dag-file",
            dagFile,
            "--capability-token-file",
            self._writeTokenFile(sentBytes),
        ]

    def _writeDagFile(self, dagBytes: bytes) -> tuple[str, bytes]:
        """The DAG as the JSON file a user passes, and the bytes lumectl will send for it.

        The bytes are lumectl's own reading of the file (parse, `allow_loops`
        unset, serialize), which is what a token must be minted over; these
        DAGs carry no map fields, so that serialization is the same each time.
        """
        dag = dag_pb2.Dag()
        dag.ParseFromString(dagBytes)
        path = os.path.join(self.workDir, f"dag-{uuid.uuid4()}.json")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(json_format.MessageToJson(dag))
        reread = dag_pb2.Dag()
        with open(path, "r", encoding="utf-8") as handle:
            json_format.Parse(handle.read(), reread)
        reread.allow_loops = False
        return path, reread.SerializeToString()

    def _writeTokenFile(self, sentBytes: bytes) -> str:
        path = os.path.join(self.workDir, f"token-{uuid.uuid4()}")
        with open(path, "w", encoding="ascii") as handle:
            handle.write(self._mintToken(sentBytes, tokenId=uuid.uuid4()))
        return path

    async def _async_submitWithLumectl(
        self, dagBytes: bytes | None = None, *extraArgs: str, clusterApiUrl: str | None = ""
    ) -> tuple[int, dict]:
        dagFile, sentBytes = self._writeDagFile(
            dagBytes if dagBytes is not None else self._dagBytes()
        )
        if "--app-id" not in extraArgs:
            extraArgs = ("--app-id", f"lumectl-{uuid.uuid4().hex[:8]}", *extraArgs)
        return await self._async_lumectl(
            "jobs",
            "submit",
            "--owner",
            DEFAULT_OWNER,
            "--dag-file",
            dagFile,
            "--capability-token-file",
            self._writeTokenFile(sentBytes),
            *extraArgs,
            clusterApiUrl=clusterApiUrl,
        )

    async def _async_startedJobWithLumectl(self) -> str:
        exitCode, payload = await self._async_submitWithLumectl()
        self.assertEqual(exitCode, int(ExitCode.success), payload)
        return payload["data"]["jobId"]

    async def _async_cannedClusterApi(self, *responses: bytes | None) -> _CannedClusterApi:
        socketPath = os.path.join(self.workDir, f"canned-{uuid.uuid4().hex[:8]}.sock")
        canned = _CannedClusterApi(socketPath, list(responses))
        await canned.async_start()
        self.addAsyncCleanup(canned.async_stop)
        return canned

    def _accessRecords(self, route: str, method: str | None = None) -> list[logging.LogRecord]:
        return [
            r
            for r in self.logs.records
            if r.name == _ACCESS_LOGGER
            and getattr(r, "route", None) == route
            and (method is None or getattr(r, "method", None) == method)
        ]

    async def _async_submittedWithTheSdk(self) -> tuple[str, str]:
        """A job submitted through the SDK with `startJob=False`: its id and app id."""
        dagBytes = self._dagBytes()
        appId = f"sdk-{uuid.uuid4().hex[:8]}"
        http = httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=self.injectGateway.socketPath)
        )
        sdk = Client(ORIGIN, http_client=http)
        try:
            info = await sdk.async_submitJob(
                owner=DEFAULT_OWNER,
                serializedDag=dagBytes,
                capabilityToken=self._mintToken(dagBytes, tokenId=uuid.uuid4()),
                appId=appId,
                startJob=False,
            )
        finally:
            await sdk.async_close()
            await http.aclose()
        return info.jobId, appId

    async def _async_listedJobIdFor(self, appId: str) -> str:
        """The id of the one job the gateway lists for `appId`, once it lists one."""
        listed: list[str] = []

        async def async_submitted() -> bool:
            jobs = (await self.injectHttp.get("/v1/jobs")).json()["jobs"]
            listed[:] = [j["job_id"] for j in jobs if j.get("app_id") == appId]
            return bool(listed)

        await self._async_waitFor(async_submitted)
        (jobId,) = listed
        return jobId

    # --------------------------------------------------------------- tests

    async def test_submitStartsTheJobThroughTheGatewayWithTheCapabilityHeader(self) -> None:
        dagFile, sentBytes = self._writeDagFile(self._dagBytes())
        tokenFile = self._writeTokenFile(sentBytes)
        appId = f"lumectl-{uuid.uuid4().hex[:8]}"
        submit = (
            "jobs",
            "submit",
            "--app-id",
            appId,
            "--owner",
            DEFAULT_OWNER,
            "--dag-file",
            dagFile,
            "--capability-token-file",
            tokenFile,
        )

        exitCode, payload = await self._async_lumectl(*submit)

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        jobId = payload["data"]["jobId"]
        self.assertEqual(str(uuid.UUID(jobId)), jobId)
        self.assertEqual(payload["data"], {"jobId": jobId, "status": "JOB_STATUS_STARTED"})
        self.assertEqual(
            payload["message"], f"Job {appId} ({jobId}) is STARTED on {self.clusterApiUrl}."
        )
        # One row in Flow Server's database, made through the gateway's submit
        # and started through its start, by lumectl's own loop.
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)
        self.assertEqual(len(self._accessRecords("/v1/jobs", "POST")), 1)
        self.assertEqual(len(self._accessRecords("/v1/jobs/{job_id}:start", "POST")), 1)
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "STARTED")
        # No debug flag: no hold.
        self.assertEqual(await self._async_debugColumns(jobId), (False, None))
        # The token travelled in X-Lumesof-Capability-Token: the same command again
        # is the same job, not a second one, and it is not started twice.
        exitCode, again = await self._async_lumectl(*submit)
        self.assertEqual(exitCode, int(ExitCode.success), again)
        self.assertEqual(again["data"], {"jobId": jobId, "status": "JOB_STATUS_STARTED"})
        self.assertEqual(
            again["message"], f"Job {appId} ({jobId}) is STARTED on {self.clusterApiUrl}."
        )
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)
        self.assertEqual(len(self._accessRecords("/v1/jobs/{job_id}:start", "POST")), 1)

    async def test_aSubmitShowsItsStepsOnStderrAndNoRequestLogs(self) -> None:
        self._recordCluster("dev")
        appId = f"lumectl-{uuid.uuid4().hex[:8]}"

        exitCode, output, stderr, records = await self._async_lumectlText(
            *self._submitByClusterArgv(appId)
        )

        self.assertEqual(exitCode, int(ExitCode.success), output)
        (jobId,) = [j["job_id"] for j in (await self.injectHttp.get("/v1/jobs")).json()["jobs"]
                    if j.get("app_id") == appId]
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "STARTED")
        self.assertEqual(
            _ANSI_ESCAPE.sub("", output),
            f"[jobs submit] Job {appId} ({jobId}) is STARTED on local:dev.\n",
        )
        # Off a terminal: one line per step once it ends, and nothing else --
        # no mint (a token file), no request lines.
        self.assertEqual(
            stderr,
            f"Submitting job {appId} to local:dev: done\nStarting job: done\n",
        )
        # The requests were made, at the default verbosity none was logged.
        self.assertEqual(len(self._accessRecords("/v1/jobs", "POST")), 1)
        quiet = [
            f"{r.name}: {r.getMessage()}"
            for r in records
            if r.levelno >= logging.INFO and r.name.startswith(_QUIET_LOGGERS)
        ]
        self.assertEqual(quiet, [])

    async def test_aSubmitOnATerminalEndsEachStepsLineDone(self) -> None:
        self._recordCluster("dev")
        appId = f"lumectl-{uuid.uuid4().hex[:8]}"

        exitCode, output, stderr, _ = await self._async_lumectlText(
            *self._submitByClusterArgv(appId), stderr=_TerminalStream()
        )

        self.assertEqual(exitCode, int(ExitCode.success), output)
        self.assertIn(f"\rSubmitting job {appId} to local:dev... done.\x1b[K\n", stderr)
        self.assertIn("\rStarting job... done.\x1b[K\n", stderr)
        self.assertNotIn(": done", stderr)
        self.assertTrue(stderr.endswith("Starting job... done.\x1b[K\n"), repr(stderr))

    async def test_aJsonSubmitShowsNoSteps(self) -> None:
        self._recordCluster("dev")
        appId = f"lumectl-{uuid.uuid4().hex[:8]}"

        for stream in (io.StringIO(), _TerminalStream()):
            with self.subTest(terminal=stream.isatty()):
                exitCode, output, stderr, _ = await self._async_lumectlText(
                    *self._submitByClusterArgv(
                        f"{appId}-{int(stream.isatty())}", "--output", "json"
                    ),
                    stderr=stream,
                )
                self.assertEqual(exitCode, int(ExitCode.success), output)
                payload = json.loads(output.strip().splitlines()[-1])
                self.assertEqual(payload["data"]["status"], "JOB_STATUS_STARTED")
                self.assertEqual(set(payload["data"]), {"jobId", "status"})
                self.assertEqual(stderr, "")

    async def test_aSubmitAtDebugOnATerminalShowsEachStepAsALine(self) -> None:
        # At DEBUG log records go to the same stderr: no spinner line for them to land in.
        self._recordCluster("dev")
        appId = f"lumectl-{uuid.uuid4().hex[:8]}"

        exitCode, output, stderr, _ = await self._async_lumectlText(
            *self._submitByClusterArgv(appId, "--verbosity", "debug"), stderr=_TerminalStream()
        )

        self.assertEqual(exitCode, int(ExitCode.success), output)
        self.assertEqual(
            stderr,
            f"Submitting job {appId} to local:dev: done\nStarting job: done\n",
        )

    async def test_aStderrThatBreaksLeavesTheSubmitAsItIs(self) -> None:
        self._recordCluster("dev")
        for terminal in (False, True):
            with self.subTest(terminal=terminal):
                appId = f"lumectl-{uuid.uuid4().hex[:8]}-{int(terminal)}"
                stream = _BrokenPipeStream(terminal=terminal)

                exitCode, output, _, _ = await self._async_lumectlText(
                    *self._submitByClusterArgv(appId), stderr=stream
                )

                self.assertEqual(exitCode, int(ExitCode.success), output)
                jobId = await self._async_listedJobIdFor(appId)
                self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "STARTED")
                self.assertEqual(
                    _ANSI_ESCAPE.sub("", output),
                    f"[jobs submit] Job {appId} ({jobId}) is STARTED on local:dev.\n",
                )
                # The write that broke was the last one tried: no retry, no later step.
                self.assertEqual(stream.writeAttempts, 2)

    async def test_aLumectlProcessWhoseStderrIsAClosedPipeExitsZero(self) -> None:
        # The process as a user's shell runs it, `lumectl jobs submit ... 2>&1 | head -0`
        # style: its stderr a pipe nobody reads. The step's failed write leaves its text
        # in `sys.stderr`'s buffer; the interpreter flushes it again at shutdown and
        # turns that failure into exit 120 unless the steps took `sys.stderr` out of the way.
        appId = f"lumectl-{uuid.uuid4().hex[:8]}"
        dagFile, sentBytes = self._writeDagFile(self._dagBytes())
        argv = [
            "--cluster-api-url",
            self.clusterApiUrl,
            "jobs",
            "submit",
            "--app-id",
            appId,
            "--owner",
            DEFAULT_OWNER,
            "--dag-file",
            dagFile,
            "--capability-token-file",
            self._writeTokenFile(sentBytes),
        ]
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
        readEnd, writeEnd = os.pipe()
        os.close(readEnd)
        try:
            child = await asyncio.create_subprocess_exec(
                sys.executable,
                "-c",
                "import sys\n"
                "from lumecode.actgraph.lumectl.lumectl_main import main\n"
                "sys.exit(main(sys.argv[1:]))\n",
                *argv,
                stdout=asyncio.subprocess.PIPE,
                stderr=writeEnd,
                env=env,
            )
        finally:
            os.close(writeEnd)
        stdout, _ = await asyncio.wait_for(child.communicate(), timeout=300)
        output = _ANSI_ESCAPE.sub("", stdout.decode("utf-8"))
        logging.info(f"lumectl process -> {child.returncode} {output.strip()}")

        self.assertEqual(child.returncode, int(ExitCode.success), output)
        jobId = await self._async_listedJobIdFor(appId)
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "STARTED")
        self.assertEqual(
            output, f"[jobs submit] Job {appId} ({jobId}) is STARTED on {self.clusterApiUrl}.\n"
        )

    async def test_aSubmitTheClusterRefusesEndsItsStepFailedAndReportsTheError(self) -> None:
        canned = await self._async_cannedClusterApi(
            _envelopeResponse(
                409,
                "Conflict",
                "FAILED_PRECONDITION",
                "the cluster refuses this job",
                retryable=False,
            )
        )
        url = f"unix://{canned.socketPath}"
        refusal = (
            "FAILED_PRECONDITION: the cluster refuses this job "
            "(request_id=req-failed_precondition)"
        )
        # What `jobs submit` reported for this refusal before it showed steps.
        message = f"The cluster API refused the request: {refusal}"
        details = {
            "code": "FAILED_PRECONDITION",
            "message": "the cluster refuses this job",
            "httpStatus": 409,
            "requestId": "req-failed_precondition",
            "retryable": False,
        }

        def _argv(appId: str, *globalFlags: str) -> list[str]:
            dagFile, sentBytes = self._writeDagFile(self._dagBytes())
            return [
                *globalFlags,
                "--cluster-api-url",
                url,
                "jobs",
                "submit",
                "--app-id",
                appId,
                "--owner",
                DEFAULT_OWNER,
                "--dag-file",
                dagFile,
                "--capability-token-file",
                self._writeTokenFile(sentBytes),
            ]

        appId = f"lumectl-{uuid.uuid4().hex[:8]}"
        exitCode, output, stderr, _ = await self._async_lumectlText(*_argv(appId, "--output", "json"))
        self.assertEqual(exitCode, int(ExitCode.rpcError), output)
        self.assertEqual(
            json.loads(output),
            {
                "command": "jobs submit",
                "success": False,
                "error": {"code": "rpc.error", "message": message, "details": details},
            },
        )
        self.assertEqual(stderr, "")

        for terminal in (False, True):
            with self.subTest(terminal=terminal):
                appId = f"lumectl-{uuid.uuid4().hex[:8]}-{int(terminal)}"
                label = f"Submitting job {appId} to {url}"

                exitCode, output, stderr, _ = await self._async_lumectlText(
                    *_argv(appId), stderr=_TerminalStream() if terminal else io.StringIO()
                )

                self.assertEqual(exitCode, int(ExitCode.rpcError), output)
                self.assertEqual(
                    _ANSI_ESCAPE.sub("", output), f"[rpc.error] {message} details={details}\n"
                )
                if terminal:
                    self.assertTrue(stderr.endswith(f"\r{label}... failed.\x1b[K\n"), repr(stderr))
                else:
                    self.assertEqual(stderr, f"{label}: failed: {refusal}\n")
                self.assertNotIn("done", stderr)
        # Each submit was sent once, and nothing after it.
        self.assertEqual(canned.requestLines, ["POST /v1/jobs HTTP/1.1"] * 3)

    async def test_submitStartsTheJobWithTheDebugHoldItIsGiven(self) -> None:
        cases = (
            (("--debug-hold", "30"), (True, 30)),
            (("--enable-debug",), (True, 3600)),
            (("--debug-hold", "0"), (True, 0)),
        )
        for flags, expectedColumns in cases:
            with self.subTest(flags=flags):
                exitCode, payload = await self._async_submitWithLumectl(None, *flags)
                self.assertEqual(exitCode, int(ExitCode.success), payload)
                self.assertEqual(payload["data"]["status"], "JOB_STATUS_STARTED")
                self.assertEqual(
                    await self._async_debugColumns(payload["data"]["jobId"]), expectedColumns
                )

    async def test_aJobNeverCreatedTimesOutNamingTheJobAndItsLastStatus(self) -> None:
        # With the create loop stopped the job stays SUBMITTED while lumectl
        # polls, past `--submit-wait-timeout`.
        appId = f"lumectl-{uuid.uuid4().hex[:8]}"
        getsBefore = len(self._accessRecords("/v1/jobs/{job_id}", "GET"))
        await self.flowServer.async_stopCreateLoop()
        try:
            # The stopped create loop decides the outcome: any wait runs out
            # with the job SUBMITTED. The number of reads is not asserted here
            # (see below), so a short wait is enough.
            exitCode, payload = await self._async_submitWithLumectl(
                None, "--app-id", appId, "--submit-wait-timeout", "2", "--poll-interval", "0.1"
            )
            jobId = await self._async_listedJobIdFor(appId)
        finally:
            await self.flowServer.async_startCreateLoop()

        self.assertEqual(exitCode, int(ExitCode.timeoutError), payload)
        self.assertEqual(payload["error"]["code"], "timeout.error")
        self.assertEqual(payload["error"]["message"], "Timed out waiting for job to be created.")
        self.assertEqual(
            payload["error"]["details"], {"jobId": jobId, "lastStatus": "JOB_STATUS_SUBMITTED"}
        )
        # It read the job through the gateway's get, and never sent a start. How
        # many reads fit in the real 2 s wait is the machine's speed; the
        # count on a fixed clock is
        # `test_aSubmitWaitThatRunsOutReadsTheJobEveryPollOfTheWindow`.
        self.assertGreaterEqual(
            len(self._accessRecords("/v1/jobs/{job_id}", "GET")) - getsBefore, 1
        )
        self.assertEqual(self._accessRecords("/v1/jobs/{job_id}:start"), [])
        # The job is the one the submit made, left in place.
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)

    async def test_aJobCancelledBeforeItIsCreatedIsNotStarted(self) -> None:
        # As before the gateway, a job past starting (here CANCEL_PENDING) is
        # reported as already started, and no start is sent for it.
        appId = f"lumectl-{uuid.uuid4().hex[:8]}"
        await self.flowServer.async_stopCreateLoop()
        try:
            submitting = asyncio.create_task(
                self._async_submitWithLumectl(None, "--app-id", appId, "--poll-interval", "0.1")
            )
            jobId = await self._async_listedJobIdFor(appId)
            cancelled = await self.injectHttp.post(f"/v1/jobs/{jobId}:cancel")
            self.assertEqual(cancelled.status_code, 200, cancelled.text)
            exitCode, payload = await asyncio.wait_for(submitting, 60)
        finally:
            await self.flowServer.async_startCreateLoop()

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        self.assertEqual(
            payload["message"], f"Job {appId} ({jobId}) is CANCEL_PENDING on {self.clusterApiUrl}."
        )
        self.assertEqual(payload["data"], {"jobId": jobId, "status": "JOB_STATUS_CANCEL_PENDING"})
        self.assertEqual(self._accessRecords("/v1/jobs/{job_id}:start"), [])

    async def test_submitRetriesAStartRefusedAsNotStartableOrUnavailable(self) -> None:
        # The real gateway cannot be made to refuse a start of a CREATED job on
        # demand; the canned one answers as it would.
        jobId = str(uuid.uuid4())
        appId = f"canned-{uuid.uuid4().hex[:8]}"
        canned = await self._async_cannedClusterApi(
            *_submittedResponses(jobId, appId),
            _statusResponse(jobId, "CREATED"),
            _envelopeResponse(
                409, "Conflict", "FAILED_PRECONDITION", f"job {jobId} is not startable",
                retryable=False,
            ),
            _statusResponse(jobId, "CREATED"),
            _envelopeResponse(
                503, "Service Unavailable", "UNAVAILABLE", "flow server is unavailable",
                retryable=True,
            ),
            _statusResponse(jobId, "CREATED"),
            _jsonResponse({"job_id": jobId}),
        )

        exitCode, payload = await self._async_submitWithLumectl(
            None,
            "--app-id",
            appId,
            "--poll-interval",
            "0.05",
            "--debug-hold",
            "30",
            clusterApiUrl=f"unix://{canned.socketPath}",
        )

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        self.assertEqual(
            payload["message"], f"Job {appId} ({jobId}) is STARTED on unix://{canned.socketPath}."
        )
        read = f"GET /v1/jobs/{jobId} HTTP/1.1"
        start = f"POST /v1/jobs/{jobId}:start HTTP/1.1"
        self.assertEqual(
            canned.requestLines,
            [
                "POST /v1/jobs HTTP/1.1",
                "GET /v1/jobs?include_terminal=false HTTP/1.1",
                read,
                start,
                read,
                start,
                read,
                start,
            ],
        )

    async def test_aSubmitWhoseStartsOutcomeIsUnknownReportsTheJobStartedOnceItReadsStarted(
        self,
    ) -> None:
        # Staging, 2026-11-19: a start on a fresh cluster outlasted the edge's
        # limit and lumectl exited while the job went on to STARTED. Each
        # answer that leaves the start's outcome open is followed by status
        # reads (`async_followStart`), never by another start; the start is
        # sent once. With `--submit-wait-timeout 0` the start outlasts the
        # whole wait, and the follow still decides.
        jobId = str(uuid.uuid4())
        appId = f"canned-{uuid.uuid4().hex[:8]}"
        for name, unknownAnswer in _startOutcomeUnknownAnswers():
            for waitFlags in ((), ("--submit-wait-timeout", "0")):
                with self.subTest(name, waitFlags=waitFlags):
                    canned = await self._async_cannedClusterApi(
                        *_submittedResponses(jobId, appId),
                        _statusResponse(jobId, "CREATED"),
                        unknownAnswer,
                        _statusResponse(jobId, "STARTED"),
                    )
                    exitCode, payload = await self._async_submitWithLumectl(
                        None,
                        "--app-id",
                        appId,
                        "--poll-interval",
                        "0.05",
                        *waitFlags,
                        clusterApiUrl=f"unix://{canned.socketPath}",
                    )

                    self.assertEqual(exitCode, int(ExitCode.success), payload)
                    self.assertEqual(
                        payload["data"], {"jobId": jobId, "status": "JOB_STATUS_STARTED"}
                    )
                    read = f"GET /v1/jobs/{jobId} HTTP/1.1"
                    self.assertEqual(
                        canned.requestLines,
                        [
                            "POST /v1/jobs HTTP/1.1",
                            "GET /v1/jobs?include_terminal=false HTTP/1.1",
                            read,
                            f"POST /v1/jobs/{jobId}:start HTTP/1.1",
                            read,
                        ],
                    )

    async def test_aSubmitFollowsAnUnknownStartPastItsWaitUntilTheJobIsStarted(self) -> None:
        # The start's answer is the gateway's 504 DEADLINE_EXCEEDED and the job
        # reads CREATED for several polls past `--submit-wait-timeout`: the
        # submit keeps reading, sends no second start, and ends at STARTED.
        jobId = str(uuid.uuid4())
        appId = f"canned-{uuid.uuid4().hex[:8]}"
        canned = await self._async_cannedClusterApi(
            *_submittedResponses(jobId, appId),
            _statusResponse(jobId, "CREATED"),
            _deadlineExceededStartResponse(),
            *[_statusResponse(jobId, "CREATED")] * 5,
            _statusResponse(jobId, "STARTED"),
        )

        exitCode, payload = await self._async_submitWithLumectl(
            None,
            "--app-id",
            appId,
            "--submit-wait-timeout",
            "0",
            "--poll-interval",
            "0.05",
            clusterApiUrl=f"unix://{canned.socketPath}",
        )

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        self.assertEqual(payload["data"], {"jobId": jobId, "status": "JOB_STATUS_STARTED"})
        read = f"GET /v1/jobs/{jobId} HTTP/1.1"
        self.assertEqual(
            canned.requestLines,
            [
                "POST /v1/jobs HTTP/1.1",
                "GET /v1/jobs?include_terminal=false HTTP/1.1",
                read,
                f"POST /v1/jobs/{jobId}:start HTTP/1.1",
                *[read] * 6,
            ],
        )

    async def test_aSubmitWhoseUnknownStartNeverTakesTimesOutAtTheEndOfTheFollow(self) -> None:
        # The job stays CREATED after a start whose outcome is unknown: one
        # start, then reads until the follow window ends, then exit 13 saying
        # the start may still complete. The window is 600 s in lumectl
        # (`START_FOLLOW_SECONDS`, a fresh cluster's first start); the submit is
        # driven here with a one-second window, through the real SDK client
        # over the same Unix-socket transport.
        self.assertEqual(START_FOLLOW_SECONDS, 600.0)
        jobId = str(uuid.uuid4())
        appId = f"canned-{uuid.uuid4().hex[:8]}"
        canned = await self._async_cannedClusterApi(
            *_submittedResponses(jobId, appId),
            _statusResponse(jobId, "CREATED"),
            _deadlineExceededStartResponse(),
            _statusResponse(jobId, "CREATED"),
        )
        progress = SubmitProgress()
        clock = _SteppedClock()
        http = httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=canned.socketPath))
        sdk = Client(ORIGIN, http_client=http, timeout_seconds=START_REQUEST_TIMEOUT_SECONDS)
        try:
            with self.assertRaises(LumeCliError) as raised:
                await async_sendSubmission(
                    sdk,
                    PreparedSubmission(
                        owner=DEFAULT_OWNER,
                        serializedDag=self._dagBytes(),
                        appId=appId,
                        capabilityToken="a token the canned cluster API does not read",
                    ),
                    submitWaitTimeoutSeconds=0.0,
                    pollIntervalSeconds=0.05,
                    debugHoldSeconds=None,
                    progress=progress,
                    startFollowSeconds=1.0,
                    clock=clock.pollClock(),
                )
        finally:
            await sdk.async_close()
            await http.aclose()

        self.assertEqual(raised.exception.code, "timeout.error")
        self.assertEqual(int(raised.exception.exitCode), int(ExitCode.timeoutError))
        self.assertEqual(
            raised.exception.message,
            f"Timed out waiting for job {jobId} to start; the start may still complete.",
        )
        self.assertEqual(
            raised.exception.details, {"jobId": jobId, "lastStatus": "JOB_STATUS_CREATED"}
        )
        self.assertEqual(progress.lastStatus, "JOB_STATUS_CREATED")
        read = f"GET /v1/jobs/{jobId} HTTP/1.1"
        start = f"POST /v1/jobs/{jobId}:start HTTP/1.1"
        followed = canned.requestLines[4:]
        self.assertEqual(canned.requestLines[2:4], [read, start])
        self.assertNotIn(start, followed)
        # Polled every 50 ms for a second.
        self.assertEqual(len(followed), _READS_IN_ONE_SECOND_AT_50_MS)
        self.assertEqual(set(followed), {read})

    async def test_aSubmitWaitThatRunsOutReadsTheJobEveryPollOfTheWindow(self) -> None:
        # The job stays SUBMITTED: the submit reads it every poll of its wait,
        # sends no start, and times out naming the job and its last status.
        jobId = str(uuid.uuid4())
        appId = f"canned-{uuid.uuid4().hex[:8]}"
        canned = await self._async_cannedClusterApi(
            *_submittedResponses(jobId, appId), _statusResponse(jobId, "SUBMITTED")
        )
        progress = SubmitProgress()
        clock = _SteppedClock()
        http = httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=canned.socketPath))
        sdk = Client(ORIGIN, http_client=http, timeout_seconds=START_REQUEST_TIMEOUT_SECONDS)
        try:
            with self.assertRaises(LumeCliError) as raised:
                await async_sendSubmission(
                    sdk,
                    PreparedSubmission(
                        owner=DEFAULT_OWNER,
                        serializedDag=self._dagBytes(),
                        appId=appId,
                        capabilityToken="a token the canned cluster API does not read",
                    ),
                    submitWaitTimeoutSeconds=1.0,
                    pollIntervalSeconds=0.05,
                    debugHoldSeconds=None,
                    progress=progress,
                    clock=clock.pollClock(),
                )
        finally:
            await sdk.async_close()
            await http.aclose()

        self.assertEqual(raised.exception.code, "timeout.error")
        self.assertEqual(int(raised.exception.exitCode), int(ExitCode.timeoutError))
        self.assertEqual(raised.exception.message, "Timed out waiting for job to be created.")
        self.assertEqual(
            raised.exception.details, {"jobId": jobId, "lastStatus": "JOB_STATUS_SUBMITTED"}
        )
        read = f"GET /v1/jobs/{jobId} HTTP/1.1"
        self.assertEqual(
            canned.requestLines,
            [
                "POST /v1/jobs HTTP/1.1",
                "GET /v1/jobs?include_terminal=false HTTP/1.1",
                *[read] * _READS_IN_ONE_SECOND_AT_50_MS,
            ],
        )

    async def test_aFollowedStartThatEndsOtherThanStartedIsAnErrorNamingTheJob(self) -> None:
        jobId = str(uuid.uuid4())
        for status in ("FAILED", "CANCELLED", "CANCEL_PENDING"):
            with self.subTest("jobs submit", status=status):
                appId = f"canned-{uuid.uuid4().hex[:8]}"
                canned = await self._async_cannedClusterApi(
                    *_submittedResponses(jobId, appId),
                    _statusResponse(jobId, "CREATED"),
                    _deadlineExceededStartResponse(),
                    _statusResponse(jobId, status),
                )
                exitCode, payload = await self._async_submitWithLumectl(
                    None,
                    "--app-id",
                    appId,
                    "--poll-interval",
                    "0.05",
                    clusterApiUrl=f"unix://{canned.socketPath}",
                )
                self.assertEqual(exitCode, int(ExitCode.preconditionError), payload)
                self.assertEqual(payload["error"]["code"], "precondition.error")
                self.assertEqual(
                    payload["error"]["message"],
                    f"Job {jobId} is {status} after its start, not STARTED.",
                )
                self.assertEqual(
                    payload["error"]["details"],
                    {
                        "jobId": jobId,
                        "status": f"JOB_STATUS_{status}",
                        "lastStatus": f"JOB_STATUS_{status}",
                    },
                )
                self.assertEqual(
                    canned.requestLines.count(f"POST /v1/jobs/{jobId}:start HTTP/1.1"), 1
                )

            with self.subTest("jobs start", status=status):
                canned = await self._async_cannedClusterApi(
                    _deadlineExceededStartResponse(), _statusResponse(jobId, status)
                )
                exitCode, payload = await self._async_lumectl(
                    "jobs", "start", "--job-id", jobId, clusterApiUrl=f"unix://{canned.socketPath}"
                )
                self.assertEqual(exitCode, int(ExitCode.preconditionError), payload)
                self.assertEqual(payload["error"]["code"], "precondition.error")
                self.assertEqual(
                    payload["error"]["message"],
                    f"Job {jobId} is {status} after its start, not STARTED.",
                )
                self.assertEqual(
                    payload["error"]["details"], {"jobId": jobId, "status": f"JOB_STATUS_{status}"}
                )
                self.assertEqual(
                    canned.requestLines,
                    [f"POST /v1/jobs/{jobId}:start HTTP/1.1", f"GET /v1/jobs/{jobId} HTTP/1.1"],
                )

    async def test_aFollowedStartThatAlreadyFinishedSucceeds(self) -> None:
        # A job finishes only after it started: a short job's FINISHED is a start that took.
        jobId = str(uuid.uuid4())
        canned = await self._async_cannedClusterApi(
            _deadlineExceededStartResponse(), _statusResponse(jobId, "FINISHED")
        )

        exitCode, payload = await self._async_lumectl(
            "jobs", "start", "--job-id", jobId, clusterApiUrl=f"unix://{canned.socketPath}"
        )

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        self.assertEqual(payload["data"], {"jobId": jobId, "status": "JOB_STATUS_FINISHED"})
        self.assertEqual(
            canned.requestLines,
            [f"POST /v1/jobs/{jobId}:start HTTP/1.1", f"GET /v1/jobs/{jobId} HTTP/1.1"],
        )

    async def test_aFollowReadThatFailsSaysTheStartsOutcomeIsUnknown(self) -> None:
        jobId = str(uuid.uuid4())
        appId = f"canned-{uuid.uuid4().hex[:8]}"
        unavailable = _envelopeResponse(
            503, "Service Unavailable", "UNAVAILABLE", "flow server is unavailable", retryable=True
        )
        expectedMessage = (
            f"The start of job {jobId} was sent and its outcome is unknown: "
            f"UNAVAILABLE: flow server is unavailable (request_id=req-unavailable). "
            f"`lumectl jobs status` shows it; running the start again is safe."
        )
        submitApi = await self._async_cannedClusterApi(
            *_submittedResponses(jobId, appId),
            _statusResponse(jobId, "CREATED"),
            _deadlineExceededStartResponse(),
            unavailable,
        )
        startApi = await self._async_cannedClusterApi(_deadlineExceededStartResponse(), unavailable)

        submitExit, submitted = await self._async_submitWithLumectl(
            None,
            "--app-id",
            appId,
            "--poll-interval",
            "0.05",
            clusterApiUrl=f"unix://{submitApi.socketPath}",
        )
        startExit, started = await self._async_lumectl(
            "jobs", "start", "--job-id", jobId, clusterApiUrl=f"unix://{startApi.socketPath}"
        )

        for exitCode, payload in ((submitExit, submitted), (startExit, started)):
            with self.subTest(payload.get("command")):
                self.assertEqual(exitCode, int(ExitCode.dependencyError), payload)
                self.assertEqual(payload["error"]["code"], "dependency.outcome_unknown")
                self.assertEqual(payload["error"]["message"], expectedMessage)
                details = payload["error"]["details"]
                self.assertEqual(details["jobId"], jobId)
                self.assertEqual((details["code"], details["httpStatus"]), ("UNAVAILABLE", 503))
                self.assertFalse(details["retryable"])
        self.assertEqual(submitted["error"]["details"]["lastStatus"], "JOB_STATUS_CREATED")
        start = f"POST /v1/jobs/{jobId}:start HTTP/1.1"
        self.assertEqual(submitApi.requestLines.count(start), 1)
        self.assertEqual(startApi.requestLines, [start, f"GET /v1/jobs/{jobId} HTTP/1.1"])

    async def test_aStartCarriesTheEdgeSafeBoundUnlessTheRequestTimeoutIsShorter(self) -> None:
        jobId = str(uuid.uuid4())
        cases = (
            ((), START_REQUEST_TIMEOUT_SECONDS),
            (("--request-timeout", "20"), 20.0),
            (("--request-timeout", "300"), START_REQUEST_TIMEOUT_SECONDS),
        )
        self.assertEqual(START_REQUEST_TIMEOUT_SECONDS, 80.0)
        for flags, expectedSeconds in cases:
            with self.subTest(flags=flags):
                appId = f"canned-{uuid.uuid4().hex[:8]}"
                canned = await self._async_cannedClusterApi(
                    *_submittedResponses(jobId, appId),
                    _statusResponse(jobId, "CREATED"),
                    _jsonResponse({"job_id": jobId}),
                )
                exitCode, payload = await self._async_submitWithLumectl(
                    None, "--app-id", appId, *flags, clusterApiUrl=f"unix://{canned.socketPath}"
                )
                self.assertEqual(exitCode, int(ExitCode.success), payload)
                self.assertEqual(canned.requestLines[3], f"POST /v1/jobs/{jobId}:start HTTP/1.1")
                self.assertEqual(
                    canned.requestHeaders[3]["x-lumesof-timeout-ms"],
                    str(int(expectedSeconds * 1000)),
                )

                startOnly = await self._async_cannedClusterApi(_jsonResponse({"job_id": jobId}))
                exitCode, payload = await self._async_lumectl(
                    "jobs", "start", "--job-id", jobId, *flags,
                    clusterApiUrl=f"unix://{startOnly.socketPath}",
                )
                self.assertEqual(exitCode, int(ExitCode.success), payload)
                self.assertEqual(
                    startOnly.requestHeaders[0]["x-lumesof-timeout-ms"],
                    str(int(expectedSeconds * 1000)),
                )

    async def test_aStartWhoseOutcomeIsUnknownIsFollowedUntilTheJobIsStarted(self) -> None:
        jobId = str(uuid.uuid4())
        for name, unknownAnswer in _startOutcomeUnknownAnswers():
            with self.subTest(name):
                canned = await self._async_cannedClusterApi(
                    unknownAnswer,
                    _statusResponse(jobId, "CREATED"),
                    _statusResponse(jobId, "STARTED"),
                )
                exitCode, payload = await self._async_lumectl(
                    "jobs", "start", "--job-id", jobId, clusterApiUrl=f"unix://{canned.socketPath}"
                )

                self.assertEqual(exitCode, int(ExitCode.success), payload)
                self.assertEqual(payload["message"], f"Job started: {jobId}")
                self.assertEqual(payload["data"], {"jobId": jobId, "status": "JOB_STATUS_STARTED"})
                read = f"GET /v1/jobs/{jobId} HTTP/1.1"
                self.assertEqual(
                    canned.requestLines, [f"POST /v1/jobs/{jobId}:start HTTP/1.1", read, read]
                )

    async def test_aStartThatCouldNotBeSentReportsTheClusterUnreachable(self) -> None:
        # The SDK's `CLUSTER_NOT_REACHABLE`: nothing was sent, so the start's
        # outcome is known -- not started -- and no status is followed.
        refusedPath = os.path.join(self.workDir, "refuses-start.sock")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(refusedPath)
        listener.close()
        refusedUrl = f"unix://{refusedPath}"

        exitCode, payload = await self._async_lumectl(
            "jobs", "start", "--job-id", str(uuid.uuid4()), clusterApiUrl=refusedUrl
        )

        self.assertEqual(exitCode, int(ExitCode.dependencyError), payload)
        self.assertEqual(payload["error"]["code"], "dependency.error")
        self.assertIn("is unreachable", payload["error"]["message"])
        details = payload["error"]["details"]
        self.assertEqual(
            (details["clusterApiUrl"], details["code"], details["httpStatus"], details["retryable"]),
            (refusedUrl, "CLUSTER_NOT_REACHABLE", 0, False),
        )

    async def test_anAnsweredClusterNotReachableIsARefusalNotUnreachable(self) -> None:
        # An HTTP answer carrying `CLUSTER_NOT_REACHABLE` (a 404 from whatever
        # answered) reached something: only the SDK's own, status 0, says
        # nothing was sent.
        jobId = str(uuid.uuid4())
        canned = await self._async_cannedClusterApi(
            _envelopeResponse(
                404, "Not Found", "CLUSTER_NOT_REACHABLE", "no cluster at this address",
                retryable=False,
            )
        )
        exitCode, payload = await self._async_lumectl(
            "jobs", "start", "--job-id", jobId, clusterApiUrl=f"unix://{canned.socketPath}"
        )

        self.assertEqual(exitCode, int(ExitCode.rpcError), payload)
        self.assertNotIn("is unreachable", payload["error"]["message"])
        self.assertIn("refused the request", payload["error"]["message"])
        details = payload["error"]["details"]
        self.assertEqual((details["code"], details["httpStatus"]), ("CLUSTER_NOT_REACHABLE", 404))
        self.assertEqual(canned.requestLines, [f"POST /v1/jobs/{jobId}:start HTTP/1.1"])

    async def test_aStartWhoseOutcomeIsUnknownIsFollowedThroughSeveralCreatedReads(self) -> None:
        # `jobs start` follows every 2 s; the job reads CREATED three times
        # before STARTED, and the start is sent once.
        jobId = str(uuid.uuid4())
        canned = await self._async_cannedClusterApi(
            _deadlineExceededStartResponse(),
            *[_statusResponse(jobId, "CREATED")] * 3,
            _statusResponse(jobId, "STARTED"),
        )

        exitCode, payload = await self._async_lumectl(
            "jobs", "start", "--job-id", jobId, clusterApiUrl=f"unix://{canned.socketPath}"
        )

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        self.assertEqual(payload["message"], f"Job started: {jobId}")
        self.assertEqual(payload["data"], {"jobId": jobId, "status": "JOB_STATUS_STARTED"})
        self.assertEqual(
            canned.requestLines,
            [f"POST /v1/jobs/{jobId}:start HTTP/1.1", *[f"GET /v1/jobs/{jobId} HTTP/1.1"] * 4],
        )

    async def test_aStartWhoseOutcomeIsUnknownAndJobStaysCreatedTimesOutNamingTheJob(self) -> None:
        # `jobs start` follows every 2 s for `START_FOLLOW_SECONDS` (600 s); the
        # follow itself is driven here with a one-second window, through the
        # real SDK client lumectl builds, over the same Unix-socket transport.
        jobId = str(uuid.uuid4())
        canned = await self._async_cannedClusterApi(
            _deadlineExceededStartResponse(), _statusResponse(jobId, "CREATED")
        )
        clock = _SteppedClock()
        http = httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=canned.socketPath))
        sdk = Client(ORIGIN, http_client=http, timeout_seconds=START_REQUEST_TIMEOUT_SECONDS)
        try:
            with self.assertRaises(LumeCliError) as raised:
                await _async_startJob(
                    sdk,
                    jobId=jobId,
                    debugHoldSeconds=None,
                    pollIntervalSeconds=0.05,
                    startFollowSeconds=1.0,
                    clock=clock.pollClock(),
                )
        finally:
            await sdk.async_close()
            await http.aclose()

        self.assertEqual(raised.exception.code, "timeout.error")
        self.assertEqual(int(raised.exception.exitCode), int(ExitCode.timeoutError))
        self.assertEqual(
            raised.exception.message,
            f"Timed out waiting for job {jobId} to start; the start may still complete.",
        )
        self.assertEqual(
            raised.exception.details, {"jobId": jobId, "lastStatus": "JOB_STATUS_CREATED"}
        )
        start = f"POST /v1/jobs/{jobId}:start HTTP/1.1"
        self.assertEqual(canned.requestLines.count(start), 1)
        self.assertEqual(canned.requestLines[0], start)
        # Polled every 50 ms for a second.
        self.assertEqual(
            canned.requestLines,
            [start, *[f"GET /v1/jobs/{jobId} HTTP/1.1"] * _READS_IN_ONE_SECOND_AT_50_MS],
        )

    async def test_aJobWaitThatRunsOutReadsTheJobEveryPollOfTheWindow(self) -> None:
        # `jobs wait` polls the cluster API's get every `--poll-interval` until
        # `--timeout`; driven here on a stepped clock through the real SDK
        # client over the same Unix-socket transport, so the number of reads is
        # the window and the interval, not the machine's speed.
        jobId = str(uuid.uuid4())
        canned = await self._async_cannedClusterApi(_statusResponse(jobId, "CREATED"))
        clock = _SteppedClock()
        http = httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=canned.socketPath))
        sdk = Client(ORIGIN, http_client=http, timeout_seconds=START_REQUEST_TIMEOUT_SECONDS)
        try:
            with self.assertRaises(LumeCliError) as raised:
                await _async_waitForJob(
                    sdk,
                    jobId=jobId,
                    waitFor="finished",
                    pollInterval=0.05,
                    timeoutSeconds=1.0,
                    clock=clock.pollClock(),
                )
        finally:
            await sdk.async_close()
            await http.aclose()

        self.assertEqual(raised.exception.code, "timeout.error")
        self.assertEqual(int(raised.exception.exitCode), int(ExitCode.timeoutError))
        self.assertEqual(
            canned.requestLines, [f"GET /v1/jobs/{jobId} HTTP/1.1"] * _READS_IN_ONE_SECOND_AT_50_MS
        )

    async def test_anErrorAfterTheSubmitAnsweredNamesTheJob(self) -> None:
        # Once the submit has answered the job exists: a refused start or
        # status read says which job.
        jobId = str(uuid.uuid4())
        appId = f"canned-{uuid.uuid4().hex[:8]}"
        denied = _envelopeResponse(
            403, "Forbidden", "PERMISSION_DENIED", "not allowed", retryable=False
        )
        # (A start sent and not answered goes back to the poll:
        # `test_aSubmitWhoseStartsOutcomeIsUnknownReportsTheJobStartedOnceItReadsStarted`.)
        cases = [
            (
                "a start refused outright",
                [_statusResponse(jobId, "CREATED"), denied],
                (), int(ExitCode.rpcError), "rpc.error", "JOB_STATUS_CREATED",
            ),
            (
                "a status read refused outright",
                [denied],
                (), int(ExitCode.rpcError), "rpc.error", "JOB_STATUS_SUBMITTED",
            ),
        ]
        for name, after, flags, expectedExit, expectedCode, lastStatus in cases:
            with self.subTest(name):
                canned = await self._async_cannedClusterApi(
                    *_submittedResponses(jobId, appId), *after
                )
                exitCode, payload = await self._async_submitWithLumectl(
                    None, "--app-id", appId, *flags, clusterApiUrl=f"unix://{canned.socketPath}"
                )
                self.assertEqual(exitCode, expectedExit, payload)
                self.assertEqual(payload["error"]["code"], expectedCode)
                details = payload["error"]["details"]
                self.assertEqual((details["jobId"], details["lastStatus"]), (jobId, lastStatus))
                self.assertEqual(details["code"], "PERMISSION_DENIED")

    async def test_aSubmissionTheClusterRefusesIsAnRpcErrorAndMakesNoJob(self) -> None:
        rowsBefore = await self._async_jobRowCount()
        dagFile, sentBytes = self._writeDagFile(self._dagBytes())

        # Minted for the default owner; submitted as another.
        exitCode, payload = await self._async_lumectl(
            "jobs",
            "submit",
            "--app-id",
            f"lumectl-{uuid.uuid4().hex[:8]}",
            "--owner",
            "someone-else@example.com",
            "--dag-file",
            dagFile,
            "--capability-token-file",
            self._writeTokenFile(sentBytes),
        )

        self.assertEqual(exitCode, int(ExitCode.rpcError), payload)
        details = payload["error"]["details"]
        self.assertGreaterEqual(details["httpStatus"], 400)
        self.assertLess(details["httpStatus"], 500)
        self.assertTrue(details["requestId"])
        self.assertEqual(await self._async_jobRowCount(), rowsBefore)

    async def test_listStatusAndWaitReadTheJobThroughTheGateway(self) -> None:
        jobId = await self._async_startedJobWithLumectl()

        exitCode, listed = await self._async_lumectl("jobs", "list")
        self.assertEqual(exitCode, int(ExitCode.success), listed)
        (job,) = [item for item in listed["data"]["jobs"] if item["jobId"] == jobId]
        self.assertEqual(set(job), _LIST_COLUMNS)
        self.assertEqual(
            (job["status"], job["owner"], job["jobType"]),
            ("JOB_STATUS_STARTED", DEFAULT_OWNER, "ASYNCHRONOUS"),
        )
        # The submit helper's app id, on an asynchronous DAG.
        self.assertRegex(job["appId"], r"^lumectl-[0-9a-f]{8}$")
        self.assertTrue(job["createdAt"])
        self.assertIn(f"{jobId} status=JOB_STATUS_STARTED", listed["message"])

        exitCode, status = await self._async_lumectl("jobs", "status", "--job-id", jobId)
        self.assertEqual(exitCode, int(ExitCode.success), status)
        self.assertEqual(
            (status["data"]["jobId"], status["data"]["status"]), (jobId, "JOB_STATUS_STARTED")
        )

        exitCode, waited = await self._async_lumectl(
            "jobs", "wait", "--job-id", jobId, "--for", "started", "--poll-interval", "0.1"
        )
        self.assertEqual(exitCode, int(ExitCode.success), waited)
        self.assertEqual(waited["data"]["status"], "JOB_STATUS_STARTED")

        # A condition that never holds runs out the existing timeout.
        getsBefore = len(self._accessRecords("/v1/jobs/{job_id}", "GET"))
        exitCode, timedOut = await self._async_lumectl(
            "jobs",
            "wait",
            "--job-id",
            jobId,
            "--for",
            "finished",
            "--timeout",
            "0.5",
            "--poll-interval",
            "0.1",
        )
        self.assertEqual(exitCode, int(ExitCode.timeoutError), timedOut)
        self.assertEqual(timedOut["error"]["code"], "timeout.error")
        # It read the job through the gateway's get. How many reads fit in the
        # real half-second timeout is the machine's speed: a loaded runner
        # makes one read last the whole of it. The count on a stepped clock is
        # `test_aJobWaitThatRunsOutReadsTheJobEveryPollOfTheWindow`.
        self.assertGreaterEqual(
            len(self._accessRecords("/v1/jobs/{job_id}", "GET")) - getsBefore, 1
        )

    async def test_cancelThroughTheGatewayKeepsTheJobListedWithAll(self) -> None:
        jobId = await self._async_startedJobWithLumectl()

        exitCode, cancelled = await self._async_lumectl(
            "jobs", "cancel", "--job-id", jobId, "--reason", "lumectl test"
        )
        self.assertEqual(exitCode, int(ExitCode.success), cancelled)
        self.assertEqual(cancelled["message"], f"Job cancellation submitted: {jobId}")
        self.assertEqual(len(self._accessRecords("/v1/jobs/{job_id}:cancel")), 1)

        exitCode, waited = await self._async_lumectl(
            "jobs",
            "wait",
            "--job-id",
            jobId,
            "--for",
            "cancelled",
            "--timeout",
            "60",
            "--poll-interval",
            "0.1",
        )
        self.assertEqual(exitCode, int(ExitCode.success), waited)

        # Cancelling again reads the job and sends nothing.
        exitCode, again = await self._async_lumectl("jobs", "cancel", "--job-id", jobId)
        self.assertEqual(exitCode, int(ExitCode.success), again)
        self.assertEqual(again["data"]["finalStatus"], "JOB_STATUS_CANCELLED")
        self.assertEqual(len(self._accessRecords("/v1/jobs/{job_id}:cancel")), 1)

        # Terminal jobs are listed only with --all; the row is kept.
        exitCode, active = await self._async_lumectl("jobs", "list")
        self.assertEqual(exitCode, int(ExitCode.success), active)
        self.assertNotIn(jobId, {job["jobId"] for job in active["data"]["jobs"]})
        exitCode, everything = await self._async_lumectl("jobs", "list", "--all")
        self.assertEqual(exitCode, int(ExitCode.success), everything)
        self.assertEqual(
            {job["jobId"]: job["status"] for job in everything["data"]["jobs"]}[jobId],
            "JOB_STATUS_CANCELLED",
        )
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)

        # Waiting for a status a cancelled job can never reach fails at once.
        exitCode, refused = await self._async_lumectl(
            "jobs", "wait", "--job-id", jobId, "--for", "finished", "--poll-interval", "0.1"
        )
        self.assertEqual(exitCode, int(ExitCode.preconditionError), refused)

    async def test_startStartsASubmittedJobOnceItIsCreated(self) -> None:
        await self.flowServer.async_stopCreateLoop()
        try:
            jobId, _ = await self._async_submittedWithTheSdk()
            self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "SUBMITTED")
            # Not CREATED yet: Flow Server's refusal, through the gateway.
            exitCode, early = await self._async_lumectl("jobs", "start", "--job-id", jobId)
        finally:
            await self.flowServer.async_startCreateLoop()
        self.assertEqual(exitCode, int(ExitCode.rpcError), early)
        self.assertEqual(early["error"]["details"]["code"], "FAILED_PRECONDITION")
        self.assertIn("not startable", early["error"]["details"]["message"])

        await self._async_waitForStatus(jobId, "CREATED")
        exitCode, payload = await self._async_lumectl(
            "jobs", "start", "--job-id", jobId, "--debug-hold", "45"
        )

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        self.assertEqual(payload["message"], f"Job started: {jobId}")
        self.assertEqual(payload["data"], {"jobId": jobId})
        self.assertEqual(await self._async_getStatus(uuid.UUID(jobId)), "STARTED")
        self.assertEqual(await self._async_debugColumns(jobId), (True, 45))

    async def test_cancelDeleteRemovesTheJobAndDeleteRefusesAnActiveOne(self) -> None:
        jobId = await self._async_startedJobWithLumectl()

        exitCode, refused = await self._async_lumectl("jobs", "delete", "--job-id", jobId)
        self.assertEqual(exitCode, int(ExitCode.rpcError), refused)
        self.assertEqual(
            (refused["error"]["details"]["code"], refused["error"]["details"]["httpStatus"]),
            ("FAILED_PRECONDITION", 409),
        )
        self.assertEqual(await self._async_jobRowCountFor(jobId), 1)

        exitCode, done = await self._async_lumectl(
            "jobs", "cancel", "--job-id", jobId, "--reason", "done", "--delete"
        )

        self.assertEqual(exitCode, int(ExitCode.success), done)
        self.assertEqual(done["message"], f"Job cancelled and deleted: {jobId}")
        self.assertEqual(
            done["data"],
            {
                "jobId": jobId,
                "finalStatus": "JOB_STATUS_CANCELLED",
                "deleteJobResponse": {"jobId": jobId},
            },
        )
        self.assertEqual(len(self._accessRecords("/v1/jobs/{job_id}:delete")), 2)
        self.assertEqual(await self._async_jobRowCountFor(jobId), 0)
        exitCode, everything = await self._async_lumectl("jobs", "list", "--all")
        self.assertEqual(exitCode, int(ExitCode.success), everything)
        self.assertNotIn(jobId, {job["jobId"] for job in everything["data"]["jobs"]})

        # A job cancelled on its own is deleted by `jobs delete`.
        other = await self._async_startedJobWithLumectl()
        exitCode, _ = await self._async_lumectl("jobs", "cancel", "--job-id", other)
        self.assertEqual(exitCode, int(ExitCode.success))
        await self._async_waitForStatus(other, "CANCELLED")
        exitCode, deleted = await self._async_lumectl("jobs", "delete", "--job-id", other)
        self.assertEqual(exitCode, int(ExitCode.success), deleted)
        self.assertEqual(deleted["message"], f"Job deleted: {other}")
        self.assertEqual(deleted["data"], {"jobId": other})
        self.assertEqual(await self._async_jobRowCountFor(other), 0)
        exitCode, gone = await self._async_lumectl("jobs", "delete", "--job-id", other)
        self.assertEqual(exitCode, int(ExitCode.rpcError), gone)
        self.assertEqual(gone["error"]["details"]["code"], "NOT_FOUND")

    async def test_logsKeepTheLinesAboutTheJobAndItsApp(self) -> None:
        appId = f"logs-{uuid.uuid4().hex[:8]}"
        exitCode, submitted = await self._async_submitWithLumectl(None, "--app-id", appId)
        self.assertEqual(exitCode, int(ExitCode.success), submitted)
        jobId = submitted["data"]["jobId"]
        otherJobId = str(uuid.uuid4())

        binDir = os.path.join(self.workDir, "bin")
        os.makedirs(binDir)
        argvFile = os.path.join(self.workDir, "kubectl-argv")
        kubectl = os.path.join(binDir, "kubectl")
        with open(kubectl, "w", encoding="utf-8") as handle:
            handle.write(
                "#!/bin/sh\n"
                f'echo "$*" >> {argvFile}\n'
                "cat <<'LOGS'\n"
                "unrelated line\n"
                f"job_id={jobId} launch completed\n"
                f"app_id={appId} operator ready\n"
                f"job_id={otherJobId} launch completed\n"
                "LOGS\n"
            )
        os.chmod(kubectl, 0o755)
        previousPath = os.environ.get("PATH", "")
        self.addCleanup(os.environ.__setitem__, "PATH", previousPath)
        os.environ["PATH"] = f"{binDir}{os.pathsep}{previousPath}"
        previousBin = os.environ.pop("LUMECTL_KUBECTL_BIN", None)
        if previousBin is not None:
            self.addCleanup(os.environ.__setitem__, "LUMECTL_KUBECTL_BIN", previousBin)

        exitCode, payload = await self._async_lumectl(
            "--namespace",
            "lumeflow-test",
            "--kube-context",
            "test-context",
            "jobs",
            "logs",
            "--job-id",
            jobId,
            "--tail",
            "10",
            "--since",
            "5m",
        )

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        data = payload["data"]
        self.assertEqual(
            (data["jobId"], data["status"], data["appId"]), (jobId, "JOB_STATUS_STARTED", appId)
        )
        self.assertNotIn("controllerId", data)
        expectedLines = f"job_id={jobId} launch completed\napp_id={appId} operator ready"
        self.assertEqual(
            [(s["component"], s["resourceRef"], s["logs"]) for s in data["sources"]],
            [
                ("flow-server", "deploy/flow-server", expectedLines),
                ("executor-control", "deploy/executor-control", expectedLines),
            ],
        )
        self.assertIn(f"Collected log snapshot for job {jobId}", payload["message"])
        with open(argvFile, encoding="utf-8") as handle:
            self.assertEqual(
                handle.read().splitlines(),
                [
                    f"--context test-context -n lumeflow-test logs deploy/{name} --tail 10 --since 5m"
                    for name in ("flow-server", "executor-control")
                ],
            )

    async def test_asyncModeInjectsThePayloadIntoTheJobsLink(self) -> None:
        jobId, appId = await self._async_startedJob()

        exitCode, payload = await self._async_lumectl(
            "requests",
            "submit-sync",
            "--async-mode",
            "--app-id",
            appId,
            "--payload",
            "hello from lumectl",
            "--payload-type-url",
            _TYPE_URL,
        )

        self.assertEqual(exitCode, int(ExitCode.success), payload)
        self.assertEqual(payload["message"], f"Submitted async sync request for app '{appId}'.")
        self.assertEqual((payload["data"]["appId"], payload["data"]["mode"]), (appId, "async"))
        self.assertIs(payload["data"]["injectMessageAccepted"], True)
        self.assertEqual(str(uuid.UUID(payload["data"]["traceId"])), payload["data"]["traceId"])
        (connectionId,) = {c for c, _ in self.substrateNode.enqueued}
        (delivered,) = self._messagesOn(connectionId)
        self.assertEqual(delivered.payload, b"hello from lumectl")
        self.assertEqual(delivered.payload_type.type_url, _TYPE_URL)
        self.assertEqual(delivered.message_context.trace_id, payload["data"]["traceId"])
        # Through the gateway's inject by app id, straight to OpNet: Flow
        # Server's InjectMessage is never called.
        (access,) = self._accessRecords("/v1/apps/{app_id}:inject")
        self.assertEqual(access.job_id, jobId)
        self.assertEqual(self.flowInjectCalls.calls, 0)

    async def test_asyncModePayloadsFileInjectsEveryLineAndRecordsEachTraceId(self) -> None:
        _, appId = await self._async_startedJob()
        path = os.path.join(self.workDir, "payloads.jsonl")
        with open(path, "w", encoding="utf-8") as handle:
            for text in ("first", "second"):
                handle.write(json.dumps({"payload_base64": base64.b64encode(text.encode()).decode()}))
                handle.write("\n")
        traceIds = []
        for output in ("text", "json"):
            outputPath = os.path.join(self.workDir, f"out-{output}.jsonl")
            command = (
                "requests", "submit-sync", "--async-mode", "--app-id", appId, "--payloads-file",
                path, "--payload-type-url", _TYPE_URL, "--parallelism", "2", "--output-file",
                outputPath,
            )
            exitCode, out, err, _ = await self._async_lumectlText(
                "--output", output, "--cluster-api-url", self.clusterApiUrl, *command
            )
            self.assertEqual(exitCode, int(ExitCode.success), out)
            # JSON Lines whatever --output says; nothing but the counts on stderr.
            self.assertEqual(err.splitlines()[-1], "sent=2 errors=0", err)
            with open(outputPath, encoding="utf-8") as handle:
                records = sorted(
                    (json.loads(line) for line in handle.read().splitlines()),
                    key=lambda record: record["line"],
                )
            self.assertEqual([r["line"] for r in records], [1, 2])
            for record in records:
                self.assertEqual(set(record), {"line", "latency_ms", "accepted", "trace_id"})
                self.assertIs(record["accepted"], True)
                self.assertIsInstance(record["latency_ms"], int)
                traceIds.append(str(uuid.UUID(record["trace_id"])))

        # Four messages on the job's link, each under the trace id recorded for it.
        (connectionId,) = {c for c, _ in self.substrateNode.enqueued}
        delivered = self._messagesOn(connectionId)
        self.assertEqual(
            sorted(m.payload for m in delivered), [b"first", b"first", b"second", b"second"]
        )
        traceOf = {m.message_context.trace_id: m.payload for m in delivered}
        self.assertEqual(
            [traceOf[t] for t in traceIds], [b"first", b"second", b"first", b"second"]
        )
        self.assertEqual(len(self._accessRecords("/v1/apps/{app_id}:inject")), 4)
        self.assertEqual(self.flowInjectCalls.calls, 0)

    async def test_anInterruptedPayloadsFileKeepsTheRecordsWrittenAndEndsItsProgressLine(self) -> None:
        # The gateway answers the first inject and never the second; the batch
        # is then cancelled, as `asyncio.run` cancels its task on Ctrl-C.
        traceId = str(uuid.uuid4())
        canned = await self._async_cannedClusterApi(
            _jsonResponse({"accepted": True, "trace_id": traceId}), None
        )
        url = f"unix://{canned.socketPath}"
        runtimeConfig = resolveRuntimeConfig(
            buildParser().parse_args(
                ["--cluster-api-url", url, "requests", "submit-sync", "--app-id", "a",
                 "--payloads-file", "-", "--payload-type-url", _TYPE_URL]
            )
        )
        requests = _async_fileRequests(
            _async_streamLines(io.BytesIO(b'{"payload_base64": "YQ=="}\n{"payload_base64": "Yg=="}\n')),
            defaultTypeUrl=_TYPE_URL,
            keyPrefix=None,
        )
        stream = io.StringIO()
        progress = _FileProgress(stream=stream, animate=True, total=2, parallelism=1)
        outputPath = os.path.join(self.workDir, "interrupted.jsonl")
        http = httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=canned.socketPath))
        sdk = Client(ORIGIN, http_client=http)
        try:
            with open(outputPath, "w", encoding="utf-8") as output:
                sending = asyncio.create_task(
                    _async_sendFileRequests(
                        sdk,
                        runtimeConfig,
                        requests,
                        asyncMode=True,
                        appId="a",
                        timeoutMs=90_000,
                        readyWaitSeconds=0.0,
                        parallelism=1,
                        progress=progress,
                        writeRecord=_RecordWriter(output, path=outputPath).write,
                    )
                )

                async def async_secondSent() -> bool:
                    return len(canned.requestLines) == 2

                await self._async_waitFor(async_secondSent, timeoutSeconds=60.0)
                sending.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await sending
        finally:
            await sdk.async_close()
            await http.aclose()

        # Line 1's record, flushed when its call ended, stays written.
        with open(outputPath, encoding="utf-8") as handle:
            records = [json.loads(line) for line in handle.read().splitlines()]
        self.assertEqual(len(records), 1, records)
        self.assertEqual((records[0]["line"], records[0]["trace_id"]), (1, traceId))
        written = stream.getvalue()
        self.assertTrue(
            written.endswith(
                "\rSending 2 requests (1 at a time)... 1/2 interrupted.\x1b[K\nsent=1 errors=0\n"
            ),
            repr(written),
        )
        self.assertEqual(written.count("\n"), 2, repr(written))

    async def test_aWorkerWaitingForALineWhenAWriteFailsSendsNothing(self) -> None:
        # Two workers on a stdin pipe holding only line 1. One sends line 1
        # while the other waits for line 2. Line 1's record cannot be
        # written (the output is a pipe whose reader has gone); only then is
        # line 2 written to stdin. The waiting worker takes it and drops it:
        # one inject, and the batch raises the write failure.
        traceId = str(uuid.uuid4())
        answer = _jsonResponse({"accepted": True, "trace_id": traceId})
        canned = await self._async_cannedClusterApi(answer, answer)
        url = f"unix://{canned.socketPath}"
        runtimeConfig = resolveRuntimeConfig(
            buildParser().parse_args(
                ["--cluster-api-url", url, "requests", "submit-sync", "--app-id", "a",
                 "--payloads-file", "-", "--payload-type-url", _TYPE_URL]
            )
        )
        stdinRead, stdinWrite = os.pipe()
        outputRead, outputWrite = os.pipe()
        os.close(outputRead)
        stdin = os.fdopen(stdinRead, "rb", buffering=0)
        output = os.fdopen(outputWrite, "w", encoding="utf-8")
        self.addCleanup(stdin.close)
        stdinOpen = True
        os.write(stdinWrite, b'{"payload_base64": "YQ=="}\n')
        requests = _async_fileRequests(
            _async_streamLines(stdin), defaultTypeUrl=_TYPE_URL, keyPrefix=None
        )
        writer = _RecordWriter(output, path="out.jsonl")
        writeTried = asyncio.Event()

        def writeRecord(record: dict) -> None:
            try:
                writer.write(record)
            finally:
                writeTried.set()

        stream = io.StringIO()
        http = httpx.AsyncClient(transport=httpx.AsyncHTTPTransport(uds=canned.socketPath))
        sdk = Client(ORIGIN, http_client=http)
        try:
            sending = asyncio.create_task(
                _async_sendFileRequests(
                    sdk,
                    runtimeConfig,
                    requests,
                    asyncMode=True,
                    appId="a",
                    timeoutMs=90_000,
                    readyWaitSeconds=0.0,
                    parallelism=2,
                    progress=_FileProgress(stream=stream, animate=False, total=None, parallelism=2),
                    writeRecord=writeRecord,
                )
            )
            await asyncio.wait_for(writeTried.wait(), timeout=60.0)
            self.assertTrue(writer.failed)
            os.write(stdinWrite, b'{"payload_base64": "Yg=="}\n')
            os.close(stdinWrite)
            stdinOpen = False
            with self.assertRaises(LumeCliError) as raised:
                await asyncio.wait_for(sending, timeout=60.0)
        finally:
            if stdinOpen:
                os.close(stdinWrite)
            await sdk.async_close()
            await http.aclose()
            try:
                output.close()
            except OSError:
                pass

        self.assertEqual(raised.exception.code, "validation.error")
        self.assertTrue(
            raised.exception.message.startswith("--output-file out.jsonl cannot be written:"),
            raised.exception.message,
        )
        # Line 2 was taken and never sent.
        self.assertEqual(len(canned.requestLines), 1, canned.requestLines)
        self.assertEqual(stream.getvalue(), "sent=0 errors=0\n")

    async def test_asyncModeWithAnIdempotencyKeyInjectsTheMessageOnce(self) -> None:
        jobId, appId = await self._async_startedJob()

        # The same command twice: both accepted, one message on the link.
        for _ in range(2):
            exitCode, injected = await self._async_injectWithLumectl(
                appId, self.clusterApiUrl, "--idempotency-key", "order-21"
            )
            self.assertEqual(exitCode, int(ExitCode.success), injected)
            self.assertIs(injected["data"]["injectMessageAccepted"], True)
            self.assertEqual(injected["data"]["idempotencyKey"], "order-21")
        # The id the gateway derives from the key and the job: the key
        # reached the gateway's body.
        self.assertEqual(self.substrateNode.storedMessageIds, [self._derivedId(jobId, "order-21")])
        self.assertEqual(
            [m.payload for _, m in self.substrateNode.enqueued], [b"hello from lumectl"]
        )

        # Without the key the same command is a new message.
        exitCode, unkeyed = await self._async_injectWithLumectl(appId, self.clusterApiUrl)
        self.assertEqual(exitCode, int(ExitCode.success), unkeyed)
        self.assertNotIn("idempotencyKey", unkeyed["data"])
        self.assertEqual(len(self.substrateNode.storedMessageIds), 2)

    async def test_asyncModeWithAKeySendsOneAbsoluteDeadlineFromItsTimeout(self) -> None:
        jobId, appId = await self._async_startedJob()
        recorded = RecordedBodies(self.injectGateway)

        # With a key: one absolute deadline, the SDK's, fixed when the inject
        # is made as `--ready-wait-timeout` plus `--timeout`; it is also the
        # key's replay window.
        before = int(time.time() * 1000)
        exitCode, injected = await self._async_injectWithLumectl(
            appId,
            self.clusterApiUrl,
            "--timeout",
            "20",
            "--ready-wait-timeout",
            "10",
            "--idempotency-key",
            "order-23",
        )
        after = int(time.time() * 1000)
        self.assertEqual(exitCode, int(ExitCode.success), injected)
        ((path, keyed),) = recorded.bodies
        self.assertEqual(path, f"/v1/apps/{appId}:inject")
        self.assertEqual(keyed["idempotency_key"], "order-23")
        # Only the time left to it travels, never the deadline itself
        # (boundary design §9).
        self.assertNotIn("deadline_unix_ms", keyed)
        self.assertLessEqual(keyed["timeout_ms"], 10_000 + 20_000)
        self.assertGreaterEqual(keyed["timeout_ms"], 10_000 + 20_000 - (after - before))
        # The gateway took it: the message is on the job's link once.
        self.assertEqual(self.substrateNode.storedMessageIds, [self._derivedId(jobId, "order-23")])

        # Without one: only the relative timeout, as before.
        recorded.bodies.clear()
        exitCode, unkeyed = await self._async_injectWithLumectl(
            appId, self.clusterApiUrl, "--timeout", "20"
        )
        self.assertEqual(exitCode, int(ExitCode.success), unkeyed)
        ((_, sent),) = recorded.bodies
        self.assertNotIn("deadline_unix_ms", sent)
        self.assertEqual(sent["timeout_ms"], 20_000)

    async def test_aKeyedCallWithAnUnknownOutcomeSaysToReRunWithTheSameKey(self) -> None:
        cases = (
            (
                ("--async-mode",),
                "inject",
                "the message may have been injected; re-run with the same --idempotency-key "
                "to deliver it once",
            ),
            (
                (),
                "invoke",
                "the request may have reached the job; re-run with the same --idempotency-key "
                "to run it at most once",
            ),
        )
        for mode, verb, advice in cases:
            with self.subTest(verb=verb):
                # A proxy's plain 502: the call was sent and may have run.
                canned = await self._async_cannedClusterApi(
                    _httpResponse(502, "Bad Gateway", "text/html", b"<html>bad gateway</html>")
                )
                cannedUrl = f"unix://{canned.socketPath}"
                exitCode, result = await self._async_lumectl(
                    "requests",
                    "submit-sync",
                    *mode,
                    "--app-id",
                    "orders",
                    "--payload",
                    "x",
                    "--payload-type-url",
                    _TYPE_URL,
                    "--idempotency-key",
                    "order-22",
                    clusterApiUrl=cannedUrl,
                )
                self.assertEqual(exitCode, int(ExitCode.dependencyError), result)
                self.assertEqual(result["error"]["code"], "dependency.outcome_unknown")
                self.assertEqual(
                    result["error"]["message"],
                    f"The cluster API at {cannedUrl} did not answer: {advice}.",
                )
                self.assertEqual(canned.requestLines, [f"POST /v1/apps/orders:{verb} HTTP/1.1"])

    async def test_anInjectBeforeTheJobStartsWaitsWithinTheReadyWait(self) -> None:
        await self.flowServer.async_stopCreateLoop()
        try:
            jobId, appId = await self._async_submittedWithTheSdk()
            exitCode, early = await self._async_injectWithLumectl(
                appId, self.clusterApiUrl, "--ready-wait-timeout", "0"
            )
        finally:
            await self.flowServer.async_startCreateLoop()
        self.assertEqual(exitCode, int(ExitCode.dependencyError), early)
        self.assertEqual(
            (early["error"]["details"]["code"], early["error"]["details"]["retryable"]),
            ("JOB_NOT_STARTED", True),
        )
        self.assertEqual(self.substrateNode.enqueued, [])

        # With a budget the inject waits for the job to start.
        injecting = asyncio.create_task(
            self._async_injectWithLumectl(appId, self.clusterApiUrl, "--ready-wait-timeout", "60")
        )
        await self._async_waitForStatus(jobId, "CREATED")
        started = await self.injectHttp.post(f"/v1/jobs/{jobId}:start")
        self.assertEqual(started.status_code, 200, started.text)
        exitCode, injected = await asyncio.wait_for(injecting, 90)
        self.assertEqual(exitCode, int(ExitCode.success), injected)
        self.assertIs(injected["data"]["injectMessageAccepted"], True)
        self.assertEqual(len(self.substrateNode.enqueued), 1)

    async def test_aSynchronousJobSubmittedWithAnAppIdIsNotInjectedInto(self) -> None:
        syncDag = base64.b64decode(self._buildSerializedSynchronousDag())
        exitCode, submitted = await self._async_submitWithLumectl(
            syncDag, "--app-id", "lumectl-sync-app"
        )
        self.assertEqual(exitCode, int(ExitCode.success), submitted)
        jobId = submitted["data"]["jobId"]

        exitCode, listed = await self._async_lumectl("jobs", "list")
        (job,) = [item for item in listed["data"]["jobs"] if item["jobId"] == jobId]
        self.assertEqual((job["appId"], job["jobType"]), ("lumectl-sync-app", "SYNCHRONOUS"))

        exitCode, refused = await self._async_injectWithLumectl(
            "lumectl-sync-app", self.clusterApiUrl
        )
        # The gateway's precondition refusal: the mode must match the job's type.
        self.assertEqual(exitCode, int(ExitCode.rpcError), refused)
        self.assertEqual(
            (refused["error"]["details"]["code"], refused["error"]["details"]["httpStatus"]),
            ("FAILED_PRECONDITION", 409),
        )
        self.assertEqual(self.substrateNode.enqueued, [])

    async def test_anUnknownJobIsAnRpcErrorFromTheGateway(self) -> None:
        missing = str(uuid.uuid4())

        exitCode, status = await self._async_lumectl("jobs", "status", "--job-id", missing)
        self.assertEqual(exitCode, int(ExitCode.rpcError), status)
        self.assertEqual(
            (status["error"]["details"]["code"], status["error"]["details"]["httpStatus"]),
            ("NOT_FOUND", 404),
        )

        exitCode, injected = await self._async_injectWithLumectl(
            f"missing-{uuid.uuid4().hex[:8]}", self.clusterApiUrl
        )
        self.assertEqual(exitCode, int(ExitCode.rpcError), injected)
        self.assertEqual(injected["error"]["details"]["code"], "JOB_NOT_FOUND")

    async def test_theUrlComesFromTheEnvironmentAndTheFlagWins(self) -> None:
        jobId = await self._async_startedJobWithLumectl()
        os.environ[CLUSTER_API_URL_ENV_VAR] = self.clusterApiUrl

        exitCode, listed = await self._async_lumectl("jobs", "list", clusterApiUrl=None)
        self.assertEqual(exitCode, int(ExitCode.success), listed)
        self.assertIn(jobId, {job["jobId"] for job in listed["data"]["jobs"]})

        # The flag names a socket nothing listens on, and it is the one used.
        nowhere = f"unix://{os.path.join(self.workDir, 'nothing-listens.sock')}"
        exitCode, unreachable = await self._async_lumectl("jobs", "list", clusterApiUrl=nowhere)
        self.assertEqual(exitCode, int(ExitCode.dependencyError), unreachable)
        self.assertEqual(unreachable["error"]["code"], "dependency.error")
        self.assertEqual(unreachable["error"]["details"]["clusterApiUrl"], nowhere)

    async def test_aSubmissionSentAndNotAnsweredIsOutcomeUnknownNotUnreachable(self) -> None:
        # The bound here is the flag's, shorter than the submit's own 80 s.
        hanging = await self._async_cannedClusterApi(None)
        dagFile, sentBytes = self._writeDagFile(self._dagBytes())
        submit = (
            "jobs",
            "submit",
            "--app-id",
            f"lumectl-{uuid.uuid4().hex[:8]}",
            "--owner",
            DEFAULT_OWNER,
            "--dag-file",
            dagFile,
            "--capability-token-file",
            self._writeTokenFile(sentBytes),
            # The hanging server is the gate, so the flag only has to outlast the connect.
            "--request-timeout",
            "20",
        )
        hangingUrl = f"unix://{hanging.socketPath}"

        exitCode, unanswered = await self._async_lumectl(*submit, clusterApiUrl=hangingUrl)

        self.assertEqual(exitCode, int(ExitCode.dependencyError), unanswered)
        self.assertEqual(unanswered["error"]["code"], "dependency.outcome_unknown")
        self.assertIn(
            "the request was sent and not answered; running the same command again "
            "returns the same job",
            unanswered["error"]["message"],
        )
        self.assertEqual(unanswered["error"]["details"]["clusterApiUrl"], hangingUrl)
        # It was sent, once, with the flag's deadline.
        self.assertEqual(hanging.requestLines, ["POST /v1/jobs HTTP/1.1"])
        self.assertEqual(hanging.requestHeaders[0]["x-lumesof-timeout-ms"], "20000")

        # A socket that refuses the connection is unreachable: nothing was sent.
        refusedPath = os.path.join(self.workDir, "refuses.sock")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(refusedPath)
        listener.close()
        refusedUrl = f"unix://{refusedPath}"
        exitCode, refused = await self._async_lumectl(*submit, clusterApiUrl=refusedUrl)
        self.assertEqual(exitCode, int(ExitCode.dependencyError), refused)
        self.assertEqual(refused["error"]["code"], "dependency.error")
        self.assertIn("is unreachable", refused["error"]["message"])
        self.assertEqual(refused["error"]["details"]["clusterApiUrl"], refusedUrl)

    async def test_aSubmissionWhoseConnectionClosesUnansweredIsOutcomeUnknown(self) -> None:
        # The server takes the whole submit and closes the connection without
        # answering: the job may have been made, so it is not "unreachable".
        dropping = await self._async_cannedClusterApi(_CLOSE_WITHOUT_ANSWERING)
        dagFile, sentBytes = self._writeDagFile(self._dagBytes())
        droppingUrl = f"unix://{dropping.socketPath}"
        exitCode, dropped = await self._async_lumectl(
            "jobs",
            "submit",
            "--app-id",
            f"lumectl-{uuid.uuid4().hex[:8]}",
            "--owner",
            DEFAULT_OWNER,
            "--dag-file",
            dagFile,
            "--capability-token-file",
            self._writeTokenFile(sentBytes),
            clusterApiUrl=droppingUrl,
        )
        self.assertEqual(exitCode, int(ExitCode.dependencyError), dropped)
        self.assertEqual(dropped["error"]["code"], "dependency.outcome_unknown")
        self.assertEqual(
            dropped["error"]["message"],
            f"The cluster API at {droppingUrl} did not answer: the request was sent and not "
            f"answered; running the same command again returns the same job.",
        )
        self.assertEqual(dropped["error"]["details"]["retryable"], False)
        self.assertEqual(dropped["error"]["details"]["code"], "OUTCOME_UNKNOWN")
        # It was sent: the submission reached the server, once.
        self.assertEqual(dropping.requestLines, ["POST /v1/jobs HTTP/1.1"])

    async def _async_injectWithLumectl(
        self, appId: str, clusterApiUrl: str, *extraArgs: str
    ) -> tuple[int, dict]:
        return await self._async_lumectl(
            "requests",
            "submit-sync",
            "--async-mode",
            "--app-id",
            appId,
            "--payload",
            "hello from lumectl",
            "--payload-type-url",
            _TYPE_URL,
            *extraArgs,
            clusterApiUrl=clusterApiUrl,
        )

    async def test_anEmptyAppIdIsAValidationErrorBeforeAnyRequest(self) -> None:
        # argparse accepts `--app-id ""`. Were a request sent, this server's
        # refusal would come back as an rpc error and its request line would
        # be recorded; the synchronous mode would raise from the SDK instead.
        canned = await self._async_cannedClusterApi(
            _envelopeResponse(400, "Bad Request", "INVALID_ARGUMENT", "app_id is empty", retryable=False)
        )
        for appId in ("", "   "):
            for mode in ((), ("--async-mode",)):
                with self.subTest(appId=appId, mode=mode):
                    exitCode, payload = await self._async_lumectl(
                        "requests",
                        "submit-sync",
                        *mode,
                        "--app-id",
                        appId,
                        "--payload",
                        "x",
                        "--payload-type-url",
                        _TYPE_URL,
                        clusterApiUrl=f"unix://{canned.socketPath}",
                    )
                    self.assertEqual(exitCode, int(ExitCode.validationError), payload)
                    self.assertEqual(payload["error"]["code"], "validation.error")
                    self.assertEqual(
                        payload["error"]["message"], "--app-id must name an app; it is empty."
                    )
        self.assertEqual(canned.requestLines, [])

    async def test_anInjectSentAndNotAnsweredIsOutcomeUnknownWithTheInjectAdvice(self) -> None:
        # The inject is received and never answered: its own deadline
        # (`--timeout`, plus the SDK's margin) runs out after sending.
        appId = "orders"
        hanging = await self._async_cannedClusterApi(None)
        hangingUrl = f"unix://{hanging.socketPath}"

        exitCode, unanswered = await self._async_injectWithLumectl(
            appId, hangingUrl, "--timeout", "1"
        )

        self.assertEqual(exitCode, int(ExitCode.dependencyError), unanswered)
        self.assertEqual(unanswered["error"]["code"], "dependency.outcome_unknown")
        self.assertEqual(
            unanswered["error"]["message"],
            f"The cluster API at {hangingUrl} did not answer: the message may have been "
            f"injected; check before re-sending.",
        )
        self.assertEqual(unanswered["error"]["details"]["retryable"], False)
        # It was sent, once, by app id, with nothing read first.
        self.assertEqual(hanging.requestLines, [f"POST /v1/apps/{appId}:inject HTTP/1.1"])

    async def test_anInjectTheGatewayTimedOutIsOutcomeUnknownNotRetryable(self) -> None:
        # The gateway's own after-send timeout (`inject_adapter`'s 504
        # DEADLINE_EXCEEDED, which it marks retryable) and a proxy's plain 504
        # or 502 both say the message may have been delivered.
        cases = [
            (
                "the gateway's 504 DEADLINE_EXCEEDED",
                _httpResponse(
                    504,
                    "Gateway Timeout",
                    "application/json",
                    json.dumps(
                        renderErrorEnvelope(
                            code="DEADLINE_EXCEEDED",
                            message=(
                                "opnet manager did not answer in time; the message may have "
                                "been accepted"
                            ),
                            request_id="req-504",
                            retryable=True,
                        )
                    ).encode("utf-8"),
                ),
                ("DEADLINE_EXCEEDED", "req-504"),
            ),
            (
                "a proxy's plain 504",
                _httpResponse(504, "Gateway Timeout", "text/html", b"<html>timeout</html>"),
                ("OUTCOME_UNKNOWN", ""),
            ),
            (
                "a proxy's plain 502",
                _httpResponse(502, "Bad Gateway", "text/html", b"<html>bad gateway</html>"),
                ("OUTCOME_UNKNOWN", ""),
            ),
        ]
        for name, response, (expectedCode, expectedRequestId) in cases:
            with self.subTest(name):
                canned = await self._async_cannedClusterApi(response)
                cannedUrl = f"unix://{canned.socketPath}"
                exitCode, result = await self._async_injectWithLumectl("orders", cannedUrl)
                self.assertEqual(exitCode, int(ExitCode.dependencyError), result)
                self.assertEqual(result["error"]["code"], "dependency.outcome_unknown")
                self.assertEqual(
                    result["error"]["message"],
                    f"The cluster API at {cannedUrl} did not answer: the message may have "
                    f"been injected; check before re-sending.",
                )
                details = result["error"]["details"]
                self.assertEqual(
                    (details["code"], details["requestId"], details["retryable"]),
                    (expectedCode, expectedRequestId, False),
                )
                self.assertEqual(
                    canned.requestLines, ["POST /v1/apps/orders:inject HTTP/1.1"]
                )

    async def test_aReadNotAnsweredWithinTheRequestTimeoutGetsTheGenericAdvice(self) -> None:
        # Nothing was changed: the read hung past --request-timeout.
        jobId = str(uuid.uuid4())
        hanging = await self._async_cannedClusterApi(None)
        hangingUrl = f"unix://{hanging.socketPath}"

        # The hanging server is the gate, so the flag only has to outlast the connect.
        exitCode, unanswered = await self._async_lumectl(
            "jobs", "status", "--job-id", jobId, "--request-timeout", "20",
            clusterApiUrl=hangingUrl,
        )

        self.assertEqual(exitCode, int(ExitCode.dependencyError), unanswered)
        self.assertEqual(unanswered["error"]["code"], "dependency.outcome_unknown")
        self.assertEqual(
            unanswered["error"]["message"],
            f"The cluster API at {hangingUrl} did not answer: the request was sent and not "
            f"answered; its outcome is unknown.",
        )
        self.assertEqual(hanging.requestLines, [f"GET /v1/jobs/{jobId} HTTP/1.1"])

    async def test_theRequestTimeoutTravelsAsTheDeadlineHeaderAndTheCeilingWithoutIt(self) -> None:
        jobId = str(uuid.uuid4())
        canned = await self._async_cannedClusterApi(_statusResponse(jobId, "STARTED"))
        cannedUrl = f"unix://{canned.socketPath}"

        for flags in (("--request-timeout", "60"), ()):
            exitCode, payload = await self._async_lumectl(
                "jobs", "status", "--job-id", jobId, *flags, clusterApiUrl=cannedUrl
            )
            self.assertEqual(exitCode, int(ExitCode.success), payload)
        withFlag, without = canned.requestHeaders
        self.assertEqual(withFlag["x-lumesof-timeout-ms"], "60000")
        # Without --request-timeout the SDK still bounds the request at the cluster API's
        # 90 s request ceiling (boundary design section 9).
        self.assertEqual(without["x-lumesof-timeout-ms"], "90000")

    async def test_aReadsGatewayTimeoutBeforeACancelStaysRetryable(self) -> None:
        # Only the mutating request is outcome unknown: a 504 on cancel's
        # status read sent no cancel, so it stays a retryable dependency error.
        jobId = str(uuid.uuid4())
        canned = await self._async_cannedClusterApi(
            _httpResponse(504, "Gateway Timeout", "text/html", b"<html>timeout</html>")
        )
        cannedUrl = f"unix://{canned.socketPath}"
        exitCode, result = await self._async_lumectl(
            "jobs", "cancel", "--job-id", jobId, clusterApiUrl=cannedUrl
        )
        self.assertEqual(exitCode, int(ExitCode.dependencyError), result)
        self.assertEqual(result["error"]["code"], "dependency.error")
        self.assertEqual(result["error"]["details"]["retryable"], True)
        self.assertEqual(canned.requestLines, [f"GET /v1/jobs/{jobId} HTTP/1.1"])

    async def test_aCancelTheGatewayTimedOutIsOutcomeUnknown(self) -> None:
        # The status read is answered with the real gateway's bytes for a
        # started job; the cancel itself is answered by a proxy's 502.
        jobId, _ = await self._async_startedJob()
        read = await self.injectHttp.get(f"/v1/jobs/{jobId}")
        self.assertEqual(read.status_code, 200, read.text)
        status = _httpResponse(200, "OK", "application/json", read.content)
        canned = await self._async_cannedClusterApi(
            status, _httpResponse(502, "Bad Gateway", "text/html", b"<html>bad gateway</html>")
        )
        cannedUrl = f"unix://{canned.socketPath}"
        exitCode, result = await self._async_lumectl(
            "jobs", "cancel", "--job-id", jobId, clusterApiUrl=cannedUrl
        )
        self.assertEqual(exitCode, int(ExitCode.dependencyError), result)
        self.assertEqual(result["error"]["code"], "dependency.outcome_unknown")
        self.assertEqual(result["error"]["details"]["retryable"], False)
        self.assertEqual(
            canned.requestLines,
            [f"GET /v1/jobs/{jobId} HTTP/1.1", f"POST /v1/jobs/{jobId}:cancel HTTP/1.1"],
        )

    async def test_aSubmissionTheGatewayTimedOutIsOutcomeUnknownWithTheSubmitAdvice(self) -> None:
        canned = await self._async_cannedClusterApi(
            _httpResponse(
                504,
                "Gateway Timeout",
                "application/json",
                json.dumps(
                    renderErrorEnvelope(
                        code="DEADLINE_EXCEEDED",
                        message="the job did not start in time",
                        request_id="req-submit-504",
                        retryable=True,
                    )
                ).encode("utf-8"),
            )
        )
        dagFile, sentBytes = self._writeDagFile(self._dagBytes())
        cannedUrl = f"unix://{canned.socketPath}"
        exitCode, result = await self._async_lumectl(
            "jobs",
            "submit",
            "--app-id",
            f"lumectl-{uuid.uuid4().hex[:8]}",
            "--owner",
            DEFAULT_OWNER,
            "--dag-file",
            dagFile,
            "--capability-token-file",
            self._writeTokenFile(sentBytes),
            clusterApiUrl=cannedUrl,
        )
        self.assertEqual(exitCode, int(ExitCode.dependencyError), result)
        self.assertEqual(result["error"]["code"], "dependency.outcome_unknown")
        self.assertIn("running the same command again returns the same job", result["error"]["message"])
        details = result["error"]["details"]
        self.assertEqual(
            (details["code"], details["requestId"], details["retryable"]),
            ("DEADLINE_EXCEEDED", "req-submit-504", False),
        )
        self.assertEqual(canned.requestLines, ["POST /v1/jobs HTTP/1.1"])

    async def test_aRetryableFailureIsADependencyErrorAndARefusalIsAnRpcError(self) -> None:
        jobId = str(uuid.uuid4())
        cases = [
            (
                "a proxy's plain 502",
                _httpResponse(502, "Bad Gateway", "text/html", b"<html>bad gateway</html>"),
                int(ExitCode.dependencyError),
                "dependency.error",
                ("HTTP_502", "", True),
            ),
            (
                "the gateway's 503 UNAVAILABLE",
                _httpResponse(
                    503,
                    "Service Unavailable",
                    "application/json",
                    json.dumps(
                        renderErrorEnvelope(
                            code="UNAVAILABLE",
                            message="flow server is unavailable",
                            request_id="req-503",
                            retryable=True,
                        )
                    ).encode("utf-8"),
                ),
                int(ExitCode.dependencyError),
                "dependency.error",
                ("UNAVAILABLE", "req-503", True),
            ),
            (
                "the gateway's 409 FAILED_PRECONDITION",
                _httpResponse(
                    409,
                    "Conflict",
                    "application/json",
                    json.dumps(
                        renderErrorEnvelope(
                            code="FAILED_PRECONDITION",
                            message="the job is not running",
                            request_id="req-409",
                            retryable=False,
                        )
                    ).encode("utf-8"),
                ),
                int(ExitCode.rpcError),
                "rpc.error",
                ("FAILED_PRECONDITION", "req-409", False),
            ),
        ]
        for name, response, expectedExit, expectedCode, expectedDetails in cases:
            with self.subTest(name):
                canned = await self._async_cannedClusterApi(response)
                exitCode, result = await self._async_lumectl(
                    "jobs", "status", "--job-id", jobId, clusterApiUrl=f"unix://{canned.socketPath}"
                )
                self.assertEqual(exitCode, expectedExit, result)
                self.assertEqual(result["error"]["code"], expectedCode)
                details = result["error"]["details"]
                self.assertEqual(
                    (details["code"], details["requestId"], details["retryable"]), expectedDetails
                )
                self.assertEqual(canned.requestLines, [f"GET /v1/jobs/{jobId} HTTP/1.1"])


def load_tests(loader, tests, pattern):
    """This class's own tests, not those it inherits."""
    del tests, pattern
    suite = unittest.TestSuite()
    for test in loader.loadTestsFromTestCase(LumectlThroughTheGatewayTest):
        if test._testMethodName in vars(LumectlThroughTheGatewayTest):
            suite.addTest(test)
    return suite


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    runTests()
