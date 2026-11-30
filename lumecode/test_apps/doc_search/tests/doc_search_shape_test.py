"""The six shape tests of APP_DESIGN.md section 8, on the whole graph.

The tests run the real doc_search graph under `StandaloneGraphTestDriver`:
Flow Server, the braft substrate, a sidecar per operator replica, and one
container per replica, with `chat` calling the tool operators over call edges.
A test talks to the job the way the front end does, one `ChatRequest` per
message carrying its own session's transcript, and reads the replies. Where a
reply cannot show what happened (which pages were fetched, how often a handler
ran), it reads the operators' own log lines.

The graph starts once per test class and every scenario of the class runs
against that one job, each on its own index (its own start page) and its own
chat session. `DocSearchShapeTests` holds five scenarios. The redelivery
scenario has a class of its own, `DocSearchLeaseShapeTests`, because it makes
`fetch` fail the first delivery attempt of every task (`fail_first_attempt`),
which is set for the whole job. The SDK renews a held delivery while its
handler runs, so a slow handler is no longer redelivered; a handler that raises
is: its delivery is nacked and delivered again.

To stop a crawl mid-way, a scenario indexes with `hold=<n>`: `frontier`
discovers the pages past depth n but fetches none of them until the scenario
sends `release <index_id>` (shape-test scaffolding).

`index_tool`, `status_tool`, `frontier` and `embed` keep their state in the
progress database. Each class starts its own in-memory PostgreSQL with the schema's
migrations, so a crawl the first class's job left in flight holds none of the
second's per-host fetch slots. The database listens on a Unix socket only, and
an operator container reaches the host only over TCP (`host.docker.internal`),
so the class forwards a TCP port on the host to the socket (`_DbForwarder`),
listening on the Docker host-gateway address only (the database has no
password), and gives the four operators `--db_target tcp://host.docker.internal:<port>`. The
synthetic site has no server, so `frontier` runs with `--obey_robots_txt false`,
and no bucket or Vertex AI, so `embed` runs with `--site synthetic`.
"""

from __future__ import annotations

import asyncio
import glob
import ipaddress
import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
import uuid
from typing import Awaitable, Callable, Dict, Optional, Sequence

from google.protobuf import any_pb2

from lumecode.test_apps.doc_search import chat_policy
from lumecode.test_apps.doc_search import doc_search_flow
from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import synthetic_site
from lumecode.crdb.schemas.doc_search_db.inmemory_db import InmemoryDocSearchDb
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import (
    BasePublisher,
    StandaloneGraphTestDriver,
    SyncGeneratorAndVerifier,
)
from lumecode.actgraph.runtime.v1.test_utils.test_registry import removeTestRegistry, startTestRegistry
from python.runfiles import Runfiles

LOG = logging.getLogger(__name__)

_TEST_CI: InmemoryDevClusterFlowDb | None = None
#: Operator name -> the image reference each operator runs, pushed once for every class.
_IMAGE_REFS: Dict[str, str] = {}
_REGISTRY_CONTAINER_ID = ""
#: (loader target, registry repository, operator name) of every operator image.
_IMAGES = tuple(
    (f"{module}_test_load", f"doc-search-{module.replace('_', '-')}", operatorName)
    for module, operatorName in (
        ("chat_operator", doc_search_flow.CHAT),
        ("index_tool_operator", doc_search_flow.INDEX_TOOL),
        ("status_tool_operator", doc_search_flow.STATUS_TOOL),
        ("search_tool_operator", doc_search_flow.SEARCH_TOOL),
        ("frontier_operator", doc_search_flow.FRONTIER),
        ("fetch_operator", doc_search_flow.FETCH),
        ("extract_operator", doc_search_flow.EXTRACT),
        ("embed_operator", doc_search_flow.EMBED),
    )
)
_REGISTRY_LABEL = "lumesof.doc_search_shape_registry=true"
# The loaders load their images untagged; `docker load` names each by id.
_LOADED_IMAGE_ID = re.compile(r"^Loaded image ID: (sha256:[0-9a-f]{64})$", re.MULTILINE)
# An image load or push moves hundreds of MiB through the Docker daemon; a loaded
# CI host takes minutes (CLAUDE.md: image transfers get 600 s).
_IMAGE_TRANSFER_TIMEOUT_SECONDS = 600.0
# Hang guard of one scenario. The first scenario of a class also waits for the
# graph to start (every container pulled and launched).
_SCENARIO_DEADLINE_SECONDS = 900.0
# Hang guard of one crawl. A crawl here takes seconds; the bound only catches a stuck one.
_CRAWL_DEADLINE_SECONDS = 300.0
# Between two status requests while waiting for a crawl. Each request is a full
# round trip through chat, its model-turn tasks and a call, so this only spaces them.
_STATUS_POLL_SECONDS = 0.5
# Operator logs stream from each container into its operator.log, so a line
# lands some time after the handler wrote it. A scenario waits (hang guard) for
# the lines it expects, then lets the stream settle before it counts them, so a
# duplicate line written beside them is counted too.
_LOG_DEADLINE_SECONDS = 120.0
_LOG_POLL_SECONDS = 0.5
_LOG_SETTLE_SECONDS = 5.0
# How long a class waits for its graph run to cancel the job and stop.
_STOP_TIMEOUT_SECONDS = 300.0

# The index tool's default depth in these tests, so a crawl has four levels.
_DEFAULT_DEPTH = 3
# Where scenarios 1 and 3 hold their crawl: levels 0 and 1 (3 pages) are
# crawled, level 2 is discovered and waits for the release.
_HOLD_AFTER_DEPTH = 1
# Short placeholder durations: every crawl hop still takes real time, and no
# scenario relies on a duration to catch a crawl mid-way (they hold it instead).
# `fetch` and `extract` crawl the synthetic site: the tests have no network.
_INIT_ARGS = {
    # The scripted fake model (`chat_policy`) in place of Gemini: no Vertex AI here.
    doc_search_flow.CHAT: {"model_client": "scripted"},
    doc_search_flow.INDEX_TOOL: {"default_max_depth": str(_DEFAULT_DEPTH)},
    doc_search_flow.FETCH: {"site": "synthetic", "fetch_ms": "100"},
    doc_search_flow.EXTRACT: {"site": "synthetic", "extract_ms": "50"},
    # Shards and versions in the progress database; no bucket and no Vertex AI.
    doc_search_flow.EMBED: {"site": "synthetic", "embed_ms": "50"},
    doc_search_flow.FRONTIER: {"obey_robots_txt": "false"},
    # No bucket and no Vertex AI here: search_tool answers from the synthetic site.
    doc_search_flow.SEARCH_TOOL: {"synthetic_site": "true"},
}
_FETCH_HANDLED = re.compile(r"fetch handled index_id=(\S+) url=(\S+) depth=(\d+) attempt=(\d+) outcome=(\w+)")
_STATUS_CALL = r"status_tool handled call "
# How the operator containers reach the class's progress database (see the module docstring).
_DB_HOST_ALIAS = "host.docker.internal"
_DB_OPERATORS = (
    doc_search_flow.INDEX_TOOL,
    doc_search_flow.STATUS_TOOL,
    doc_search_flow.FRONTIER,
    doc_search_flow.EMBED,
)
_DB_FORWARD_STOP_TIMEOUT_SECONDS = 60.0


def _hostGatewayAddress() -> Optional[str]:
    """The address `host-gateway` names: the default bridge network's gateway, or None when Docker does not say."""

    try:
        result = _runCommand(
            argv=["docker", "network", "inspect", "bridge", "--format", "{{range .IPAM.Config}}{{.Gateway}} {{end}}"]
        )
    except (RuntimeError, OSError, subprocess.TimeoutExpired):
        LOG.exception("cannot read the Docker bridge network's gateway")
        return None
    for candidate in result.stdout.split():
        try:
            if ipaddress.ip_address(candidate).version == 4:
                return candidate
        except ValueError:
            continue
    return None


class _DbForwarder:
    """Forwards a TCP port on the Docker host-gateway address to the progress database's Unix socket.

    Runs on a thread of its own. The address is the one `host.docker.internal`
    resolves to in the operator containers, so the passwordless database is not
    published on the host's other interfaces.
    """

    def __init__(self, socketPath: str) -> None:
        self._socketPath = socketPath
        bindAddress = _hostGatewayAddress()
        if bindAddress is None:
            LOG.error(
                "cannot determine the Docker host-gateway address; forwarding on loopback only, which the operator "
                "containers cannot reach: the database operators will fail to connect"
            )
            bindAddress = "127.0.0.1"
        self._loop = asyncio.new_event_loop()
        self._server: Optional[asyncio.AbstractServer] = None
        self._connections: set[asyncio.Task] = set()
        self._thread = threading.Thread(target=self._loop.run_forever, name="doc-search-db-forwarder", daemon=True)
        self._thread.start()
        self._server = asyncio.run_coroutine_threadsafe(
            asyncio.start_server(self._async_forward, host=bindAddress, port=0), self._loop
        ).result(_DB_FORWARD_STOP_TIMEOUT_SECONDS)
        self.port = self._server.sockets[0].getsockname()[1]
        LOG.info(f"forwarding tcp {bindAddress}:{self.port} to {socketPath}")

    async def _async_forward(self, clientReader: asyncio.StreamReader, clientWriter: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self._connections.add(task)
        try:
            try:
                dbReader, dbWriter = await asyncio.open_unix_connection(self._socketPath)
            except OSError:
                LOG.exception("the progress database socket refused a forwarded connection")
                clientWriter.close()
                return
            try:
                await asyncio.gather(self._async_pipe(clientReader, dbWriter), self._async_pipe(dbReader, clientWriter))
            finally:
                dbWriter.close()
                clientWriter.close()
        finally:
            self._connections.discard(task)

    @staticmethod
    async def _async_pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while chunk := await reader.read(65536):
                writer.write(chunk)
                await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            writer.close()

    def close(self) -> None:
        async def _async_close() -> None:
            if self._server is not None:
                self._server.close()
            connections = list(self._connections)
            for task in connections:
                task.cancel()
            await asyncio.gather(*connections, return_exceptions=True)
            if self._server is not None:
                await self._server.wait_closed()

        asyncio.run_coroutine_threadsafe(_async_close(), self._loop).result(_DB_FORWARD_STOP_TIMEOUT_SECONDS)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(_DB_FORWARD_STOP_TIMEOUT_SECONDS)
        if not self._thread.is_alive():
            self._loop.close()


class _NoopPublisher(BasePublisher):
    async def publish(self) -> None:
        return


class _Deployment(SyncGeneratorAndVerifier):
    """One run of the graph, shared by every scenario of a test class.

    The driver runs as a task on this deployment's own event loop, and each
    scenario runs on the same loop (`run`), so the job keeps serving while a
    scenario waits. The job is sync: the driver pulls one request at a time with
    `generate()` and pushes its reply to `verify()`, and `async_ask` hands each
    reply back to the session that asked.
    """

    def __init__(
        self,
        *,
        testClassName: str,
        initArgs: dict[str, dict[str, str]],
        ackWindowMillis: Optional[int] = None,
    ) -> None:
        if _TEST_CI is None:
            raise RuntimeError("In-memory Flow DB is not initialized")
        self._loop = asyncio.new_event_loop()
        # Under /tmp, not TEST_TMPDIR: Docker bind-mounts it and runs outside the sandbox.
        self.instanceRoot = tempfile.mkdtemp(prefix="doc-search-", dir="/tmp")
        self._requests: Optional[asyncio.Queue[Optional[tuple[doc_search_pb2.ChatRequest, asyncio.Future]]]] = None
        self._waiting: Optional[asyncio.Future] = None
        self._runTask: Optional[asyncio.Task[None]] = None
        driverArgs = {}
        if ackWindowMillis is not None:
            driverArgs["pendingAckMaxDurationMillis"] = ackWindowMillis
        self._driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=_TEST_CI.async_getAsyncPgConn,
            clusterDialectUrl=_TEST_CI.getSqlAlchemyDialectUrl(),
            graphObject=doc_search_flow.buildDag(images=_IMAGE_REFS, initArgs=initArgs),
            publisher=_NoopPublisher(),
            generatorAndVerifier=self,
            testClassName=testClassName,
            appId=f"doc-search-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            localInstanceRoot=self.instanceRoot,
            **driverArgs,
        )

    def start(self) -> None:
        self._loop.run_until_complete(self._async_start())

    async def _async_start(self) -> None:
        self._requests = asyncio.Queue()
        self._runTask = asyncio.create_task(self._driver.async_run())

    def run(self, scenario: Awaitable[None]) -> None:
        """Run one scenario on the deployment's loop, the graph serving meanwhile."""

        self._loop.run_until_complete(asyncio.wait_for(scenario, _SCENARIO_DEADLINE_SECONDS))

    def stop(self) -> None:
        try:
            if self._runTask is not None:
                self._loop.run_until_complete(self._async_stop())
        finally:
            self._loop.close()
            shutil.rmtree(self.instanceRoot, ignore_errors=True)

    async def _async_stop(self) -> None:
        assert self._requests is not None and self._runTask is not None
        if not self._runTask.done():
            await self._requests.put(None)
        try:
            await asyncio.wait_for(self._runTask, _STOP_TIMEOUT_SECONDS)
        except Exception:  # noqa: BLE001 - every scenario has already reported; the run's end is only logged
            LOG.exception("the doc_search graph run ended with an error")

    async def async_ask(self, request: doc_search_pb2.ChatRequest) -> doc_search_pb2.ChatReply:
        assert self._requests is not None and self._runTask is not None
        if self._runTask.done():
            raise RuntimeError(f"the graph run has ended: {self._runError()}")
        reply = asyncio.get_running_loop().create_future()
        await self._requests.put((request, reply))
        await asyncio.wait({reply, self._runTask}, return_when=asyncio.FIRST_COMPLETED)
        if not reply.done():
            raise RuntimeError(f"the graph run ended before replying to {request.message!r}: {self._runError()}")
        return reply.result()

    def _runError(self) -> str:
        assert self._runTask is not None
        if self._runTask.cancelled():
            return "cancelled"
        return repr(self._runTask.exception())

    async def generate(self) -> any_pb2.Any | None:
        assert self._requests is not None
        item = await self._requests.get()
        if item is None:
            return None
        request, self._waiting = item
        payload = any_pb2.Any()
        payload.Pack(request)
        return payload

    async def verify(self, message: any_pb2.Any) -> bool:
        waiting, self._waiting = self._waiting, None
        reply = doc_search_pb2.ChatReply()
        unpacked = message.Unpack(reply)
        # A scenario that hit its deadline no longer waits for its reply.
        if waiting is not None and not waiting.done():
            if unpacked:
                waiting.set_result(reply)
            else:
                waiting.set_exception(AssertionError(f"reply has type {message.type_url}"))
        return True

    async def async_logsWhen(
        self,
        ready: Callable[["_OperatorLogs"], bool],
        describe: Optional[Callable[["_OperatorLogs"], str]] = None,
    ) -> "_OperatorLogs":
        """The operators' logs once `ready` holds for them and the stream has settled.

        On the deadline, `describe` (when given) says what the logs showed instead.
        """

        deadline = time.monotonic() + _LOG_DEADLINE_SECONDS
        while not ready(logs := _OperatorLogs(self.instanceRoot)):
            if time.monotonic() > deadline:
                message = f"the operator logs did not show the expected lines in {_LOG_DEADLINE_SECONDS} s"
                if describe is not None:
                    message = f"{message}: {describe(logs)}"
                raise AssertionError(message)
            await asyncio.sleep(_LOG_POLL_SECONDS)
        await asyncio.sleep(_LOG_SETTLE_SECONDS)
        return _OperatorLogs(self.instanceRoot)


class _Session:
    """One chat session: its own transcript, sent with each of its requests."""

    def __init__(self, deployment: _Deployment) -> None:
        self._deployment = deployment
        self.transcript: list[doc_search_pb2.ChatTurn] = []

    async def async_ask(self, text: str) -> doc_search_pb2.ChatReply:
        request = doc_search_pb2.ChatRequest(history=self.transcript[-20:], message=text)
        reply = await self._deployment.async_ask(request)
        logging.info(f"asked {text!r}: answer={reply.answer!r} progress={list(reply.progress)}")
        self.transcript.append(doc_search_pb2.ChatTurn(role="user", text=text))
        self.transcript.append(doc_search_pb2.ChatTurn(role="agent", text=reply.answer))
        return reply


def setUpModule() -> None:
    global _TEST_CI
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        force=True,
    )
    _TEST_CI = InmemoryDevClusterFlowDb()
    try:
        _publishOperatorImages()
    except BaseException:
        tearDownModule()
        raise


def tearDownModule() -> None:
    global _TEST_CI, _REGISTRY_CONTAINER_ID
    try:
        if _REGISTRY_CONTAINER_ID:
            removeTestRegistry(_REGISTRY_CONTAINER_ID)
    finally:
        _REGISTRY_CONTAINER_ID = ""
        try:
            if _TEST_CI is not None:
                _TEST_CI.tearDown()
        finally:
            _TEST_CI = None


def _runCommand(*, argv: Sequence[str], timeoutSeconds: float = 240.0):
    result = subprocess.run(list(argv), check=False, capture_output=True, text=True, timeout=timeoutSeconds)
    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed exit={result.returncode} argv={list(argv)} "
            f"stdout={result.stdout.strip()} stderr={result.stderr.strip()}"
        )
    return result


def _publishOperatorImages() -> None:
    """Load every operator image and push it to a throwaway registry, once for every class."""

    global _REGISTRY_CONTAINER_ID
    runfiles = Runfiles.Create()
    # Each image by the id its own load produced: no shared tag that another
    # CI slot's load could move between this load and the push.
    loadedIds: Dict[str, str] = {}
    for loaderName, _, _ in _IMAGES:
        loaderPath = ""
        for candidate in (
            f"_main/lumecode/test_apps/doc_search/{loaderName}.sh",
            f"_main/lumecode/test_apps/doc_search/{loaderName}/load.sh",
        ):
            resolved = runfiles.Rlocation(candidate) or ""
            if resolved and os.path.isfile(resolved):
                loaderPath = resolved
                break
        if not loaderPath:
            raise RuntimeError(f"runfile {loaderName} not found")
        loaded = _runCommand(argv=[loaderPath], timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS).stdout
        imageIds = _LOADED_IMAGE_ID.findall(loaded)
        if len(imageIds) != 1:
            raise RuntimeError(f"{loaderName} did not name one loaded image id: {loaded!r}")
        loadedIds[loaderName] = imageIds[0]
    # A throwaway registry, so each image is pulled by digest as in a cluster.
    registry = startTestRegistry(labels=[_REGISTRY_LABEL], name=f"doc-search-registry-{uuid.uuid4().hex[:12]}")
    _REGISTRY_CONTAINER_ID = registry.containerId
    tag = uuid.uuid4().hex
    for loaderName, repositoryName, operatorName in _IMAGES:
        repository = f"{registry.endpoint}/{repositoryName}"
        pushRef = f"{repository}:{tag}"
        _runCommand(argv=["docker", "tag", loadedIds[loaderName], pushRef])
        _runCommand(argv=["docker", "push", pushRef], timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS)
        digests = json.loads(
            _runCommand(argv=["docker", "image", "inspect", "--format={{json .RepoDigests}}", pushRef]).stdout
        )
        matching = [str(digest) for digest in digests if str(digest).startswith(f"{repository}@sha256:")]
        if not matching:
            raise RuntimeError(f"no digest for {pushRef} in {digests}")
        _IMAGE_REFS[operatorName] = matching[0]


def _indexId(reply: doc_search_pb2.ChatReply) -> str:
    if len(reply.progress) != 1 or not reply.progress[0].index_id:
        raise AssertionError(f"an index reply carries one progress entry with the index id: {reply}")
    return reply.progress[0].index_id


def _progressOf(reply: doc_search_pb2.ChatReply, indexId: str) -> Optional[doc_search_pb2.IndexProgress]:
    matching = [progress for progress in reply.progress if progress.index_id == indexId]
    return matching[0] if matching else None


async def _async_statusUntil(
    session: _Session,
    indexIds: Sequence[str],
    done: Callable[[dict[str, doc_search_pb2.IndexProgress]], bool],
    *,
    deadlineSeconds: float = _CRAWL_DEADLINE_SECONDS,
) -> list[dict[str, doc_search_pb2.IndexProgress]]:
    """Ask for status until `done` holds for the latest progress of `indexIds`; return every observation."""

    deadline = time.monotonic() + deadlineSeconds
    observations: list[dict[str, doc_search_pb2.IndexProgress]] = []
    while True:
        reply = await session.async_ask("status" if len(indexIds) != 1 else f"status {indexIds[0]}")
        observed = {indexId: progress for indexId in indexIds if (progress := _progressOf(reply, indexId)) is not None}
        observations.append(observed)
        if done(observed):
            return observations
        if time.monotonic() > deadline:
            raise AssertionError(f"status did not reach the expected state in {deadlineSeconds} s: {observed}")
        await asyncio.sleep(_STATUS_POLL_SECONDS)


def _allComplete(indexIds: Sequence[str]) -> Callable[[dict[str, doc_search_pb2.IndexProgress]], bool]:
    return lambda observed: all(
        indexId in observed and observed[indexId].state == "DONE" for indexId in indexIds
    )


def _heldAt(
    indexId: str, startUrl: str, holdAfterDepth: int = _HOLD_AFTER_DEPTH
) -> Callable[[dict[str, doc_search_pb2.IndexProgress]], bool]:
    """The crawl reached its hold: every page to the hold depth embedded, the next level discovered."""

    embedded = len(synthetic_site.pagesWithinDepth(startUrl, holdAfterDepth))
    discovered = len(synthetic_site.pagesWithinDepth(startUrl, holdAfterDepth + 1))
    return lambda observed: indexId in observed and (
        observed[indexId].pages_embedded,
        observed[indexId].pages_discovered,
    ) == (embedded, discovered)


def _indexCallsFor(startUrl: str) -> str:
    """The log pattern of an index call for `startUrl` (each scenario indexes its own start page)."""

    return rf"index_tool handled call request_key=\S+ index_id=\S+ start_url={re.escape(startUrl)} "


class _OperatorLogs:
    """Every operator container's log lines, as written so far."""

    def __init__(self, instanceRoot: str) -> None:
        self.text = ""
        for logPath in sorted(glob.glob(os.path.join(instanceRoot, "*", "operator.log"))):
            with open(logPath, encoding="utf-8", errors="replace") as logFile:
                self.text += logFile.read()

    def fetches(self, indexId: str) -> list[tuple[str, int, int]]:
        """(url, depth, attempt) of every fetch of the index that finished."""

        return [
            (url, int(depth), int(attempt))
            for foundIndex, url, depth, attempt, _ in _FETCH_HANDLED.findall(self.text)
            if foundIndex == indexId
        ]

    def fetchedUrls(self, indexId: str) -> set[str]:
        return {url for url, _, _ in self.fetches(indexId)}

    def count(self, pattern: str) -> int:
        return len(re.findall(pattern, self.text))


class _ShapeTestCase(unittest.TestCase):
    """Starts the graph once for the class; each test runs one scenario against it."""

    #: The job-wide delivery ack window, or None for the driver's default.
    ackWindowMillis: Optional[int] = None
    extraInitArgs: dict[str, dict[str, str]] = {}
    deployment: _Deployment

    progressDb: Optional[InmemoryDocSearchDb] = None
    dbForwarder: Optional[_DbForwarder] = None

    @classmethod
    def setUpClass(cls) -> None:
        cls.progressDb = InmemoryDocSearchDb(database="doc_search")
        try:
            cls.dbForwarder = _DbForwarder(cls.progressDb.getSocketPath())
        except BaseException:
            cls._closeProgressDb()
            raise
        initArgs = {name: dict(values) for name, values in _INIT_ARGS.items()}
        for name in _DB_OPERATORS:
            initArgs.setdefault(name, {}).update(
                {
                    "db_target": f"tcp://{_DB_HOST_ALIAS}:{cls.dbForwarder.port}",
                    "database": cls.progressDb.getDatabase(),
                    "db_user": cls.progressDb.getUser(),
                }
            )
        for name, values in cls.extraInitArgs.items():
            initArgs.setdefault(name, {}).update(values)
        try:
            cls.deployment = _Deployment(testClassName=cls.__name__, initArgs=initArgs, ackWindowMillis=cls.ackWindowMillis)
        except BaseException:
            cls._closeProgressDb()
            raise
        try:
            cls.deployment.start()
        except BaseException:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.deployment.stop()
        finally:
            cls._closeProgressDb()

    @classmethod
    def _closeProgressDb(cls) -> None:
        try:
            if cls.dbForwarder is not None:
                cls.dbForwarder.close()
        finally:
            cls.dbForwarder = None
            if cls.progressDb is not None:
                cls.progressDb.tearDown()
            cls.progressDb = None

    def session(self) -> _Session:
        return _Session(self.deployment)


class DocSearchShapeTests(_ShapeTestCase):
    def test_anIndexRequestReturnsBeforeTheCrawlEndsAndStatusKeepsRising(self) -> None:
        start = synthetic_site.pageUrl(10)
        expectedPages = len(synthetic_site.pagesWithinDepth(start, _DEFAULT_DEPTH))
        seen: dict[str, object] = {}

        async def scenario() -> None:
            session = self.session()
            reply = await session.async_ask(f"index {start} hold={_HOLD_AFTER_DEPTH}")
            seen["indexId"] = indexId = _indexId(reply)
            self.assertIn(f"index_id={indexId}", reply.answer)
            observations = await _async_statusUntil(session, [indexId], _heldAt(indexId, start))
            # Held mid-way: the deeper level is discovered but not fetched.
            self.assertEqual(observations[-1][indexId].state, "CRAWLING")
            await session.async_ask(f"release {indexId}")
            observations += await _async_statusUntil(session, [indexId], _allComplete([indexId]))
            seen["observations"] = observations
            seen["logs"] = await self.deployment.async_logsWhen(lambda logs: logs.count(_indexCallsFor(start)) >= 1)

        self.deployment.run(scenario())

        indexId = seen["indexId"]
        embedded = [observed[indexId].pages_embedded if indexId in observed else 0 for observed in seen["observations"]]
        logging.info(f"pages embedded at each status request: {embedded}")
        # The index reply came before the crawl ended: the first status after it was not complete.
        self.assertLess(embedded[0], expectedPages)
        # Status kept rising after the reply: never down, through a count between none and all, to all.
        self.assertEqual(embedded, sorted(embedded))
        self.assertTrue(any(0 < count < expectedPages for count in embedded), embedded)
        self.assertEqual(embedded[-1], expectedPages)
        self.assertEqual(seen["observations"][-1][indexId].pages_discovered, expectedPages)
        self.assertEqual(seen["logs"].count(_indexCallsFor(start)), 1)

    def test_theCrawlReachesExactlyTheExpectedDepthAndPageCount(self) -> None:
        seen: dict[str, object] = {}
        fullStart = synthetic_site.pageUrl(20)
        limitedStart = synthetic_site.pageUrl(21)
        fullPages = synthetic_site.pagesWithinDepth(fullStart, _DEFAULT_DEPTH)

        async def scenario() -> None:
            session = self.session()
            seen["full"] = full = _indexId(await session.async_ask(f"index {fullStart}"))
            seen["limited"] = limited = _indexId(await session.async_ask(f"index {limitedStart} depth=2 pages=5"))
            seen["refused"] = await session.async_ask(f"index {fullStart} depth={_DEFAULT_DEPTH + 1}")
            seen["final"] = (await _async_statusUntil(session, [full, limited], _allComplete([full, limited])))[-1]
            seen["logs"] = await self.deployment.async_logsWhen(
                lambda logs: logs.fetchedUrls(full) >= set(fullPages) and len(logs.fetchedUrls(limited)) >= 5
            )

        self.deployment.run(scenario())

        full, limited, logs = seen["full"], seen["limited"], seen["logs"]
        self.assertEqual((seen["final"][full].pages_discovered, seen["final"][full].pages_embedded), (15, 15))
        self.assertEqual(sorted(logs.fetchedUrls(full)), sorted(fullPages))
        self.assertEqual(max(depth for _, depth, _ in logs.fetches(full)), _DEFAULT_DEPTH)
        self.assertEqual((seen["final"][limited].pages_discovered, seen["final"][limited].pages_embedded), (5, 5))
        limitedUrls = logs.fetchedUrls(limited)
        self.assertEqual(len(limitedUrls), 5)
        self.assertIn(limitedStart, limitedUrls)
        self.assertLessEqual(limitedUrls, set(synthetic_site.pagesWithinDepth(limitedStart, 2)))
        # A limit above the default is refused, as an APPLICATION error the agent reports.
        refused = seen["refused"]
        self.assertIn("The index tool failed:", refused.answer)
        self.assertIn(f"max_depth {_DEFAULT_DEPTH + 1} is outside 0..{_DEFAULT_DEPTH}", refused.answer)
        self.assertEqual(len(refused.progress), 0)

    def test_aQuestionMidCrawlIsAnsweredWithPartialProgress(self) -> None:
        start = synthetic_site.pageUrl(30)
        expectedPages = len(synthetic_site.pagesWithinDepth(start, _DEFAULT_DEPTH))
        seen: dict[str, object] = {}

        async def scenario() -> None:
            session = self.session()
            seen["indexId"] = indexId = _indexId(await session.async_ask(f"index {start} hold={_HOLD_AFTER_DEPTH}"))
            await _async_statusUntil(session, [indexId], _heldAt(indexId, start))
            # The question names no index: chat takes it from the transcript.
            seen["answer"] = await session.async_ask("How do I configure retries?")
            await session.async_ask(f"release {indexId}")
            seen["final"] = (await _async_statusUntil(session, [indexId], _allComplete([indexId])))[-1][indexId]

        self.deployment.run(scenario())

        indexId, answer = seen["indexId"], seen["answer"]
        self.assertIn("Answering 'How do I configure retries?':", answer.answer)
        self.assertIn(f"index {indexId}", answer.answer)
        self.assertEqual(len(answer.citations), chat_policy.SEARCH_TOP_K)
        progress = _progressOf(answer, indexId)
        self.assertIsNotNone(progress)
        self.assertEqual(progress.state, "CRAWLING")
        self.assertGreater(progress.pages_embedded, 0)
        self.assertLess(progress.pages_embedded, expectedPages)
        # Released, the crawl finished.
        self.assertEqual((seen["final"].pages_embedded, seen["final"].state), (expectedPages, "DONE"))

    def test_twoConcurrentIndexesDoNotInterfere(self) -> None:
        seen: dict[str, object] = {}
        start = synthetic_site.pageUrl(40)
        otherStart = synthetic_site.pageUrl(41)

        async def scenario() -> None:
            session = self.session()
            # Each crawl is held after its start page until all three show their hold; the releases are
            # then sent back to back, so the three crawls overlap.
            first = _indexId(await session.async_ask(f"index {start} depth=2 hold=0"))
            second = _indexId(await session.async_ask(f"index {start} depth=2 hold=0"))
            third = _indexId(await session.async_ask(f"index {otherStart} depth=1 hold=0"))
            seen["ids"] = ids = (first, second, third)
            for indexId, indexStart in ((first, start), (second, start), (third, otherStart)):
                await _async_statusUntil(session, [indexId], _heldAt(indexId, indexStart, 0))
            for indexId in ids:
                await session.async_ask(f"release {indexId}")
            seen["final"] = (await _async_statusUntil(session, list(ids), _allComplete(list(ids))))[-1]
            expected = {
                first: set(synthetic_site.pagesWithinDepth(start, 2)),
                second: set(synthetic_site.pagesWithinDepth(start, 2)),
                third: set(synthetic_site.pagesWithinDepth(otherStart, 1)),
            }
            seen["logs"] = await self.deployment.async_logsWhen(
                lambda logs: all(logs.fetchedUrls(indexId) >= pages for indexId, pages in expected.items())
            )

        self.deployment.run(scenario())

        first, second, third = seen["ids"]
        logs = seen["logs"]
        self.assertEqual(len({first, second, third}), 3)
        for indexId, indexStart, depth in ((first, start, 2), (second, start, 2), (third, otherStart, 1)):
            with self.subTest(indexId=indexId):
                expected = synthetic_site.pagesWithinDepth(indexStart, depth)
                final = seen["final"][indexId]
                self.assertEqual((final.pages_discovered, final.pages_embedded), (len(expected), len(expected)))
                self.assertEqual(final.start_url, indexStart)
                self.assertEqual(sorted(logs.fetchedUrls(indexId)), sorted(expected))

    def test_aChatActivationThatRaisesAfterAModelTurnAndItsCallsReplaysThemOnRedelivery(self) -> None:
        marker = chat_policy.FAIL_AFTER_FIRST_TURN_MARKER
        start = synthetic_site.pageUrl(60)
        seen: dict[str, object] = {}

        def traced(logs: _OperatorLogs, trace: doc_search_pb2.PlaceholderTrace) -> bool:
            key = re.escape(trace.request_key)
            return logs.count(rf"chat request handled request_key={key} ") >= 2 and all(
                logs.count(rf"chat model turn ran request_key={key} turn={turn} ") >= 1 for turn in (0, 1)
            )

        async def scenario() -> None:
            session = self.session()
            # The status calls handled before this scenario's failed request, by
            # either status_tool replica, this one included.
            await session.async_ask("status")
            base = (await self.deployment.async_logsWhen(lambda logs: logs.count(_STATUS_CALL) >= 1)).count(_STATUS_CALL)
            seen["base"] = base
            seen["failedStatus"] = await session.async_ask(f"status {marker}")
            seen["status"] = await session.async_ask("status")
            seen["failedIndex"] = await session.async_ask(f"index {start} depth=1 {marker}")
            seen["logs"] = await self.deployment.async_logsWhen(
                lambda logs: traced(logs, seen["failedStatus"].placeholder_trace)
                and traced(logs, seen["failedIndex"].placeholder_trace)
                and logs.count(_STATUS_CALL) >= base + 2
                and logs.count(_indexCallsFor(start)) >= 1
            )

        self.deployment.run(scenario())

        logs: _OperatorLogs = seen["logs"]
        for name in ("failedStatus", "failedIndex"):
            trace = seen[name].placeholder_trace
            with self.subTest(request=name):
                # The first delivery raised after turn 0 and its call; the second finished.
                self.assertEqual(trace.delivery_attempt, 2)
                self.assertEqual(logs.count(rf"chat request handled request_key={re.escape(trace.request_key)} "), 2)
                # The redelivery got turn 0 and its call back as recorded, then made turn 1.
                self.assertEqual((trace.model_turns, trace.model_turns_replayed), (2, 1))
                self.assertEqual((trace.calls, trace.calls_replayed), (1, 1))
                # Each turn's task ran once across both chat replicas: no second model request.
                for turn in (0, 1):
                    self.assertEqual(
                        logs.count(rf"chat model turn ran request_key={re.escape(trace.request_key)} turn={turn} "), 1
                    )
        # The status tool handled one call for the failed request and one for the next.
        self.assertGreaterEqual(seen["base"], 1)
        self.assertEqual(logs.count(_STATUS_CALL), seen["base"] + 2)
        self.assertEqual(seen["status"].placeholder_trace.delivery_attempt, 1)
        # The index tool handled one call, so the index id the reply names is the only one.
        self.assertEqual(logs.count(_indexCallsFor(start)), 1)
        self.assertIn(f"index_id={_indexId(seen['failedIndex'])}", seen["failedIndex"].answer)


class DocSearchLeaseShapeTests(_ShapeTestCase):
    """The redelivery scenario, on a job whose `fetch` fails every first attempt (see the module docstring)."""

    # Each fetch task's first delivery raises before it emits, so it is nacked
    # and redelivered; only a later attempt reports the page.
    extraInitArgs = {doc_search_flow.FETCH: {"fail_first_attempt": "true"}}

    def test_aCrawlHandlerWhoseFirstAttemptFailsIsRedeliveredAndNoPageIsCountedTwice(self) -> None:
        start = synthetic_site.pageUrl(1)
        pages = synthetic_site.pagesWithinDepth(start, 1)
        seen: dict[str, object] = {}

        async def scenario() -> None:
            session = self.session()
            seen["indexId"] = indexId = _indexId(await session.async_ask(f"index {start} depth=1"))
            observations = await _async_statusUntil(session, [indexId], _allComplete([indexId]))
            # Keep reading a while after completion: a redelivery that counted a page twice would show here.
            settle = time.monotonic() + 10
            observations += await _async_statusUntil(session, [indexId], lambda observed: time.monotonic() > settle)
            seen["observations"] = observations
            recordedOk = rf"frontier recorded fetch index_id={indexId} \S+ outcome=OK changed=True"
            embedded = rf"embed handled index_id={indexId} \S+ changed=True"

            def describe(logs: _OperatorLogs) -> str:
                attempts = {page: sorted(a for url, _, a in logs.fetches(indexId) if url == page) for page in pages}
                return (
                    f"attempts per page={attempts} "
                    f"frontier recorded OK changed={logs.count(recordedOk)} "
                    f"embed handled changed={logs.count(embedded)}"
                )

            seen["logs"] = await self.deployment.async_logsWhen(
                lambda logs: all(
                    any(url == page and attempt >= 2 for url, _, attempt in logs.fetches(indexId)) for page in pages
                )
                and logs.count(recordedOk) >= 3
                and logs.count(embedded) >= 3,
                describe,
            )

        self.deployment.run(scenario())

        indexId, logs = seen["indexId"], seen["logs"]
        fetches = logs.fetches(indexId)
        logging.info(f"fetches (url, depth, attempt): {fetches}")
        # Every page's first attempt failed, and a later attempt fetched it.
        for url in pages:
            with self.subTest(url=url):
                self.assertIn(url, {fetchedUrl for fetchedUrl, _, attempt in fetches if attempt >= 2})
        # No observation ever counted a page twice, and the crawl finished with each page once.
        for observed in seen["observations"]:
            progress = observed.get(indexId, doc_search_pb2.IndexProgress())
            self.assertLessEqual(progress.pages_discovered, len(pages))
            self.assertLessEqual(progress.pages_embedded, len(pages))
        final = seen["observations"][-1][indexId]
        self.assertEqual((final.pages_discovered, final.pages_embedded, final.state), (3, 3, "DONE"))
        self.assertEqual(logs.count(rf"frontier recorded fetch index_id={indexId} \S+ outcome=OK changed=True"), 3)
        self.assertEqual(logs.count(rf"embed handled index_id={indexId} \S+ changed=True"), 3)


if __name__ == "__main__":
    unittest.main()
