"""The doc_search front end without a database (APP_DESIGN.md section 6).

The app runs on textual's pilot. Its start runs the real `Lumectl` against a
fake lumectl executable answering in lumectl's JSON; its calls go through the
real SDK `Client` and `SyncJobClient`, whose cluster API is an
`httpx.MockTransport` playing the invoke route. `/reset` runs the real
`AppReset` against the fake lumectl, a recording progress-database connection
behind the connection-factory seam, and GCS's JSON API on an
`httpx.MockTransport` that keeps a bucket's objects. lumectl's JSON is parsed from
outputs in its output code's format, and the transcript is bounded to its last
20 turns of at most 2 KiB each. The progress database's credential is what a
fake gcloud executable prints for `gcloud config config-helper`, and the Cloud
SQL connector's own down-scoping refreshes it from that fake.
"""

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import json
import logging
import os
import tempfile
import unittest
import uuid
from typing import Any, Optional
from urllib.parse import unquote

import google.auth.credentials
import httpx

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search.frontend import lumectl_access
from lumecode.test_apps.doc_search.frontend.chat_session import (
    CALL_TIMEOUT_MS,
    CHAT_REQUEST_TYPE_URL,
    MAX_HISTORY_TURNS,
    MAX_TURN_BYTES,
    ChatSession,
    Turn,
    buildRequest,
)
from lumecode.test_apps.doc_search.frontend.doc_search_app import (
    INPUT_PLACEHOLDER,
    QUIT_HINT,
    RESET_CONFIRM_SECONDS,
    RESET_CONFIRM_TEXT,
    RESET_DONE_TEXT,
    REVEAL_FRAME_SECONDS,
    REVEAL_FRAMES,
    SPINNER_FRAMES,
    SPINNER_SECONDS,
    DocSearchApp,
    formatReply,
    revealSteps,
)
from lumecode.test_apps.doc_search.frontend.frontend_config import (
    ConfigError,
    FrontendConfig,
    ProgressDatabaseConfig,
    parseConfig,
)
from lumecode.test_apps.doc_search.frontend.lumectl_access import Answer, Lumectl, LumectlError
from lumecode.test_apps.doc_search.frontend.progress_db_migrations import (
    GcloudCredentialError,
    async_gcloudCredentials,
    gcloudAccountForDbUser,
)
from lumecode.test_apps.doc_search.frontend.reset import GCS_API, AppReset, ResetError
from lumecode.test_apps.doc_search.frontend.startup import Startup
from lumecode.test_apps.doc_search.frontend.tests.frontend_test_support import (
    CLUSTER_API_URL,
    CLUSTERS_LIST_EXPIRED_OUTPUT,
    CLUSTERS_LIST_EXPIRED_STDERR,
    CLUSTERS_LIST_OUTPUT,
    DEMO_CLUSTER_UUID,
    JOBS_LIST_ERROR_OUTPUT,
    JOBS_LIST_OUTPUT,
    FakeClusterApi,
    FakeLumectl,
    echoReply,
    fixtureClusters,
    fixtureJobs,
    jobOf,
)
from lumesof.actgraph import Client, SyncJobClient
from textual.widgets import Input

LOG = logging.getLogger(__name__)

APP_ID = "doc-search"
#: lumectl's own bounds, cited from `lumecode/actgraph/lumectl/jobs/shared.py` (`START_REQUEST_TIMEOUT_SECONDS`,
#: `START_FOLLOW_SECONDS`); not imported, so this test's lock does not carry lumectl's dependencies.
LUMECTL_START_REQUEST_TIMEOUT_SECONDS = 80.0
LUMECTL_START_FOLLOW_SECONDS = 600.0


def _config() -> FrontendConfig:
    return FrontendConfig(
        cluster="demo",
        appId=APP_ID,
        dagFile="/work/doc_search_dag.json",
        progressDatabase=ProgressDatabaseConfig(
            cloudSqlInstance="my-project:us-central1:doc-search", database="doc_search", dbUser="me@example.com"
        ),
        initArgsOverrides={"chat": {"connection_id": "conn-vertex"}},
    )


async def _async_refuseDatabase() -> None:
    raise AssertionError("the job exists: the front end must not touch the progress database")


class LumectlOutputTest(unittest.TestCase):
    """lumectl's `--output json` answers, in its output code's format."""

    def test_clusterApiUrlOfTheNamedCluster(self) -> None:
        answer = lumectl_access.parseOutput("clusters list", 0, CLUSTERS_LIST_OUTPUT, "")
        self.assertEqual(lumectl_access.parseClusterApiUrl(answer, cluster="demo"), CLUSTER_API_URL)
        self.assertEqual(
            lumectl_access.parseClusterApiUrl(answer, cluster="dev-local", provider="minikube"), "http://127.0.0.1:8080"
        )

    def test_clusterByUuid(self) -> None:
        answer = lumectl_access.parseOutput("clusters list", 0, CLUSTERS_LIST_OUTPUT, "")
        self.assertEqual(lumectl_access.parseClusterApiUrl(answer, cluster=DEMO_CLUSTER_UUID.upper()), CLUSTER_API_URL)
        # UUID text names a UUID, never a name.
        named = Answer(data={"clusters": [dict(fixtureClusters()[0], name=DEMO_CLUSTER_UUID)], "managedClusters": "listed"})
        with self.assertRaisesRegex(LumectlError, "no cluster"):
            lumectl_access.parseClusterApiUrl(named, cluster=DEMO_CLUSTER_UUID)

    def test_clusterLookupRefusals(self) -> None:
        answer = lumectl_access.parseOutput("clusters list", 0, CLUSTERS_LIST_OUTPUT, "")
        with self.assertRaisesRegex(LumectlError, "no cluster lumesof:dev-local"):
            lumectl_access.parseClusterApiUrl(answer, cluster="dev-local", provider="lumesof")
        twins = Answer(data={"clusters": [dict(c, name="demo") for c in fixtureClusters()]})
        with self.assertRaisesRegex(LumectlError, "set provider"):
            lumectl_access.parseClusterApiUrl(twins, cluster="demo")
        noUrl = Answer(data={"clusters": [dict(fixtureClusters()[0], clusterApiUrl="")]})
        with self.assertRaisesRegex(LumectlError, "has no cluster API URL"):
            lumectl_access.parseClusterApiUrl(noUrl, cluster="dev-local")

    def test_unlistedManagedClustersAreNamedNotMissing(self) -> None:
        answer = lumectl_access.parseOutput(
            "clusters list", 0, CLUSTERS_LIST_EXPIRED_OUTPUT, CLUSTERS_LIST_EXPIRED_STDERR
        )
        with self.assertRaises(LumectlError) as raised:
            lumectl_access.parseClusterApiUrl(answer, cluster="demo")
        self.assertIn("could not list managed (lumesof) clusters (credential_expired)", str(raised.exception))
        self.assertIn("run `lumectl auth login --email <you>`", str(raised.exception))
        self.assertNotIn("shows no cluster", str(raised.exception))

    def test_jobOfTheAppId(self) -> None:
        answer = lumectl_access.parseOutput("jobs list", 0, JOBS_LIST_OUTPUT, "")
        job = lumectl_access.parseJob(answer, appId=APP_ID)
        assert job is not None
        self.assertEqual(
            (job.jobId, job.status, job.jobType),
            ("9a7c1d42-6b2e-4f3a-8c5d-0e1f2a3b4c5d", "JOB_STATUS_STARTED", "SYNCHRONOUS"),
        )
        self.assertIsNone(lumectl_access.parseJob(answer, appId="other"))

    def test_aSubmitThatDidNotStartIsAFailedDeploy(self) -> None:
        self.assertEqual(
            lumectl_access.parseSubmittedJobId(Answer(data={"jobId": "j1", "status": "JOB_STATUS_STARTED"})), "j1"
        )
        for status in ("JOB_STATUS_FAILED", "JOB_STATUS_CANCELLED", "JOB_STATUS_CANCEL_PENDING"):
            with self.subTest(status=status):
                with self.assertRaisesRegex(LumectlError, f"deploying failed: job j1 is {status}"):
                    lumectl_access.parseSubmittedJobId(Answer(data={"jobId": "j1", "status": status}))

    def test_failureNamesLumectlsError(self) -> None:
        with self.assertRaisesRegex(LumectlError, r"\[precondition.error\] Not signed in"):
            lumectl_access.parseOutput("jobs list", 1, JOBS_LIST_ERROR_OUTPUT, "")
        with self.assertRaisesRegex(LumectlError, "without a JSON answer: Traceback"):
            lumectl_access.parseOutput("jobs list", 1, "", "Traceback (most recent call last)")

    def test_answerAfterOtherStdoutLines(self) -> None:
        answer = lumectl_access.parseOutput("jobs list", 0, f"a warning\n{JOBS_LIST_OUTPUT}\n", "")
        self.assertEqual(len(answer.data["jobs"]), 2)


class LumectlSubmitTest(unittest.IsolatedAsyncioTestCase):
    """`jobs submit` through the fake lumectl executable."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.lumectl = FakeLumectl(self._tmp.name, clusters=fixtureClusters())

    async def test_submitWaitsWithinTheFrontEndsBudget(self) -> None:
        jobId = await Lumectl(self.lumectl.path).async_submitJob(_config())
        self.assertEqual(jobId, "job-1")
        argv = self.lumectl.calls()[-1]
        wait = float(argv[argv.index("--submit-wait-timeout") + 1])
        self.assertEqual(wait, 580.0)
        # The create wait, lumectl's own start request and start follow bounds, and 60 s of slack for the rest of
        # the submit (process start, token fetch, submit request, last poll) fit the front end's process bound.
        self.assertLessEqual(
            wait + LUMECTL_START_REQUEST_TIMEOUT_SECONDS + LUMECTL_START_FOLLOW_SECONDS + 60.0,
            lumectl_access.SUBMIT_TIMEOUT_SECONDS,
        )

    async def test_lumectlDoesNotInheritTheFrontEndsRunfiles(self) -> None:
        # As under `bazel run`: the front end's runfiles, which lumectl (another Bazel binary) must not see.
        runfiles = {
            "RUNFILES_DIR": "/frontend.runfiles",
            "RUNFILES_MANIFEST_FILE": "/frontend.runfiles/MANIFEST",
            "JAVA_RUNFILES": "/frontend.runfiles",
            "PYTHONPATH": "/frontend.runfiles/_main",
            "DOC_SEARCH_TEST_MARKER": "kept",
        }
        saved = {name: os.environ.get(name) for name in runfiles}
        os.environ.update(runfiles)
        try:
            await Lumectl(self.lumectl.path).async_submitJob(_config())
        finally:
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
        (environment,) = self.lumectl.environments()
        for name in ("RUNFILES_DIR", "RUNFILES_MANIFEST_FILE", "JAVA_RUNFILES", "PYTHONPATH"):
            self.assertNotIn(name, environment)
        self.assertEqual(environment["DOC_SEARCH_TEST_MARKER"], "kept")
        self.assertEqual(environment["PATH"], os.environ["PATH"])

    async def test_aCancelledCallKillsLumectl(self) -> None:
        pidFile = os.path.join(self._tmp.name, "lumectl.pid")
        self.lumectl.hangOn("jobs submit", pidFile)
        call = asyncio.create_task(Lumectl(self.lumectl.path).async_submitJob(_config()))
        for _ in range(600):
            if os.path.exists(pidFile) and os.path.getsize(pidFile):
                break
            await asyncio.sleep(0.05)
        with open(pidFile, encoding="utf-8") as handle:
            pid = int(handle.read())

        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call

        # Killed and reaped: no process has that id any more.
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    async def test_aSubmitAnsweringFailedRaises(self) -> None:
        self.lumectl.submitAnswers("JOB_STATUS_FAILED")
        with self.assertRaisesRegex(LumectlError, "deploying failed: job job-1 is JOB_STATUS_FAILED"):
            await Lumectl(self.lumectl.path).async_submitJob(_config())


class ConfigTest(unittest.TestCase):
    def test_overridesBecomeLumectlFlags(self) -> None:
        config = parseConfig(
            {
                "cluster": "demo",
                "appId": APP_ID,
                "dagFile": "dag.json",
                "initArgsOverrides": {"search-tool": {"bucket": "b"}, "chat": {"project": "p", "connection_id": "c"}},
                "progressDatabase": {
                    "cloudSqlInstance": "p:r:i",
                    "database": "d",
                    "dbUser": "me@example.com",
                    "readWriteDbUsers": ["index@p.iam", "frontier@p.iam", "embed@p.iam"],
                    "readDbUsers": ["status@p.iam"],
                },
            },
            baseDir="/work",
        )
        self.assertEqual(config.dagFile, "/work/dag.json")
        self.assertEqual(config.progressDatabase.readWriteDbUsers, ("index@p.iam", "frontier@p.iam", "embed@p.iam"))
        self.assertEqual(config.progressDatabase.readDbUsers, ("status@p.iam",))
        self.assertEqual(
            config.initArgsOverrideArgs(),
            [
                "--init-args-override",
                "chat.connection_id=c",
                "--init-args-override",
                "chat.project=p",
                "--init-args-override",
                "search-tool.bucket=b",
            ],
        )

    def test_refusesAnOperatorLumectlWouldSplit(self) -> None:
        with self.assertRaisesRegex(ConfigError, "without '.'"):
            parseConfig(
                {
                    "cluster": "c",
                    "appId": "a",
                    "dagFile": "/d",
                    "initArgsOverrides": {"a.b": {"k": "v"}},
                    "progressDatabase": {"cloudSqlInstance": "p:r:i", "database": "d", "dbUser": "u"},
                },
                baseDir="/",
            )


class TranscriptBoundTest(unittest.IsolatedAsyncioTestCase):
    def test_requestCarriesTheLastTwentyTurns(self) -> None:
        transcript = [Turn(role="user" if n % 2 == 0 else "agent", text=f"turn {n}") for n in range(25)]
        request = buildRequest(transcript, "next")
        self.assertEqual(MAX_HISTORY_TURNS, 20)
        self.assertEqual([turn.text for turn in request.history], [f"turn {n}" for n in range(5, 25)])
        self.assertEqual(request.message, "next")

    def test_eachTurnIsCutToTwoKibAtACharacterBoundary(self) -> None:
        # 1,000 three-byte characters: 3,000 bytes, cut inside the 683rd character.
        long = "\u20ac" * 1000
        request = buildRequest([Turn(role="agent", text=long), Turn(role="user", text="short")], "next")
        cut = request.history[0].text
        self.assertEqual(MAX_TURN_BYTES, 2048)
        self.assertEqual(cut, "\u20ac" * 682)
        self.assertLessEqual(len(cut.encode("utf-8")), MAX_TURN_BYTES)
        self.assertEqual(request.history[1].text, "short")
        exact = "a" * MAX_TURN_BYTES
        self.assertEqual(buildRequest([Turn(role="user", text=exact)], "x").history[0].text, exact)

    async def test_sessionSendsAtMostTwentyTurnsThroughTheSdk(self) -> None:
        api = FakeClusterApi(APP_ID, echoReply)
        http = api.httpClient()
        self.addAsyncCleanup(http.aclose)
        client = Client(base_url=CLUSTER_API_URL, http_client=http)
        session = ChatSession(SyncJobClient(rootClient=client, appId=APP_ID))
        for n in range(13):
            await session.async_send(f"question {n}")
        self.assertEqual([len(r.history) for r in api.requests], [0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 20, 20])
        last = api.requests[-1]
        self.assertEqual(last.history[0].text, "question 2")
        self.assertEqual((last.history[-1].role, last.history[-1].text), ("agent", "re: question 11 (history 20)"))
        self.assertEqual(api.bodies[-1]["payload_type_url"], CHAT_REQUEST_TYPE_URL)
        # Keyed, so the SDK sends the time left to the deadline it fixed at the
        # first attempt: 120 s, less what passed before sending.
        self.assertLessEqual(api.bodies[-1]["timeout_ms"], CALL_TIMEOUT_MS)
        self.assertGreater(api.bodies[-1]["timeout_ms"], CALL_TIMEOUT_MS - 30_000)
        # Every turn carries an idempotency key of its own.
        keys = [body["idempotency_key"] for body in api.bodies]
        self.assertEqual(len(keys), 13)
        self.assertEqual(len(set(keys)), 13)
        for key in keys:
            self.assertEqual(str(uuid.UUID(key)), key)
        self.assertEqual(len(session.transcript), 26)


class ReplyFormatTest(unittest.TestCase):
    def test_aReplyIsAgentInOrangeThenTheAnswerThenItsSources(self) -> None:
        reply = doc_search_pb2.ChatReply(
            answer="Use attrs.define.",
            citations=[doc_search_pb2.Citation(url="https://docs.example.com/a", heading_path=["API", "define"])],
        )
        text = formatReply(reply)
        self.assertEqual(text.plain, "Agent: Use attrs.define.\n  source: https://docs.example.com/a (API > define)")
        self.assertEqual(
            [(text.plain[span.start : span.end], str(span.style)) for span in text.spans],
            [("Agent:", "bold dark_orange")],
        )

    def test_theRevealGrowsAfterTheLabelAndEndsWithTheWholeReply(self) -> None:
        text = formatReply(doc_search_pb2.ChatReply(answer="x" * 1000))
        frames = revealSteps(text)
        self.assertLessEqual(len(frames), REVEAL_FRAMES)
        self.assertEqual(frames[-1], text)
        lengths = [len(frame) for frame in frames]
        self.assertEqual(lengths, sorted(set(lengths)))
        self.assertTrue(all(frame.plain.startswith("Agent: ") for frame in frames))


class ChatAppTest(unittest.IsolatedAsyncioTestCase):
    """The app on textual's pilot, with the job already running."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.lumectl = FakeLumectl(self._tmp.name, clusters=fixtureClusters(), jobs=fixtureJobs())

    def _app(self, api: FakeClusterApi) -> DocSearchApp:
        startup = Startup(
            _config(),
            lumectl=Lumectl(self.lumectl.path),
            connectDatabase=_async_refuseDatabase,
            migrations=[],
            httpClient=api.httpClient(),
        )
        return DocSearchApp(startup.async_connect)

    async def _async_say(self, app: DocSearchApp, pilot, text: str) -> None:
        await pilot.click("#message")
        await pilot.press(*text, "enter")
        await app.workers.wait_for_complete()
        await pilot.pause()

    async def test_messagesCarryTheTranscriptAndRepliesFillIt(self) -> None:
        def reply(request: doc_search_pb2.ChatRequest) -> doc_search_pb2.ChatReply:
            return doc_search_pb2.ChatReply(
                answer=f"answer to {request.message} with {len(request.history)} turns",
                citations=[doc_search_pb2.Citation(url="https://docs.example.com/a", heading_path=["Guide", "Setup"])],
                progress=[
                    doc_search_pb2.IndexProgress(
                        index_id="i1",
                        start_url="https://docs.example.com/",
                        pages_embedded=340,
                        pages_discovered=1200,
                        state="CRAWLING",
                    )
                ],
            )

        api = FakeClusterApi(APP_ID, reply)
        app = self._app(api)
        async with app.run_test(size=(120, 40)) as pilot:
            await app.workers.wait_for_complete()
            await pilot.pause()
            self.assertEqual(app.progressText(), f"Connected to {APP_ID}.")
            await self._async_say(app, pilot, "hello")
            await self._async_say(app, pilot, "more")
            transcript = app.transcriptText()
            progress = app.progressText()
        self.assertEqual(
            transcript,
            [
                "You: hello",
                "Agent: answer to hello with 0 turns",
                "  source: https://docs.example.com/a (Guide > Setup)",
                "You: more",
                "Agent: answer to more with 2 turns",
                "  source: https://docs.example.com/a (Guide > Setup)",
            ],
        )
        self.assertEqual(progress, "https://docs.example.com/: 340 of ~1200 pages embedded (CRAWLING)")
        self.assertEqual(
            [(t.role, t.text) for t in api.requests[1].history],
            [("user", "hello"), ("agent", "answer to hello with 0 turns")],
        )
        # The job was listed, not deployed.
        self.assertEqual(
            [call[2:4] for call in self.lumectl.calls()], [["clusters", "list"], ["jobs", "list"]]
        )
        self.assertEqual(self.lumectl.calls()[1], ["--output", "json", "jobs", "list", "--cluster", "demo"])

    async def test_ctrlDQuitsFromTheInputBoxWhosePlaceholderSaysSo(self) -> None:
        app = self._app(FakeClusterApi(APP_ID, echoReply))
        async with app.run_test(size=(120, 40)) as pilot:
            await app.workers.wait_for_complete()
            await pilot.pause()
            box = app.query_one("#message", Input)
            self.assertIs(app.focused, box)
            self.assertEqual(box.placeholder, INPUT_PLACEHOLDER)
            # What the terminal shows: the screen as textual renders it, spaces as SVG's non-breaking ones.
            screen = app.export_screenshot().replace("&#160;", " ")
            self.assertIn("/exit or Ctrl+D to quit", screen)
            # With the cursor before the "i", "delete right" would take the "i": Ctrl+D quits instead.
            await pilot.press("h", "i", "left", "ctrl+d")
            await pilot.pause()
            self.assertFalse(app.is_running)
            self.assertEqual(box.value, "hi")

    async def test_exitTypedInTheInputBoxQuitsWithoutCallingTheJob(self) -> None:
        for command in ("/exit", "  /quit "):
            with self.subTest(command=command):
                api = FakeClusterApi(APP_ID, echoReply)
                app = self._app(api)
                async with app.run_test(size=(120, 40)) as pilot:
                    await app.workers.wait_for_complete()
                    await pilot.pause()
                    await pilot.press(*command, "enter")
                    await pilot.pause()
                    self.assertFalse(app.is_running)
                self.assertEqual(api.requests, [])
        # Only the command alone quits: a message that merely contains it goes to the job.
        with self.subTest(command="/exit please"):
            api = FakeClusterApi(APP_ID, echoReply)
            app = self._app(api)
            async with app.run_test(size=(120, 40)) as pilot:
                await app.workers.wait_for_complete()
                await pilot.pause()
                await self._async_say(app, pilot, "/exit please")
                self.assertTrue(app.is_running)
                transcript = app.transcriptText()
            self.assertEqual([request.message for request in api.requests], ["/exit please"])
            self.assertEqual(transcript, ["You: /exit please", "Agent: re: /exit please (history 0)"])

    async def test_ctrlCWhileTheInputIsClosedNamesExitAndCtrlD(self) -> None:
        # The start never finishes, so the input box stays disabled, as during a deploy.
        started = asyncio.Event()

        async def _async_neverConnects(report):
            started.set()
            await asyncio.Event().wait()

        app = DocSearchApp(_async_neverConnects)
        async with app.run_test(size=(120, 40)) as pilot:
            await started.wait()
            self.assertTrue(app.query_one("#message", Input).disabled)
            await pilot.press("ctrl+c")
            await pilot.pause()
            # The toast Ctrl+C raises: Textual's own would name Ctrl+Q, which VS Code's terminal keeps.
            notified = [notification.message for notification in app._notifications]
        self.assertEqual(notified, [QUIT_HINT])
        self.assertEqual(QUIT_HINT, "Type /exit or press Ctrl+D to quit.")

    async def test_aFailedCallIsShownAndLeavesTheTranscript(self) -> None:
        api = FakeClusterApi(APP_ID, echoReply)
        api.error = (400, "FAILED_PRECONDITION", "job is not running")
        app = self._app(api)
        async with app.run_test(size=(120, 40)) as pilot:
            await app.workers.wait_for_complete()
            await self._async_say(app, pilot, "first")
            failed = app.transcriptText()
            await pilot.pause(3 * SPINNER_SECONDS)
            # No spinner left turning: the failed turn does not change after the call.
            self.assertEqual(app.transcriptText(), failed)
            api.error = None
            await self._async_say(app, pilot, "second")
            transcript = app.transcriptText()
        self.assertEqual(transcript[0], "You: first")
        self.assertRegex(transcript[1], r"^Agent: error: ClusterApiError: .*job is not running")
        self.assertFalse(any(frame in transcript[1] for frame in SPINNER_FRAMES))
        self.assertEqual(transcript[2:], ["You: second", "Agent: re: second (history 0)"])

    async def test_aCallInFlightShowsTheSpinnerThenTheRevealedAnswer(self) -> None:
        def reply(request: doc_search_pb2.ChatRequest) -> doc_search_pb2.ChatReply:
            return doc_search_pb2.ChatReply(
                answer="Use attrs.define. " * 10,
                citations=[doc_search_pb2.Citation(url="https://docs.example.com/a", heading_path=["Overview"])],
            )

        api = FakeClusterApi(APP_ID, reply)
        api.gate = asyncio.Event()
        app = self._app(api)
        async with app.run_test(size=(120, 40)) as pilot:
            await app.workers.wait_for_complete()
            await pilot.pause()
            await pilot.press(*"how do I start?", "enter")
            await pilot.pause(3 * SPINNER_SECONDS)
            pending = app.transcriptText()
            entries = app.transcriptEntries()
            # While the call is in flight: the question, then Agent: with the spinner and the seconds.
            self.assertEqual(pending[0], "You: how do I start?")
            self.assertRegex(pending[1], rf"^Agent: [{SPINNER_FRAMES}] \d+s$")
            self.assertTrue(app.query_one("#message", Input).disabled)
            self.assertEqual(
                [(entry.plain[span.start : span.end], str(span.style)) for entry in entries for span in entry.spans],
                [("You:", "bold green"), ("Agent:", "bold dark_orange")],
            )
            # The reply arrives: the answer is revealed in steps, then the input opens again.
            api.gate.set()
            await pilot.pause(2 * REVEAL_FRAME_SECONDS)
            partial = app.transcriptText()
            await app.workers.wait_for_complete()
            await pilot.pause()
            transcript = app.transcriptText()
            self.assertFalse(app.query_one("#message", Input).disabled)
        answer = "Use attrs.define. " * 10
        self.assertTrue(partial[1].startswith("Agent: Use attrs"), partial)
        self.assertLess(len(partial[1]), len(f"Agent: {answer}".rstrip()))
        self.assertEqual(
            transcript,
            ["You: how do I start?", f"Agent: {answer}".rstrip(), "  source: https://docs.example.com/a (Overview)"],
        )

    async def test_aStartFailureIsShownAndTheInputStaysClosed(self) -> None:
        self.lumectl.failWith("jobs list", "precondition.error", "Not signed in. Run lumectl auth login.")
        api = FakeClusterApi(APP_ID, echoReply)
        app = self._app(api)
        async with app.run_test(size=(120, 40)) as pilot:
            await app.workers.wait_for_complete()
            await pilot.pause()
            transcript = app.transcriptText()
            progress = app.progressText()
            disabled = app.query_one("#message").disabled
        # The line may wrap in the transcript.
        self.assertEqual(
            " ".join(transcript),
            "error: lumectl jobs list failed: [precondition.error] Not signed in. Run lumectl auth login.",
        )
        self.assertEqual(progress, "Not connected.")
        self.assertTrue(disabled)
        self.assertEqual(api.requests, [])


class JobStatusTest(unittest.IsolatedAsyncioTestCase):
    """The app connects only to a started job."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    async def _async_start(self, lumectl: FakeLumectl) -> tuple[DocSearchApp, FakeClusterApi, str, bool, str]:
        api = FakeClusterApi(APP_ID, echoReply)
        startup = Startup(
            _config(),
            lumectl=Lumectl(lumectl.path),
            connectDatabase=_async_refuseDatabase,
            migrations=[],
            httpClient=api.httpClient(),
        )
        app = DocSearchApp(startup.async_connect)
        async with app.run_test(size=(200, 40)) as pilot:
            await app.workers.wait_for_complete()
            await pilot.pause()
            transcript = " ".join(app.transcriptText())
            disabled = app.query_one("#message").disabled
            progress = app.progressText()
        return app, api, transcript, disabled, progress

    def _lumectl(self, status: str) -> FakeLumectl:
        return FakeLumectl(self._tmp.name, clusters=fixtureClusters(), jobs=[fixtureJobs()[0], jobOf(APP_ID, status)])

    async def test_aCreatedJobIsStartedThenUsed(self) -> None:
        for status in ("JOB_STATUS_CREATED", "JOB_STATUS_READY"):
            with self.subTest(status=status):
                lumectl = self._lumectl(status)
                _, _, transcript, disabled, progress = await self._async_start(lumectl)
                self.assertEqual((transcript, disabled, progress), ("", False, f"Connected to {APP_ID}."))
                calls = lumectl.calls()
                self.assertEqual(
                    calls[2],
                    ["--output", "json", "jobs", "start", "--cluster", "demo", "--job-id", jobOf(APP_ID, status)["jobId"]],
                )
                self.assertEqual([call[2:4] for call in calls[3:]], [["jobs", "list"]])
                self.assertEqual(lumectl.jobs()[1]["status"], "JOB_STATUS_STARTED")

    async def test_aStartThatLeavesTheJobUnstartedStops(self) -> None:
        lumectl = self._lumectl("JOB_STATUS_CREATED")
        lumectl.startLeaves("JOB_STATUS_CREATED")
        _, api, transcript, disabled, progress = await self._async_start(lumectl)
        self.assertIn("is JOB_STATUS_CREATED, not started", transcript)
        self.assertTrue(disabled)
        self.assertEqual(progress, "Not connected.")

    async def test_aJobBeingCreatedOrCancelledStopsWithAMessage(self) -> None:
        for status, said in (
            ("JOB_STATUS_SUBMITTED", "is still being created (JOB_STATUS_SUBMITTED); relaunch once"),
            ("JOB_STATUS_CANCEL_PENDING", "is being cancelled (JOB_STATUS_CANCEL_PENDING); relaunch once"),
        ):
            with self.subTest(status=status):
                lumectl = self._lumectl(status)
                _, api, transcript, disabled, progress = await self._async_start(lumectl)
                self.assertIn(said, transcript)
                self.assertTrue(disabled)
                self.assertEqual(progress, "Not connected.")
                self.assertEqual([call[2:4] for call in lumectl.calls()], [["clusters", "list"], ["jobs", "list"]])
                self.assertEqual(api.requests, [])

    async def test_anExpiredSignInIsShownNotAMissingCluster(self) -> None:
        lumectl = FakeLumectl(self._tmp.name, clusters=fixtureClusters(), jobs=fixtureJobs())
        lumectl.managedNotListed("credential_expired", CLUSTERS_LIST_EXPIRED_STDERR)
        _, _, transcript, disabled, _ = await self._async_start(lumectl)
        self.assertIn("could not list managed (lumesof) clusters (credential_expired)", transcript)
        self.assertIn("run `lumectl auth login --email <you>`", transcript)
        self.assertTrue(disabled)


_BUCKET = "doc-search-my-project"
_USER_TOKEN = "user-token-1"
#: The bucket's objects before a reset: the app's, and others the reset must keep.
_APP_OBJECTS = [
    "indexes/0f1e/raw/aa",
    "indexes/0f1e/chunks/aa.json",
    "indexes/0f1e/shards/s1.json",
    "indexes/0f1e/published.json",
    "indexes/7b7b/raw/bb",
]
_OTHER_OBJECTS = ["keep/notes.txt", "indexes-elsewhere/x", "README"]


class _Log:
    """One ordered log of what the reset's collaborators were asked: lumectl, the database and GCS."""

    def __init__(self) -> None:
        self.entries: list[str] = []


class _RecordingLumectl(Lumectl):
    """The real `Lumectl` (running the fake executable) that also logs each command into the shared log."""

    def __init__(self, path: str, log: _Log) -> None:
        super().__init__(path)
        self._log = log

    async def _async_run(self, command: str, args: list[str], *, timeoutSeconds: float):
        self._log.entries.append(f"lumectl {command}")
        return await super()._async_run(command, args, timeoutSeconds=timeoutSeconds)


class _RecordingConnection:
    """An asyncpg-shaped connection that logs its statements; `failOn` makes a statement raise."""

    def __init__(self, log: _Log, failOn: Optional[str]) -> None:
        self._log = log
        self._failOn = failOn

    def transaction(self) -> Any:
        log = self._log

        class _Transaction:
            async def __aenter__(self) -> None:
                log.entries.append("db BEGIN")

            async def __aexit__(self, excType, exc, traceback) -> bool:
                log.entries.append("db ROLLBACK" if excType else "db COMMIT")
                return False

        return _Transaction()

    async def execute(self, sql: str, *args: Any) -> str:
        self._log.entries.append(f"db {sql}")
        if self._failOn is not None and self._failOn in sql:
            raise RuntimeError(f"permission denied for table {self._failOn}")
        return "DELETE 0"

    async def fetch(self, sql: str, *args: Any) -> list:
        self._log.entries.append(f"db {sql}")
        return []

    async def close(self) -> None:
        self._log.entries.append("db close")


class _FakeGcs:
    """A bucket on GCS's JSON API (list with prefix and pages of two, delete), logging each request."""

    def __init__(self, log: _Log, names: list[str]) -> None:
        self._log = log
        self.objects = set(names)
        self.authorizations: set[str] = set()

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.authorizations.add(request.headers.get("authorization", ""))
        base = f"/storage/v1/b/{_BUCKET}/o"
        path = request.url.raw_path.decode("ascii").split("?", 1)[0]
        if request.method == "GET" and path == base:
            prefix = request.url.params.get("prefix", "")
            # As GCS's, the page token is a cursor: the listing goes on after the last name returned,
            # whatever was deleted meanwhile.
            after = request.url.params.get("pageToken", "")
            names = sorted(name for name in self.objects if name.startswith(prefix) and name > after)
            page: dict = {"items": [{"name": name} for name in names[:2]]}
            if len(names) > 2:
                page["nextPageToken"] = names[1]
            self._log.entries.append(f"gcs LIST {prefix!r} after {after!r}")
            return httpx.Response(200, json=page)
        if request.method == "DELETE" and path.startswith(base + "/"):
            name = unquote(path[len(base) + 1 :])
            self._log.entries.append(f"gcs DELETE {name}")
            if name not in self.objects:
                return httpx.Response(404, json={"error": {"code": 404}})
            self.objects.discard(name)
            return httpx.Response(204)
        return httpx.Response(400, json={"error": {"message": f"unexpected {request.method} {path}"}})


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class ResetTest(unittest.IsolatedAsyncioTestCase):
    """`/reset` on textual's pilot: confirmation, then cancel, delete rows, delete objects and start, in order."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.lumectl = FakeLumectl(self._tmp.name, clusters=fixtureClusters(), jobs=fixtureJobs())
        self.log = _Log()
        self.gcs = _FakeGcs(self.log, _APP_OBJECTS + _OTHER_OBJECTS)
        self.clock = _Clock()
        self.failOn: Optional[str] = None

    def _app(self, *, bucket: str = _BUCKET) -> tuple[DocSearchApp, FakeClusterApi]:
        config = dataclasses.replace(_config(), storageBucket=bucket)
        lumectl = _RecordingLumectl(self.lumectl.path, self.log)

        async def async_connectDatabase() -> _RecordingConnection:
            self.log.entries.append("db connect")
            return _RecordingConnection(self.log, self.failOn)

        async def async_token() -> str:
            return _USER_TOKEN

        async def async_noSleep(seconds: float) -> None:
            del seconds

        api = FakeClusterApi(APP_ID, echoReply)
        startup = Startup(
            config, lumectl=lumectl, connectDatabase=async_connectDatabase, migrations=[], httpClient=api.httpClient()
        )
        gcsClient = httpx.AsyncClient(transport=httpx.MockTransport(self.gcs.handle))
        self.addAsyncCleanup(gcsClient.aclose)
        reset = AppReset(
            config,
            lumectl=lumectl,
            connectDatabase=async_connectDatabase,
            gcsClient=gcsClient,
            token=async_token,
            sleep=async_noSleep,
        )
        return DocSearchApp(startup.async_connect, reset=reset, clock=self.clock), api

    async def _async_type(self, app: DocSearchApp, pilot, text: str) -> None:
        await pilot.click("#message")
        await pilot.press(*text, "enter")
        await app.workers.wait_for_complete()
        await pilot.pause()

    def _lumectlCommands(self) -> list[str]:
        return [" ".join(call[2:4]) for call in self.lumectl.calls()]

    async def test_aSingleResetOnlyAsksForConfirmation(self) -> None:
        app, _ = self._app()
        async with app.run_test() as pilot:
            await app.workers.wait_for_complete()
            commandsBefore = self._lumectlCommands()
            await self._async_type(app, pilot, "/reset")
            # The confirmation expires: a second /reset after the window asks again.
            self.clock.now += RESET_CONFIRM_SECONDS + 1
            await self._async_type(app, pilot, "/reset")

            self.assertEqual(app.transcriptText()[-1], f"Agent: {RESET_CONFIRM_TEXT}")
            self.assertEqual(app.transcriptText().count(f"Agent: {RESET_CONFIRM_TEXT}"), 2)
            self.assertFalse(app.query_one("#message", Input).disabled)
        self.assertEqual(self._lumectlCommands(), commandsBefore)
        self.assertNotIn("jobs cancel", self._lumectlCommands())
        self.assertFalse(any(entry.startswith(("db", "gcs")) for entry in self.log.entries))
        self.assertEqual(self.gcs.objects, set(_APP_OBJECTS + _OTHER_OBJECTS))

    async def test_aConfirmedResetCancelsDeletesRowsAndObjectsThenStartsAgain(self) -> None:
        self.lumectl.cancelLingersFor(2)
        app, api = self._app()
        async with app.run_test() as pilot:
            await app.workers.wait_for_complete()
            await self._async_type(app, pilot, "/reset")
            self.clock.now += RESET_CONFIRM_SECONDS - 1
            await self._async_type(app, pilot, "/reset")

            self.assertEqual(app.transcriptText()[-1], f"Agent: {RESET_DONE_TEXT}")
            self.assertEqual(app.progressText(), f"Connected to {APP_ID}.")
            self.assertFalse(app.query_one("#message", Input).disabled)
            # The new job answers.
            await self._async_type(app, pilot, "hello")
            self.assertEqual(api.requests[-1].message, "hello")

        entries = self.log.entries
        cancel = entries.index("lumectl jobs cancel")
        # The job was polled until `jobs list` no longer showed it.
        self.assertEqual(entries[cancel + 1 : cancel + 4], ["lumectl jobs list"] * 3)
        deletes = [entries.index(f"db DELETE FROM public.{table}") for table in ("tab_shards", "tab_urls", "tab_indexes")]
        self.assertEqual(entries[deletes[0] - 1], "db BEGIN")
        self.assertEqual(entries[deletes[-1] + 1], "db COMMIT")
        objectDeletes = [index for index, entry in enumerate(entries) if entry.startswith("gcs DELETE")]
        submit = entries.index("lumectl jobs submit")
        self.assertLess(cancel, deletes[0])
        self.assertLess(deletes[0], deletes[1])
        self.assertLess(deletes[1], deletes[2])
        self.assertLess(deletes[2], min(objectDeletes))
        self.assertLess(max(objectDeletes), submit)
        # Only the app's objects went, with the user's token; the rest of the bucket is kept.
        self.assertCountEqual([entries[index][len("gcs DELETE ") :] for index in objectDeletes], _APP_OBJECTS)
        self.assertEqual(self.gcs.objects, set(_OTHER_OBJECTS))
        self.assertEqual(self.gcs.authorizations, {f"Bearer {_USER_TOKEN}"})
        self.assertEqual([job["jobId"] for job in self.lumectl.jobs() if job["appId"] == APP_ID], ["job-2"])

    async def test_aFailureDeletingRowsStopsBeforeTheBucketAndIsShown(self) -> None:
        self.failOn = "tab_urls"
        app, _ = self._app()
        async with app.run_test() as pilot:
            await app.workers.wait_for_complete()
            await self._async_type(app, pilot, "/reset")
            await self._async_type(app, pilot, "/reset")

            self.assertEqual(
                app.transcriptText()[-1], "Agent: Reset failed: RuntimeError: permission denied for table tab_urls"
            )
            self.assertIn("type /reset to try again", app.progressText())
            self.assertFalse(app.query_one("#message", Input).disabled)
        self.assertIn("db ROLLBACK", self.log.entries)
        self.assertNotIn("db DELETE FROM public.tab_indexes", self.log.entries)
        self.assertFalse(any(entry.startswith("gcs") for entry in self.log.entries))
        self.assertNotIn("jobs submit", self._lumectlCommands())
        self.assertEqual(self.gcs.objects, set(_APP_OBJECTS + _OTHER_OBJECTS))

    async def test_aConfigWithoutTheBucketRefuses(self) -> None:
        app, _ = self._app(bucket="")
        async with app.run_test() as pilot:
            await app.workers.wait_for_complete()
            await self._async_type(app, pilot, "/reset")
            await self._async_type(app, pilot, "/reset")

            self.assertTrue(app.transcriptText()[-1].startswith("Agent: Cannot reset: the config names no storageBucket"))
        self.assertNotIn("jobs cancel", self._lumectlCommands())
        self.assertEqual(self.log.entries.count("lumectl jobs cancel"), 0)

    async def test_aJobThatStaysListedFailsTheResetWithinItsBound(self) -> None:
        self.lumectl.cancelLingersFor(1000)
        log = _Log()
        clock = _Clock()

        async def async_sleep(seconds: float) -> None:
            clock.now += seconds

        async def async_noDatabase() -> None:
            raise AssertionError("the job never went: the reset must not touch the database")

        async def async_token() -> str:
            return _USER_TOKEN

        gcsClient = httpx.AsyncClient(transport=httpx.MockTransport(self.gcs.handle))
        self.addAsyncCleanup(gcsClient.aclose)
        reset = AppReset(
            dataclasses.replace(_config(), storageBucket=_BUCKET),
            lumectl=_RecordingLumectl(self.lumectl.path, log),
            connectDatabase=async_noDatabase,
            gcsClient=gcsClient,
            token=async_token,
            jobGoneTimeoutSeconds=120,
            pollSeconds=10,
            clock=clock,
            sleep=async_sleep,
        )
        with self.assertRaisesRegex(ResetError, "still listed .JOB_STATUS_CANCEL_PENDING. 120 s after its cancel"):
            await reset.async_reset(lambda text: None)
        self.assertEqual(log.entries.count("lumectl jobs list"), 1 + 13)


class ConfigBucketTest(unittest.TestCase):
    def test_theBucketIsOptional(self) -> None:
        raw = {
            "cluster": "demo",
            "appId": APP_ID,
            "dagFile": "dag.json",
            "progressDatabase": {"cloudSqlInstance": "p:r:i", "database": "doc_search", "dbUser": "me@example.com"},
        }
        self.assertEqual(parseConfig(raw, baseDir="/work").storageBucket, "")
        self.assertEqual(parseConfig(dict(raw, storageBucket=" b1 "), baseDir="/work").storageBucket, "b1")
        with self.assertRaisesRegex(ConfigError, "storageBucket must be a string"):
            parseConfig(dict(raw, storageBucket=7), baseDir="/work")


class GcloudCredentialsTest(unittest.IsolatedAsyncioTestCase):
    """The progress database's credential, from a real subprocess: a fake `gcloud` script."""

    ACCOUNT = "someone@example.com"

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        # Whole seconds, as gcloud prints them; well past google-auth's refresh threshold.
        now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
        self._expiries = [now + datetime.timedelta(minutes=50), now + datetime.timedelta(minutes=59)]

    @staticmethod
    def _rfc3339(when: datetime.datetime) -> str:
        return when.strftime("%Y-%m-%dT%H:%M:%SZ")

    @staticmethod
    def _naiveUtc(when: datetime.datetime) -> datetime.datetime:
        return when.astimezone(datetime.timezone.utc).replace(tzinfo=None)

    def _helperJson(self, token: str, expiry: datetime.datetime) -> str:
        """The part of `gcloud config config-helper --format=json` the credential reads."""

        return json.dumps({"credential": {"access_token": token, "token_expiry": self._rfc3339(expiry)}})

    def _fakeGcloud(self, body: str, account: str = ACCOUNT) -> str:
        """A gcloud that refuses any argv but `config config-helper --format=json --account <account>`."""

        path = os.path.join(self._tmp.name, "gcloud")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(
                "#!/bin/sh\n"
                f'if [ "$#" -ne 5 ] || [ "$1" != config ] || [ "$2" != config-helper ] '
                f'|| [ "$3" != --format=json ] || [ "$4" != --account ] || [ "$5" != "{account}" ]; then\n'
                '  echo "unexpected argv: $*" >&2\n'
                "  exit 2\n"
                "fi\n"
                f"{body}\n"
            )
        os.chmod(path, 0o755)
        return path

    def _answers(self, *helperJsons: str) -> str:
        """A fake gcloud body printing the next of `helperJsons` on each run (a counter file in the temp dir)."""

        counter = os.path.join(self._tmp.name, "runs")
        lines = [f'n=$(cat "{counter}" 2>/dev/null || echo 0)', f'echo $((n + 1)) > "{counter}"', 'case "$n" in']
        for index, helperJson in enumerate(helperJsons):
            lines.append(f"  {index}) cat <<'EOF'\n{helperJson}\nEOF\n  ;;")
        lines.append("  *) echo 'ERROR: asked too often' >&2; exit 3 ;;")
        lines.append("esac")
        return "\n".join(lines)

    async def test_gcloudCredentialsCarryTheTokenGcloudPrints(self) -> None:
        gcloud = self._fakeGcloud(self._answers(self._helperJson("ya29.fake-token", self._expiries[0])))
        credentials = await async_gcloudCredentials(self.ACCOUNT, gcloud)
        self.assertIsInstance(credentials, google.auth.credentials.Credentials)
        self.assertEqual(credentials.token, "ya29.fake-token")
        self.assertEqual(credentials.expiry, self._naiveUtc(self._expiries[0]))
        self.assertIsNone(credentials.expiry.tzinfo)

    async def test_theConnectorsDownscopeRefreshesFromGcloud(self) -> None:
        from google.cloud.sql.connector.refresh_utils import _downscope_credentials

        gcloud = self._fakeGcloud(
            self._answers(
                self._helperJson("ya29.first-token", self._expiries[0]),
                self._helperJson("ya29.second-token", self._expiries[1]),
            )
        )
        credentials = await async_gcloudCredentials(self.ACCOUNT, gcloud)
        # The connector's own code, as `create_async_connector(credentials=..., enable_iam_auth=True)` runs it.
        scoped = _downscope_credentials(credentials)
        self.assertEqual(scoped.token, "ya29.second-token")
        self.assertIsNotNone(scoped.expiry)
        self.assertEqual(scoped.expiry, self._naiveUtc(self._expiries[1]))
        self.assertEqual(credentials.token, "ya29.first-token")

    async def test_aFailingGcloudRaisesWithTheReasonAndNoToken(self) -> None:
        # A token on stdout of a failed run is still never shown.
        gcloud = self._fakeGcloud("echo ya29.stale-token\necho 'ERROR: Reauthentication failed.' >&2\nexit 1")
        with self.assertRaises(GcloudCredentialError) as raised:
            await async_gcloudCredentials(self.ACCOUNT, gcloud)
        LOG.info(f"refused: {raised.exception}")
        self.assertIn("gcloud auth login", str(raised.exception))
        self.assertIn("Reauthentication failed", str(raised.exception))
        self.assertNotIn("ya29", str(raised.exception))

    async def test_emptyGcloudOutputIsRefused(self) -> None:
        for body in ("exit 0", "echo 'not json ya29.leak'", 'echo \'{"credential": {"token_expiry": "x"}}\''):
            with self.subTest(body=body):
                with self.assertRaises(GcloudCredentialError) as raised:
                    await async_gcloudCredentials(self.ACCOUNT, self._fakeGcloud(body))
                self.assertNotIn("ya29", str(raised.exception))

    async def test_aGcloudThatCannotRunIsRefused(self) -> None:
        with self.assertRaises(GcloudCredentialError) as raised:
            await async_gcloudCredentials(self.ACCOUNT, os.path.join(self._tmp.name, "no-such-gcloud"))
        LOG.info(f"refused: {raised.exception}")
        self.assertIn("gcloud auth login", str(raised.exception))

    async def test_noGcloudOnPathIsRefused(self) -> None:
        # PATH is an empty directory, so `shutil.which("gcloud")` finds nothing; restored after the test.
        emptyDir = os.path.join(self._tmp.name, "empty-path")
        os.mkdir(emptyDir)
        originalPath = os.environ.get("PATH")
        self.addCleanup(self._restorePath, originalPath)
        os.environ["PATH"] = emptyDir
        with self.assertRaises(GcloudCredentialError) as raised:
            await async_gcloudCredentials(self.ACCOUNT)
        LOG.info(f"refused: {raised.exception}")
        self.assertIn("not installed", str(raised.exception))
        self.assertIn("gcloud auth login", str(raised.exception))

    @staticmethod
    def _restorePath(originalPath: str | None) -> None:
        if originalPath is None:
            os.environ.pop("PATH", None)
        else:
            os.environ["PATH"] = originalPath

    def test_gcloudAccountForDbUser(self) -> None:
        self.assertEqual(gcloudAccountForDbUser("someone@example.com"), "someone@example.com")
        self.assertEqual(gcloudAccountForDbUser("x@p.iam"), "x@p.iam.gserviceaccount.com")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
