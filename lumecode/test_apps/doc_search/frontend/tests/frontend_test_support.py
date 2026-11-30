"""The front end tests' external stand-ins: a lumectl executable and the cluster API's invoke route.

`FakeLumectl` writes an executable that answers `clusters list`, `jobs list`,
`jobs submit`, `jobs start` and `jobs cancel` with `--output json` in lumectl's format, from
a state file. The outputs follow lumectl's output code, not a captured run:
`core/output.py` renders `json.dumps(..., sort_keys=True)` of `command`,
`success`, `message` and `data` (or `error` with `code` and `message`);
`jobs/shared.py` names statuses `JOB_STATUS_*` and job types `SYNCHRONOUS`;
`clusters/direct_clusters.py` gives each cluster's fields and
`managedClusters`, with its `WARNING: ...` lines on stderr. `jobs` commands
resolve `--cluster` (a name, or a UUID against UUIDs only) and `--provider`
as lumectl does, and refuse a cluster that matches nothing with
`config.error`. A submit adds the job to its cluster and a start starts it, so
a later `jobs list` shows them; a cancel makes the job `CANCEL_PENDING` for
`cancelLingerLists` lists, after which `jobs list` (without `--all`) no longer
shows it, as lumectl's does not show a cancelled job. Every argv is recorded.

`FakeClusterApi` is an `httpx.MockTransport` handler for
`POST /v1/apps/{appId}:invoke`, the route `SyncJobClient.async_call` sends to;
it decodes each `ChatRequest` and answers with the `ChatReply` its responder
gives, or with the gateway's error envelope.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import shlex
import stat
import sys
from typing import Callable, Optional

import httpx

from lumecode.test_apps.doc_search import doc_search_pb2

DEMO_CLUSTER_UUID = "7d0c9b2e-5f7e-4a51-9b55-6b1f0f6d2c11"
CLUSTER_API_URL = f"https://clusters.lumesof-staging.dev/{DEMO_CLUSTER_UUID}"

#: `lumectl --output json clusters list`: one direct (minikube) and one managed cluster.
CLUSTERS_LIST_OUTPUT = json.dumps(
    {
        "command": "clusters list",
        "success": True,
        "message": "Listed 2 clusters.",
        "data": {
            "clusters": [
                {
                    "name": "dev-local",
                    "provider": "minikube",
                    "clusterUuid": "0b5e3a52-1c1e-4b7d-8a41-3f1f7f0c9d10",
                    "kubeContext": "minikube",
                    "clusterApiUrl": "http://127.0.0.1:8080",
                    "shapeName": "",
                    "deployedAt": "2026-11-20T10:00:00+00:00",
                    "deployCompleted": True,
                },
                {
                    "name": "demo",
                    "provider": "lumesof",
                    "clusterUuid": DEMO_CLUSTER_UUID,
                    "clusterApiUrl": CLUSTER_API_URL,
                    "shapeName": "standard",
                    "state": "READY",
                },
            ],
            "managedClusters": "listed",
        },
    },
    sort_keys=True,
)

#: `lumectl --output json clusters list` with an expired sign-in: only the direct cluster, and the warning on stderr.
CLUSTERS_LIST_EXPIRED_OUTPUT = json.dumps(
    {
        "command": "clusters list",
        "success": True,
        "message": "Listed 1 clusters.\nminikube:dev-local uuid=0b5e3a52-1c1e-4b7d-8a41-3f1f7f0c9d10",
        "data": {
            "clusters": [json.loads(CLUSTERS_LIST_OUTPUT)["data"]["clusters"][0]],
            "managedClusters": "credential_expired",
        },
    },
    sort_keys=True,
)
CLUSTERS_LIST_EXPIRED_STDERR = (
    "WARNING: Managed (lumesof) clusters are not listed: the stored session for lumesof-staging.dev has "
    "expired; run `lumectl auth login --email <you>`.\n"
)

#: `lumectl --output json jobs list --cluster demo`: another app's job and doc_search's.
JOBS_LIST_OUTPUT = json.dumps(
    {
        "command": "jobs list",
        "success": True,
        "message": "Listed 2 active jobs.",
        "data": {
            "jobCount": 2,
            "jobs": [
                {
                    "jobId": "1f4e2c33-0f4e-4bd0-9d3c-6a3a5d8f0a01",
                    "status": "JOB_STATUS_STARTED",
                    "owner": "user:5b8f6f0e-7c2a-4d8e-9a43-2c1d0b9e7f10",
                    "appId": "smoke",
                    "jobType": "SYNCHRONOUS",
                    "createdAt": "2026-11-25T09:00:00Z",
                    "updatedAt": "2026-11-25T09:01:00Z",
                },
                {
                    "jobId": "9a7c1d42-6b2e-4f3a-8c5d-0e1f2a3b4c5d",
                    "status": "JOB_STATUS_STARTED",
                    "owner": "user:5b8f6f0e-7c2a-4d8e-9a43-2c1d0b9e7f10",
                    "appId": "doc-search",
                    "jobType": "SYNCHRONOUS",
                    "createdAt": "2026-11-25T09:05:00Z",
                    "updatedAt": "2026-11-25T09:06:00Z",
                },
            ],
            "includeTerminal": False,
            "inspectionHint": "For inspection, run lumectl jobs status --job-id <job-id>",
        },
    },
    sort_keys=True,
)

#: `lumectl --output json jobs list` refused: the user is not signed in.
JOBS_LIST_ERROR_OUTPUT = json.dumps(
    {
        "command": "jobs list",
        "success": False,
        "error": {"code": "precondition.error", "message": "Not signed in. Run `lumectl auth login --email <you>`."},
    },
    sort_keys=True,
)

_SCRIPT = '''import json, sys, uuid
STATE = {state!r}
argv = sys.argv[1:]
with open(STATE) as f:
    state = json.load(f)
state["calls"].append(argv)
import os
state["environments"].append(dict(os.environ))
if argv[:2] != ["--output", "json"]:
    print("fake lumectl: expected --output json first", file=sys.stderr)
    sys.exit(2)
command = " ".join(argv[2:4])
def flag(name):
    return argv[argv.index(name) + 1] if name in argv else None
def canonical(value):
    try:
        return str(uuid.UUID(value))
    except ValueError:
        return None
def answer(data, message="ok"):
    print(json.dumps({{"command": command, "success": True, "message": message, "data": data}}, sort_keys=True))
def refuse(code, message):
    print(json.dumps({{"command": command, "success": False, "error": {{"code": code, "message": message}}}}, sort_keys=True))
def resolveCluster():
    selector, provider = flag("--cluster"), flag("--provider")
    wanted = canonical(selector or "")
    found = [c for c in state["clusters"]
             if (canonical(c["clusterUuid"]) == wanted if wanted else c["name"] == selector)
             and (provider is None or c["provider"] == provider)]
    return found[0]["clusterUuid"] if len(found) == 1 else None
def job(jobId, status, appId):
    return {{"jobId": jobId, "status": status, "owner": "user:5b8f6f0e-7c2a-4d8e-9a43-2c1d0b9e7f10",
            "appId": appId, "jobType": "SYNCHRONOUS", "createdAt": "", "updatedAt": ""}}
code = 0
if command == state.get("hangCommand"):
    # A lumectl call that takes its time: its pid is recorded, then it waits.
    import os, time
    with open(state["hangPidFile"], "w") as handle:
        handle.write(str(os.getpid()))
    time.sleep(600)
if command in state["failures"]:
    refuse(**state["failures"][command])
    code = 13
elif command == "clusters list":
    listed = state["clusters"]
    if state["managedClusters"] != "listed":
        listed = [c for c in listed if c["provider"] != "lumesof"]
        print(state["managedWarning"], file=sys.stderr, end="")
    answer({{"clusters": listed, "managedClusters": state["managedClusters"]}}, "Listed %d clusters." % len(listed))
elif command.startswith("jobs "):
    cluster = resolveCluster()
    if cluster is None:
        refuse("config.error", "No cluster %s is recorded on this machine." % flag("--cluster"))
        code = 11
    else:
        jobs = state["jobs"].setdefault(cluster, [])
        if command == "jobs list":
            # A cancelled job stays listed (CANCEL_PENDING) for `cancelLingerLists` lists, then is terminal.
            for entry in list(jobs):
                if "listsLeft" in entry:
                    if entry["listsLeft"] <= 0:
                        jobs.remove(entry)
                    else:
                        entry["listsLeft"] -= 1
            listed = [{{k: v for k, v in entry.items() if k != "listsLeft"}} for entry in jobs]
            answer({{"jobCount": len(listed), "jobs": listed, "includeTerminal": False,
                    "inspectionHint": "For inspection, run lumectl jobs status --job-id <job-id>"}})
        elif command == "jobs cancel":
            jobId = flag("--job-id")
            for entry in jobs:
                if entry["jobId"] == jobId:
                    entry["status"] = "JOB_STATUS_CANCEL_PENDING"
                    entry["listsLeft"] = state.get("cancelLingerLists", 1)
            answer({{"jobId": jobId}}, "Job cancellation submitted: %s" % jobId)
        elif command == "jobs submit":
            print("Submitting job...", file=sys.stderr)
            jobId = "job-%d" % (len(jobs) + 1)
            jobs.append(job(jobId, state["submitStatus"], flag("--app-id")))
            answer({{"jobId": jobId, "status": state["submitStatus"]}}, "Job submitted: %s" % jobId)
        elif command == "jobs start":
            jobId = flag("--job-id")
            for entry in jobs:
                if entry["jobId"] == jobId:
                    entry["status"] = state["startStatus"]
            answer({{"jobId": jobId}}, "Job started: %s" % jobId)
        else:
            print("fake lumectl: unexpected command %r" % command, file=sys.stderr)
            code = 2
else:
    print("fake lumectl: unexpected command %r" % command, file=sys.stderr)
    code = 2
with open(STATE, "w") as f:
    json.dump(state, f)
sys.exit(code)
'''


class FakeLumectl:
    """A lumectl executable in `directory`, answering from its state file.

    `jobs` are the active jobs of the cluster `jobsCluster` (a UUID; the managed
    `demo` cluster by default).
    """

    def __init__(
        self,
        directory: str,
        *,
        clusters: list[dict],
        jobs: Optional[list[dict]] = None,
        jobsCluster: str = DEMO_CLUSTER_UUID,
    ) -> None:
        self._statePath = os.path.join(directory, "lumectl_state.json")
        self._jobsCluster = jobsCluster
        self.path = os.path.join(directory, "lumectl")
        self._writeState(
            {
                "clusters": clusters,
                "jobs": {jobsCluster: list(jobs or [])},
                "failures": {},
                "calls": [],
                "environments": [],
                "managedClusters": "listed",
                "managedWarning": "",
                "submitStatus": "JOB_STATUS_STARTED",
                "startStatus": "JOB_STATUS_STARTED",
            }
        )
        # The interpreter runs the fake's code from a separate file under a
        # /bin/sh wrapper, not from a `#!` line: with rules_python's script
        # bootstrap sys.executable is a venv path deep in the runfiles tree,
        # longer than the 255 bytes a `#!` line may hold (exec then fails
        # with ENOEXEC).
        implPath = os.path.join(directory, "lumectl_impl.py")
        with open(implPath, "w", encoding="utf-8") as handle:
            handle.write(_SCRIPT.format(state=self._statePath))
        with open(self.path, "w", encoding="utf-8") as handle:
            handle.write(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(implPath)} "$@"\n')
        os.chmod(self.path, os.stat(self.path).st_mode | stat.S_IXUSR)

    def failWith(self, command: str, code: str, message: str) -> None:
        self._update(lambda state: state["failures"].__setitem__(command, {"code": code, "message": message}))

    def managedNotListed(self, status: str, warning: str) -> None:
        """`clusters list` lists no managed cluster, with `status` in `managedClusters` and `warning` on stderr."""

        self._update(lambda state: state.update(managedClusters=status, managedWarning=warning))

    def hangOn(self, command: str, pidFile: str) -> None:
        """`command` writes its process id to `pidFile`, then sleeps for ten minutes."""

        self._update(lambda state: state.update(hangCommand=command, hangPidFile=pidFile))

    def submitAnswers(self, status: str) -> None:
        self._update(lambda state: state.update(submitStatus=status))

    def cancelLingersFor(self, lists: int) -> None:
        """A cancelled job stays listed, `CANCEL_PENDING`, for `lists` more `jobs list` calls."""

        self._update(lambda state: state.update(cancelLingerLists=lists))

    def startLeaves(self, status: str) -> None:
        self._update(lambda state: state.update(startStatus=status))

    def calls(self) -> list[list[str]]:
        return self._readState()["calls"]

    def environments(self) -> list[dict]:
        """The environment of each call, in call order."""

        return self._readState()["environments"]

    def jobs(self) -> list[dict]:
        return self._readState()["jobs"].get(self._jobsCluster, [])

    def _update(self, change: Callable[[dict], None]) -> None:
        state = self._readState()
        change(state)
        self._writeState(state)

    def _readState(self) -> dict:
        with open(self._statePath, encoding="utf-8") as handle:
            return json.load(handle)

    def _writeState(self, state: dict) -> None:
        with open(self._statePath, "w", encoding="utf-8") as handle:
            json.dump(state, handle)


def fixtureClusters() -> list[dict]:
    return json.loads(CLUSTERS_LIST_OUTPUT)["data"]["clusters"]


def fixtureJobs() -> list[dict]:
    return json.loads(JOBS_LIST_OUTPUT)["data"]["jobs"]


def jobOf(appId: str, status: str, jobId: str = "9a7c1d42-6b2e-4f3a-8c5d-0e1f2a3b4c5d") -> dict:
    """A `jobs list` entry for `appId` in `status`."""

    return dict(fixtureJobs()[1], appId=appId, status=status, jobId=jobId)


Responder = Callable[[doc_search_pb2.ChatRequest], doc_search_pb2.ChatReply]


class FakeClusterApi:
    """The cluster API's invoke route for one app, on an `httpx.MockTransport`."""

    def __init__(self, appId: str, responder: Responder) -> None:
        self._appId = appId
        self.responder = responder
        self.requests: list[doc_search_pb2.ChatRequest] = []
        self.bodies: list[dict] = []
        self.error: Optional[tuple[int, str, str]] = None
        #: When set, each call is answered only once the event is set: a call in flight.
        self.gate: Optional[asyncio.Event] = None

    def httpClient(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self._async_handle))

    async def _async_handle(self, request: httpx.Request) -> httpx.Response:
        if self.gate is not None:
            await self.gate.wait()
        return self.handle(request)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.method != "POST" or request.url.path != f"/{CLUSTER_API_URL.rsplit('/', 1)[1]}/v1/apps/{self._appId}:invoke":
            return httpx.Response(
                404,
                json={"error": {"code": "NOT_FOUND", "message": f"no route {request.url.path}", "retryable": False}},
            )
        body = json.loads(request.content)
        self.bodies.append(body)
        chatRequest = doc_search_pb2.ChatRequest()
        chatRequest.ParseFromString(base64.b64decode(body["payload_base64"]))
        self.requests.append(chatRequest)
        if self.error is not None:
            status, code, message = self.error
            return httpx.Response(status, json={"error": {"code": code, "message": message, "retryable": False}})
        reply = self.responder(chatRequest)
        return httpx.Response(200, json={"payload_base64": base64.b64encode(reply.SerializeToString()).decode("ascii")})


def echoReply(request: doc_search_pb2.ChatRequest) -> doc_search_pb2.ChatReply:
    """A reply naming the message and how many turns of history came with it."""

    return doc_search_pb2.ChatReply(answer=f"re: {request.message} (history {len(request.history)})")
