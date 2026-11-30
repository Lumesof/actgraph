"""Shared setup of the LangGraph operator tests on real OpNet: the operator
image in a throwaway registry, the sync DAG, scripted sync calls, and the
operator logs."""

from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import subprocess
import tarfile
import tempfile
import threading
import time
import uuid
from typing import Any, Sequence
from urllib import error as urllib_error
from urllib import request as urllib_request

from google.protobuf import any_pb2
from python.runfiles import Runfiles

# Temporary: internal CI-slot label helper (PR 20). Stripped before this
# package is externalized; retired by the slot-isolation design
# (CI_SLOT_ISOLATION_DESIGN.md, PR 22), whose Docker proxy labels containers
# itself. The one exception tests/import_boundary_test.py allows.
from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import ciSlotLabelArgs
from lumecode.lumesof.langgraph.v1 import langgraph_envelope_pb2 as envelope
from lumecode.lumesof.langgraph.v1.checkpoint_objects import THREADS_KV
from lumecode.lumesof.langgraph.v1.serializer import StrictSerializer
from lumecode.lumesof.langgraph.v1.tests.langgraph_test_operator import SINK_PORT
from lumecode.lumesof.langgraph.v1.tests.operator_log import operatorLogMessages
from lumesof.actgraph import Test, dag_pb2, opnet_types_pb2

OPERATOR_NAME = "langgraph"
SINK_NAME = "sink"
CALL_TIMEOUT_MS = 60_000
# The loader's image repository. The image is loaded under a tag unique to the
# run (`_loadImageForThisRun`), never the loader's fixed `:latest`, which the CI
# slots sharing one Docker daemon would move and remove under each other.
_LOCAL_REPOSITORY = "localhost/lumesof-langgraph-test-operator"
_LOADER_RUNFILE = "langgraph_test_operator_test_load"
_REGISTRY_LABEL = "lumesof.langgraph_operator_integration_test_registry=true"
# An image load or push moves hundreds of MiB through the Docker daemon; a loaded
# CI host takes minutes (CLAUDE.md: image transfers get 600 s).
_IMAGE_TRANSFER_TIMEOUT_SECONDS = 600.0
# The pinned `registry:2` image, loaded under this tag by
# //lumecode/actgraph/runtime/v1/test_utils:test_registry_load and run with
# `--pull=never`, so the test never pulls from Docker Hub. This package cannot
# import `lumecode.actgraph` (tests/import_boundary_test.py), so it keeps this
# copy of the start sequence instead of using
# `lumecode.actgraph.runtime.v1.test_utils.test_registry`; the tag, the
# `--pull=never` and the readiness deadline match it.
_REGISTRY_IMAGE = "lumesof-test-registry:2"
_REGISTRY_LOADER_CANDIDATES = (
    "_main/lumecode/actgraph/runtime/v1/test_utils/test_registry_load.sh",
    "_main/lumecode/actgraph/runtime/v1/test_utils/test_registry_load/load.sh",
)
_REGISTRY_READY_TIMEOUT_SECONDS = 120.0
_REGISTRY_PROBE_TIMEOUT_SECONDS = 5.0
_REGISTRY_PROBE_INTERVAL_SECONDS = 1.0
_SERDE = StrictSerializer()


def encodeValue(value: Any) -> envelope.LangGraphValue:
    valueType, data = _SERDE.dumps_typed(value)
    return envelope.LangGraphValue(type=valueType, data=data)


def decodeValue(value: envelope.LangGraphValue) -> Any:
    return _SERDE.loads_typed((value.type, value.data))


def operatorLogs(instanceRoot: str) -> str:
    """The message of every operator log line under `instanceRoot`, one per
    line: the JSON record's other fields follow the message on the raw line,
    so a pattern must never see them (tests/operator_log.py)."""
    return operatorLogMessages(instanceRoot)


class NoopPublisher(Test.BasePublisher):
    async def publish(self) -> None:
        return


class _NoGenerator(Test.SyncGeneratorAndVerifier):
    """Sends nothing; `ScriptedDriver` makes its own calls."""

    async def generate(self) -> any_pb2.Any | None:
        return None

    async def verify(self, message: any_pb2.Any) -> bool:
        return False


class ScriptedDriver(Test.StandaloneGraphTestDriver):
    """Runs `script` with the job's sync client instead of the one-call-at-a-time
    generator loop, so a test can send calls at once and pick each call's
    timeout. The client sets each request's `deadline_ts` from its timeout."""

    def __init__(self, *, script: Any, **kwargs: Any) -> None:
        super().__init__(generatorAndVerifier=_NoGenerator(), **kwargs)
        self._script = script

    async def _async_runSync(self, *, dag: dag_pb2.Dag, syncClient: Any, generatorAndVerifier: Any) -> None:
        await self._script(syncClient)


async def async_call(
    syncClient: Any, request: envelope.LangGraphRequest, timeoutMs: int = CALL_TIMEOUT_MS
) -> envelope.LangGraphReply:
    payload = await syncClient.async_call(
        payload=request.SerializeToString(),
        payloadTypeUrl=f"type.googleapis.com/{envelope.LangGraphRequest.DESCRIPTOR.full_name}",
        payloadSerializationFormat=int(opnet_types_pb2.OpNetPayloadType.PROTO),
        timeoutMs=timeoutMs,
    )
    reply = envelope.LangGraphReply()
    reply.ParseFromString(payload)
    logging.info(f"reply thread={reply.thread_id}: {reply}")
    return reply


def isBusy(reply: envelope.LangGraphReply) -> bool:
    """A busy answer: the thread is still held by a request whose reply has
    gone out but whose release has not landed yet (design §6)."""
    return (
        reply.status == envelope.LANGGRAPH_REPLY_STATUS_FAILED
        and reply.error.code == envelope.LANGGRAPH_ERROR_CODE_CONFLICT
        and "is running" in reply.error.message
    )


async def async_callRetryingBusy(
    syncClient: Any, request: envelope.LangGraphRequest, timeoutMs: int = CALL_TIMEOUT_MS, tries: int = 10
) -> envelope.LangGraphReply:
    """`async_call`, sent again with a growing backoff while the answer is busy."""
    delay = 0.2
    for _ in range(tries - 1):
        reply = await async_call(syncClient, request, timeoutMs)
        if not isBusy(reply):
            return reply
        logging.info(f"thread {request.thread_id} is busy; sending again in {delay}s")
        await asyncio.sleep(delay)
        delay = min(delay * 2, 5.0)
    return await async_call(syncClient, request, timeoutMs)


def runCommand(*, argv: Sequence[str], timeoutSeconds: float = 240.0, check: bool = True):
    result = subprocess.run(list(argv), check=False, capture_output=True, text=True, timeout=timeoutSeconds)
    if check and result.returncode != 0:
        raise RuntimeError(
            f"Command failed exit={result.returncode} argv={list(argv)} "
            f"stdout={result.stdout.strip()} stderr={result.stderr.strip()}"
        )
    return result


def _resolveRunfile(runfiles: Runfiles, candidates: Sequence[str]) -> str:
    for candidate in candidates:
        resolved = runfiles.Rlocation(candidate) or ""
        if resolved and os.path.isfile(resolved):
            return resolved
    raise RuntimeError(f"none of the runfiles {list(candidates)} found")


def _waitForRegistryReady(endpoint: str) -> None:
    healthUrl = f"http://{endpoint}/v2/"
    deadline = time.monotonic() + _REGISTRY_READY_TIMEOUT_SECONDS
    pause = threading.Event()
    while True:
        try:
            with urllib_request.urlopen(healthUrl, timeout=_REGISTRY_PROBE_TIMEOUT_SECONDS):
                return
        except (urllib_error.URLError, TimeoutError, OSError) as exc:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(
                    f"Registry did not become ready at {healthUrl} within "
                    f"{_REGISTRY_READY_TIMEOUT_SECONDS:.0f}s"
                ) from exc
            pause.wait(min(_REGISTRY_PROBE_INTERVAL_SECONDS, remaining))


# Stands in for `docker` while the oci_load runfile runs: `load --input FILE`
# copies the image tarball it streams to $LUMESOF_CAPTURED_IMAGE_TAR instead of
# loading it under the fixed tag. A copy of `test_registry.loadImageForThisRun`,
# which this package cannot import (tests/import_boundary_test.py); keep it in
# step with `test_registry._retagImageTarball`, including its one-image check.
_LOADER_SHIM = """#!/bin/sh
if [ "$1" = "load" ] && [ "$2" = "--input" ]; then
  exec cat "$3" > "$LUMESOF_CAPTURED_IMAGE_TAR"
fi
echo "unexpected docker invocation in an image loader: $*" >&2
exit 2
"""


def _loadImageForThisRun(loaderPath: str) -> str:
    """Load the loader's image under `<repository>:run-<uuid>` only; return that name."""

    runRef = f"{_LOCAL_REPOSITORY}:run-{uuid.uuid4().hex}"
    with tempfile.TemporaryDirectory(prefix="run-image-") as workDir:
        shimDir = os.path.join(workDir, "bin")
        os.mkdir(shimDir)
        shimPath = os.path.join(shimDir, "docker")
        with open(shimPath, "w") as shim:
            shim.write(_LOADER_SHIM)
        os.chmod(shimPath, 0o755)
        capturedTar = os.path.join(workDir, "captured.tar")
        env = dict(os.environ)
        env["PATH"] = f"{shimDir}{os.pathsep}{env.get('PATH', '')}"
        env["LUMESOF_CAPTURED_IMAGE_TAR"] = capturedTar
        result = subprocess.run(
            [loaderPath], check=False, capture_output=True, text=True, timeout=_IMAGE_TRANSFER_TIMEOUT_SECONDS, env=env
        )
        if result.returncode != 0 or not os.path.isfile(capturedTar):
            raise RuntimeError(f"image loader {loaderPath} failed exit={result.returncode} stderr={result.stderr.strip()}")
        retaggedTar = os.path.join(workDir, "run.tar")
        with tarfile.open(capturedTar) as sourceTar, tarfile.open(retaggedTar, "w") as destinationTar:
            for member in sourceTar.getmembers():
                fileObject = sourceTar.extractfile(member) if member.isfile() else None
                if member.name == "manifest.json" and fileObject is not None:
                    manifest = json.loads(fileObject.read())
                    if len(manifest) != 1:
                        raise RuntimeError(f"expected one image in {capturedTar}, found {len(manifest)}")
                    manifest[0]["RepoTags"] = [runRef]
                    data = json.dumps(manifest).encode("utf-8")
                    member.size = len(data)
                    destinationTar.addfile(member, io.BytesIO(data))
                    continue
                destinationTar.addfile(member, fileObject)
        runCommand(argv=["docker", "load", "--input", retaggedTar], timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS)
    return runRef


class OperatorImage:
    """The test operator image, pushed to a throwaway registry container
    so it is pulled by digest as in a cluster. `close` removes the registry."""

    def __init__(self) -> None:
        self.registryContainerId = ""
        self.image = ""
        # Every image tag this run created; `close` removes exactly these.
        self.createdRefs: list[str] = []

    def publish(self) -> str:
        runfiles = Runfiles.Create()
        loaderPath = ""
        for candidate in (
            f"_main/lumecode/lumesof/langgraph/v1/{_LOADER_RUNFILE}.sh",
            f"_main/lumecode/lumesof/langgraph/v1/{_LOADER_RUNFILE}/load.sh",
        ):
            resolved = runfiles.Rlocation(candidate) or ""
            if resolved and os.path.isfile(resolved):
                loaderPath = resolved
                break
        if not loaderPath:
            raise RuntimeError(f"runfile {_LOADER_RUNFILE} not found")
        runRef = _loadImageForThisRun(loaderPath)
        self.createdRefs.append(runRef)
        runCommand(
            argv=[_resolveRunfile(runfiles, _REGISTRY_LOADER_CANDIDATES)],
            timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS,
        )
        created = runCommand(
            argv=[
                "docker", "run", "--detach", "--pull=never",
                "--name", f"langgraph-registry-{uuid.uuid4().hex[:12]}",
                "--label", _REGISTRY_LABEL,
                *ciSlotLabelArgs(),
                "--publish", "127.0.0.1::5000",
                _REGISTRY_IMAGE,
            ]
        )
        self.registryContainerId = created.stdout.strip()
        mapped = runCommand(argv=["docker", "port", self.registryContainerId, "5000/tcp"]).stdout
        endpoint = f"127.0.0.1:{int(mapped.splitlines()[0].rpartition(':')[2])}"
        _waitForRegistryReady(endpoint)
        pushRef = f"{endpoint}/lumesof-langgraph-test-operator:{uuid.uuid4().hex}"
        runCommand(argv=["docker", "tag", runRef, pushRef])
        self.createdRefs.append(pushRef)
        runCommand(argv=["docker", "push", pushRef], timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS)
        digests = json.loads(
            runCommand(argv=["docker", "image", "inspect", "--format={{json .RepoDigests}}", pushRef]).stdout
        )
        repository = pushRef.rsplit(":", 1)[0]
        for digest in digests:
            if str(digest).startswith(f"{repository}@sha256:"):
                self.image = str(digest)
                return self.image
        raise RuntimeError(f"no digest for {pushRef} in {digests}")

    def close(self) -> None:
        # Only the image tags this run created; another slot's are its own.
        for ref in self.createdRefs:
            runCommand(argv=["docker", "image", "rm", ref], check=False)
        self.createdRefs = []
        if self.registryContainerId:
            runCommand(argv=["docker", "rm", "-f", self.registryContainerId], check=False)
            self.registryContainerId = ""


def buildDag(image: str, initArgs: dict[str, str], *, sink: bool = False) -> dag_pb2.Dag:
    """The sync DAG of the operator, which declares the `threads` KV store.
    With `sink`, the operator also has the `stream` port, linked REGULAR to a
    sink operator from the same image, which declares a `threads` store of its
    own."""

    def payload(messageType: Any) -> opnet_types_pb2.OpNetPayloadType:
        return opnet_types_pb2.OpNetPayloadType(
            serialization_format=opnet_types_pb2.OpNetPayloadType.PROTO,
            type_url=messageType.DESCRIPTOR.full_name,
        )

    dag = dag_pb2.Dag()
    dag.name = "langgraph-dag"
    dag.graph_type = dag_pb2.GraphType.SYNC
    node = dag.operators.add()
    node.name = OPERATOR_NAME
    node.image_url = image
    node.kv_stores.append(THREADS_KV)
    node.init_args.update(initArgs)
    ports = [
        ("request", dag_pb2.Port.INGRESS, envelope.LangGraphRequest),
        ("reply", dag_pb2.Port.EGRESS, envelope.LangGraphReply),
    ]
    if sink:
        ports.append(("stream", dag_pb2.Port.EGRESS, envelope.LangGraphStreamRecord))
    for name, direction, messageType in ports:
        port = node.ports.add()
        port.name = name
        port.direction = direction
        port.payload_type.CopyFrom(payload(messageType))
    if sink:
        sinkNode = dag.operators.add()
        sinkNode.name = SINK_NAME
        sinkNode.image_url = image
        sinkNode.init_args.update({"role": "sink"})
        sinkNode.kv_stores.append(THREADS_KV)
        sinkPort = sinkNode.ports.add()
        sinkPort.name = SINK_PORT
        sinkPort.direction = dag_pb2.Port.INGRESS
        sinkPort.payload_type.CopyFrom(payload(envelope.LangGraphStreamRecord))
        linkStream = dag.links.add()
        linkStream.name = "link-stream"
        linkStream.link_type = dag_pb2.Link.REGULAR
        linkStream.egress_endpoints.add(port={"operator": OPERATOR_NAME, "port": "stream"})
        linkStream.ingress_operator = SINK_NAME
        linkStream.ingress_port = SINK_PORT
        linkStream.payload_type.CopyFrom(payload(envelope.LangGraphStreamRecord))
    linkInput = dag.links.add()
    linkInput.name = "link-request"
    linkInput.link_type = dag_pb2.Link.SYNC_INJECTOR
    linkInput.ingress_operator = OPERATOR_NAME
    linkInput.ingress_port = "request"
    linkInput.payload_type.CopyFrom(payload(envelope.LangGraphRequest))
    linkOutput = dag.links.add()
    linkOutput.name = "link-reply"
    linkOutput.link_type = dag_pb2.Link.SYNC_RETRIEVER
    linkOutput.egress_endpoints.add(port={"operator": OPERATOR_NAME, "port": "reply"})
    linkOutput.payload_type.CopyFrom(payload(envelope.LangGraphReply))
    dag.dag_ingress.operator = OPERATOR_NAME
    dag.dag_ingress.port = "request"
    dag.dag_egress.operator = OPERATOR_NAME
    dag.dag_egress.port = "reply"
    return dag
