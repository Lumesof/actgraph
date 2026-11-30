"""A throwaway OCI registry container for Docker-backed tests.

Tests push their operator images here so that operators are pulled by digest,
as in a cluster. The registry image is pinned in Bazel
(`@test_registry_image`, `registry:2` from mirror.gcr.io) and loaded from this
package's `:test_registry_load` runfile under the fixed local tag
`lumesof-test-registry:2`. Containers run with `--pull=never`, so a test never
reaches Docker Hub: a missing image fails at once instead of waiting on an
anonymous pull.

A test target using this module lists
`//lumecode/actgraph/runtime/v1/test_utils:test_registry_load` in its `data`.
"""

from __future__ import annotations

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
from dataclasses import dataclass, field
from typing import Sequence
from urllib import error as urllib_error
from urllib import request as urllib_request

from python.runfiles import Runfiles

from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import ciSlotLabelArgs

logger = logging.getLogger(__name__)

TEST_REGISTRY_IMAGE = "lumesof-test-registry:2"
REGISTRY_READY_TIMEOUT_SECONDS = 120.0
_REGISTRY_PROBE_TIMEOUT_SECONDS = 5.0
_REGISTRY_PROBE_INTERVAL_SECONDS = 1.0
_COMMAND_TIMEOUT_SECONDS = 240.0
# An image load or push moves hundreds of MiB through the Docker daemon; a loaded
# CI host takes minutes (CLAUDE.md: image transfers get 600 s).
_IMAGE_TRANSFER_TIMEOUT_SECONDS = 600.0
_REGISTRY_LOADER_RUNFILE = "test_registry_load"
TEST_BUSYBOX_IMAGE = "lumesof-test-busybox:1.36"
_BUSYBOX_LOADER_RUNFILE = "test_busybox_load"


@dataclass(frozen=True)
class RegistryContainer:
    containerId: str
    endpoint: str


def _runCommand(
    *, argv: Sequence[str], timeoutSeconds: float = _COMMAND_TIMEOUT_SECONDS, check: bool = True
) -> subprocess.CompletedProcess:
    result = subprocess.run(list(argv), check=False, capture_output=True, text=True, timeout=timeoutSeconds)
    if check and result.returncode != 0:
        raise RuntimeError(
            f"Command failed exit={result.returncode} argv={list(argv)} "
            f"stdout={result.stdout.strip()} stderr={result.stderr.strip()}"
        )
    return result


def _resolveLoaderPath(runfileName: str) -> str:
    runfiles = Runfiles.Create()
    checked: list[str] = []
    for prefix in ("_main/", ""):
        for suffix in (".sh", "/load.sh"):
            candidate = f"{prefix}lumecode/actgraph/runtime/v1/test_utils/{runfileName}{suffix}"
            resolved = (runfiles.Rlocation(candidate) if runfiles is not None else "") or ""
            if resolved:
                checked.append(resolved)
                if os.path.isfile(resolved):
                    return resolved
    raise RuntimeError(
        f"runfile {runfileName} not found; add "
        f"//lumecode/actgraph/runtime/v1/test_utils:{runfileName} to the test's data "
        f"(checked={checked})"
    )


def _runLoader(runfileName: str, image: str) -> None:
    loaderPath = _resolveLoaderPath(runfileName)
    logger.info(f"test images: loading {image} via {loaderPath}")
    _runCommand(argv=[loaderPath], timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS)


def loadTestRegistryImage() -> None:
    """Load the pinned registry image into the daemon as `TEST_REGISTRY_IMAGE`."""
    _runLoader(_REGISTRY_LOADER_RUNFILE, TEST_REGISTRY_IMAGE)


def loadTestBusyboxImage() -> None:
    """Load the pinned busybox image into the daemon as `TEST_BUSYBOX_IMAGE`.

    Needs `//lumecode/actgraph/runtime/v1/test_utils:test_busybox_load` in the
    test's `data`.
    """
    _runLoader(_BUSYBOX_LOADER_RUNFILE, TEST_BUSYBOX_IMAGE)


def runTestRegistryContainer(
    *,
    labels: Sequence[str],
    name: str | None = None,
    removeOnExit: bool = False,
) -> str:
    """`docker run` the registry with a Docker-assigned loopback port. Returns the container id."""
    argv = ["docker", "run", "--detach", "--pull=never"]
    if removeOnExit:
        argv.append("--rm")
    if name:
        argv.extend(["--name", name])
    for label in labels:
        argv.extend(["--label", label])
    # The CI slot's label, so the slot's cleanup reclaims a registry this run
    # never got to remove (AGENTS.md, "Docker in tests").
    argv.extend(ciSlotLabelArgs())
    argv.extend(["--publish", "127.0.0.1::5000", TEST_REGISTRY_IMAGE])
    containerId = _runCommand(argv=argv).stdout.strip()
    if not containerId:
        raise RuntimeError("docker run did not return registry container id")
    return containerId


def resolveTestRegistryEndpoint(containerId: str) -> str:
    """`127.0.0.1:<port>` the registry's port 5000 is published on."""
    if not containerId:
        raise RuntimeError("registry container id is not set")
    result = _runCommand(argv=["docker", "port", containerId, "5000/tcp"])
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f"docker port returned no mapping for registry container={containerId}")
    _, _, port = lines[0].rpartition(":")
    if not port:
        raise RuntimeError(f"Unable to parse registry mapped port from '{lines[0]}'")
    return f"127.0.0.1:{int(port)}"


def waitForTestRegistryReady(
    endpoint: str, *, timeoutSeconds: float = REGISTRY_READY_TIMEOUT_SECONDS
) -> None:
    """Wait until `http://<endpoint>/v2/` answers 2xx, or raise after `timeoutSeconds`."""
    healthUrl = f"http://{endpoint}/v2/"
    deadline = time.monotonic() + timeoutSeconds
    # Never set: waiting on it is an interruptible pause between probes, not a
    # spin. A refused connection returns at once, so the pause is what paces it.
    pause = threading.Event()
    lastError: Exception | None = None
    attempts = 0
    while True:
        attempts += 1
        try:
            with urllib_request.urlopen(healthUrl, timeout=_REGISTRY_PROBE_TIMEOUT_SECONDS) as response:
                if 200 <= response.status < 300:
                    logger.info(f"test registry: ready at {healthUrl} attempts={attempts}")
                    return
                lastError = RuntimeError(f"status={response.status}")
        except (urllib_error.URLError, TimeoutError, OSError) as exc:
            lastError = exc
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        pause.wait(min(_REGISTRY_PROBE_INTERVAL_SECONDS, remaining))
    raise RuntimeError(
        f"Registry did not become ready at {healthUrl} within {timeoutSeconds:.0f}s "
        f"attempts={attempts}"
    ) from lastError


def removeTestRegistry(containerId: str) -> None:
    """Best-effort `docker rm -f` of a registry container (id or name)."""
    if containerId:
        _runCommand(argv=["docker", "rm", "-f", containerId], check=False)


def startTestRegistry(
    *,
    labels: Sequence[str],
    name: str | None = None,
    removeOnExit: bool = False,
) -> RegistryContainer:
    """Load the pinned image, run a registry, and wait until it serves `/v2/`.

    A container that started but never became ready is removed before the error
    propagates, so a failed start leaves nothing for the caller to clean up.
    """
    loadTestRegistryImage()
    containerId = runTestRegistryContainer(
        labels=labels, name=name, removeOnExit=removeOnExit
    )
    try:
        endpoint = resolveTestRegistryEndpoint(containerId)
        waitForTestRegistryReady(endpoint)
    except BaseException:
        removeTestRegistry(containerId)
        raise
    logger.info(f"test registry: container={containerId} endpoint={endpoint}")
    return RegistryContainer(containerId=containerId, endpoint=endpoint)


# --- Per-run operator images -------------------------------------------------
#
# A CI machine runs four job slots against one Docker daemon. An `oci_load`
# runfile loads its image under the fixed tag its BUILD rule names
# (`localhost/<name>:latest`), so two slots loading the same image share one
# tag: one slot's load moves it, and one slot's cleanup removes it, while the
# other is between its load and its `docker tag` ("No such image", CI run
# 45908378398). These helpers never create the fixed tag. They run the loader
# with a `docker` shim first on PATH that captures the tarball the loader
# streams instead of loading it, rewrite the tarball's `RepoTags` to a name
# unique to this run, and `docker load` that. No other run can name, move or
# remove an image tag it did not create, so the collision cannot happen.

_LOADER_SHIM = """#!/bin/sh
# Stands in for `docker` while an oci_load runfile runs: `load --input FILE`
# copies the image tarball to $LUMESOF_CAPTURED_IMAGE_TAR instead of loading it.
if [ "$1" = "load" ] && [ "$2" = "--input" ]; then
  exec cat "$3" > "$LUMESOF_CAPTURED_IMAGE_TAR"
fi
echo "unexpected docker invocation in an image loader: $*" >&2
exit 2
"""


@dataclass
class RunImages:
    """The images one run pushed to its registry, and every image tag it created."""

    #: The pushed image's `<registry>/<repository>@sha256:...` by its loader's fixed local name.
    digestRefByLocalImage: dict[str, str] = field(default_factory=dict)
    #: Every tag this run created (the per-run local tags and the push tags);
    #: `removeRunImages` removes exactly these.
    createdRefs: list[str] = field(default_factory=list)


def pushImagesForThisRun(*, endpoint: str, images: Sequence[tuple[str, str]], runImages: RunImages) -> None:
    """Load each `(loaderPath, localImage)` under a per-run name and push it to `endpoint`.

    `localImage` is the loader's fixed name (`localhost/<name>:latest`); it only
    names the repository and is never created. Each image is recorded in
    `runImages` as it is created, so a failure part way still lets the caller
    remove what this run made.
    """

    pushTag = f"run-{uuid.uuid4().hex}"
    for loaderPath, localImage in images:
        repositoryName = localImage.rsplit(":", 1)[0]
        runRef = loadImageForThisRun(loaderPath=loaderPath, repository=repositoryName)
        runImages.createdRefs.append(runRef)
        repository = f"{endpoint}/{repositoryName.removeprefix('localhost/')}"
        pushRef = f"{repository}:{pushTag}"
        _runCommand(argv=["docker", "tag", runRef, pushRef])
        runImages.createdRefs.append(pushRef)
        _runCommand(argv=["docker", "push", pushRef], timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS)
        digests = json.loads(
            _runCommand(argv=["docker", "image", "inspect", "--format={{json .RepoDigests}}", pushRef]).stdout
        )
        matching = [str(digest) for digest in digests if str(digest).startswith(f"{repository}@sha256:")]
        if not matching:
            raise RuntimeError(f"no digest for {pushRef} in {digests}")
        runImages.digestRefByLocalImage[localImage] = matching[0]


def resolveImageLoader(packageRunfilesPath: str, loaderName: str) -> str:
    """The path of an `oci_load` runfile, `<package>/<loaderName>.sh` or `<loaderName>/load.sh`."""

    runfiles = Runfiles.Create()
    checked: list[str] = []
    for prefix in ("_main/", ""):
        for suffix in (".sh", "/load.sh"):
            candidate = f"{prefix}{packageRunfilesPath}/{loaderName}{suffix}"
            resolved = (runfiles.Rlocation(candidate) if runfiles is not None else "") or ""
            if resolved:
                checked.append(resolved)
                if os.path.isfile(resolved):
                    return resolved
    raise RuntimeError(f"runfile {loaderName} not found (checked={checked})")


def loadImageForThisRun(*, loaderPath: str, repository: str) -> str:
    """Load an `oci_load` runfile's image under `<repository>:run-<uuid>` only; return that name.

    `repository` is the image's name without a tag (for example
    `localhost/lumeflow-langgraph-smoke-entrypoint`). The fixed tag the loader
    would apply is never created. Remove the image with `removeRunImages`.
    """

    runRef = f"{repository}:run-{uuid.uuid4().hex}"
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
            raise RuntimeError(
                f"image loader {loaderPath} failed exit={result.returncode} "
                f"stdout={result.stdout.strip()} stderr={result.stderr.strip()}"
            )
        retaggedTar = os.path.join(workDir, "run.tar")
        _retagImageTarball(source=capturedTar, destination=retaggedTar, repoTag=runRef)
        _runCommand(argv=["docker", "load", "--input", retaggedTar], timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS)
    return runRef


def _retagImageTarball(*, source: str, destination: str, repoTag: str) -> None:
    """Copy a `docker load` tarball with its one image's `RepoTags` set to `[repoTag]`."""

    with tarfile.open(source) as sourceTar, tarfile.open(destination, "w") as destinationTar:
        for member in sourceTar.getmembers():
            fileObject = sourceTar.extractfile(member) if member.isfile() else None
            if member.name == "manifest.json" and fileObject is not None:
                manifest = json.loads(fileObject.read())
                if len(manifest) != 1:
                    raise RuntimeError(f"expected one image in {source}, found {len(manifest)}")
                manifest[0]["RepoTags"] = [repoTag]
                data = json.dumps(manifest).encode("utf-8")
                member.size = len(data)
                destinationTar.addfile(member, io.BytesIO(data))
                continue
            destinationTar.addfile(member, fileObject)


def removeRunImages(runRefs: Sequence[str]) -> None:
    """Remove the per-run tags this run created, and nothing else."""

    for runRef in runRefs:
        result = _runCommand(argv=["docker", "image", "rm", runRef], check=False)
        if result.returncode != 0:
            logger.warning(f"could not remove run image {runRef}: {result.stderr.strip()}")
