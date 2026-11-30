from __future__ import annotations

import datetime
import json
import logging
import os
import re
import subprocess
import time
import unittest
import uuid
from typing import Sequence

from google.protobuf import any_pb2

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import SmokeCase
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildDeterministicCases
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildExpectedResultForCase
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildSyncDag
from lumecode.crdb.schemas.flow.inmemory_db import InmemoryDevClusterFlowDb
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import BasePublisher
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import StandaloneGraphTestDriver
from lumecode.actgraph.runtime.v1.test_utils.standalone_graph_test_driver import SyncGeneratorAndVerifier
from lumecode.actgraph.runtime.v1.test_utils.test_registry import loadImageForThisRun
from lumecode.actgraph.runtime.v1.test_utils.test_registry import removeRunImages
from lumecode.actgraph.runtime.v1.test_utils.test_registry import resolveTestRegistryEndpoint
from lumecode.actgraph.runtime.v1.test_utils.test_registry import startTestRegistry
from lumecode.actgraph.runtime.v1.test_utils.test_registry import waitForTestRegistryReady
from python.runfiles import Runfiles

_TEST_CI: InmemoryDevClusterFlowDb | None = None

# Each loader's image repository. The test loads every image under a tag unique
# to the run (`loadImageForThisRun`), never the loader's fixed `:latest`, which
# the CI slots sharing one Docker daemon would move and remove under each other.
_IMAGE_REPOSITORY_BY_LOADER = {
    "entrypoint_operator_test_load": "localhost/lumeflow-scatter-gather-smoke-entrypoint",
    "lcm_calculator_operator_test_load": "localhost/lumeflow-scatter-gather-smoke-lcm",
    "gcd_calculator_operator_test_load": "localhost/lumeflow-scatter-gather-smoke-gcd",
    "product_calculator_operator_test_load": "localhost/lumeflow-scatter-gather-smoke-product",
}
# An image load or push moves hundreds of MiB through the Docker daemon; a loaded
# CI host takes minutes (CLAUDE.md: image transfers get 600 s).
_IMAGE_TRANSFER_TIMEOUT_SECONDS = 600.0

# `docker inspect --format={{.Created}}` emits RFC 3339 with nanosecond
# precision, which `datetime.fromisoformat` rejects; sub-second precision is
# irrelevant at a staleness threshold measured in minutes, so drop it.
_DOCKER_TIMESTAMP_PATTERN = re.compile(
    r"^(?P<stamp>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?(?P<offset>Z|[+-]\d{2}:\d{2})$"
)


class _NoopPublisher(BasePublisher):
    async def publish(self) -> None:
        return


class _ScatterGatherSyncGeneratorAndVerifier(SyncGeneratorAndVerifier):
    def __init__(self, *, cases: list[SmokeCase]) -> None:
        self._cases = list(cases)
        self._nextRequestIndex = 0
        self._nextVerifyIndex = 0
        self._failureReason = ""
        self._submitMonotonicByIndex: dict[int, float] = {}

    async def generate(self) -> any_pb2.Any | None:
        if self._nextRequestIndex >= len(self._cases):
            return None
        requestIndex = self._nextRequestIndex
        case = self._cases[requestIndex]
        submitUnixSeconds = time.time()
        submitMonotonicSeconds = time.monotonic()
        self._submitMonotonicByIndex[requestIndex] = submitMonotonicSeconds
        logging.info(
            (
                f"sync request submit index={requestIndex} m={case.m} n={case.n} "
                f"submit_unix_s={submitUnixSeconds:.6f}"
            )
        )
        payload = any_pb2.Any()
        payload.Pack(scatter_gather_smoketest_pb2.NumberPair(m=case.m, n=case.n))
        self._nextRequestIndex += 1
        return payload

    async def verify(self, message: any_pb2.Any) -> bool:
        response = scatter_gather_smoketest_pb2.ProductResult()
        if not message.Unpack(response):
            self._failureReason = f"Unable to unpack ProductResult from response type_url={message.type_url}"
            return False
        if self._nextVerifyIndex >= len(self._cases):
            self._failureReason = f"Received extra response at index={self._nextVerifyIndex}"
            return False

        case = self._cases[self._nextVerifyIndex]
        expected = buildExpectedResultForCase(case=case)
        if response != expected:
            self._failureReason = (
                f"Case index={self._nextVerifyIndex} mismatch case=({case.m},{case.n}) "
                f"expected={expected} actual={response}"
            )
            return False
        receiveUnixSeconds = time.time()
        receiveMonotonicSeconds = time.monotonic()
        submitMonotonicSeconds = self._submitMonotonicByIndex.get(self._nextVerifyIndex)
        endToEndMs: str = "unknown"
        if submitMonotonicSeconds is not None:
            endToEndMs = f"{(receiveMonotonicSeconds - submitMonotonicSeconds) * 1000.0:.3f}"
        logging.info(
            (
                f"sync response receive index={self._nextVerifyIndex} m={case.m} n={case.n} "
                f"receive_unix_s={receiveUnixSeconds:.6f} end_to_end_ms={endToEndMs}"
            )
        )
        self._nextVerifyIndex += 1
        return True

    @property
    def verifiedCount(self) -> int:
        return self._nextVerifyIndex

    @property
    def failureReason(self) -> str:
        return self._failureReason


def setUpModule() -> None:
    global _TEST_CI
    logging.basicConfig(level=logging.INFO)
    _TEST_CI = InmemoryDevClusterFlowDb()


def tearDownModule() -> None:
    global _TEST_CI
    try:
        if _TEST_CI is not None:
            _TEST_CI.tearDown()
    finally:
        _TEST_CI = None


class ScatterGatherStandaloneDriverTests(unittest.IsolatedAsyncioTestCase):
    testCi: InmemoryDevClusterFlowDb
    _imagesLoaded = False
    # This run's image tags by loader, and every tag it created (removed at teardown).
    _runRefByLoader: dict[str, str] = {}
    _createdRefs: list[str] = []

    _registryManagedLabel = "lumesof.scatter_gather_standalone_test_registry=true"
    # A labelled container is only reaped as a leftover once it is older than
    # this. The label alone cannot tell "abandoned by a run that died before
    # teardown" from "in use, right now, by a second job on this machine": CI
    # runs on self-hosted runners that share one Docker daemon, so two jobs --
    # a branch's own CI and the merge-queue mirror of it, say -- overlap
    # routinely. Age can tell them apart, so the threshold has to sit above any
    # lifetime a healthy run can reach. This test takes 165-240s in CI, and
    # Bazel kills the target at its `long` timeout of 900s, so no live run can
    # hold a registry past 15 minutes. 30 minutes is double that hard ceiling,
    # which still reaps a genuine leftover on the next run of the day while
    # never touching a slow-but-healthy neighbour.
    _registryStaleAfterSeconds = 1800.0
    _registryContainerId = ""
    _registryContainerName = ""
    _registryEndpoint = ""

    _entrypointImage = ""
    _lcmImage = ""
    _gcdImage = ""
    _productImage = ""

    @classmethod
    def setUpClass(cls) -> None:
        if _TEST_CI is None:
            raise RuntimeError("In-memory Flow DB is not initialized")
        cls.testCi = _TEST_CI
        try:
            cls._loadOperatorImages()
            cls._prepareRegistryBackedImages()
        except Exception:
            cls._cleanupLocalRegistry(bestEffort=True)
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        cls._cleanupLocalRegistry(bestEffort=True)

    @classmethod
    def _loadOperatorImages(cls) -> None:
        if cls._imagesLoaded:
            return
        runfiles = Runfiles.Create()
        if runfiles is None:
            raise RuntimeError("Unable to create Bazel runfiles resolver")
        cls._runRefByLoader = {}
        for runfileName in _IMAGE_REPOSITORY_BY_LOADER:
            cls._runOciLoader(runfiles=runfiles, runfileName=runfileName)
        cls._imagesLoaded = True

    @classmethod
    def _runOciLoader(cls, *, runfiles: Runfiles, runfileName: str) -> None:
        loaderPath = cls._resolveRunfilePath(
            runfiles=runfiles,
            candidateRunfilesPaths=(
                f"_main/lumecode/test_apps/scatter_gather_smoketest/{runfileName}.sh",
                f"_main/lumecode/test_apps/scatter_gather_smoketest/{runfileName}/load.sh",
                f"lumecode/test_apps/scatter_gather_smoketest/{runfileName}.sh",
                f"lumecode/test_apps/scatter_gather_smoketest/{runfileName}/load.sh",
            ),
        )
        runRef = loadImageForThisRun(loaderPath=loaderPath, repository=_IMAGE_REPOSITORY_BY_LOADER[runfileName])
        cls._createdRefs.append(runRef)
        cls._runRefByLoader[runfileName] = runRef

    @classmethod
    def _prepareRegistryBackedImages(cls) -> None:
        if not cls._registryEndpoint:
            cls._startLocalRegistry()
            cls._registryEndpoint = cls._resolveRegistryEndpoint()
        # Re-checked on every entry, not just when the registry is first
        # started: one cheap HTTP GET turns "the registry is not there" into a
        # named failure here, instead of a bare `connection refused` from
        # whichever `docker push` happens to run first.
        cls._waitForRegistryReady(endpoint=cls._registryEndpoint)

        imageTag = uuid.uuid4().hex
        entrypointPushRef = f"{cls._registryEndpoint}/lumeflow-scatter-gather-smoke-entrypoint:{imageTag}"
        lcmPushRef = f"{cls._registryEndpoint}/lumeflow-scatter-gather-smoke-lcm:{imageTag}"
        gcdPushRef = f"{cls._registryEndpoint}/lumeflow-scatter-gather-smoke-gcd:{imageTag}"
        productPushRef = f"{cls._registryEndpoint}/lumeflow-scatter-gather-smoke-product:{imageTag}"

        for loaderName, pushRef in (
            ("entrypoint_operator_test_load", entrypointPushRef),
            ("lcm_calculator_operator_test_load", lcmPushRef),
            ("gcd_calculator_operator_test_load", gcdPushRef),
            ("product_calculator_operator_test_load", productPushRef),
        ):
            cls._runCommand(argv=["docker", "tag", cls._runRefByLoader[loaderName], pushRef])
            cls._createdRefs.append(pushRef)

        cls._pushImage(pushRef=entrypointPushRef)
        cls._pushImage(pushRef=lcmPushRef)
        cls._pushImage(pushRef=gcdPushRef)
        cls._pushImage(pushRef=productPushRef)

        cls._entrypointImage = cls._resolveRepoDigest(imageRef=entrypointPushRef)
        cls._lcmImage = cls._resolveRepoDigest(imageRef=lcmPushRef)
        cls._gcdImage = cls._resolveRepoDigest(imageRef=gcdPushRef)
        cls._productImage = cls._resolveRepoDigest(imageRef=productPushRef)

    @classmethod
    def _pushImage(cls, *, pushRef: str) -> None:
        """`docker push`, with the registry's own state in the failure message.

        A raw push failure reads `dial tcp 127.0.0.1:PORT: connect: connection
        refused` and says nothing about what was supposed to be listening
        there. Naming this run's registry container, and reporting whether it
        still exists on the daemon, is the difference between a mystery and a
        diagnosis.
        """
        try:
            cls._runCommand(argv=["docker", "push", pushRef], timeoutSeconds=_IMAGE_TRANSFER_TIMEOUT_SECONDS)
        except RuntimeError as exc:
            raise RuntimeError(
                f"Failed to push {pushRef} to this run's throwaway registry at "
                f"{cls._registryEndpoint} (container name={cls._registryContainerName} "
                f"id={cls._registryContainerId}); registry container state now: "
                f"{cls._describeRegistryContainer()}. If the push was refused and the "
                f"container is gone, something removed it mid-run -- most likely another "
                f"job on this shared Docker daemon."
            ) from exc

    @classmethod
    def _describeRegistryContainer(cls) -> str:
        if not cls._registryContainerId:
            return "no container id recorded"
        inspected = cls._runCommand(
            argv=[
                "docker",
                "inspect",
                "--format={{.State.Status}} exit_code={{.State.ExitCode}}",
                cls._registryContainerId,
            ],
            check=False,
        )
        if inspected.returncode != 0:
            return "no longer present on this daemon"
        return inspected.stdout.strip() or "unknown"

    @classmethod
    def _resolveRepoDigest(cls, *, imageRef: str) -> str:
        """The digest reference for *this* run's registry, not `RepoDigests[0]`.

        `RepoDigests` accumulates one entry per repository the image content was
        ever pushed to, and it is ordered by when each was first pushed. This
        test starts a throwaway registry on an ephemeral port every run, so on a
        machine that has run it before -- with unchanged operator images, so
        unchanged content -- index 0 names the *first* registry it was ever
        pushed to, whose port died with that run. Every operator pull then fails
        with `connection refused` against a port nothing is listening on, and the
        job waits out the full readiness deadline. Selecting by repository is
        what makes a second consecutive run behave like the first.
        """
        result = cls._runCommand(
            argv=[
                "docker",
                "image",
                "inspect",
                "--format={{json .RepoDigests}}",
                imageRef,
            ]
        )
        repoDigests = json.loads(result.stdout.strip() or "[]")
        repository = imageRef.rsplit(":", 1)[0]
        for candidate in repoDigests:
            if str(candidate).startswith(f"{repository}@sha256:"):
                return str(candidate)
        raise RuntimeError(
            f"Unable to resolve canonical digest for image={imageRef} in this "
            f"run's registry; repo_digests={repoDigests}"
        )

    @classmethod
    def _startLocalRegistry(cls) -> None:
        cls._cleanupStaleTestRegistries()
        registryRunId = uuid.uuid4().hex
        cls._registryContainerName = f"scatter-gather-smoke-registry-{registryRunId[:12]}"
        # Deliberately no `--rm`: a registry that dies takes its own evidence
        # with it, leaving a `connection refused` with nothing to inspect, and
        # the staleness sweep above has nothing left to find. `tearDownClass`
        # removes the container by name and id, so a run that completes still
        # leaves nothing behind.
        registry = startTestRegistry(
            labels=[cls._registryManagedLabel],
            name=cls._registryContainerName,
            removeOnExit=False,
        )
        cls._registryContainerId = registry.containerId

    @classmethod
    def _resolveRegistryEndpoint(cls) -> str:
        return resolveTestRegistryEndpoint(cls._registryContainerId)

    @staticmethod
    def _waitForRegistryReady(*, endpoint: str) -> None:
        waitForTestRegistryReady(endpoint)

    @classmethod
    def _cleanupStaleTestRegistries(cls) -> None:
        """Reap leftover registries, and only ones old enough to be leftovers.

        Removing every container carrying the managed label also removes the
        live registry of a concurrent run of this test on the same daemon,
        whose next `docker push` then fails `connection refused` -- or whose
        operators later fail `ErrImagePull` against a port nothing is listening
        on. Age separates the two cases: see `_registryStaleAfterSeconds`. A
        container whose creation time cannot be read is kept, because the cost
        of keeping a leftover is one stopped container and the cost of removing
        a live one is somebody else's broken run.
        """
        listed = cls._runCommand(
            argv=["docker", "ps", "-aq", "--filter", f"label={cls._registryManagedLabel}"],
            check=False,
        )
        candidateIds = [line.strip() for line in listed.stdout.splitlines() if line.strip()]
        nowEpochSeconds = time.time()
        for containerId in candidateIds:
            ageSeconds = cls._registryContainerAgeSeconds(
                containerId=containerId,
                nowEpochSeconds=nowEpochSeconds,
            )
            if ageSeconds is None:
                logging.info(
                    f"stale registry sweep: keeping container={containerId}; its creation "
                    f"time could not be read, so it cannot be shown to be a leftover"
                )
                continue
            if ageSeconds < cls._registryStaleAfterSeconds:
                logging.info(
                    f"stale registry sweep: keeping container={containerId} "
                    f"age_s={ageSeconds:.1f} below threshold_s={cls._registryStaleAfterSeconds:.1f}; "
                    f"it may belong to a concurrent run on this daemon"
                )
                continue
            logging.info(
                f"stale registry sweep: removing container={containerId} "
                f"age_s={ageSeconds:.1f} at_or_above threshold_s={cls._registryStaleAfterSeconds:.1f}"
            )
            cls._runCommand(argv=["docker", "rm", "-f", containerId], check=False)

    @classmethod
    def _registryContainerAgeSeconds(
        cls,
        *,
        containerId: str,
        nowEpochSeconds: float,
    ) -> float | None:
        inspected = cls._runCommand(
            argv=["docker", "inspect", "--format={{.Created}}", containerId],
            check=False,
        )
        if inspected.returncode != 0:
            return None
        createdEpochSeconds = cls._parseDockerTimestampEpochSeconds(
            timestamp=inspected.stdout.strip()
        )
        if createdEpochSeconds is None:
            return None
        return nowEpochSeconds - createdEpochSeconds

    @staticmethod
    def _parseDockerTimestampEpochSeconds(*, timestamp: str) -> float | None:
        match = _DOCKER_TIMESTAMP_PATTERN.match(timestamp.strip())
        if match is None:
            return None
        offset = match.group("offset")
        normalized = f"{match.group('stamp')}{'+00:00' if offset == 'Z' else offset}"
        try:
            return datetime.datetime.fromisoformat(normalized).timestamp()
        except ValueError:
            return None

    @classmethod
    def _cleanupLocalRegistry(cls, *, bestEffort: bool) -> None:
        # Only the image tags this run created; another slot's are its own.
        removeRunImages(cls._createdRefs)
        cls._createdRefs = []
        cls._imagesLoaded = False
        targets: list[str] = []
        if cls._registryContainerId:
            targets.append(cls._registryContainerId)
        if cls._registryContainerName:
            targets.append(cls._registryContainerName)
        for target in targets:
            try:
                cls._runCommand(argv=["docker", "rm", "-f", target], check=False)
            except Exception:
                if not bestEffort:
                    raise
        cls._registryContainerId = ""
        cls._registryContainerName = ""
        cls._registryEndpoint = ""

    @staticmethod
    def _runCommand(
        *,
        argv: Sequence[str],
        timeoutSeconds: float = 120.0,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            list(argv),
            check=False,
            capture_output=True,
            text=True,
            timeout=timeoutSeconds,
        )
        if check and result.returncode != 0:
            raise RuntimeError(
                f"Command failed exit={result.returncode} argv={list(argv)} "
                f"stdout={result.stdout.strip()} stderr={result.stderr.strip()}"
            )
        return result

    @staticmethod
    def _resolveRunfilePath(*, runfiles: Runfiles, candidateRunfilesPaths: Sequence[str]) -> str:
        candidates: list[str] = []
        for runfilePath in candidateRunfilesPaths:
            resolved = runfiles.Rlocation(runfilePath) or ""
            if resolved:
                candidates.append(resolved)
            candidates.append(runfilePath)
        for candidate in candidates:
            if os.path.isfile(candidate):
                return candidate
        raise RuntimeError(f"runfile path not found: checked={candidates}")

    async def _async_runSyncCase(self, *, mergeEnabled: bool) -> None:
        cases = buildDeterministicCases(caseCount=100)
        generatorAndVerifier = _ScatterGatherSyncGeneratorAndVerifier(cases=cases)
        mergeFlagValue = "true" if mergeEnabled else "false"
        driver = StandaloneGraphTestDriver(
            clusterAsyncPgConnFactory=self.__class__.testCi.async_getAsyncPgConn,
            clusterDialectUrl=self.__class__.testCi.getSqlAlchemyDialectUrl(),
            graphObject=buildSyncDag(
                entrypointImage=self.__class__._entrypointImage,
                lcmImage=self.__class__._lcmImage,
                gcdImage=self.__class__._gcdImage,
                productImage=self.__class__._productImage,
            ),
            publisher=_NoopPublisher(),
            generatorAndVerifier=generatorAndVerifier,
            testClassName=self.__class__.__name__,
            appId=f"scatter-gather-smoke-{uuid.uuid4().hex}",
            enableCreateLoop=True,
            substrateArgs=(
                f"--braft_opnet_substrate_enable_enqueue_then_dequeue_merge={mergeFlagValue}",
                f"--braft_opnet_substrate_enable_scatter_then_dequeue_merge={mergeFlagValue}",
                f"--braft_opnet_substrate_enable_enqueue_try_gather_merge={mergeFlagValue}",
                "--braft_opnet_substrate_dequeue_long_poll_timeout_millis=5000",
                "--braft_opnet_substrate_fail_on_merge_miss=true",
                "--braft_opnet_substrate_enable_wake_diagnostics=false",
                "--braft_opnet_substrate_enable_wake_diag_snapshot_reads=false",
            ),
        )

        await driver.async_run()

        self.assertEqual(generatorAndVerifier.failureReason, "")
        self.assertEqual(generatorAndVerifier.verifiedCount, len(cases))

    async def test_syncStandaloneDriverComputesExpectedProducts_mergeDisabled(self) -> None:
        await self._async_runSyncCase(mergeEnabled=False)

    async def test_syncStandaloneDriverComputesExpectedProducts_mergeEnabled(self) -> None:
        await self._async_runSyncCase(mergeEnabled=True)


class ScatterGatherStaleRegistryReapTests(unittest.TestCase):
    """The stale-registry sweep, exercised against two real containers.

    CI runs on self-hosted runners that share a Docker daemon, so two
    overlapping runs of `ScatterGatherStandaloneDriverTests` both carry the same
    managed label: the sweep has to reap a leftover without touching a live
    neighbour. Both cases run through the real classmethods against real
    containers -- reimplementing the sweep here would prove nothing about it.
    """

    def setUp(self) -> None:
        driverTests = ScatterGatherStandaloneDriverTests
        self._savedLabel = driverTests._registryManagedLabel
        self._savedStaleAfterSeconds = driverTests._registryStaleAfterSeconds
        self._savedContainerId = driverTests._registryContainerId
        self._savedContainerName = driverTests._registryContainerName
        # A label unique to this process, for the same reason the fix exists: a
        # concurrent run of this file must neither see these probe containers
        # nor have its own reaped by them.
        self._probeLabel = f"lumesof.scatter_gather_stale_registry_probe_{uuid.uuid4().hex}=true"
        driverTests._registryManagedLabel = self._probeLabel

    def tearDown(self) -> None:
        driverTests = ScatterGatherStandaloneDriverTests
        try:
            for containerId in self._listProbeContainerIds():
                driverTests._runCommand(argv=["docker", "rm", "-f", containerId], check=False)
        finally:
            driverTests._registryManagedLabel = self._savedLabel
            driverTests._registryStaleAfterSeconds = self._savedStaleAfterSeconds
            driverTests._registryContainerId = self._savedContainerId
            driverTests._registryContainerName = self._savedContainerName

    def _listProbeContainerIds(self) -> list[str]:
        listed = ScatterGatherStandaloneDriverTests._runCommand(
            argv=["docker", "ps", "-aq", "--filter", f"label={self._probeLabel}"],
            check=False,
        )
        return [line.strip() for line in listed.stdout.splitlines() if line.strip()]

    def _startProbeRegistry(self) -> str:
        ScatterGatherStandaloneDriverTests._startLocalRegistry()
        containerId = ScatterGatherStandaloneDriverTests._registryContainerId
        self.assertNotEqual(containerId, "", "probe registry did not report a container id")
        return containerId

    def _containerState(self, *, containerId: str) -> str:
        inspected = ScatterGatherStandaloneDriverTests._runCommand(
            argv=["docker", "inspect", "--format={{.State.Status}}", containerId],
            check=False,
        )
        if inspected.returncode != 0:
            return "absent"
        return inspected.stdout.strip()

    def test_concurrentRunRegistrySurvivesTheStaleSweep(self) -> None:
        firstRunRegistryId = self._startProbeRegistry()
        ScatterGatherStandaloneDriverTests._waitForRegistryReady(
            endpoint=ScatterGatherStandaloneDriverTests._resolveRegistryEndpoint()
        )
        # Starting a second registry is what an overlapping CI job does, and it
        # sweeps before it launches. The first run's registry is seconds old and
        # must be left alone.
        secondRunRegistryId = self._startProbeRegistry()
        self.assertNotEqual(firstRunRegistryId, secondRunRegistryId)
        self.assertEqual(
            self._containerState(containerId=firstRunRegistryId),
            "running",
            "a concurrent run's live registry was removed by the stale sweep",
        )
        self.assertEqual(self._containerState(containerId=secondRunRegistryId), "running")

    def test_registryOlderThanThresholdIsReaped(self) -> None:
        # Real elapsed time against a real container, with the threshold lowered
        # so the test does not have to wait out the production 30 minutes.
        ScatterGatherStandaloneDriverTests._registryStaleAfterSeconds = 1.0
        leftoverRegistryId = self._startProbeRegistry()
        time.sleep(2.0)
        ScatterGatherStandaloneDriverTests._cleanupStaleTestRegistries()
        self.assertEqual(
            self._containerState(containerId=leftoverRegistryId),
            "absent",
            "a registry past the staleness threshold was not reaped",
        )


if __name__ == "__main__":
    unittest.main()
