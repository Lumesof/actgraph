"""`lumectl clusters list`, `clusters delete` and `--cluster` resolution over the real store.

Every case runs against the real local state database in a throwaway
`LUMESOF_CONFIG_DIR`, through the real parser. Records are written the way the
real writers write them: `clusters create` through its own adapter, the real
`ClusterCommandExecutor` and the real deploy (`direct_cluster_fixtures`), with
only the provider (minikube, GKE) replaced at its seam by `_FakeProvisioner`
and the deploy's host commands at the orchestrator's, so `delete` tears down
from exactly the `provision_inputs` a real `create` stored; deploy-only rows
come from the real deploy recorder. Where a case is about what a provider does, the real
kubeconfig or local provider runs with only kubectl, minikube, iptables and
sudo replaced at their process seams. The confirmation prompt is read from a
real pseudo-terminal.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import pty
import shlex
import subprocess
import tempfile
import time
import unittest
import uuid
from pathlib import Path

from lumecode.actgraph.cluster.cluster_command_library import ClusterCommandExecutor
from lumecode.actgraph.cluster.gke_provisioner import GkeProvisioner
from lumecode.actgraph.cluster.kubeconfig_provisioner import KubeconfigProvisioner
from lumecode.actgraph.cluster.local_provisioner import LocalProvisioner
from lumecode.actgraph.cluster.local_state_recorder import LocalStateDeployRecorder
from lumecode.actgraph.cluster.models import (
    ClusterRuntimeContext,
    ProvisionRequest,
    ProvisionResult,
)
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.lumectl.clusters.commands import runClustersCreate
from lumecode.actgraph.lumectl.clusters.direct_clusters import runClustersDelete
from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.cluster_resolution import resolveDirectCluster
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.tests.direct_cluster_fixtures import (
    IDENTITY_AND_OPERATOR_FLAGS,
    DeployHarness,
)
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

logger = logging.getLogger(__name__)

_GCLOUD_TOKEN = "gcloud-token-never-stored"
_FIXED_TOKEN = "fixed-capability-token-never-listed"


class _TeardownFailed(RuntimeError):
    pass


class _FakeProvisioner:
    """Stands in for minikube or GKE at the provider seam of the real executor."""

    def __init__(self, *, failTeardown: bool = False, defaultNamespace: str = "lumeflow-test") -> None:
        self._failTeardown = failTeardown
        self._defaultNamespace = defaultNamespace
        self.provisioned: list[ProvisionRequest] = []
        self.tornDown: list[ProvisionRequest] = []

    def provision(self, *, request: ProvisionRequest) -> ProvisionResult:
        self.provisioned.append(request)
        context = ClusterRuntimeContext(
            provider_id=request.provider_id,
            require_tls=False,
            kube_context=request.kube_context or f"{request.provider_id}-context",
            namespace=request.namespace or self._defaultNamespace,
            public_host="10.0.0.1",
            # The kubeconfig preflight resolves the cluster's StorageClass,
            # which the Flow DB needs; the other providers bring their own.
            stateful_storage_class="standard" if request.provider_id == "kubeconfig" else "",
        )
        return ProvisionResult(runtime_context=context, created=True, message="provisioned\n")

    def teardown(self, *, request: ProvisionRequest) -> None:
        self.tornDown.append(request)
        if self._failTeardown:
            raise _TeardownFailed("the provider could not delete the cluster")


class _KubeconfigAtProcessSeam(KubeconfigProvisioner):
    """The real kubeconfig provider with kubectl replaced at its process seam.

    Every command is recorded and exits `exitCode`: 0 as a reachable cluster
    answers a delete (also of a namespace already gone, `--ignore-not-found`),
    1 as kubectl exits when the cluster is unreachable or the context is gone.
    """

    def __init__(self, *, exitCode: int) -> None:
        super().__init__()
        self._exitCode = exitCode
        self.commands: list[list[str]] = []

    def _runCommand(self, *, command: list[str], check: bool = True, quiet: bool = False):
        self.commands.append(list(command))
        if check and self._exitCode != 0:
            raise subprocess.CalledProcessError(self._exitCode, command)
        return subprocess.CompletedProcess(command, self._exitCode)


class _LocalAtProcessSeam(LocalProvisioner):
    """The real local provider with minikube, iptables and sudo replaced at
    their process seams.

    `minikube delete` exits `deleteExitCode` (0 also for a profile that is
    already gone, as minikube does); `iptables -C` exits 1, as for a host
    routing chain that is not installed; everything else exits 0.
    """

    def __init__(self, *, deleteExitCode: int) -> None:
        super().__init__(sleep_fn=lambda _seconds: None, which_fn=lambda tool: f"/usr/bin/{tool}")
        self._deleteExitCode = deleteExitCode
        self.commands: list[list[str]] = []

    def _requireSudoSession(self) -> None:
        self.commands.append(["sudo", "-v"])

    def _stopSudoKeepalive(self) -> None:
        pass

    def _runCommand(self, *, command, check=True, stdout=None, stderr=None, stdin=None, start_new_session=False):
        self.commands.append(list(command))
        if command[:1] == ["minikube"] and "delete" in command:
            exitCode = self._deleteExitCode
        elif command[:3] == ["sudo", "iptables", "-C"]:
            exitCode = 1
        else:
            exitCode = 0
        if check and exitCode != 0:
            raise subprocess.CalledProcessError(exitCode, command)
        return subprocess.CompletedProcess(command, exitCode)


def _printedDeleteArgv(guidance: str) -> list[str]:
    """The `clusters delete` arguments a provider's printed guidance gives,
    as a shell would split them."""
    lines = guidance.splitlines()
    index = next(i for i, line in enumerate(lines) if line.strip().startswith("clusters delete ")
                 or line.strip().startswith("lumectl clusters delete"))
    block: list[str] = []
    while True:
        line = lines[index].rstrip()
        block.append(line.removesuffix("\\"))
        if not line.endswith("\\"):
            break
        index += 1
    argv = shlex.split(" ".join(block))
    return argv[argv.index("delete") + 1:]


class _ConfigDirCase(unittest.TestCase):
    def setUp(self) -> None:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            force=True,
        )
        tempDir = tempfile.TemporaryDirectory(prefix="clusters_list_delete_test_")
        self.addCleanup(tempDir.cleanup)
        self._configDir = Path(tempDir.name)
        # HOME too: `.bazelrc` sets HOME=/tmp for every action, so a code path
        # that resolves the state directory without LUMESOF_CONFIG_DIR would
        # otherwise open the machine-wide /tmp/.config/lumesof/lumectl.db,
        # which another test or branch may have written (CI run 44948361022:
        # a schema-version-2 database there failed 15 cases).
        for name in (local_state.CONFIG_DIR_ENV_VAR, "HOME"):
            previous = os.environ.get(name)
            os.environ[name] = tempDir.name
            if previous is None:
                self.addCleanup(os.environ.pop, name, None)
            else:
                self.addCleanup(os.environ.__setitem__, name, previous)
        self._provisioner = _FakeProvisioner()

    # -- writers ----------------------------------------------------------------

    def _executorFactory(self, provisioner: _FakeProvisioner | None = None, *, failDeploy: bool = False):
        harness = DeployHarness(self._configDir, provisioner or self._provisioner)
        harness.failApply = failDeploy
        return harness.executorFactory()

    def _create(
        self, *flags: str, failDeploy: bool = False, provisioner: _FakeProvisioner | None = None
    ) -> str:
        """`lumectl clusters create ...` through the real parser, adapter and
        deploy; the recorded UUID, which `create` generated."""
        args = buildParser().parse_args(
            ["clusters", "create", *IDENTITY_AND_OPERATOR_FLAGS, *flags]
        )
        try:
            response = runClustersCreate(
                args,
                command_executor_factory=self._executorFactory(provisioner, failDeploy=failDeploy),
            )
        except LumeCliError:
            if not failDeploy:
                raise
            with self._store() as store:
                return next(row.clusterUuid for row in store.listClusters() if row.clusterName == args.cluster_name)
        return response.data["cluster_uuid"]

    def _createGke(self, name: str) -> str:
        return self._create(
            "--provider", "gke",
            name,
            "--project-id", "test-project",
            "--region", "us-central1",
            "--network-name", "test-network",
            "--gcloud-access-token", _GCLOUD_TOKEN,
            "--no-require-tls",
        )

    def _createLocal(self, name: str, *, failDeploy: bool = False) -> str:
        return self._create("--provider", "local", name, failDeploy=failDeploy)

    def _recordDeploy(self, *, name: str, provider: str, kubeContext: str, namespace: str) -> str:
        """A row only a deploy wrote, through the real deploy recorder as the
        deploy orchestrator calls it: no provision inputs."""
        clusterUuid = str(uuid.uuid4())
        LocalStateDeployRecorder(self._configDir).recordDeployStart(
            clusterUuid=clusterUuid,
            name=name,
            providerId=provider,
            kubeContext=kubeContext,
            namespace=namespace,
            clusterApiUrl="http://127.0.0.1:8080",
            serviceIdentityAuthority="fake",
            deployInputs={"image_tag": "deploy-only"},
        )
        return clusterUuid

    def _recordProvisionInputs(self, *, name: str, provider: str, provisionInputs: dict) -> str:
        """A row holding `provisionInputs` as written, through the real store."""
        clusterUuid = str(uuid.uuid4())
        with self._store() as store:
            store.upsertClusterForDeploy(
                clusterUuid=clusterUuid,
                clusterName=name,
                provider=provider,
                kubeContext="minikube",
                namespace="lumeflow-local",
                clusterApiUrl=None,
                serviceIdentityAuthority=None,
                provisionInputs=provisionInputs,
                deployInputs={},
                now=int(time.time()),
            )
        return clusterUuid

    def _store(self) -> local_state.LocalStateStore:
        return local_state.LocalStateStore.open(self._configDir)

    def _environ(self) -> dict[str, str]:
        """The `environ` a command is handed: this test's config directory,
        never the default one, wherever the command reads local state."""
        return {local_state.CONFIG_DIR_ENV_VAR: str(self._configDir)}

    def _recordedUuids(self) -> set[str]:
        with self._store() as store:
            return {row.clusterUuid for row in store.listClusters()}

    # -- the CLI ----------------------------------------------------------------

    def _runCli(self, *argv: str) -> tuple[int, dict]:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            exitCode = runCli(["--output", "json", *argv])
        logger.info(f"lumectl {' '.join(argv)} -> {exitCode}: {out.getvalue().strip()}")
        return exitCode, json.loads(out.getvalue())

    def _delete(self, *flags: str, stdin, provisioner=None, stderr=None, environ=None):
        """`clusters delete` through the real parser and handler, never `runCli`:
        `runCli` would hand it the default executor, whose real providers run
        minikube or gcloud should a refusal under test ever let it through."""
        args = buildParser().parse_args(["clusters", "delete", *flags])
        return runClustersDelete(
            args,
            command_executor_factory=self._executorFactory(provisioner),
            stdin=stdin,
            stderr=io.StringIO() if stderr is None else stderr,
            environ={**self._environ(), **(environ or {})},
        )


def _pipeStdin(text: str = ""):
    """A stdin that is not a terminal, as under a script or CI."""
    reader, writer = os.pipe()
    os.write(writer, text.encode())
    os.close(writer)
    return os.fdopen(reader, "r")


class _Terminal:
    """A real pseudo-terminal: what a user types arrives on its stdin."""

    def __init__(self, typed: str) -> None:
        self._master, slave = pty.openpty()
        self.stdin = os.fdopen(slave, "r")
        os.write(self._master, f"{typed}\n".encode())

    def close(self) -> None:
        self.stdin.close()
        os.close(self._master)


class _TtyStream(io.StringIO):
    """A stderr that says it is a terminal."""

    def isatty(self) -> bool:
        return True


class ClustersListTest(_ConfigDirCase):
    def test_withNoDatabaseListsNothingAndCreatesNone(self) -> None:
        exitCode, payload = self._runCli("clusters", "list")

        self.assertEqual(exitCode, ExitCode.success)
        # No account is signed in, so Cluster Manager is not asked.
        self.assertEqual(payload["data"], {"clusters": [], "managedClusters": "not_signed_in"})
        self.assertFalse((self._configDir / local_state.DATABASE_FILE_NAME).exists())

    def test_listsEveryRecordByProviderThenNameWithoutTokensOrInputs(self) -> None:
        prodUuid = self._createGke("prod-a")
        devLocalUuid = self._createLocal("dev")
        zetaUuid = self._createLocal("zeta")
        with self._store() as store:
            devKubeconfig = store.upsertClusterForDeploy(
                clusterUuid="3f0f6c9e-3c64-4bb0-9a7d-8c1b6a5e2d10",
                clusterName="dev",
                provider="kubeconfig",
                kubeContext="kind-dev",
                namespace="lumeflow",
                clusterApiUrl="http://127.0.0.1:8080",
                serviceIdentityAuthority="fake",
                provisionInputs={},
                deployInputs={"image_tag": "secret-free"},
                now=int(time.time()),
            )
            store.writeFixedCapabilityToken(devKubeconfig.clusterUuid, _FIXED_TOKEN)
            store.markClusterDeployed(devKubeconfig.clusterUuid, 1_800_000_000)

        exitCode, payload = self._runCli("clusters", "list")

        self.assertEqual(exitCode, ExitCode.success)
        clusters = payload["data"]["clusters"]
        self.assertEqual(
            [(c["provider"], c["name"], c["clusterUuid"]) for c in clusters],
            [
                ("gke", "prod-a", prodUuid),
                ("kubeconfig", "dev", devKubeconfig.clusterUuid),
                ("local", "dev", devLocalUuid),
                ("local", "zeta", zetaUuid),
            ],
        )
        kubeconfigRow = clusters[1]
        self.assertEqual(kubeconfigRow["kubeContext"], "kind-dev")
        # The namespace the cluster was deployed into: the smoke scripts refuse
        # to redeploy a recorded cluster whose namespace is not theirs.
        self.assertEqual(kubeconfigRow["namespace"], "lumeflow")
        self.assertEqual(kubeconfigRow["clusterApiUrl"], "http://127.0.0.1:8080")
        self.assertEqual(kubeconfigRow["deployedAt"], 1_800_000_000)
        self.assertTrue(kubeconfigRow["deployCompleted"])
        rendered = json.dumps(payload)
        self.assertNotIn(_FIXED_TOKEN, rendered)
        self.assertNotIn(_GCLOUD_TOKEN, rendered)
        self.assertNotIn("test-project", rendered)
        self.assertNotIn("secret-free", rendered)

    def test_aCreateThatNeverDeployedIsShownAsNeverCompleted(self) -> None:
        self._createLocal("half-made", failDeploy=True)

        exitCode, payload = self._runCli("clusters", "list")
        self.assertEqual(exitCode, ExitCode.success)
        (cluster,) = payload["data"]["clusters"]
        self.assertIsNone(cluster["deployedAt"])
        self.assertFalse(cluster["deployCompleted"])

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            runCli(["clusters", "list"])
        self.assertIn("local:half-made", out.getvalue())
        self.assertIn("deployed_at=never completed", out.getvalue())


class ClusterResolutionTest(_ConfigDirCase):
    def test_aNameResolvesToItsRecord(self) -> None:
        clusterUuid = self._createGke("prod-a")

        row = resolveDirectCluster(selector="prod-a", provider=None, command="jobs list")

        self.assertEqual(row.clusterUuid, clusterUuid)

    def test_aUuidResolvesInAnySpelling(self) -> None:
        clusterUuid = self._createGke("prod-a")

        for spelling in (clusterUuid, clusterUuid.upper(), clusterUuid.replace("-", "")):
            with self.subTest(spelling=spelling):
                row = resolveDirectCluster(selector=spelling, provider=None, command="jobs list")
                self.assertEqual(row.clusterUuid, clusterUuid)

    def test_uuidShapedTextNeverMatchesAName(self) -> None:
        """A record named like a UUID is not reached by that name, only by its own UUID."""
        lookalike = "0b0e3f8a-6f4c-4d55-9a1e-2f7c4a9d1e00"
        with self._store() as store:
            store.upsertClusterForDeploy(
                clusterUuid="9d2c4b1a-1e8f-4a7d-b3c6-5e0f9a8b7c6d",
                clusterName=lookalike,
                provider="local",
                kubeContext="minikube",
                namespace="lumeflow",
                clusterApiUrl=None,
                serviceIdentityAuthority=None,
                provisionInputs={},
                deployInputs={},
                now=int(time.time()),
            )

        with self.assertRaises(LumeCliError) as caught:
            resolveDirectCluster(selector=lookalike, provider=None, command="jobs list")

        self.assertEqual(caught.exception.exitCode, ExitCode.configError)
        self.assertIn("lumectl clusters list", caught.exception.message)

    def test_anAmbiguousNameIsRefusedNamingEachMatchAndProvider(self) -> None:
        gkeUuid = self._createGke("dev")
        localUuid = self._createLocal("dev")

        with self.assertRaises(LumeCliError) as caught:
            resolveDirectCluster(selector="dev", provider=None, command="jobs list")

        self.assertEqual(caught.exception.exitCode, ExitCode.validationError)
        self.assertIn(f"gke:dev ({gkeUuid})", caught.exception.message)
        self.assertIn(f"local:dev ({localUuid})", caught.exception.message)
        self.assertIn("--provider", caught.exception.message)

    def test_providerNarrowsAnAmbiguousNameToOne(self) -> None:
        self._createGke("dev")
        localUuid = self._createLocal("dev")

        row = resolveDirectCluster(selector="dev", provider="local", command="jobs list")

        self.assertEqual(row.clusterUuid, localUuid)

    def test_anUnknownNameIsAConfigErrorNamingList(self) -> None:
        self._createLocal("dev")

        for selector, provider in (("nope", None), ("dev", "gke")):
            with self.subTest(selector=selector, provider=provider):
                with self.assertRaises(LumeCliError) as caught:
                    resolveDirectCluster(selector=selector, provider=provider, command="jobs list")
                self.assertEqual(caught.exception.exitCode, ExitCode.configError)
                self.assertIn("lumectl clusters list", caught.exception.message)


class ClustersDeleteTest(_ConfigDirCase):
    def test_theTypedConfirmationTearsDownFromTheRecordAndRemovesIt(self) -> None:
        clusterUuid = self._createGke("prod-a")
        (provisioned,) = self._provisioner.provisioned
        terminal = _Terminal("gke:prod-a")
        self.addCleanup(terminal.close)

        response = self._delete(
            "prod-a", "--gcloud-access-token", "fresh-token", stdin=terminal.stdin
        )

        self.assertEqual(response.data["clusterUuid"], clusterUuid)
        (tornDown,) = self._provisioner.tornDown
        # The request `create` provisioned with, rebuilt from the record, with
        # this call's credential. Not its shape: the record keeps that in the
        # shapes table, not among the provision inputs, and a teardown reads none.
        # `create` named no `--namespace`, so the namespace is the one the
        # deploy rendered into, read from the record's deploy inputs.
        self.assertEqual(provisioned.namespace, "")
        self.assertEqual(
            tornDown,
            ProvisionRequest(
                **{
                    **vars(provisioned),
                    "gcloud_access_token": "fresh-token",
                    "shape": None,
                    "namespace": "lumeflow-test",
                }
            ),
        )
        self.assertNotIn(clusterUuid, self._recordedUuids())

    def test_aMistypedConfirmationDeletesNothing(self) -> None:
        clusterUuid = self._createGke("prod-a")
        terminal = _Terminal("gke:prod-b")
        self.addCleanup(terminal.close)

        with self.assertRaises(LumeCliError) as caught:
            self._delete("prod-a", stdin=terminal.stdin)

        self.assertEqual(caught.exception.exitCode, ExitCode.preconditionError)
        self.assertEqual(self._provisioner.tornDown, [])
        self.assertIn(clusterUuid, self._recordedUuids())

    def test_aMatchingConfirmFlagDeletesWithoutATerminal(self) -> None:
        clusterUuid = self._createLocal("dev")

        self._delete(clusterUuid, "--yolo-confirm", "local:dev", stdin=_pipeStdin())

        self.assertEqual(len(self._provisioner.tornDown), 1)
        self.assertEqual(self._recordedUuids(), set())

    def test_aDifferentConfirmFlagDeletesNothing(self) -> None:
        clusterUuid = self._createLocal("dev")

        for confirm in ("local:other", "gke:dev", "dev"):
            with self.subTest(confirm=confirm):
                with self.assertRaises(LumeCliError) as caught:
                    self._delete("dev", "--yolo-confirm", confirm, stdin=_pipeStdin("local:dev\n"))
                self.assertEqual(caught.exception.exitCode, ExitCode.preconditionError)
        self.assertEqual(self._provisioner.tornDown, [])
        self.assertIn(clusterUuid, self._recordedUuids())

    def test_theOldConfirmFlagIsAUsageErrorAndDeletesNothing(self) -> None:
        # Renamed outright to --yolo-confirm, with no alias (pre-MVP).
        clusterUuid = self._createLocal("dev")
        usage = io.StringIO()

        with contextlib.redirect_stderr(usage), self.assertRaises(SystemExit) as caught:
            self._delete("dev", "--confirm", "local:dev", stdin=_pipeStdin())

        logger.info(f"clusters delete --confirm usage error: {usage.getvalue().strip()}")
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("--confirm", usage.getvalue())
        self.assertEqual(self._provisioner.tornDown, [])
        self.assertIn(clusterUuid, self._recordedUuids())

    def test_noTerminalAndNoConfirmFlagDeletesNothing(self) -> None:
        clusterUuid = self._createLocal("dev")

        with self.assertRaises(LumeCliError) as caught:
            # Piped text is not a confirmation: only a terminal may type one.
            self._delete("dev", stdin=_pipeStdin("local:dev\n"))

        self.assertEqual(caught.exception.exitCode, ExitCode.preconditionError)
        self.assertIn("--yolo-confirm local:dev", caught.exception.message)
        self.assertEqual(self._provisioner.tornDown, [])
        self.assertIn(clusterUuid, self._recordedUuids())

    def test_aFailedTeardownKeepsTheRecord(self) -> None:
        clusterUuid = self._createLocal("dev")
        failing = _FakeProvisioner(failTeardown=True)

        with self.assertRaises(LumeCliError) as caught:
            self._delete("dev", "--yolo-confirm", "local:dev", stdin=_pipeStdin(), provisioner=failing)

        self.assertEqual(caught.exception.exitCode, ExitCode.dependencyError)
        self.assertIn("record is kept", caught.exception.message)
        self.assertEqual(len(failing.tornDown), 1)
        self.assertIn(clusterUuid, self._recordedUuids())

    def test_theProviderNarrowsAndSignedOutLumesofNeedsASignIn(self) -> None:
        self._createGke("dev")
        localUuid = self._createLocal("dev")

        with self.assertRaises(LumeCliError) as ambiguous:
            self._delete("dev", "--yolo-confirm", "local:dev", stdin=_pipeStdin())
        self.assertEqual(ambiguous.exception.exitCode, ExitCode.validationError)

        with self.assertRaises(LumeCliError) as lumesof:
            self._delete("dev", "--provider", "lumesof", "--yolo-confirm", "lumesof:dev", stdin=_pipeStdin())
        # `--provider lumesof` with no account signed in: the sign-in instruction.
        self.assertEqual(lumesof.exception.exitCode, ExitCode.preconditionError)
        self.assertIn("lumectl auth login", lumesof.exception.message)
        self.assertEqual(self._provisioner.tornDown, [])

        self._delete("dev", "--provider", "local", "--yolo-confirm", "local:dev", stdin=_pipeStdin())
        self.assertNotIn(localUuid, self._recordedUuids())
        self.assertEqual(len(self._recordedUuids()), 1)

    def test_theRefusalsNameTheClusterArgument(self) -> None:
        """`delete` takes the cluster as its `CLUSTER` argument, and its refusals say so."""
        gkeUuid = self._createGke("dev")
        localUuid = self._createLocal("dev")

        with self.assertRaises(LumeCliError) as ambiguous:
            # The argument after the flags, as before them above.
            self._delete("--yolo-confirm", "local:dev", "dev", stdin=_pipeStdin())
        with self.assertRaises(LumeCliError) as unknown:
            self._delete("nope", "--provider", "local", "--yolo-confirm", "local:nope", stdin=_pipeStdin())

        logger.info(f"ambiguous: {ambiguous.exception.message}")
        logger.info(f"unknown: {unknown.exception.message}")
        self.assertTrue(
            ambiguous.exception.message.startswith("CLUSTER 'dev' matches 2 clusters: "),
            ambiguous.exception.message,
        )
        self.assertIn(f"gke:dev ({gkeUuid})", ambiguous.exception.message)
        self.assertIn(f"local:dev ({localUuid})", ambiguous.exception.message)
        self.assertEqual(unknown.exception.exitCode, ExitCode.configError)
        self.assertEqual(
            unknown.exception.message,
            "No cluster 'nope' is recorded on this machine with --provider local. "
            "Run `lumectl clusters list` to see the clusters CLUSTER can name.",
        )
        self.assertEqual(self._provisioner.tornDown, [])
        self.assertEqual(sorted(self._recordedUuids()), sorted([gkeUuid, localUuid]))


class ClustersDeleteRebuildTest(_ConfigDirCase):
    """What `delete` tears down for a record `create` did not write, and the
    records it refuses to rebuild a teardown from."""

    def test_aDeployOnlyRecordIsTornDownFromItsProviderNameContextAndNamespace(self) -> None:
        clusterUuid = self._recordDeploy(
            name="dev", provider="kubeconfig", kubeContext="kind-dev", namespace="lumeflow"
        )

        self._delete("dev", "--yolo-confirm", "kubeconfig:dev", stdin=_pipeStdin())

        self.assertEqual(
            self._provisioner.tornDown,
            [
                ProvisionRequest(
                    provider_id="kubeconfig",
                    cluster_name="dev",
                    kube_context="kind-dev",
                    namespace="lumeflow",
                    gcloud_access_token="",
                )
            ],
        )
        self.assertNotIn(clusterUuid, self._recordedUuids())

    def test_aDeployOnlyKubeconfigRecordDeletesItsOwnNamespacesOnItsOwnContext(self) -> None:
        """The same row through the real kubeconfig provider: the two
        namespaces on the recorded context, nothing the provider defaults to."""
        clusterUuid = self._recordDeploy(
            name="dev", provider="kubeconfig", kubeContext="kind-dev", namespace="lumeflow"
        )
        kubeconfig = _KubeconfigAtProcessSeam(exitCode=0)
        stderr = io.StringIO()

        self._delete(
            "dev",
            "--yolo-confirm",
            "kubeconfig:dev",
            stdin=_pipeStdin(),
            provisioner=kubeconfig,
            stderr=stderr,
        )

        # The dedicated-cluster warning, uncoloured off a terminal, and no
        # confirmation of its own beyond `--yolo-confirm` (lumectl design, Clusters).
        self.assertIn(
            "WARNING: This Kubernetes cluster must be dedicated exclusively to one "
            "single-owner ActGraph deployment.",
            stderr.getvalue(),
        )
        self.assertNotIn("\033[", stderr.getvalue())
        self.assertEqual(
            kubeconfig.commands,
            [
                ["kubectl", "--context", "kind-dev", "delete", "namespace", "lumeflow", "--ignore-not-found"],
                ["kubectl", "--context", "kind-dev", "delete", "namespace", "lumeflow-operators", "--ignore-not-found"],
            ],
        )
        self.assertNotIn(clusterUuid, self._recordedUuids())

    def test_aCreateWithoutANamespaceDeletesTheNamespaceItDeployedInto(self) -> None:
        """A kubeconfig `create` with no `--namespace` records an empty one in
        its provision inputs; the provider resolved it to its default of the
        day (`lumeflow` before the default became `actgraph`), and the deploy
        recorded that. `delete` must tear down what was deployed, through the
        real kubeconfig provider, not whatever the default is today."""
        clusterUuid = self._create(
            "--provider", "kubeconfig",
            "--context", "kind-dev",
            "--public-host", "10.0.0.5",
            "dev",
            provisioner=_FakeProvisioner(defaultNamespace="lumeflow"),
        )
        with self._store() as store:
            record = store.getClusterByUuid(clusterUuid)
        self.assertEqual(record.provisionInputs["namespace"], "")
        self.assertEqual(record.deployInputs["namespace"], "lumeflow")
        kubeconfig = _KubeconfigAtProcessSeam(exitCode=0)

        self._delete(
            "dev", "--yolo-confirm", "kubeconfig:dev", stdin=_pipeStdin(), provisioner=kubeconfig
        )

        self.assertEqual(
            kubeconfig.commands,
            [
                ["kubectl", "--context", "kind-dev", "delete", "namespace", "lumeflow", "--ignore-not-found"],
                ["kubectl", "--context", "kind-dev", "delete", "namespace", "lumeflow-operators", "--ignore-not-found"],
            ],
        )
        self.assertNotIn(clusterUuid, self._recordedUuids())

    def test_aKubeconfigDeleteWarnsInYellowOnATerminalBeforeTheConfirmation(self) -> None:
        self._recordDeploy(name="dev", provider="kubeconfig", kubeContext="kind-dev", namespace="lumeflow")
        terminal = _Terminal("wrong")
        self.addCleanup(terminal.close)
        stderr = _TtyStream()

        with self.assertRaises(LumeCliError):
            self._delete(
                "dev",
                stdin=terminal.stdin,
                provisioner=_KubeconfigAtProcessSeam(exitCode=0),
                stderr=stderr,
            )

        printed = stderr.getvalue()
        self.assertIn("\033[33mWARNING: This Kubernetes cluster must be dedicated", printed)
        self.assertLess(printed.index("WARNING"), printed.index("Type kubeconfig:dev"))

    def test_aLocalDeleteDoesNotWarn(self) -> None:
        self._createLocal("dev")
        stderr = io.StringIO()

        self._delete("dev", "--yolo-confirm", "local:dev", stdin=_pipeStdin(), stderr=stderr)

        self.assertNotIn("dedicated exclusively", stderr.getvalue())

    def test_aRecordHoldingTheRetiredFlowServerAccountIsTornDownWithoutIt(self) -> None:
        """A gke record a lumectl from before the Flow Server's Google service
        account was removed wrote: both its inputs name that account. `delete`
        reads the record without it and tears the cluster down as before."""
        clusterUuid = self._createGke("prod-a")
        (provisioned,) = self._provisioner.provisioned
        retired = "flow_server_gcp_service_account_email"
        with self._store() as store:
            record = store.getClusterByUuid(clusterUuid)
            self.assertNotIn(retired, record.provisionInputs)
            store.upsertClusterForDeploy(
                clusterUuid=clusterUuid,
                clusterName=record.clusterName,
                provider=record.provider,
                kubeContext=record.kubeContext,
                namespace=record.namespace,
                clusterApiUrl=record.clusterApiUrl,
                serviceIdentityAuthority=record.serviceIdentityAuthority,
                # An older `buildProvisionRequest` wrote the key twice: as the
                # field and inside `config`.
                provisionInputs={
                    **record.provisionInputs,
                    retired: "",
                    "config": {**record.provisionInputs["config"], retired: ""},
                },
                deployInputs={
                    **record.deployInputs,
                    retired: "flow-server@test-project.iam.gserviceaccount.com",
                },
                now=record.createdAt,
            )

        self._delete("prod-a", "--yolo-confirm", "gke:prod-a", "--gcloud-access-token", "fresh-token", stdin=_pipeStdin())

        self.assertEqual(
            self._provisioner.tornDown,
            [
                ProvisionRequest(
                    **{
                        **vars(provisioned),
                        "gcloud_access_token": "fresh-token",
                        "shape": None,
                        "namespace": "lumeflow-test",
                        # `config` is free-form and carried whole.
                        "config": {**provisioned.config, retired: ""},
                    }
                )
            ],
        )
        self.assertNotIn(clusterUuid, self._recordedUuids())

    def test_unknownProvisionInputsAreRefusedAndNothingIsTornDown(self) -> None:
        clusterUuid = self._recordProvisionInputs(
            name="dev",
            provider="local",
            provisionInputs={"provider_id": "local", "cluster_name": "dev", "retired_flag": "x"},
        )

        with self.assertRaises(LumeCliError) as caught:
            self._delete("dev", "--yolo-confirm", "local:dev", stdin=_pipeStdin())

        self.assertEqual(caught.exception.exitCode, ExitCode.configError)
        self.assertIn("retired_flag", caught.exception.message)
        self.assertEqual(caught.exception.details["unknownInputs"], ["retired_flag"])
        self.assertEqual(self._provisioner.tornDown, [])
        self.assertIn(clusterUuid, self._recordedUuids())

    def test_provisionInputsForAnotherProviderAreRefusedAndNothingIsTornDown(self) -> None:
        clusterUuid = self._recordProvisionInputs(
            name="dev",
            provider="local",
            provisionInputs={"provider_id": "gke", "cluster_name": "dev"},
        )

        with self.assertRaises(LumeCliError) as caught:
            self._delete("dev", "--yolo-confirm", "local:dev", stdin=_pipeStdin())

        self.assertEqual(caught.exception.exitCode, ExitCode.configError)
        self.assertIn("'gke'", caught.exception.message)
        self.assertEqual(self._provisioner.tornDown, [])
        self.assertIn(clusterUuid, self._recordedUuids())


class ClustersDeleteProviderFailureTest(_ConfigDirCase):
    """A provider command that fails keeps the record; one that finds the
    cluster already gone removes it."""

    def test_anUnreachableKubeconfigClusterKeepsTheRecord(self) -> None:
        clusterUuid = self._recordDeploy(
            name="dev", provider="kubeconfig", kubeContext="kind-dev", namespace="lumeflow"
        )
        kubeconfig = _KubeconfigAtProcessSeam(exitCode=1)

        with self.assertRaises(LumeCliError) as caught:
            self._delete(
                "dev", "--yolo-confirm", "kubeconfig:dev", stdin=_pipeStdin(), provisioner=kubeconfig
            )

        self.assertEqual(caught.exception.exitCode, ExitCode.dependencyError)
        self.assertIn("record is kept", caught.exception.message)
        self.assertIn(
            "kubectl --context kind-dev delete namespace lumeflow --ignore-not-found exited 1",
            caught.exception.message,
        )
        # Both namespaces were attempted before the failure was raised.
        self.assertEqual(len(kubeconfig.commands), 2)
        self.assertIn(clusterUuid, self._recordedUuids())

    def test_aFailedMinikubeDeleteKeepsTheLocalRecord(self) -> None:
        clusterUuid = self._createLocal("dev")
        local = _LocalAtProcessSeam(deleteExitCode=1)

        with self.assertRaises(LumeCliError) as caught:
            self._delete("dev", "--yolo-confirm", "local:dev", stdin=_pipeStdin(), provisioner=local)

        self.assertEqual(caught.exception.exitCode, ExitCode.dependencyError)
        self.assertIn("record is kept", caught.exception.message)
        self.assertIn("minikube --profile=minikube delete --purge exited 1", caught.exception.message)
        self.assertIn(clusterUuid, self._recordedUuids())

    def test_aMinikubeProfileAlreadyGoneRemovesTheLocalRecord(self) -> None:
        clusterUuid = self._createLocal("dev")
        local = _LocalAtProcessSeam(deleteExitCode=0)

        self._delete("dev", "--yolo-confirm", "local:dev", stdin=_pipeStdin(), provisioner=local)

        self.assertIn(["minikube", "--profile=minikube", "delete", "--purge"], local.commands)
        self.assertNotIn(clusterUuid, self._recordedUuids())


class PrintedDeleteCommandTest(_ConfigDirCase):
    """The delete command each provider prints deletes the cluster its printed
    deploy records, through the real parser."""

    def _deletePrinted(self, *, guidance: str, provider: str, name: str) -> None:
        argv = _printedDeleteArgv(guidance)
        logger.info(f"printed {provider} delete: {argv}")
        self._delete(*argv, "--yolo-confirm", f"{provider}:{name}", stdin=_pipeStdin())

    def test_theLocalGuidanceDeletesTheClusterItsDeployRecords(self) -> None:
        request = ProvisionRequest(provider_id="local", oci_registry_type="gcr", public_host="192.168.49.2")
        provisioner = LocalProvisioner()
        context = provisioner.resolveRuntimeContext(request=request)
        clusterUuid = self._recordDeploy(
            name=context.kube_context, provider="local", kubeContext=context.kube_context,
            namespace=context.namespace,
        )

        self._deletePrinted(
            guidance=provisioner.renderLaunchCommand(request=request, context=context),
            provider="local",
            name=context.kube_context,
        )

        self.assertEqual(len(self._provisioner.tornDown), 1)
        self.assertNotIn(clusterUuid, self._recordedUuids())

    def test_theKubeconfigGuidanceDeletesTheClusterItsDeployRecords(self) -> None:
        context = ClusterRuntimeContext(
            provider_id="kubeconfig", kube_context="kind-dev", namespace="lumeflow",
            public_host="10.0.0.5",
        )
        clusterUuid = self._recordDeploy(
            name="kind-dev", provider="kubeconfig", kubeContext="kind-dev", namespace="lumeflow"
        )

        self._deletePrinted(
            guidance=KubeconfigProvisioner().renderLaunchCommand(
                request=ProvisionRequest(provider_id="kubeconfig", kube_context="kind-dev"),
                context=context,
            ),
            provider="kubeconfig",
            name="kind-dev",
        )

        self.assertEqual(len(self._provisioner.tornDown), 1)
        self.assertNotIn(clusterUuid, self._recordedUuids())

    def test_theGkeGuidanceDeletesTheClusterItsDeployRecords(self) -> None:
        clusterUuid = self._createGke("prod-a")
        context = ClusterRuntimeContext(
            provider_id="gke", kube_context="gke_test-project_us-central1_prod-a",
            namespace="lumeflow-demo", public_host="34.1.2.3",
        )

        self._deletePrinted(
            guidance=GkeProvisioner().renderLaunchCommand(
                request=ProvisionRequest(provider_id="gke", cluster_name="prod-a", config={"project_id": "test-project"}),
                context=context,
                resolved_region="us-central1",
            ),
            provider="gke",
            name="prod-a",
        )

        (tornDown,) = self._provisioner.tornDown
        # The printed credential flag reaches the teardown as the shell would pass it.
        self.assertEqual(tornDown.gcloud_access_token, "${GCLOUD_ACCESS_TOKEN}")
        self.assertNotIn(clusterUuid, self._recordedUuids())


if __name__ == "__main__":
    runTests()
