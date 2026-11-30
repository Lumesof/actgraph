from __future__ import annotations

import logging
import os
import stat
import tempfile
import unittest
import uuid
from argparse import Namespace
from pathlib import Path

from lumecode.actgraph.cluster.local_state_recorder import LocalStateDeployRecorder
from lumecode.actgraph.local_state import local_state
from lumecode.actgraph.lumectl.clusters.local import buildKubectlContext
from lumecode.actgraph.lumectl.core.cli_root import buildParser
from lumecode.actgraph.lumectl.core.profiles import (
    CLUSTER_API_URL_ENV_VAR,
    loadProfiles,
    resolveRuntimeConfig,
)
from lumecode.actgraph.lumectl.io.k8s_ops import collectKubectlLogSnapshot
from lumecode.actgraph.lumectl.jobs.shared import _jobLogSourceToResource
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests


class ProfileTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, force=True)
        cls._logger = logging.getLogger("lumectl.tests.profile")

    def _logCase(self, message: str) -> None:
        self._logger.info(f"[ProfileTest] {message}")

    def test_loadProfilesReturnsDefaultLocalProfile(self) -> None:
        self._logCase("test_loadProfilesReturnsDefaultLocalProfile: loading default explicit runtime inputs")
        profiles = loadProfiles()
        self.assertEqual(sorted(profiles.keys()), ["local"])
        self.assertEqual(profiles["local"].namespace, "actgraph")
        self.assertEqual(profiles["local"].kubeContext, "minikube")

    def test_loadProfilesIgnoresLegacyProfilesEnv(self) -> None:
        self._logCase("test_loadProfilesIgnoresLegacyProfilesEnv: legacy file env should have no effect")
        previous = os.environ.get("LUMECTL_PROFILES_FILE")
        os.environ["LUMECTL_PROFILES_FILE"] = "/tmp/does-not-matter.yaml"
        try:
            profiles = loadProfiles()
        finally:
            if previous is None:
                os.environ.pop("LUMECTL_PROFILES_FILE", None)
            else:
                os.environ["LUMECTL_PROFILES_FILE"] = previous

        self.assertEqual(sorted(profiles.keys()), ["local"])

    def test_cliOverridesTakePrecedence(self) -> None:
        self._logCase("test_cliOverridesTakePrecedence: namespace/context/cluster-id overrides win")
        runtimeConfig = resolveRuntimeConfig(
            Namespace(
                namespace="override-ns",
                kube_context="kind-override",
                cluster_id="22222222-2222-2222-2222-222222222222",
                target=None,
                flow_server=None,
                config_service=None,
                manifest_path="/tmp/manifests",
                output="json",
            )
        )

        self.assertEqual(runtimeConfig.profile.namespace, "override-ns")
        self.assertEqual(runtimeConfig.profile.kubeContext, "kind-override")
        self.assertEqual(runtimeConfig.profile.clusterId, "22222222-2222-2222-2222-222222222222")
        self.assertEqual(runtimeConfig.profile.localManifestPath, "/tmp/manifests")
        self.assertEqual(runtimeConfig.output, "json")

    def _namespace(self, **overrides) -> Namespace:
        """A namespace as the root parser returns one: every global flag present."""
        fields = dict(
            namespace=None,
            kube_context=None,
            cluster_id=None,
            cluster_api_url=None,
            target=None,
            flow_server=None,
            config_service=None,
            manifest_path=None,
            output="json",
        )
        fields.update(overrides)
        return Namespace(**fields)

    def _withClusterApiUrlEnv(self, value: str | None) -> None:
        previous = os.environ.pop(CLUSTER_API_URL_ENV_VAR, None)
        if value is not None:
            os.environ[CLUSTER_API_URL_ENV_VAR] = value

        def _restore() -> None:
            os.environ.pop(CLUSTER_API_URL_ENV_VAR, None)
            if previous is not None:
                os.environ[CLUSTER_API_URL_ENV_VAR] = previous

        self.addCleanup(_restore)

    def test_theClusterApiUrlComesFromItsFlagThenTheEnvironment(self) -> None:
        self._logCase("test_theClusterApiUrlComesFromItsFlagThenTheEnvironment")
        self._withClusterApiUrlEnv(None)
        self.assertEqual(resolveRuntimeConfig(self._namespace()).profile.clusterApiUrl, "")

        self._withClusterApiUrlEnv("https://cluster-0f1e2d3c-4b5a-4978-8695-a4b3c2d1e0f9.0.origins.lumesof-staging.dev")
        self.assertEqual(
            resolveRuntimeConfig(self._namespace()).profile.clusterApiUrl,
            "https://cluster-0f1e2d3c-4b5a-4978-8695-a4b3c2d1e0f9.0.origins.lumesof-staging.dev",
        )
        self.assertEqual(
            resolveRuntimeConfig(
                self._namespace(cluster_api_url=" http://127.0.0.1:8080 ")
            ).profile.clusterApiUrl,
            "http://127.0.0.1:8080",
        )

    def test_retiredTargetFlagsDeriveNoTargetAndAreRecorded(self) -> None:
        self._logCase("test_retiredTargetFlagsDeriveNoTargetAndAreRecorded")
        self._withClusterApiUrlEnv(None)
        profile = resolveRuntimeConfig(
            self._namespace(
                target="192.168.49.2",
                flow_server="tcp://10.0.0.1:50070",
                config_service="tcp://10.0.0.1:50074",
            )
        ).profile

        self.assertEqual(
            profile.retiredTargetFlags, ("--target", "--flow-server", "--config-service")
        )
        # Nothing is derived from them: there is no Flow Server or Config
        # Query target on the profile at all.
        self.assertFalse(hasattr(profile, "flowServerTarget"))
        self.assertFalse(hasattr(profile, "configServiceTarget"))
        self.assertEqual(profile.clusterApiUrl, "")
        self.assertEqual(resolveRuntimeConfig(self._namespace()).profile.retiredTargetFlags, ())

    def test_theAuthorityKnobDefaultsToFakeAndIsOverriddenByItsFlag(self) -> None:
        """Which authority the cluster was deployed with, carried on the profile.

        It decides where `jobs submit` gets a capability token -- the
        cluster's stored fixed token, or a Capability Token Service token the
        submitter passes in.
        """
        self._logCase(
            "test_theAuthorityKnobDefaultsToFakeAndIsOverriddenByItsFlag: "
            "the identity authority knob is the profile's, and defaults to fake"
        )
        derived = resolveRuntimeConfig(self._namespace())
        self.assertEqual(derived.profile.serviceIdentityAuthority, "fake")

        managed = resolveRuntimeConfig(
            self._namespace(service_identity_authority="lumesof")
        )
        self.assertEqual(managed.profile.serviceIdentityAuthority, "lumesof")



class DirectClusterKubectlTest(unittest.TestCase):
    """The kubectl `jobs logs` runs for a `--cluster` this machine records.

    The record is written by the real deploy recorder into a throwaway
    `LUMESOF_CONFIG_DIR`; the argv is parsed by the real root parser and
    resolved by the real `resolveRuntimeConfig`; the kubectl that runs is a
    recording script on `LUMECTL_KUBECTL_BIN`, the tool seam `jobs logs` uses.
    The cluster API half of `jobs logs` (the job's status and app id) is not
    run: the namespace and context come only from the runtime config.
    """

    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO, force=True)
        tempDir = tempfile.TemporaryDirectory(prefix="profile_test_")
        self.addCleanup(tempDir.cleanup)
        self._dir = Path(tempDir.name)
        self._setEnv(local_state.CONFIG_DIR_ENV_VAR, str(self._dir))
        self._argvFile = self._dir / "kubectl_argv.txt"
        kubectl = self._dir / "kubectl"
        kubectl.write_text(f'#!/usr/bin/env bash\nprintf \'%s\\n\' "$@" >"{self._argvFile}"\n')
        kubectl.chmod(kubectl.stat().st_mode | stat.S_IXUSR)
        self._setEnv("LUMECTL_KUBECTL_BIN", str(kubectl))
        # A local cluster deployed before the control namespace became
        # `actgraph`, recorded as the deploy recorder records every deploy.
        LocalStateDeployRecorder(self._dir).recordDeployStart(
            clusterUuid=str(uuid.uuid4()),
            name="minikube",
            providerId="local",
            # Neither is the profile default (`minikube`, `actgraph`), so the
            # assertions below can only pass if both come from the record.
            kubeContext="kind-recorded",
            namespace="lumeflow-local",
            clusterApiUrl="http://127.0.0.1:8080",
            serviceIdentityAuthority="fake",
            deployInputs={"namespace": "lumeflow-local", "kube_context": "kind-recorded"},
        )

    def _setEnv(self, name: str, value: str) -> None:
        previous = os.environ.get(name)
        os.environ[name] = value
        if previous is None:
            self.addCleanup(os.environ.pop, name, None)
        else:
            self.addCleanup(os.environ.__setitem__, name, previous)

    def _jobsLogsKubectlArgv(self, *flags: str) -> list[str]:
        args = buildParser().parse_args(
            [*flags, "jobs", "logs", "--cluster", "minikube", "--job-id", str(uuid.uuid4())]
        )
        runtimeConfig = resolveRuntimeConfig(args)
        collectKubectlLogSnapshot(
            buildKubectlContext(runtimeConfig),
            component="flow-server",
            resourceRef=_jobLogSourceToResource()["flow-server"],
            tail=args.tail,
            since=args.since,
        )
        return self._argvFile.read_text().splitlines()

    def test_jobsLogsReadsTheRecordedClustersNamespaceAndContext(self) -> None:
        argv = self._jobsLogsKubectlArgv()
        logging.info(f"jobs logs kubectl argv: {argv}")

        self.assertEqual(argv[:4], ["--context", "kind-recorded", "-n", "lumeflow-local"])
        self.assertIn("logs", argv)

    def test_anExplicitNamespaceStillWins(self) -> None:
        argv = self._jobsLogsKubectlArgv("--namespace", "override-ns", "--kube-context", "kind-x")
        logging.info(f"jobs logs kubectl argv: {argv}")

        self.assertEqual(argv[:4], ["--context", "kind-x", "-n", "override-ns"])


if __name__ == "__main__":
    runTests()
