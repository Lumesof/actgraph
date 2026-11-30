import contextlib
import dataclasses
import io
import json
import logging
import os
from pathlib import Path
import tempfile
import unittest

import yaml

from lumecode.actgraph.cluster.cluster_shape import loadBuiltinShape
from lumecode.actgraph.cluster.shape_adjustments import adjustShapeForProvider
from lumecode.actgraph.cluster import materialize_cluster_manifests_main
from lumecode.actgraph.cluster.materialize_cluster_manifests import (
    materializeClusterManifests,
    normalizeExecutorType,
)
from lumecode.actgraph.cluster.components import (
    DEPLOY_REVISION_ANNOTATION,
    DEPLOY_REVISION_UNSET,
)
from lumecode.actgraph.cluster.deployment_plan_executor import (
    DeploymentPlan,
    DeploymentPlanExecutor,
    loadDeploymentPlan,
)
from lumecode.actgraph.cluster.errors import UnsupportedProviderCapabilityError
from lumecode.actgraph.cluster.models import KubeApiEndpoint, MaterializeClusterManifestsRequest
from lumecode.actgraph.cluster.oci_registry import (
    LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY_ENV,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    kubernetes_identity as kubernetesIdentity,
)

logging.basicConfig(level=logging.INFO)


# A managed environment's token environment, staging's, as a `lumesof`-mode
# render reads it from its process environment (unified design §4.5).
_LUMESOF_ENVIRONMENT = {
    "LUMESOF_SIM_ISSUER": "https://sim.api.lumesof-staging.dev",
    "LUMESOF_CTS_ISSUER": "https://cts.api.lumesof-staging.dev",
    "LUMESOF_ORDINARY_AUDIENCE": "lumesof-staging.dev",
    "LUMESOF_IDENTITY_AUDIENCE": "identity.lumesof-staging.dev",
    "LUMESOF_SERVICES_AUDIENCE": "services.lumesof-staging.dev",
}


class MaterializeClusterManifestsMainTests(unittest.TestCase):
    def _setEnv(self, name: str, value: str) -> None:
        """Set an environment variable for this test, restoring it after."""
        previous = os.environ.get(name)
        os.environ[name] = value

        def _restore() -> None:
            if previous is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = previous

        self.addCleanup(_restore)

    def test_buildParserParsesRequiredFlags(self) -> None:
        parser = materialize_cluster_manifests_main.buildParser()
        args = parser.parse_args(
            [
                "--profile=local",
                "--output-dir=/tmp/out",
            ]
        )
        self.assertEqual(args.profile, "local")
        self.assertEqual(args.output_dir, "/tmp/out")
        self.assertTrue(args.emit_merged_bundle)
        # Kubernetes is the only executor; the parser has no flag to select one.
        self.assertFalse(hasattr(args, "executor_type"))
        # The built-in `test` shape unless `--shape` names another.
        self.assertEqual(args.shape, "test")

    def test_buildParserRejectsTheRemovedExecutorTypeFlag(self) -> None:
        """`--executor-type` is an unknown argument: Kubernetes is the only executor.

        `materialize_cluster_manifests_main` is reachable without lumectl -- the
        deploy orchestrator calls the library, and this binary is run directly to
        render manifests for inspection -- so the flag has to be gone here as
        well as in the CLI that usually drives it.
        """
        parser = materialize_cluster_manifests_main.buildParser()
        # The positive control: the same argv without the flag parses.
        parser.parse_args(["--profile=local", "--output-dir=/tmp/out"])
        stream = io.StringIO()

        with contextlib.redirect_stderr(stream):
            with self.assertRaises(SystemExit):
                parser.parse_args(
                    [
                        "--profile=local",
                        "--output-dir=/tmp/out",
                        "--executor-type=kubernetes",
                    ]
                )

        message = stream.getvalue()
        self.assertIn("unrecognized arguments", message)
        self.assertIn("--executor-type", message)

    def test_theCtsBaseUrlFlagReachesTheRequest(self) -> None:
        """`--cts-base-url` is what the Security Controller is rendered with."""
        parser = materialize_cluster_manifests_main.buildParser()
        args = parser.parse_args(
            [
                "--profile=local",
                "--output-dir=/tmp/out",
                "--service-identity-authority=lumesof",
                "--cts-base-url=https://cts.example.dev",
            ]
        )

        request = materialize_cluster_manifests_main.requestFromArgs(
            args=args, environ=_LUMESOF_ENVIRONMENT
        )

        self.assertIsInstance(request, MaterializeClusterManifestsRequest)
        self.assertEqual(request.cts_base_url, "https://cts.example.dev")
        # The token environment comes from the process environment, read
        # through `readTokenEnv` (unified design §4.5), never from a flag.
        self.assertEqual(request.token_env.asEnvironment(), _LUMESOF_ENVIRONMENT)

    def test_lumesofModeRefusesAMissingTokenVariableNamingIt(self) -> None:
        parser = materialize_cluster_manifests_main.buildParser()
        args = parser.parse_args(
            [
                "--profile=local",
                "--output-dir=/tmp/out",
                "--service-identity-authority=lumesof",
            ]
        )
        for name in _LUMESOF_ENVIRONMENT:
            with self.subTest(missing=name):
                environ = {k: v for k, v in _LUMESOF_ENVIRONMENT.items() if k != name}
                with self.assertRaises(ValueError) as raised:
                    materialize_cluster_manifests_main.requestFromArgs(args=args, environ=environ)
                self.assertIn(f"{name} is required", str(raised.exception))
        # `fake` mode reads none: the renderer owns the fake set.
        fake = materialize_cluster_manifests_main.requestFromArgs(
            args=parser.parse_args(["--profile=local", "--output-dir=/tmp/out"]), environ={}
        )
        self.assertIsNone(fake.token_env)
        # And without the flag nothing is invented: the default is empty.
        self.assertEqual(
            materialize_cluster_manifests_main.requestFromArgs(
                args=parser.parse_args(["--profile=local", "--output-dir=/tmp/out"])
            ).cts_base_url,
            "",
        )

    def test_theKubeApiEndpointFlagParsesIpv4AndBracketedIpv6(self) -> None:
        """`--kube-api-endpoint` reaches the request as `KubeApiEndpoint`s, in
        order: `IP:PORT` and `[IPv6]:PORT`."""
        parser = materialize_cluster_manifests_main.buildParser()
        request = materialize_cluster_manifests_main.requestFromArgs(
            args=parser.parse_args(
                [
                    "--profile=local",
                    "--output-dir=/tmp/out",
                    "--kube-api-endpoint=10.0.0.11:6443",
                    "--kube-api-endpoint=[2001:db8::1]:443",
                ]
            )
        )
        self.assertEqual(
            request.cluster_api_kube_api_endpoints,
            (
                KubeApiEndpoint(ip="10.0.0.11", port=6443),
                KubeApiEndpoint(ip="2001:db8::1", port=443),
            ),
        )

    def test_aMalformedKubeApiEndpointIsRefused(self) -> None:
        parser = materialize_cluster_manifests_main.buildParser()
        for value in (
            "10.0.0.11",  # no port
            "10.0.0.11:",  # empty port
            "10.0.0.11:0",  # out of range
            "10.0.0.11:65536",  # out of range
            "2001:db8::1:2",  # unbracketed IPv6: address, or address and port?
            "[2001:db8::1]",  # bracketed, no port
            "[10.0.0.11]:443",  # brackets around IPv4
            "kubernetes.default:443",  # a name, not an address
            "10.0.0.0/24:443",  # a CIDR
        ):
            with self.subTest(value=value):
                args = parser.parse_args(
                    ["--profile=local", "--output-dir=/tmp/out", f"--kube-api-endpoint={value}"]
                )
                with self.assertRaises(ValueError) as raised:
                    materialize_cluster_manifests_main.requestFromArgs(args=args)
                self.assertIn("--kube-api-endpoint", str(raised.exception))
                self.assertIn(repr(value), str(raised.exception))

    def test_theLoreHostFlagReachesTheRequest(self) -> None:
        parser = materialize_cluster_manifests_main.buildParser()
        request = materialize_cluster_manifests_main.requestFromArgs(
            args=parser.parse_args(
                [
                    "--profile=local",
                    "--output-dir=/tmp/out",
                    "--oci-registry-lore-host=lore.example.test",
                ]
            )
        )
        self.assertEqual(request.oci_registry_lore_host, "lore.example.test")
        self.assertEqual(
            materialize_cluster_manifests_main.requestFromArgs(
                args=parser.parse_args(["--profile=local", "--output-dir=/tmp/out"])
            ).oci_registry_lore_host,
            "",
        )

    def test_theScpApiBaseUrlFlagIsUnknown(self) -> None:
        """`--scp-api-base-url` is gone: the Security Controller no longer
        accepts it, so this entry point refuses it as an unrecognized argument
        rather than rendering a flag the Pod would exit on."""
        parser = materialize_cluster_manifests_main.buildParser()
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            parser.parse_args(
                [
                    "--profile=local",
                    "--output-dir=/tmp/out",
                    "--scp-api-base-url=https://scp-api.example.dev",
                ]
            )
        logging.info("refused: %s", stderr.getvalue().strip())
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("unrecognized arguments: --scp-api-base-url", stderr.getvalue())
        self.assertFalse(
            hasattr(
                materialize_cluster_manifests_main.requestFromArgs(
                    args=parser.parse_args(["--profile=local", "--output-dir=/tmp/out"])
                ),
                "scp_api_base_url",
            )
        )

    def test_aMalformedSidecarAliasIsRefusedBeforeAnythingIsWritten(self) -> None:
        """The binary runs the deploy's image pre-flight (`validateImageOverrides`)
        before it materializes. It renders only built-in shapes, whose sidecar
        role is always its symbol, so the reachable refusal is a malformed
        `--executor-sidecar-image`; the pre-flight's source, not the render's
        `provider binding`, shows which check refused it."""
        with tempfile.TemporaryDirectory() as output_dir:
            with self.assertRaises(ValueError) as caught:
                materialize_cluster_manifests_main.main(
                    [
                        "--profile=local",
                        f"--output-dir={output_dir}",
                        "--namespace=lumeflow-local",
                        "--public-host=192.168.49.2",
                        "--service-identity-authority=fake",
                        "--executor-sidecar-image=Bad/Sidecar",
                    ]
                )
            logging.info("sidecar alias refusal: %s", caught.exception)
            self.assertIn("--executor-sidecar-image Bad/Sidecar", str(caught.exception))
            self.assertEqual("image override", caught.exception.source)
            self.assertEqual(sorted(os.listdir(output_dir)), [])

    def test_aFakeModeRenderCarriesTheLoreFlagAndNoImagePullConnectionsConfigMap(
        self,
    ) -> None:
        """Through `main`, the builder and the component, to the written manifest.

        `--oci-registry-lore-host` becomes the Security Controller's
        `--lore-registry-host` (design §8.7), and no `image-pull-connections`
        ConfigMap is written with or without it.
        """
        for loreArgs, expectFlags in (
            (
                ["--oci-registry-lore-host=lore.example.test"],
                ["--lore-registry-host=lore.example.test"],
            ),
            ([], []),
        ):
            with self.subTest(loreArgs=loreArgs):
                with tempfile.TemporaryDirectory() as output_dir:
                    exit_code = materialize_cluster_manifests_main.main(
                        [
                            "--profile=local",
                            f"--output-dir={output_dir}",
                            "--namespace=lumeflow-local",
                            "--public-host=192.168.49.2",
                            "--service-identity-authority=fake",
                            *loreArgs,
                        ]
                    )
                    self.assertEqual(exit_code, 0)
                    docs = self._loadYamlDocs(
                        Path(output_dir) / "manifests" / "all-resources.yaml"
                    )
                self.assertEqual(
                    [
                        doc
                        for doc in docs
                        if doc.get("kind") == "ConfigMap"
                        and doc["metadata"]["name"] == "image-pull-connections"
                    ],
                    [],
                )
                deployments = [
                    doc
                    for doc in docs
                    if doc.get("kind") == "Deployment"
                    and doc["metadata"]["name"] == "security-controller"
                ]
                self.assertEqual(len(deployments), 1)
                args = deployments[0]["spec"]["template"]["spec"]["containers"][0][
                    "args"
                ]
                self.assertEqual(
                    [
                        arg
                        for arg in args
                        if arg.startswith(
                            ("--lore-registry-host", "--scp-api-base-url")
                        )
                    ],
                    expectFlags,
                )

    def test_aLoreHostWithASchemeIsRefusedAndRendersNothing(self) -> None:
        """The validator `lumectl` deploy runs is not bypassed by this entry point.

        `https://x/` would become a `--lore-registry-host` key that matches no
        image reference, so the render is refused before anything is written.
        """
        with tempfile.TemporaryDirectory() as output_dir:
            with self.assertRaises(ValueError) as caught:
                materialize_cluster_manifests_main.main(
                    [
                        "--profile=local",
                        f"--output-dir={output_dir}",
                        "--namespace=lumeflow-local",
                        "--public-host=192.168.49.2",
                        "--service-identity-authority=fake",
                        "--oci-registry-lore-host=https://x/",
                    ]
                )
            self.assertIn("--oci-registry-lore-host", str(caught.exception))
            self.assertIn("https://x/", str(caught.exception))
            self.assertEqual(sorted(os.listdir(output_dir)), [])

    def test_theRemovedCapabilityJwksFileFlagIsRejectedByTheParser(self) -> None:
        """The capability keys come from the CTS now, not from a pinned file.

        A stale invocation still naming the file has to fail loudly rather
        than render a cluster whose trust silently lost what it asked for.
        """
        parser = materialize_cluster_manifests_main.buildParser()
        # The positive control: the same argv without the flag parses.
        parser.parse_args(["--profile=local", "--output-dir=/tmp/out"])
        stream = io.StringIO()

        with contextlib.redirect_stderr(stream):
            with self.assertRaises(SystemExit):
                parser.parse_args(
                    [
                        "--profile=local",
                        "--output-dir=/tmp/out",
                        "--capability-jwks-file=/tmp/capability-jwks.json",
                    ]
                )

        message = stream.getvalue()
        self.assertIn("unrecognized arguments", message)
        self.assertIn("--capability-jwks-file", message)

    def test_normalizeExecutorTypeRejectsTheRemovedLocalExecutorType(self) -> None:
        """The library refuses it too, not only the flag parser.

        `materializeClusterManifests` is called with a request the deploy
        orchestrator builds, which never passes through this binary's argparse.
        A `choices` tuple alone would leave that path accepting `local`.
        """
        with self.assertRaises(ValueError) as caught:
            normalizeExecutorType(executor_type="local")

        self.assertIn("Unsupported executor type: local", str(caught.exception))
        self.assertIn("Supported executor types: kubernetes", str(caught.exception))

    def test_requestFromArgsMapsFlagsToRequest(self) -> None:
        parser = materialize_cluster_manifests_main.buildParser()
        args = parser.parse_args(
            [
                "--profile=gke",
                "--output-dir=/tmp/out",
                "--cluster-id=22222222-2222-2222-2222-222222222222",
                "--cluster-name=test-cluster",
                "--namespace=test-namespace",
                "--image-tag=test-tag",
                "--public-host=10.0.0.5",
                "--external-host=34.10.20.30",
                "--internal-host=10.128.0.12",
                "--oci-registry-type=gcr",
                "--shape=standard",
                "--no-emit-merged-bundle",
            ]
        )

        request = materialize_cluster_manifests_main.requestFromArgs(args=args)

        self.assertEqual(request.profile, "gke")
        self.assertEqual(request.output_dir, "/tmp/out")
        self.assertEqual(request.cluster_id, "22222222-2222-2222-2222-222222222222")
        self.assertEqual(request.cluster_name, "test-cluster")
        self.assertEqual(request.namespace, "test-namespace")
        self.assertEqual(request.image_tag, "test-tag")
        self.assertEqual(request.public_host, "10.0.0.5")
        self.assertEqual(request.external_hosts, ("34.10.20.30",))
        self.assertEqual(request.internal_hosts, ("10.128.0.12",))
        self.assertEqual(request.oci_registry_type, "gcr")
        self.assertEqual(request.executor_type, "kubernetes")
        self.assertFalse(request.emit_merged_bundle)
        self.assertEqual(request.shape, loadBuiltinShape("standard"))

    def test_kubernetesExecutorFlagsMapToTheRequest(self) -> None:
        parser = materialize_cluster_manifests_main.buildParser()
        args = parser.parse_args(
            [
                "--profile=gke",
                "--output-dir=/tmp/out",
                "--executor-sidecar-image=registry.example/sidecar@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "--executor-runtime-class=gvisor",
                "--executor-sidecar-cpu-request=500m",
                "--executor-sidecar-memory-request=1Gi",
                "--executor-sidecar-cpu-limit=2",
                "--executor-sidecar-memory-limit=4Gi",
                "--executor-operator-pod-range-name=test-operator-pods",
            ]
        )

        request = materialize_cluster_manifests_main.requestFromArgs(args=args)

        self.assertEqual(request.executor_type, "kubernetes")
        self.assertEqual(
            request.executor_sidecar_image, "registry.example/sidecar@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        )
        self.assertEqual(request.executor_runtime_class, "gvisor")
        for retired in (
            "executor_operator_cpu_request",
            "executor_operator_memory_request",
            "executor_operator_cpu_limit",
            "executor_operator_memory_limit",
            "substrate_quorum",
            "flow_db_ha_profile",
            "executor_operator_node_pool",
        ):
            self.assertFalse(hasattr(request, retired), retired)
        self.assertEqual(request.executor_sidecar_cpu_request, "500m")
        self.assertEqual(request.executor_sidecar_memory_request, "1Gi")
        self.assertEqual(request.executor_sidecar_cpu_limit, "2")
        self.assertEqual(request.executor_sidecar_memory_limit, "4Gi")
        self.assertEqual(
            request.executor_operator_pod_range_name, "test-operator-pods"
        )

    def test_mainMaterializesKubernetesExecutorOutputs(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            exit_code = materialize_cluster_manifests_main.main(
                [
                    "--profile=local",
                    f"--output-dir={output_dir}",
                    "--namespace=lumeflow-local",
                    "--public-host=192.168.49.2",
                ]
            )
            self.assertEqual(exit_code, 0)
            docs = self._loadYamlDocs(
                Path(output_dir) / "manifests" / "all-resources.yaml"
            )

        namespaces = {
            str(doc["metadata"]["name"])
            for doc in docs
            if doc.get("kind") == "Namespace"
        }
        # The control namespace and the legacy operator namespace. Identity
        # namespaces are created by the Security Controller at admission, so the
        # manifest tree carries none of them; the legacy one is rendered here
        # because Flow Server places operator Pods in it while no Security
        # Controller is configured, and it goes away with that bypass.
        self.assertEqual(namespaces, {"lumeflow-local", "lumeflow-local-operators"})
        # The legacy namespace's own policies, plus the Security Controller's
        # ingress allowance, which every cluster now renders -- the default
        # authority is `fake`, so this render gets an authority, a Security
        # Controller and its policy. The identity-namespace policies are not
        # here: they are rendered per namespace at run time, from the same
        # `namespace_posture` renderer the legacy ones came from.
        policyNames = {
            str(doc["metadata"]["name"])
            for doc in docs
            if doc.get("kind") == "NetworkPolicy"
        }
        self.assertEqual(
            policyNames,
            {
                "lumeflow-operator-default-deny",
                "lumeflow-operator-egress",
                "security-controller-api-ingress",
                # The control namespace's own (boundary design section 13).
                "control-default-deny-ingress",
                "cluster-api-ingress",
                "cluster-api-egress",
                "flow-server-ingress",
                "config-query-server-ingress",
                "opnet-server-ingress",
                "opnet-substrate-ingress",
                "executor-control-ingress",
                "flow-db-ingress",
                "fake-identity-authority-ingress",
            },
        )
        registry = next(
            doc
            for doc in docs
            if doc.get("kind") == "ConfigMap"
            and doc["metadata"]["name"] == "cluster-config-export-registry"
        )
        registryPayload = registry["data"]["registry.yaml"]
        self.assertIn(kubernetesIdentity.SIDECAR_IMAGE_CONFIG_KEY, registryPayload)
        for configKey in kubernetesIdentity.REQUIRED_OPERATOR_RESOURCE_CONFIG_KEYS:
            self.assertIn(configKey, registryPayload)

    def test_theOperatorResourcesAreTheShapesDefaultOperatorResources(self) -> None:
        for name in ("test", "small", "standard"):
            with self.subTest(shape=name):
                with tempfile.TemporaryDirectory() as output_dir:
                    argv = ["--profile=gke", f"--output-dir={output_dir}", f"--shape={name}"]
                    exit_code = materialize_cluster_manifests_main.main(argv)
                    self.assertEqual(exit_code, 0)
                    docs = self._loadYamlDocs(Path(output_dir) / "manifests" / "all-resources.yaml")
                registry = next(
                    doc
                    for doc in docs
                    if doc.get("kind") == "ConfigMap"
                    and doc["metadata"]["name"] == "cluster-config-export-registry"
                )
                exported = {
                    entry["key"]: entry["value"]
                    for entry in yaml.safe_load(registry["data"]["registry.yaml"])["exports"]
                }
                operator = loadBuiltinShape(name).spec.operators.defaultResources
                self.assertEqual(exported[kubernetesIdentity.OPERATOR_CPU_REQUEST_CONFIG_KEY], operator.requests.cpu)
                self.assertEqual(exported[kubernetesIdentity.OPERATOR_MEMORY_REQUEST_CONFIG_KEY], operator.requests.memory)
                self.assertEqual(exported[kubernetesIdentity.OPERATOR_CPU_LIMIT_CONFIG_KEY], operator.limits.cpu)
                self.assertEqual(exported[kubernetesIdentity.OPERATOR_MEMORY_LIMIT_CONFIG_KEY], operator.limits.memory)

    def test_smallRendersDurableOnGkeAndIsRefusedNotWeakenedElsewhere(self) -> None:
        # GKE renders `small`'s durable Flow DB on its regional class. The
        # binary applies no provider adjustment, so local and kubeconfig, which
        # have no replicated storage, refuse it rather than render an
        # unreplicated volume under the durable name.
        with tempfile.TemporaryDirectory() as output_dir:
            exit_code = materialize_cluster_manifests_main.main(
                ["--profile=gke", f"--output-dir={output_dir}", "--shape=small"]
            )
            self.assertEqual(exit_code, 0)
            docs = self._loadYamlDocs(Path(output_dir) / "manifests" / "all-resources.yaml")
        (statefulSet,) = [
            doc for doc in docs if doc.get("kind") == "StatefulSet" and doc["metadata"]["name"] == "flow-db-rw"
        ]
        self.assertEqual(
            statefulSet["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"],
            "lumesof-flow-db-regional",
        )
        self.assertIn("lumesof-flow-db-regional", [doc["metadata"]["name"] for doc in docs if doc.get("kind") == "StorageClass"])

        for profile, extra in (("local", []), ("kubeconfig", ["--stateful-storage-class=fast-ssd"])):
            with self.subTest(profile=profile), tempfile.TemporaryDirectory() as output_dir:
                with self.assertRaises(ValueError) as caught:
                    materialize_cluster_manifests_main.main(
                        [f"--profile={profile}", f"--output-dir={output_dir}", "--shape=small", *extra]
                    )
                logging.info(f"small on {profile}: {caught.exception}")
                self.assertIn("'durable'", str(caught.exception))
                self.assertIn(f"provider {profile!r}", str(caught.exception))

    def test_theRetiredSizingFlagsAreUnknownArguments(self) -> None:
        parser = materialize_cluster_manifests_main.buildParser()
        for flag in (
            "--opnet-quorum=2/3",
            "--executor-operator-cpu-request=250m",
            "--executor-operator-memory-request=512Mi",
            "--executor-operator-cpu-limit=1",
            "--executor-operator-memory-limit=1Gi",
        ):
            with self.subTest(flag=flag):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit):
                        parser.parse_args(["--profile=local", "--output-dir=/tmp/out", flag])
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                parser.parse_args(["--profile=local", "--output-dir=/tmp/out", "--shape=huge"])

    def test_mainMaterializesClusterOutputs(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            self._setEnv(
                LUMEFLOW_CLUSTER_PROD_OCI_REGISTRY_ENV,
                "us-central1-docker.pkg.dev/custom/prod-registry",
            )
            exit_code = materialize_cluster_manifests_main.main(
                [
                    "--profile=local",
                    f"--output-dir={output_dir}",
                    "--cluster-id=11111111-1111-1111-1111-111111111111",
                    "--cluster-name=lumeflow-local-cluster",
                    "--namespace=lumeflow-local",
                    "--image-tag=test-tag",
                    "--public-host=192.168.49.2",
                    "--oci-registry-type=none",
                    # Kubernetes is the only executor a manifest can name
                    # now: executor-control has no local mode, and the VM
                    # executor is gone. The operator resource settings have
                    # no defaults, so they are stated here even though the
                    # subject of this test is the materialized output rather
                    # than the executor.
                    "--shape=test",
                ]
            )
            self.assertEqual(exit_code, 0)
            all_resources_path = Path(output_dir) / "manifests" / "all-resources.yaml"
            manifest_path = Path(output_dir) / "materialization_manifest.json"
            deployment_plan_path = Path(output_dir) / "deployment_plan.json"
            self.assertTrue(all_resources_path.exists())
            self.assertTrue(manifest_path.exists())
            self.assertTrue(deployment_plan_path.exists())
            docs = self._loadYamlDocs(all_resources_path)
            self._resourceByKindAndName(docs, kind="Deployment", name="flow-server")
            self._resourceByKindAndName(docs, kind="Deployment", name="opnet-server")
            self._resourceByKindAndName(docs, kind="Deployment", name="opnet-substrate-replica0")
            self._resourceByKindAndName(docs, kind="Deployment", name="config-query-server")
            flow_server = self._resourceByKindAndName(docs, kind="Deployment", name="flow-server")
            flow_server_image = flow_server["spec"]["template"]["spec"]["containers"][0]["image"]
            self.assertTrue(
                str(flow_server_image).startswith("us-central1-docker.pkg.dev/custom/prod-registry/"),
            )
            # The two in-cluster OTel collectors are gone: GKE Cloud Logging
            # picks the services' JSON stdout up directly, so nothing renders a
            # collector Deployment any more.
            deployment_names = {
                doc["metadata"]["name"]
                for doc in docs
                if doc.get("kind") == "Deployment"
            }
            self.assertNotIn("lumeflow-otel-collector", deployment_names)
            self.assertNotIn("operator-otel-collector", deployment_names)
            export_bundle_component_manifest = (
                Path(output_dir) / "manifests" / "components" / "config-query-export-bundle.yaml"
            )
            export_bundle_docs = self._loadYamlDocs(export_bundle_component_manifest)
            self._resourceByKindAndName(
                export_bundle_docs,
                kind="ConfigMap",
                name="cluster-config-export-registry",
            )
            self._resourceByKindAndName(
                export_bundle_docs,
                kind="ConfigMap",
                name="config-query-server-manifest-bundle",
            )
            registry_config_map = self._resourceByKindAndName(
                export_bundle_docs,
                kind="ConfigMap",
                name="cluster-config-export-registry",
            )
            registry_payload = yaml.safe_load(registry_config_map["data"]["registry.yaml"])
            braft_node_control_target_entry = self._registryEntryByKey(
                registry_payload=registry_payload,
                key="opnet.substrate.node_control_target",
            )
            # The in-cluster Services, namespace-qualified, on the local
            # provider too: no OpNet address names the node or a NodePort
            # (boundary design section 13).
            self.assertEqual(
                braft_node_control_target_entry["value"],
                "tcp://opnet-substrate-node.lumeflow-local:50062",
            )
            braft_data_plane_target_entry = self._registryEntryByKey(
                registry_payload=registry_payload,
                key="opnet.substrate.data_plane_target",
            )
            self.assertEqual(
                braft_data_plane_target_entry["value"],
                "tcp://opnet-substrate-node.lumeflow-local:50062",
            )
            self.assertNotIn(
                "opnet.substrate.data_plane_targets",
                {entry["key"] for entry in registry_payload["exports"]},
            )
            opnet_operator_target_entry = self._registryEntryByKey(
                registry_payload=registry_payload,
                key="opnet.operator_target",
            )
            self.assertEqual(
                opnet_operator_target_entry["value"],
                "tcp://opnet-server.lumeflow-local:50052",
            )
            executor_type_entry = self._registryEntryByKey(
                registry_payload=registry_payload,
                key="executor.type",
            )
            self.assertEqual(executor_type_entry["value"], "kubernetes")

            deployment_plan = json.loads(deployment_plan_path.read_text(encoding="utf-8"))
            step_index_by_component = {
                step["component_id"]: step["step_index"] for step in deployment_plan["steps"]
            }
            self.assertLess(
                step_index_by_component["config-query-export-bundle"],
                step_index_by_component["config-query-server"],
            )
            # flow-db and opnet-substrate read no Config Query value, so neither
            # waits for Config Query Server; the services that read it do.
            steps_by_component = {step["component_id"]: step for step in deployment_plan["steps"]}
            self.assertNotIn("config-query-server", steps_by_component["flow-db"]["dependencies"])
            self.assertNotIn("config-query-server", steps_by_component["opnet-substrate"]["dependencies"])
            self.assertLess(step_index_by_component["config-query-server"], step_index_by_component["opnet-server"])
            self.assertLess(step_index_by_component["config-query-server"], step_index_by_component["flow-server"])
            # Planned no later than Config Query Server: they deploy alongside
            # the bundle and the Config Query rollout, not after it.
            waves = _planWaves(plan=loadDeploymentPlan(plan_path=deployment_plan_path))
            for component_id in ("flow-db", "opnet-substrate"):
                self.assertLessEqual(
                    _waveOf(waves=waves, component_id=component_id),
                    _waveOf(waves=waves, component_id="config-query-server"),
                )
            self.assertLess(step_index_by_component["flow-db"], step_index_by_component["flow-db-bootstrap"])
            self.assertLess(step_index_by_component["opnet-substrate"], step_index_by_component["opnet-server"])
            self.assertLess(step_index_by_component["flow-db"], step_index_by_component["opnet-server"])
            self.assertLess(step_index_by_component["flow-db"], step_index_by_component["executor-control"])
            self.assertLess(step_index_by_component["flow-db-bootstrap"], step_index_by_component["flow-server"])
            # The Security database is created on the flow instance and then
            # migrated, so both order after flow-db and after each other.
            self.assertLess(
                step_index_by_component["runtime-config"],
                step_index_by_component["security-db-create"],
            )
            self.assertLess(
                step_index_by_component["flow-db"], step_index_by_component["security-db-create"]
            )
            self.assertLess(
                step_index_by_component["security-db-create"],
                step_index_by_component["security-db-migrate"],
            )

            step_by_component = {
                step["component_id"]: step for step in deployment_plan["steps"]
            }
            self.assertEqual(
                step_by_component["config-query-server"]["wait_rules"][0]["wait_type"],
                "deployment_rollout",
            )
            self.assertEqual(step_by_component["config-query-server"]["stabilization_seconds"], 10)
            self.assertEqual(step_by_component["flow-db"]["wait_rules"][0]["wait_type"], "statefulset_rollout")
            self.assertEqual(step_by_component["flow-db"]["stabilization_seconds"], 10)
            self.assertEqual(
                step_by_component["flow-db-bootstrap"]["wait_rules"][0]["wait_type"],
                "job_complete",
            )
            self.assertEqual(
                step_by_component["security-db-create"]["wait_rules"][0]["wait_type"],
                "job_complete",
            )
            self.assertEqual(
                step_by_component["security-db-migrate"]["wait_rules"][0]["wait_type"],
                "job_complete",
            )
            security_db_migrate = self._resourceByKindAndName(
                docs, kind="Job", name="security-db-migrate"
            )
            self.assertEqual(
                security_db_migrate["spec"]["template"]["spec"]["containers"][0]["image"],
                "us-central1-docker.pkg.dev/custom/prod-registry/"
                "lumecode-crdb-schemas-security_controller-"
                "security_controller_migration_runner_oci_image:test-tag",
            )
            self.assertEqual(step_by_component["executor-control"]["stabilization_seconds"], 10)
            self.assertEqual(step_by_component["flow-server"]["stabilization_seconds"], 10)

    def test_kubeconfigProfileRendersAPortableClusterWithClaimedSubstrate(self) -> None:
        """The bring-your-own-cluster render, with nothing cloud-specific in it.

        A cluster reached through a kubeconfig context has no cloud load
        balancer controller, no gVisor RuntimeClass, and no GKE Workload
        Identity. Each of those renders without error and fails only in the
        cluster -- a LoadBalancer Service sits Pending, a Pod naming an absent
        RuntimeClass never schedules -- so the render is what has to be pinned.
        """
        docs = self._materializeKubeconfigCluster(extra_argv=[])

        self._assertPortableRender(docs=docs)
        substrateClaims = self._substrateClaimNames(docs=docs)
        self.assertTrue(
            substrateClaims,
            "Without --ephemeral-substrate the substrate keeps its claims; "
            f"rendered PersistentVolumeClaims: {self._claimNames(docs=docs)}",
        )
        substrateVolumes = self._substrateVolumes(docs=docs)
        self.assertTrue(substrateVolumes)
        for volume in substrateVolumes:
            self.assertIn("persistentVolumeClaim", volume)
        # The class the preflight resolved reaches the claim it was resolved for.
        for claim in self._resourcesOfKind(docs=docs, kind="PersistentVolumeClaim"):
            if str(claim["metadata"]["name"]) in substrateClaims:
                self.assertEqual(claim["spec"]["storageClassName"], "fast-ssd")

    def test_theSubstrateMaxDeliveryAttemptsFlagReachesEverySubstrateReplica(self) -> None:
        defaultDocs = self._materializeKubeconfigCluster(extra_argv=[])
        for args in self._substrateContainerArgs(docs=defaultDocs):
            self.assertIn("--braft_opnet_state_machine_max_delivery_attempts=10", args)

        docs = self._materializeKubeconfigCluster(
            extra_argv=["--substrate-max-delivery-attempts=5"]
        )
        for args in self._substrateContainerArgs(docs=docs):
            self.assertIn("--braft_opnet_state_machine_max_delivery_attempts=5", args)

    def test_requestFromArgsRefusesOutOfRangeMaxDeliveryAttempts(self) -> None:
        parser = materialize_cluster_manifests_main.buildParser()
        for value in ("-1", "2147483648"):
            args = parser.parse_args(
                [
                    "--profile=local",
                    "--output-dir=/tmp/out",
                    f"--substrate-max-delivery-attempts={value}",
                ]
            )
            with self.assertRaises(ValueError) as caught:
                materialize_cluster_manifests_main.requestFromArgs(args=args)
            self.assertEqual(
                str(caught.exception),
                "--substrate-max-delivery-attempts must be between 0 and 2147483647.",
                msg=f"value={value}",
            )

    def test_kubeconfigProfileWithEphemeralSubstrateDropsTheSubstrateClaims(self) -> None:
        """`--ephemeral-substrate` is the degrade for a class that cannot be chowned.

        An in-tree or hostPath provisioner never runs the kubelet's fsGroup
        pass, so the raft directory is unwritable by the container user and
        braft aborts. The claim goes back to an emptyDir: durability across a
        Pod restart traded for a substrate that starts.
        """
        docs = self._materializeKubeconfigCluster(extra_argv=["--ephemeral-substrate"])

        self._assertPortableRender(docs=docs)
        self.assertEqual(
            self._substrateClaimNames(docs=docs),
            set(),
            "--ephemeral-substrate leaves the substrate with no claim to bind; "
            f"rendered PersistentVolumeClaims: {self._claimNames(docs=docs)}",
        )
        substrateVolumes = self._substrateVolumes(docs=docs)
        self.assertTrue(substrateVolumes)
        for volume in substrateVolumes:
            self.assertEqual(volume["emptyDir"], {})
            self.assertNotIn("persistentVolumeClaim", volume)

    def test_kubeconfigProfileRefusesToRenderWithoutAStorageClass(self) -> None:
        """The capability gate is what makes the preflight's class mandatory.

        `flow-db` declares `stateful-storage`, and the kubeconfig provider
        derives that capability only when the preflight resolved a class. So a
        render with no class stops at build time with the component named,
        rather than emitting claims that bind to whatever default the cluster
        happens to have -- or to nothing.
        """
        with tempfile.TemporaryDirectory() as output_dir:
            with self.assertRaises(UnsupportedProviderCapabilityError) as caught:
                materialize_cluster_manifests_main.main(
                    [
                        "--profile=kubeconfig",
                        f"--output-dir={output_dir}",
                        "--namespace=lumeflow-kc",
                        "--public-host=10.10.0.4",
                    ]
                )

        self.assertIn("stateful-storage", str(caught.exception))
        self.assertIn("kubeconfig", str(caught.exception))

    def test_theKubeconfigRenderFlagsAreRefusedOnOtherProfiles(self) -> None:
        """Refuse values that another provider would silently drop.

        `buildProvider` reads neither value outside `kubeconfig`. Accepted and
        ignored, `--ephemeral-substrate` on `local` would render the claims the
        caller asked not to have and the substrate would fail exactly the way
        the flag exists to prevent, with nothing in the output tree to say why.
        """
        for profile in ("local", "gke"):
            for flag in ("--stateful-storage-class=fast-ssd", "--ephemeral-substrate"):
                with self.subTest(profile=profile, flag=flag):
                    with tempfile.TemporaryDirectory() as output_dir:
                        with self.assertRaises(ValueError) as caught:
                            materialize_cluster_manifests_main.main(
                                [
                                    f"--profile={profile}",
                                    f"--output-dir={output_dir}",
                                    "--namespace=lumeflow-local",
                                    "--public-host=192.168.49.2",
                                    flag,
                                ]
                            )
                    message = str(caught.exception)
                    self.assertIn(flag.split("=")[0], message)
                    self.assertIn("--profile=kubeconfig", message)

    def test_bothKubeconfigRenderFlagsAreNamedTogetherWhenBothAreGiven(self) -> None:
        # The message is the first thing this caller sees; naming only the
        # first flag sends them round the loop twice.
        with tempfile.TemporaryDirectory() as output_dir:
            with self.assertRaises(ValueError) as caught:
                materialize_cluster_manifests_main.main(
                    [
                        "--profile=local",
                        f"--output-dir={output_dir}",
                        "--namespace=lumeflow-local",
                        "--public-host=192.168.49.2",
                        "--stateful-storage-class=fast-ssd",
                        "--ephemeral-substrate",
                    ]
                )

        message = str(caught.exception)
        self.assertIn("--stateful-storage-class", message)
        self.assertIn("--ephemeral-substrate", message)

    def test_theGkeRenderBindsNoServiceAccountToAGoogleAccount(self) -> None:
        """No ServiceAccount carries a GKE Workload Identity annotation on GKE.

        Flow Server's ServiceAccount used to name a Google service account
        nothing used; it is gone, and the render must not name one. The
        ServiceAccounts are still rendered: the assertion runs over them.
        """
        with tempfile.TemporaryDirectory() as output_dir:
            exit_code = materialize_cluster_manifests_main.main(
                [
                    "--profile=gke",
                    f"--output-dir={output_dir}",
                    "--namespace=lumeflow-gke",
                    "--public-host=10.10.0.4",
                    "--oci-registry-type=none",
                ]
            )
            self.assertEqual(exit_code, 0)
            docs = self._loadYamlDocs(
                Path(output_dir) / "manifests" / "all-resources.yaml"
            )

        self._assertNoWorkloadIdentityBinding(docs=docs)

    def _materializeKubeconfigCluster(
        self, *, extra_argv: list[str]
    ) -> list[dict[str, object]]:
        with tempfile.TemporaryDirectory() as output_dir:
            exit_code = materialize_cluster_manifests_main.main(
                [
                    "--profile=kubeconfig",
                    f"--output-dir={output_dir}",
                    "--namespace=lumeflow-kc",
                    "--public-host=10.10.0.4",
                    "--oci-registry-type=none",
                    "--stateful-storage-class=fast-ssd",
                    *extra_argv,
                ]
            )
            self.assertEqual(exit_code, 0)
            return self._loadYamlDocs(
                Path(output_dir) / "manifests" / "all-resources.yaml"
            )

    def _assertPortableRender(self, *, docs: list[dict[str, object]]) -> None:
        services = self._resourcesOfKind(docs=docs, kind="Service")
        self.assertTrue(services, "No Services rendered; the assertion below is vacuous.")
        # Nothing is exposed outside the cluster, so nothing waits on a load
        # balancer controller this cluster may not have (boundary design
        # section 13): every Service is in-cluster, but for the in-cluster
        # registry's NodePort, which kubelets pull through.
        for service in services:
            with self.subTest(service=service["metadata"]["name"]):
                expected = "NodePort" if service["metadata"]["name"] == "registry" else "ClusterIP"
                self.assertEqual(service["spec"]["type"], expected)
        podSpecs = [
            (self._resourceName(doc=doc), pod_spec)
            for doc in docs
            for pod_spec in self._podSpecs(doc=doc)
        ]
        # Guards against the two loops below passing because they ran over
        # nothing: a helper that stopped recognising Pod specs, or a render that
        # lost its ServiceAccounts, would otherwise look like a clean result.
        self.assertTrue(podSpecs, "No Pod specs rendered.")
        for name, pod_spec in podSpecs:
            with self.subTest(pod=name):
                # gVisor exists only on GKE. A Pod naming a RuntimeClass the
                # cluster does not have is never scheduled, and says so only in
                # an event on the Pod.
                self.assertNotIn("runtimeClassName", pod_spec)

        self._assertNoWorkloadIdentityBinding(docs=docs)

    def _assertNoWorkloadIdentityBinding(self, *, docs: list[dict[str, object]]) -> None:
        serviceAccounts = self._resourcesOfKind(docs=docs, kind="ServiceAccount")
        self.assertTrue(serviceAccounts, "No ServiceAccounts rendered.")
        for serviceAccount in serviceAccounts:
            with self.subTest(serviceAccount=self._resourceName(doc=serviceAccount)):
                metadata = serviceAccount.get("metadata")
                annotations = dict(metadata or {}).get("annotations") or {}
                # No component calls a Google API as a Google service account,
                # so no ServiceAccount is bound to one, on any provider.
                self.assertEqual(
                    [key for key in dict(annotations) if str(key).startswith("iam.gke.io/")],
                    [],
                )

    def _resourcesOfKind(
        self, *, docs: list[dict[str, object]], kind: str
    ) -> list[dict[str, object]]:
        return [doc for doc in docs if doc.get("kind") == kind]

    def _resourceName(self, *, doc: dict[str, object]) -> str:
        metadata = doc.get("metadata")
        if isinstance(metadata, dict):
            return str(metadata.get("name", ""))
        return ""

    def _podSpecs(self, *, doc: dict[str, object]) -> list[dict[str, object]]:
        """Every Pod spec a rendered resource carries, whatever wraps it."""
        spec = doc.get("spec")
        if not isinstance(spec, dict):
            return []
        template = spec.get("template")
        if isinstance(template, dict) and isinstance(template.get("spec"), dict):
            return [template["spec"]]
        jobTemplate = spec.get("jobTemplate")
        if isinstance(jobTemplate, dict):
            return self._podSpecs(doc=jobTemplate)
        if doc.get("kind") == "Pod":
            return [spec]
        return []

    def _substrateVolumes(
        self, *, docs: list[dict[str, object]]
    ) -> list[dict[str, object]]:
        volumes: list[dict[str, object]] = []
        for doc in self._substrateDeployments(docs=docs):
            for pod_spec in self._podSpecs(doc=doc):
                for volume in pod_spec.get("volumes", []) or []:
                    if isinstance(volume, dict):
                        volumes.append(volume)
        return volumes

    def _substrateContainerArgs(
        self, *, docs: list[dict[str, object]]
    ) -> list[list[str]]:
        found: list[list[str]] = []
        for doc in self._substrateDeployments(docs=docs):
            for pod_spec in self._podSpecs(doc=doc):
                for container in pod_spec.get("containers", []) or []:
                    if container.get("name") == "opnet-substrate":
                        found.append([str(arg) for arg in container.get("args", [])])
        self.assertTrue(found, "No opnet-substrate container rendered.")
        return found

    def _substrateDeployments(
        self, *, docs: list[dict[str, object]]
    ) -> list[dict[str, object]]:
        found = []
        for doc in self._resourcesOfKind(docs=docs, kind="Deployment"):
            spec = doc.get("spec")
            template = dict(spec or {}).get("template")
            labels = dict(dict(template or {}).get("metadata") or {}).get("labels") or {}
            if dict(labels).get("opnet-substrate-cluster") == "opnet-substrate":
                found.append(doc)
        self.assertTrue(found, "No substrate Deployment rendered.")
        return found

    def _substrateClaimNames(self, *, docs: list[dict[str, object]]) -> set[str]:
        deploymentNames = {
            self._resourceName(doc=doc) for doc in self._substrateDeployments(docs=docs)
        }
        return {
            name
            for name in self._claimNames(docs=docs)
            if any(name.startswith(f"{deployment}-") for deployment in deploymentNames)
        }

    def _claimNames(self, *, docs: list[dict[str, object]]) -> set[str]:
        return {
            self._resourceName(doc=doc)
            for doc in self._resourcesOfKind(docs=docs, kind="PersistentVolumeClaim")
        }

    def _loadYamlDocs(self, path: Path) -> list[dict[str, object]]:
        with path.open("r", encoding="utf-8") as stream:
            return [doc for doc in yaml.safe_load_all(stream) if doc is not None]

    def _resourceByKindAndName(
        self,
        resources: list[dict[str, object]],
        *,
        kind: str,
        name: str,
    ) -> dict[str, object]:
        for resource in resources:
            if resource.get("kind") != kind:
                continue
            metadata = resource.get("metadata", {})
            if isinstance(metadata, dict) and metadata.get("name") == name:
                return resource
        raise AssertionError(f"Missing {kind}/{name} in resource list.")

    def _registryEntryByKey(
        self,
        *,
        registry_payload: dict[str, object],
        key: str,
    ) -> dict[str, object]:
        exports = registry_payload.get("exports", [])
        self.assertIsInstance(exports, list)
        for export in exports:
            if isinstance(export, dict) and export.get("key") == key:
                return export
        raise AssertionError(f"Missing export key in registry payload: {key}")


# Always-pull workloads deliberately rendered WITHOUT the deploy-revision
# annotation. Exactly the opnet substrate's replica Deployments, and nothing
# may join this list without the same kind of argument: every replica lands in
# one manifest and one `kubectl apply`, each with strategy Recreate, so a
# revision that changes on every deploy would recreate every raft replica at
# once -- quorum lost on every deploy, and on the local and ephemeral profiles
# (raft directory on an emptyDir via `_stripLocalSubstrateClaimStorage`) the
# whole group's state wiped. The recorded follow-up (#6981) is to roll the replicas one
# at a time, at which point they get the annotation and this list empties.
_DEPLOY_REVISION_EXEMPT_WORKLOADS = frozenset(
    {
        ("Deployment", "opnet-substrate-replica0"),
        ("Deployment", "opnet-substrate-replica1"),
        ("Deployment", "opnet-substrate-replica2"),
    }
)
_WORKLOAD_KINDS = ("Deployment", "StatefulSet")


class DeployRevisionAnnotationSweepTest(unittest.TestCase):
    """Every mutable-tag workload rolls on every deploy.

    A sweep over the whole rendered cluster rather than a list of the workloads
    known today: a component added later with an `imagePullPolicy: Always`
    image and no annotation fails here, instead of shipping a pod that a
    redeploy never replaces.
    """

    _ORGANIZATION_ID = "33333333-3333-3333-3333-333333333333"

    def test_everyAlwaysPullWorkloadCarriesTheDeployRevision(self) -> None:
        for profileArgv in (
            ["--profile=local", "--public-host=192.168.49.2"],
            [
                "--profile=kubeconfig",
                "--public-host=10.10.0.4",
                "--stateful-storage-class=fast-ssd",
            ],
        ):
            with self.subTest(profile=profileArgv[0]):
                docs = self._render(
                    profileArgv=profileArgv, deployRevision="rev-1234"
                )
                stamped = self._assertSweep(docs=docs, expected="rev-1234")
                # The workloads both P1 failure modes were about are among the
                # stamped ones, so the sweep cannot pass by finding none.
                self.assertIn(("Deployment", "security-controller"), stamped)
                self.assertIn(("Deployment", "fake-identity-authority"), stamped)
                self.assertIn(("Deployment", "flow-server"), stamped)

    def test_aPureRenderStampsTheFixedSentinel(self) -> None:
        """No orchestration, no revision: the render stays deterministic."""
        docs = self._render(
            profileArgv=["--profile=local", "--public-host=192.168.49.2"],
            deployRevision="",
        )
        self._assertSweep(docs=docs, expected=DEPLOY_REVISION_UNSET)

    def test_theCliStampsAFreshRevisionUnlessToldOtherwise(self) -> None:
        """The standalone binary's output is applied as-is, so it must roll too.

        Without a flag every run gets its own value, as a deploy through the
        orchestrator does; `--deploy-revision=render-only` is the explicit way
        to get byte-identical output.
        """
        parser = materialize_cluster_manifests_main.buildParser()
        argv = ["--profile=local", "--output-dir=/tmp/out"]

        first = materialize_cluster_manifests_main.requestFromArgs(
            args=parser.parse_args(argv)
        ).deploy_revision
        second = materialize_cluster_manifests_main.requestFromArgs(
            args=parser.parse_args(argv)
        ).deploy_revision
        pinned = materialize_cluster_manifests_main.requestFromArgs(
            args=parser.parse_args([*argv, f"--deploy-revision={DEPLOY_REVISION_UNSET}"])
        ).deploy_revision

        self.assertTrue(first)
        self.assertNotEqual(first, DEPLOY_REVISION_UNSET)
        self.assertNotEqual(first, second)
        self.assertEqual(pinned, DEPLOY_REVISION_UNSET)

    def _assertSweep(
        self, *, docs: list[dict[str, object]], expected: str
    ) -> set[tuple[str, str]]:
        stamped: set[tuple[str, str]] = set()
        exemptRendered: set[tuple[str, str]] = set()
        for doc in docs:
            if doc.get("kind") not in _WORKLOAD_KINDS:
                continue
            key = (str(doc["kind"]), str(doc["metadata"]["name"]))
            template = doc["spec"]["template"]
            containers = list(template["spec"].get("containers", [])) + list(
                template["spec"].get("initContainers", [])
            )
            if not any(
                container.get("imagePullPolicy") == "Always" for container in containers
            ):
                continue
            annotations = template.get("metadata", {}).get("annotations", {}) or {}
            if key in _DEPLOY_REVISION_EXEMPT_WORKLOADS:
                exemptRendered.add(key)
                self.assertNotIn(
                    DEPLOY_REVISION_ANNOTATION,
                    annotations,
                    f"{key} is exempt; stamping it recreates every raft replica at once",
                )
                continue
            self.assertEqual(
                annotations.get(DEPLOY_REVISION_ANNOTATION),
                expected,
                f"{key} pulls a mutable tag with imagePullPolicy Always but its pod "
                f"template does not carry {DEPLOY_REVISION_ANNOTATION}, so a deploy "
                "would leave its old pod running",
            )
            stamped.add(key)
        # The exemption names only workloads that exist and are Always-pull: a
        # stale entry would be an exemption nobody is using, waiting for a new
        # workload of that name to slip through.
        self.assertEqual(exemptRendered, set(_DEPLOY_REVISION_EXEMPT_WORKLOADS))
        self.assertTrue(stamped)
        return stamped

    def _render(
        self, *, profileArgv: list[str], deployRevision: str
    ) -> list[dict[str, object]]:
        parser = materialize_cluster_manifests_main.buildParser()
        with tempfile.TemporaryDirectory() as output_dir:
            args = parser.parse_args(
                [
                    *profileArgv,
                    f"--output-dir={output_dir}",
                    "--namespace=lumeflow-sweep",
                    "--image-tag=test-tag",
                    "--oci-registry-type=none",
                    "--shape=small",
                    "--service-identity-authority=fake",
                    f"--organization-id={self._ORGANIZATION_ID}",
                ]
            )
            request = materialize_cluster_manifests_main.requestFromArgs(args=args)
            # `small` (three substrate replicas) as the provider runs it: its
            # durable Flow DB becomes single on local and kubeconfig
            # (CLUSTER_SHAPES_DESIGN.md section 8.1), as `lumectl` stores it.
            request = dataclasses.replace(
                request,
                deploy_revision=deployRevision,
                shape=adjustShapeForProvider(providerId=str(request.profile), shape=request.shape).adjusted,
            )
            materializeClusterManifests(request=request)
            with (Path(output_dir) / "manifests" / "all-resources.yaml").open(
                "r", encoding="utf-8"
            ) as stream:
                return [doc for doc in yaml.safe_load_all(stream) if doc is not None]


def _planWaves(*, plan: DeploymentPlan) -> list[tuple[str, ...]]:
    """The plan's waves, in order, as a deploy computes them.

    The executor's default parallelism is the one Cluster Manager and lumectl
    deploy with (`DeployRequest.max_parallelism`), so a component pushed out of
    a wave by the cap is pushed out here too.
    """
    executor = DeploymentPlanExecutor(namespace="lumeflow-gke", command_runner=lambda _argv: None)
    done: frozenset[str] = frozenset()
    waves: list[tuple[str, ...]] = []
    while wave := executor.readyWave(plan=plan, done=done):
        waves.append(tuple(step.component_id for step in wave))
        done = done | frozenset(step.component_id for step in wave)
    return waves


def _waveOf(*, waves: list[tuple[str, ...]], component_id: str) -> int:
    (index,) = [index for index, wave in enumerate(waves) if component_id in wave]
    return index


class StandardGkePlanWaveTest(unittest.TestCase):
    """The standard GKE plan's waves, read back the way a deploy reads them.

    flow-db and opnet-substrate read no Config Query value, so neither waits
    for Config Query Server: both deploy alongside the export bundle, and only
    the services that do read it (opnet-server, flow-server) wait for it.
    """

    def test_flowDbAndOpnetSubstrateDeployNoLaterThanTheConfigQueryExportBundle(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            materializeClusterManifests(
                request=MaterializeClusterManifestsRequest(
                    profile="gke",
                    output_dir=output_dir,
                    namespace="lumeflow-gke",
                    shape=loadBuiltinShape("standard"),
                )
            )
            plan = loadDeploymentPlan(plan_path=Path(output_dir) / "deployment_plan.json")
        waves = _planWaves(plan=plan)
        for index, wave in enumerate(waves):
            logging.info(f"standard gke wave {index}: {', '.join(wave)}")
        logging.info(f"standard gke critical path: {len(waves)} waves")

        dependencies_by_component = {step.component_id: step.dependencies for step in plan.steps}
        for component_id in ("flow-db", "opnet-substrate"):
            with self.subTest(component=component_id):
                self.assertNotIn("config-query-server", dependencies_by_component[component_id])
                self.assertLessEqual(
                    _waveOf(waves=waves, component_id=component_id),
                    _waveOf(waves=waves, component_id="config-query-export-bundle"),
                )
        for consumer in ("opnet-server", "flow-server"):
            with self.subTest(consumer=consumer):
                for dependency in ("config-query-server", "flow-db", "opnet-substrate"):
                    self.assertLess(
                        _waveOf(waves=waves, component_id=dependency),
                        _waveOf(waves=waves, component_id=consumer),
                    )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
