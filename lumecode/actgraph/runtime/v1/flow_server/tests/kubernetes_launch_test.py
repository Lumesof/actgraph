"""Tests for the Kubernetes launch payload builder and status classifier.

Two things are worth saying about the shape of these tests.

First, the workload assertions do not stop at "the proto has the field I set".
Every workload built here is handed to the *real* `KubernetesDeploymentBuilder`
from the executor package -- the same code Executor Control runs at Launch -- so
a workload this builder would reject fails here rather than at job time. That is
the only way to check "build a workload the backend accepts" without a cluster.

Second, the OpNet target tests use the actual configured values the two providers
produce, NodePort forms included, because the defect they guard against is
exactly a target that parses fine and routes nowhere.

Third, the resolved-target assertions check a *property* -- that the host is
qualified with the control namespace and is not a bare Service name -- rather
than equality with a literal. An equality assertion against the qualified string
would go green again the moment someone reverted the qualification and updated
the literal to match. The bare form is what the first Minikube smoke test hit:
operator Pods run in `<control>-operators`, the Services live in the control
namespace, and a bare name is NXDOMAIN across that boundary.
"""

from __future__ import annotations

import unittest

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.cluster import kubernetes_executor_provisioning
from lumecode.actgraph.cluster.cluster_shape import BUILTIN_SHAPE_NAMES, loadBuiltinShape
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
    KubernetesDeploymentBuilder,
)
from lumecode.actgraph.runtime.v1.flow_server import kubernetes_launch
from lumecode.actgraph.runtime.v1.flow_server.identity_resolution import (
    identityKeyForNamespace,
)

_JOB_ID = "2f1c3f2e-5a4b-4c1d-9e8f-0a1b2c3d4e5f"
_EXECUTOR_ID = "8c7b6a59-4d3e-42f1-b0a9-8877665544ff"
_NODE_ID = "11112222-3333-4444-5555-666677778888"
_SIDECAR_JOB_ID = "99990000-1111-2222-3333-444455556666"
# The node's OpNet bind token as the OpNet manager returns it: an opaque string.
_NODE_BIND_TOKEN = "nbt-3f9c0d4e5a6b7c8d9e0f1a2b3c4d5e6f"
# The two namespaces of the real deployment, and they are deliberately different.
# The Services live in the control namespace; the Pod that dials them lives in the
# operator namespace. Qualifying with the wrong one of the two is just as
# unresolvable as not qualifying at all, so the tests below name both.
_CONTROL_NAMESPACE = "lumeflow-local"
_OPERATOR_NAMESPACE = "lumeflow-local-operators"
# The operator class's node label key, written out: it is the contract with the
# nodes (cluster shapes design section 6.1).
_OPERATOR_CLASS_KEY = "lumesof.dev/workload"
# The identity placement `ResolveServiceAccount` answers with, in the shape
# operator execution design §8.1 fixes: `<control-namespace>-id-<key>`, where
# the key is 20 random base32 characters the Security Controller drew and stored
# on the identity's row. It is written out here as a literal because that is how
# it arrives -- off the wire, from a row this test does not own -- and the
# `lumeflow-identity` label is read back off it rather than computed from the
# principal. Distinct from `_OPERATOR_NAMESPACE` on purpose: the legacy operator
# namespace is no longer where any Pod goes.
_IDENTITY_PRINCIPAL = (
    "service:payments@6f1d0c02-2a5e-4d55-9c11-9f0a7d3b6e21-workloads.lumesof.dev"
)
_IDENTITY_NAMESPACE = f"{_CONTROL_NAMESPACE}-id-t4gq7mnb2zk6xdw35rvp"
_IDENTITY_HASH = identityKeyForNamespace(_IDENTITY_NAMESPACE)
_IDENTITY_SERVICE_ACCOUNT_NAME = "operator"


def _buildSettings(**overrides) -> kubernetes_launch.KubernetesLaunchSettings:
    defaults = {
        "sidecarImage": "registry.example/braft-opnet-sidecar@sha256:" + "a" * 64,
        "controlNamespace": _CONTROL_NAMESPACE,
        "operatorNodeClass": "operator",
        "operatorResources": kubernetes_launch.ContainerResourceSettings(
            cpuRequest="500m",
            memoryRequest="1Gi",
            cpuLimit="2",
            memoryLimit="4Gi",
        ),
    }
    defaults.update(overrides)
    return kubernetes_launch.KubernetesLaunchSettings(**defaults)


def _buildWorkload(
    **overrides,
) -> executor_control_service_pb2.OperatorWorkload:
    kwargs = {
        "jobId": _JOB_ID,
        "executorId": _EXECUTOR_ID,
        "nodeId": _NODE_ID,
        "sidecarJobId": _SIDECAR_JOB_ID,
        "operatorName": "even-odd-sorter",
        "operatorImage": "registry.example/even-odd-sorter:v1",
        "loggingAppId": "even-odd-app",
        "opnetPortSpecs": ["out,EGRESS,type.example/Msg,PROTOBUF"],
        "configuredOpnetControllerTarget": "tcp://opnet-server:50052",
        "configuredNodeControlTarget": "tcp://opnet-substrate-node:50062",
        "configuredDataPlaneTarget": "tcp://opnet-substrate-node:50062",
        "settings": _buildSettings(),
        "sidecarEnv": {"LUMESOF_OTEL_SERVICE_NAME": "braft-opnet-sidecar.even-odd-sorter"},
        "operatorEnv": {"LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS": "60"},
        # Required and always emitted: Flow Server resolves them with the
        # Security Controller immediately before every Launch.
        "identityNamespace": _IDENTITY_NAMESPACE,
        "identityServiceAccountName": _IDENTITY_SERVICE_ACCOUNT_NAME,
        "identityHash": _IDENTITY_HASH,
        "nodeBindToken": _NODE_BIND_TOKEN,
    }
    kwargs.update(overrides)
    return kubernetes_launch.buildOperatorWorkload(**kwargs)


def _buildLegacyWorkload(
    **overrides,
) -> executor_control_service_pb2.OperatorWorkload:
    """The same workload as Flow Server builds with no Security Controller."""
    (
        legacyNamespace,
        legacyServiceAccountName,
        legacyIdentityHash,
    ) = kubernetes_launch.buildLegacyIdentityPlacement(_CONTROL_NAMESPACE)
    kwargs = {
        "identityNamespace": legacyNamespace,
        "identityServiceAccountName": legacyServiceAccountName,
        "identityHash": legacyIdentityHash,
    }
    kwargs.update(overrides)
    return _buildWorkload(**kwargs)


def _buildStatus(
    *,
    runtimeStatus: int = executor_control_service_pb2.RUNTIME_STATUS_PENDING,
    phase: str = "",
    reason: str = "",
    schedulingReason: str = "",
    operatorRestarts: int = 0,
    sidecarRestarts: int = 0,
    termination: dict | None = None,
    withDetail: bool = True,
) -> executor_control_service_pb2.GetStatusResponse:
    response = executor_control_service_pb2.GetStatusResponse(
        executor_type=executor_control_service_pb2.KUBERNETES_EXECUTOR,
        job_id=_JOB_ID,
        status=runtimeStatus,
    )
    if not withDetail:
        return response
    detail = response.workload_detail
    detail.workload_phase = phase
    detail.workload_reason = reason
    detail.scheduling_reason = schedulingReason
    detail.operator_restart_count = operatorRestarts
    detail.sidecar_restart_count = sidecarRestarts
    # `mapWorkloadStatus` prefers `last_state.terminated` -- the run that ended --
    # and writes it into `last_termination` on *every* restart, not only on a
    # terminal exit. A restart without a termination is therefore a shape the
    # production caller cannot emit, so the default here supplies one, and a
    # test that wants the no-termination shape has to ask for it explicitly.
    if termination is None and max(operatorRestarts, sidecarRestarts) > 0:
        termination = {"exitCode": 1, "reason": "Error"}
    if termination is not None:
        detail.last_termination.exit_code = int(termination.get("exitCode", 0))
        detail.last_termination.reason = str(termination.get("reason", ""))
        detail.last_termination.signal = int(termination.get("signal", 0))
    return response


class InClusterTargetResolutionTest(unittest.TestCase):
    def _resolveController(self, configured: str, **overrides) -> str:
        kwargs = {
            "serviceHost": kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_HOST,
            "servicePort": kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_PORT,
            "controlNamespace": _CONTROL_NAMESPACE,
        }
        kwargs.update(overrides)
        return kubernetes_launch.resolveInClusterOpNetTarget(configured, **kwargs)

    def assertQualifiedWithControlNamespace(
        self,
        resolved: str,
        *,
        serviceHost: str,
        servicePort: int,
    ) -> None:
        """The resolved target must name the Service *and* the control namespace.

        Asserted as a property rather than as equality with the qualified
        literal. Equality would go green again the instant the qualification was
        removed and the literal updated to match, which is exactly the change
        this guards against.
        """
        parsed = NetTarget.parseTarget(resolved)
        self.assertEqual(parsed.getPort(), servicePort)
        host = parsed.getHost()
        # Not a bare Service name. This is the failure: `opnet-server` resolves
        # only inside the namespace the Service lives in, so from an operator Pod
        # it is NXDOMAIN and every sidecar crash-loops on Connect.
        self.assertNotEqual(host, serviceHost)
        self.assertIn(".", host, msg=f"{host!r} is an unqualified Service name")
        labels = host.split(".")
        self.assertEqual(labels[0], serviceHost)
        # The *control* namespace, where the Service object lives -- not the
        # operator namespace the dialing Pod runs in. Qualifying with the
        # operator namespace is the obvious next mistake and NXDOMAINs too.
        self.assertEqual(labels[1], _CONTROL_NAMESPACE)
        self.assertNotIn(_OPERATOR_NAMESPACE, labels)

    def test_localProviderNodePortIsRewrittenToNamespaceQualifiedServiceDns(
        self,
    ) -> None:
        # The local provider's actual configured value: a NodePort on the node
        # IP. It parses, it routes nowhere from inside the operator namespace.
        self.assertQualifiedWithControlNamespace(
            self._resolveController("tcp://192.168.49.2:30052"),
            serviceHost=kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_HOST,
            servicePort=kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_PORT,
        )

    def test_localProviderSubstrateNodePortIsRewrittenToServiceDns(self) -> None:
        resolved = kubernetes_launch.resolveInClusterOpNetTarget(
            "tcp://192.168.49.2:30062",
            serviceHost=kubernetes_launch.IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_HOST,
            servicePort=kubernetes_launch.IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_PORT,
            controlNamespace=_CONTROL_NAMESPACE,
        )
        self.assertQualifiedWithControlNamespace(
            resolved,
            serviceHost=kubernetes_launch.IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_HOST,
            servicePort=kubernetes_launch.IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_PORT,
        )

    def test_bareServiceTargetIsQualifiedRatherThanPassedThrough(self) -> None:
        # The value GKE materialization used to produce, and the value the design
        # used to specify. It parses, it is already "in-cluster", and it is still
        # wrong: the sidecar is not in the namespace the Service is in.
        self.assertQualifiedWithControlNamespace(
            self._resolveController("tcp://opnet-server:50052"),
            serviceHost=kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_HOST,
            servicePort=kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_PORT,
        )

    def test_internalLoadBalancerTargetIsRewrittenToServiceDns(self) -> None:
        # The internal_* request fields are meant to stay unset for a Kubernetes
        # cluster. If one is set anyway the sidecar must still not be routed
        # through the internal load balancer: it is a hop out and back, and those
        # Services carry externalTrafficPolicy: Local. The override must be
        # discarded *and* the replacement must be namespace-qualified.
        resolved = self._resolveController("tcp://10.128.0.42:50052")
        self.assertNotIn("10.128.0.42", resolved)
        self.assertQualifiedWithControlNamespace(
            resolved,
            serviceHost=kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_HOST,
            servicePort=kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_PORT,
        )

    def test_tlsSchemeIsPreserved(self) -> None:
        resolved = self._resolveController("tls://192.168.49.2:30052")
        self.assertTrue(NetTarget.parseTarget(resolved).isTls())
        self.assertQualifiedWithControlNamespace(
            resolved,
            serviceHost=kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_HOST,
            servicePort=kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_PORT,
        )

    def test_qualifiedHostIsTheShortFormNotTheClusterDomainFqdn(self) -> None:
        # `<service>.<namespace>` rather than
        # `<service>.<namespace>.svc.cluster.local`. Both resolve; the short form
        # is preferred because the long one hard-codes the cluster DNS domain,
        # which is a kubelet setting rather than a constant.
        host = NetTarget.parseTarget(
            self._resolveController("tcp://opnet-server:50052")
        ).getHost()
        self.assertEqual(host, f"opnet-server.{_CONTROL_NAMESPACE}")
        self.assertNotIn("svc.cluster.local", host)

    def test_alreadyQualifiedServiceHostIsNotDoubleQualified(self) -> None:
        qualified = kubernetes_identity.qualifyInClusterServiceHost(
            serviceHost=f"opnet-server.{_CONTROL_NAMESPACE}",
            namespace=_CONTROL_NAMESPACE,
        )
        self.assertEqual(qualified, f"opnet-server.{_CONTROL_NAMESPACE}")

    def test_missingControlNamespaceIsRetryableRatherThanPermanent(self) -> None:
        # The retry classification is the point: a
        # `KubernetesLaunchUnavailableError` becomes UNAVAILABLE and leaves the
        # job startable, while a `KubernetesLaunchConfigurationError` becomes
        # FAILED_PRECONDITION and fails it. The control namespace is exported by
        # the cluster manifest builder rather than authored, so its absence must
        # not be terminal.
        with self.assertRaises(
            kubernetes_launch.KubernetesLaunchUnavailableError
        ) as caught:
            self._resolveController("tcp://192.168.49.2:30052", controlNamespace="  ")
        self.assertIn(
            kubernetes_launch.CONTROL_NAMESPACE_CONFIG_KEY,
            str(caught.exception),
        )
        self.assertNotIsInstance(
            caught.exception,
            kubernetes_launch.KubernetesLaunchConfigurationError,
        )

    def test_emptyTargetIsRejected(self) -> None:
        with self.assertRaises(kubernetes_launch.KubernetesLaunchConfigurationError):
            kubernetes_launch.resolveInClusterOpNetTarget(
                "   ",
                serviceHost="opnet-server",
                servicePort=50052,
                controlNamespace=_CONTROL_NAMESPACE,
            )

    def test_unparseableTargetIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            kubernetes_launch.resolveInClusterOpNetTarget(
                "opnet-server:50052",
                serviceHost="opnet-server",
                servicePort=50052,
                controlNamespace=_CONTROL_NAMESPACE,
            )


class SidecarEnvTest(unittest.TestCase):
    """What the sidecar container's environment carries, and what it must not.

    The OTLP endpoint used to be here, namespace-qualified on the way in because
    the collector Service lived in the control namespace while the Pod runs in
    the operator namespace. The collector is going away and the sidecar logs to
    stderr for the node's log agent to collect, so the endpoint -- and the
    qualification it needed -- are gone. Asserted as an absence over *every*
    spelling of the variable rather than the one constant the builder used, so
    reintroducing it under either name fails here.
    """

    _OTLP_ENV_NAMES = (
        "LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
    )

    def _buildEnv(self, **overrides) -> dict[str, str]:
        kwargs = {
            "operatorName": "even-odd-sorter",
            "otelServiceNameEnv": "LUMESOF_OTEL_SERVICE_NAME",
            "logLevelEnv": "LUMESOF_LOG_LEVEL",
        }
        kwargs.update(overrides)
        return kubernetes_launch.buildSidecarEnv(**kwargs)

    def test_sidecarEnvCarriesServiceNameAndLogLevel(self) -> None:
        env = self._buildEnv(logLevel="INFO")

        self.assertEqual(env["LUMESOF_LOG_LEVEL"], "INFO")
        # The service name stays: the sidecar's JSON sink reads it for the
        # `service.name` field, so dropping it with the exporter would leave
        # every sidecar line anonymous in Cloud Logging.
        self.assertEqual(
            env["LUMESOF_OTEL_SERVICE_NAME"],
            "braft-opnet-sidecar.even-odd-sorter",
        )

    def test_sidecarEnvCarriesNoOtlpEndpointUnderAnyName(self) -> None:
        env = self._buildEnv(logLevel="INFO", extraEnv={"LUMESOF_EXTRA": "kept"})

        for name in self._OTLP_ENV_NAMES:
            self.assertNotIn(name, env)
        # No value smuggled in under another key either.
        self.assertEqual(
            [value for value in env.values() if ":4317" in value],
            [],
        )
        self.assertEqual(env["LUMESOF_EXTRA"], "kept")

    def test_buildSidecarEnvRejectsAnOtlpEndpointArgument(self) -> None:
        # The parameter is gone rather than ignored: a caller that still passes
        # an endpoint must fail loudly instead of having its telemetry silently
        # dropped.
        with self.assertRaises(TypeError):
            self._buildEnv(otelLogsEndpoint="tcp://lumeflow-otel-collector:4317")
        with self.assertRaises(TypeError):
            self._buildEnv(otelEndpointEnv="LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT")
        with self.assertRaises(TypeError):
            self._buildEnv(controlNamespace=_CONTROL_NAMESPACE)

    def test_sidecarEnvNamesTheSidecarWhenTheOperatorIsUnnamed(self) -> None:
        env = self._buildEnv(operatorName="   ")

        self.assertEqual(env["LUMESOF_OTEL_SERVICE_NAME"], "braft-opnet-sidecar")
        self.assertNotIn("LUMESOF_LOG_LEVEL", env)


class SidecarVlogLevelTest(unittest.TestCase):
    """Verbosity is an opt-in flag, and its default renders no flag at all."""

    def test_absentOrZeroAppendsNoFlag(self) -> None:
        for configured in ("", "   ", "0"):
            with self.subTest(configured=configured):
                settings = _buildSettings(sidecarVlogLevel=configured)
                self.assertEqual(settings.resolveSidecarVlogLevel(), 0)
                argv = list(_buildWorkload(settings=settings).sidecar_container.argv)
                # Not `-v=0`: `initLumesof` only honors the flag when gflags
                # reports it as non-default, so `-v=0` would change every Pod's
                # argv to no effect.
                self.assertNotIn("-v=0", argv, msg=str(argv))
                self.assertEqual(
                    [argument for argument in argv if argument.startswith("-v")],
                    [],
                    msg=str(argv),
                )

    def test_positiveLevelAppendsTheFlag(self) -> None:
        for configured, expected in (("1", "-v=1"), ("3", "-v=3"), (" 2 ", "-v=2")):
            with self.subTest(configured=configured):
                argv = list(
                    _buildWorkload(
                        settings=_buildSettings(sidecarVlogLevel=configured)
                    ).sidecar_container.argv
                )
                self.assertIn(expected, argv, msg=str(argv))
                # Appended, not substituted: every other flag is still there.
                self.assertIn(
                    f"--braft_opnet_sidecar_bind={kubernetes_identity.OPNET_SOCKET_TARGET}",
                    argv,
                )

    def test_invalidLevelsAreRejectedNamingTheKey(self) -> None:
        for configured in ("-1", "verbose", "2.5", "1 2"):
            with self.subTest(configured=configured):
                with self.assertRaises(
                    kubernetes_launch.KubernetesLaunchConfigurationError
                ) as caught:
                    _buildWorkload(settings=_buildSettings(sidecarVlogLevel=configured))
                self.assertIn(
                    kubernetes_launch.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
                    str(caught.exception),
                )

    def test_invalidLevelFailsValidationBeforeAnyRpc(self) -> None:
        # `validate` is what the settings read calls, and its failures are
        # FAILED_PRECONDITION rather than UNAVAILABLE: a malformed authored value
        # does not become valid on a retry.
        with self.assertRaises(kubernetes_launch.KubernetesLaunchConfigurationError):
            _buildSettings(sidecarVlogLevel="loud").validate()
        self.assertNotIsInstance(
            kubernetes_launch.KubernetesLaunchConfigurationError(""),
            kubernetes_launch.KubernetesLaunchUnavailableError,
        )

    def test_parseAcceptsUnsetAndPositiveIntegers(self) -> None:
        self.assertEqual(kubernetes_launch.parseSidecarVlogLevel(""), 0)
        self.assertEqual(kubernetes_launch.parseSidecarVlogLevel("0"), 0)
        self.assertEqual(kubernetes_launch.parseSidecarVlogLevel("4"), 4)

    def test_negativeLevelIsRejectedByTheArgvBuilderToo(self) -> None:
        # The argv builder is reachable directly, so it re-checks rather than
        # trusting its caller to have parsed.
        with self.assertRaises(kubernetes_launch.KubernetesLaunchConfigurationError):
            kubernetes_launch.buildSidecarArgv(
                nodeId=_NODE_ID,
                sidecarJobId=_SIDECAR_JOB_ID,
                opnetControllerTarget=f"tcp://opnet-server.{_CONTROL_NAMESPACE}:50052",
                nodeControlTarget=(
                    f"tcp://opnet-substrate-node.{_CONTROL_NAMESPACE}:50062"
                ),
                dataPlaneTarget=(
                    f"tcp://opnet-substrate-node.{_CONTROL_NAMESPACE}:50062"
                ),
                opnetPortSpecs=["out,EGRESS,type.example/Msg,PROTOBUF"],
                vlogLevel=-1,
            )


class ServiceConstantProvenanceTest(unittest.TestCase):
    """The in-cluster Service values have exactly one home."""

    def test_constantsComeFromTheIdentityModule(self) -> None:
        self.assertEqual(
            kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_HOST,
            kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST,
        )
        self.assertEqual(
            kubernetes_launch.IN_CLUSTER_OPNET_CONTROLLER_SERVICE_PORT,
            kubernetes_identity.OPNET_CONTROLLER_SERVICE_PORT,
        )
        self.assertEqual(
            kubernetes_launch.IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_HOST,
            kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_HOST,
        )
        self.assertEqual(
            kubernetes_launch.IN_CLUSTER_OPNET_SUBSTRATE_SERVICE_PORT,
            kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_PORT,
        )

    def test_configKeysComeFromTheIdentityModule(self) -> None:
        """The ten cluster settings have one home, shared with the renderer.

        The cluster manifest builder exports these keys and this module reads
        them. There is no fallback on the read side, so a name that disagreed
        between the two would fail every Kubernetes job with FAILED_PRECONDITION
        while both sides kept passing their own tests.
        """
        self.assertEqual(
            kubernetes_launch.SIDECAR_IMAGE_CONFIG_KEY,
            kubernetes_identity.SIDECAR_IMAGE_CONFIG_KEY,
        )
        self.assertEqual(
            kubernetes_launch.RUNTIME_CLASS_CONFIG_KEY,
            kubernetes_identity.RUNTIME_CLASS_CONFIG_KEY,
        )
        self.assertEqual(
            (
                kubernetes_launch.OPERATOR_CPU_REQUEST_CONFIG_KEY,
                kubernetes_launch.OPERATOR_MEMORY_REQUEST_CONFIG_KEY,
                kubernetes_launch.OPERATOR_CPU_LIMIT_CONFIG_KEY,
                kubernetes_launch.OPERATOR_MEMORY_LIMIT_CONFIG_KEY,
            ),
            kubernetes_identity.REQUIRED_OPERATOR_RESOURCE_CONFIG_KEYS,
        )
        self.assertEqual(
            (
                kubernetes_launch.SIDECAR_CPU_REQUEST_CONFIG_KEY,
                kubernetes_launch.SIDECAR_MEMORY_REQUEST_CONFIG_KEY,
                kubernetes_launch.SIDECAR_CPU_LIMIT_CONFIG_KEY,
                kubernetes_launch.SIDECAR_MEMORY_LIMIT_CONFIG_KEY,
            ),
            kubernetes_identity.OPTIONAL_SIDECAR_RESOURCE_CONFIG_KEYS,
        )
        # The literal names, so a rename shows up here as well as in the cluster
        # package's export test.
        self.assertEqual(
            kubernetes_launch.SIDECAR_IMAGE_CONFIG_KEY,
            "executor.kubernetes.sidecar_image",
        )
        self.assertEqual(
            kubernetes_launch.RUNTIME_CLASS_CONFIG_KEY,
            "executor.kubernetes.runtime_class",
        )
        self.assertEqual(
            kubernetes_launch.OPERATOR_CPU_REQUEST_CONFIG_KEY,
            "executor.kubernetes.operator_resources.cpu_request",
        )
        self.assertEqual(
            kubernetes_launch.SIDECAR_MEMORY_LIMIT_CONFIG_KEY,
            "executor.kubernetes.sidecar_resources.memory_limit",
        )

    def test_sidecarVlogConfigKeyComesFromTheIdentityModule(self) -> None:
        # Same contract as the other ten, and the same failure mode if the two
        # sides disagree: the renderer would export a key the launch path never
        # reads, so the opt-in would silently do nothing.
        self.assertEqual(
            kubernetes_launch.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
            kubernetes_identity.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
        )
        self.assertEqual(
            kubernetes_launch.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
            "executor.kubernetes.sidecar_vlog_level",
        )
        # In the `executor.kubernetes.*` family, and not one of the four resource
        # keys the renderer iterates to build resource exports.
        self.assertTrue(
            kubernetes_launch.SIDECAR_VLOG_LEVEL_CONFIG_KEY.startswith(
                "executor.kubernetes."
            )
        )
        self.assertNotIn(
            kubernetes_launch.SIDECAR_VLOG_LEVEL_CONFIG_KEY,
            kubernetes_identity.OPTIONAL_SIDECAR_RESOURCE_CONFIG_KEYS,
        )

    def test_identityBuildsTargetsInParseTargetForm(self) -> None:
        built = kubernetes_identity.buildInClusterTarget(
            scheme="tls",
            host=kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST,
            port=kubernetes_identity.OPNET_CONTROLLER_SERVICE_PORT,
            namespace=_CONTROL_NAMESPACE,
        )
        parsed = NetTarget.parseTarget(built)
        self.assertTrue(parsed.isTls())
        self.assertEqual(parsed.getPort(), 50052)
        self.assertNotEqual(
            parsed.getHost(),
            kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST,
        )
        self.assertEqual(
            parsed.getHost(),
            f"{kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST}."
            f"{_CONTROL_NAMESPACE}",
        )

    def test_identityRefusesToBuildAnUnqualifiedTarget(self) -> None:
        # No default namespace, and no silent fallback to the bare name. A bare
        # name resolves inside the Service's own namespace, so a fallback would
        # keep passing here and NXDOMAIN where it actually runs.
        with self.assertRaises(ValueError):
            kubernetes_identity.buildInClusterTarget(
                scheme="tcp",
                host=kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST,
                port=kubernetes_identity.OPNET_CONTROLLER_SERVICE_PORT,
                namespace="   ",
            )

    def test_serviceHostConstantsStayBareForThePolicyRenderer(self) -> None:
        # The constants are bare on purpose: the NetworkPolicy renderer keys its
        # Pod selectors off them, and a policy peer selects Pods by label rather
        # than by DNS name. Qualification belongs at the call site that renders a
        # dial target, not in the constant.
        self.assertNotIn(".", kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST)
        self.assertNotIn(".", kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_HOST)

    def test_controlNamespaceConfigKeyComesFromTheIdentityModule(self) -> None:
        self.assertEqual(
            kubernetes_launch.CONTROL_NAMESPACE_CONFIG_KEY,
            kubernetes_identity.CONTROL_NAMESPACE_CONFIG_KEY,
        )
        self.assertEqual(
            kubernetes_launch.CONTROL_NAMESPACE_CONFIG_KEY,
            "cluster.control_namespace",
        )


class WorkloadBuildTest(unittest.TestCase):
    def assertEveryTargetIsNamespaceQualified(self, workload) -> None:
        """No resolved target may carry a bare Service name.

        A property, not an equality check: the point is that nothing in the
        workload can be dialed from the operator namespace unless it names the
        namespace the Service is in.
        """
        for target in kubernetes_launch.iterResolvedTargets(workload):
            parsed = NetTarget.parseTarget(target)
            if parsed.getHost() is None:
                # The operator-to-sidecar UDS. No DNS involved.
                continue
            host = parsed.getHost()
            labels = host.split(".")
            self.assertGreater(
                len(labels),
                1,
                msg=f"{host!r} is a bare Service name and is NXDOMAIN from the "
                f"operator namespace",
            )
            self.assertEqual(labels[1], _CONTROL_NAMESPACE, msg=target)
            self.assertNotIn(_OPERATOR_NAMESPACE, labels, msg=target)

    def test_workloadResolvesEveryOpNetTargetInCluster(self) -> None:
        workload = _buildWorkload(
            configuredOpnetControllerTarget="tcp://192.168.49.2:30052",
            configuredNodeControlTarget="tcp://192.168.49.2:30062",
            configuredDataPlaneTarget="tcp://192.168.49.2:30062",
        )
        for resolved, serviceHost in (
            (
                workload.opnet_targets.opnet_controller_target,
                kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST,
            ),
            (
                workload.opnet_targets.node_control_target,
                kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_HOST,
            ),
            (
                workload.opnet_targets.data_plane_target,
                kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_HOST,
            ),
        ):
            with self.subTest(target=resolved):
                self.assertNotEqual(
                    NetTarget.parseTarget(resolved).getHost(),
                    serviceHost,
                )
        self.assertEveryTargetIsNamespaceQualified(workload)
        for target in kubernetes_launch.iterResolvedTargets(workload):
            self.assertNotIn("192.168.49.2", target)
            self.assertNotIn(":30052", target)
            self.assertNotIn(":30062", target)

    def test_workloadTargetsAreQualifiedEvenFromAlreadyInClusterConfig(self) -> None:
        # The GKE resolution and the value the design used to specify. Already a
        # Service name, still unqualified, still NXDOMAIN from the operator
        # namespace -- so it must be rewritten rather than passed through.
        workload = _buildWorkload(
            configuredOpnetControllerTarget="tcp://opnet-server:50052",
            configuredNodeControlTarget="tcp://opnet-substrate-node:50062",
            configuredDataPlaneTarget="tcp://opnet-substrate-node:50062",
        )
        self.assertEveryTargetIsNamespaceQualified(workload)

    def test_workloadTargetsNameTheControlNamespaceNotTheOperatorNamespace(
        self,
    ) -> None:
        # Qualifying with the namespace the *Pod* is in is the obvious next
        # mistake, and it NXDOMAINs exactly like the bare name did.
        workload = _buildWorkload()
        for target in kubernetes_launch.iterResolvedTargets(workload):
            self.assertNotIn(_OPERATOR_NAMESPACE, target, msg=target)
        self.assertIn(
            _CONTROL_NAMESPACE,
            workload.opnet_targets.opnet_controller_target,
        )

    def test_missingControlNamespaceMakesTheWorkloadUnbuildableAndRetryable(
        self,
    ) -> None:
        with self.assertRaises(
            kubernetes_launch.KubernetesLaunchUnavailableError
        ) as caught:
            _buildWorkload(settings=_buildSettings(controlNamespace="   "))
        self.assertIn(
            kubernetes_launch.CONTROL_NAMESPACE_CONFIG_KEY,
            str(caught.exception),
        )
        # Not a KubernetesLaunchConfigurationError, because that maps to
        # FAILED_PRECONDITION and would fail the job permanently.
        self.assertNotIsInstance(
            caught.exception,
            kubernetes_launch.KubernetesLaunchConfigurationError,
        )

    def test_sidecarArgvCarriesOnlyResolvedTargets(self) -> None:
        workload = _buildWorkload(
            configuredOpnetControllerTarget="tcp://192.168.49.2:30052",
            configuredNodeControlTarget="tcp://192.168.49.2:30062",
            configuredDataPlaneTarget="tcp://192.168.49.2:30062",
        )
        argv = list(workload.sidecar_container.argv)
        joined = " ".join(argv)
        self.assertNotIn("30052", joined)
        self.assertNotIn("30062", joined)
        for flag, serviceHost, servicePort in (
            (
                "--braft_opnet_sidecar_opnet_controller_target",
                kubernetes_identity.OPNET_CONTROLLER_SERVICE_HOST,
                kubernetes_identity.OPNET_CONTROLLER_SERVICE_PORT,
            ),
            (
                "--braft_opnet_sidecar_node_control_target",
                kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_HOST,
                kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_PORT,
            ),
            (
                "--braft_opnet_sidecar_data_plane_target",
                kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_HOST,
                kubernetes_identity.OPNET_SUBSTRATE_NODE_SERVICE_PORT,
            ),
        ):
            with self.subTest(flag=flag):
                # The bare form is the argv the crash-looping Minikube Pods
                # actually carried, so it is asserted absent by name.
                self.assertNotIn(
                    f"{flag}=tcp://{serviceHost}:{servicePort}",
                    argv,
                    msg=f"{flag} carries a bare Service name: {joined}",
                )
                self.assertIn(
                    f"{flag}=tcp://{serviceHost}.{_CONTROL_NAMESPACE}:{servicePort}",
                    argv,
                    msg=joined,
                )

    def test_theNodeBindTokenTravelsInItsOwnFieldAndNowhereElse(self) -> None:
        """Design §10.6, §14.4: never in either container's argv or environment."""
        workload = _buildWorkload()
        self.assertEqual(workload.node_bind_token, _NODE_BIND_TOKEN)
        for container in (workload.operator_container, workload.sidecar_container):
            self.assertNotIn(_NODE_BIND_TOKEN, " ".join(container.argv))
            self.assertNotIn(_NODE_BIND_TOKEN, " ".join(container.env.values()))
            self.assertNotIn(_NODE_BIND_TOKEN, " ".join(container.env.keys()))
        # The path flag is the backend's to render, for the file it writes.
        self.assertNotIn(
            kubernetes_identity.SIDECAR_FLAG_NODE_BIND_TOKEN_PATH,
            " ".join(workload.sidecar_container.argv),
        )

    def test_aWorkloadWithoutANodeBindTokenIsRefused(self) -> None:
        with self.assertRaises(kubernetes_launch.KubernetesLaunchConfigurationError) as ctx:
            _buildWorkload(nodeBindToken="")
        self.assertIn("node_bind_token", str(ctx.exception))

    def test_noSidecarIsGivenTheOpNetManagerTarget(self) -> None:
        """Substrate design §16: the manager's port is the control plane's alone.

        The sidecar's targets are exactly the controller and the substrate node
        service; no flag names the manager or its port.
        """
        workload = _buildWorkload()
        targetFlags = {
            token.split("=", 1)[0]
            for token in workload.sidecar_container.argv
            if token.split("=", 1)[0].endswith("_target")
        }
        self.assertEqual(
            targetFlags,
            {
                "--braft_opnet_sidecar_opnet_controller_target",
                "--braft_opnet_sidecar_node_control_target",
                "--braft_opnet_sidecar_data_plane_target",
            },
        )
        joined = " ".join(
            [*workload.sidecar_container.argv, *workload.sidecar_container.env.values()]
        )
        self.assertNotIn("manager", joined.lower())
        self.assertNotIn(":50053", joined)

    def test_sidecarBindsTheSharedUds(self) -> None:
        workload = _buildWorkload()
        argv = list(workload.sidecar_container.argv)
        self.assertIn(
            f"--braft_opnet_sidecar_bind={kubernetes_identity.OPNET_SOCKET_TARGET}",
            argv,
        )
        self.assertEqual(
            workload.opnet_targets.sidecar_bind_target,
            kubernetes_identity.OPNET_SOCKET_TARGET,
        )

    def test_sidecarArgvCarriesNoDockerConfiguration(self) -> None:
        # The sidecar supervises no operator process, so configuring a Docker
        # image on it is a sidecar startup error, not a silently ignored field.
        argv = " ".join(workload_argv := list(_buildWorkload().sidecar_container.argv))
        self.assertNotIn("docker", argv, msg=str(workload_argv))

    def test_sidecarJobIdIsTheOpnetControllerNotTheFlowJob(self) -> None:
        workload = _buildWorkload()
        self.assertIn(
            f"--braft_opnet_sidecar_job_id={_SIDECAR_JOB_ID}",
            list(workload.sidecar_container.argv),
        )
        # The workload's own job id is the flow job, because that is what the
        # backend matches against the registered job and what the Pod labels,
        # affinity terms, and spec hash derive from.
        self.assertEqual(workload.job_id, _JOB_ID)
        self.assertNotEqual(workload.job_id, _SIDECAR_JOB_ID)

    def test_operatorArgvIsAppendedAndCarriesTheSidecarUri(self) -> None:
        workload = _buildWorkload()
        self.assertEqual(
            list(workload.operator_container.argv),
            [f"--sidecar-uri={kubernetes_identity.OPNET_SOCKET_TARGET}"],
        )

    def test_operatorContainerCarriesTheClusterResourceSettings(self) -> None:
        workload = _buildWorkload()
        resources = workload.kubernetes_placement.operator_resources
        self.assertEqual(resources.cpu_request, "500m")
        self.assertEqual(resources.memory_request, "1Gi")
        self.assertEqual(resources.cpu_limit, "2")
        self.assertEqual(resources.memory_limit, "4Gi")

    def test_sidecarResourcesAreLeftToTheBackendDefaultsWhenUnset(self) -> None:
        workload = _buildWorkload()
        resources = workload.kubernetes_placement.sidecar_resources
        self.assertEqual(resources.cpu_request, "")
        self.assertEqual(resources.memory_limit, "")

    def test_sidecarResourceOverridesAreForwarded(self) -> None:
        workload = _buildWorkload(
            settings=_buildSettings(
                sidecarResources=kubernetes_launch.ContainerResourceSettings(
                    cpuRequest="250m",
                    memoryRequest="512Mi",
                    cpuLimit="1",
                    memoryLimit="2Gi",
                ),
            )
        )
        self.assertEqual(workload.kubernetes_placement.sidecar_resources.cpu_request, "250m")
        self.assertEqual(workload.kubernetes_placement.sidecar_resources.memory_limit, "2Gi")

    def test_sidecarImageComesFromClusterConfiguration(self) -> None:
        workload = _buildWorkload()
        self.assertTrue(workload.sidecar_container.image.startswith("registry.example/"))
        self.assertIn("@sha256:", workload.sidecar_container.image)

    def test_runtimeClassIsForwardedForGvisor(self) -> None:
        workload = _buildWorkload(settings=_buildSettings(runtimeClass="gvisor"))
        self.assertEqual(workload.kubernetes_placement.runtime_class, "gvisor")

    def test_runtimeClassIsEmptyWhenUnset(self) -> None:
        self.assertEqual(_buildWorkload().kubernetes_placement.runtime_class, "")

    def test_schedulingIdentityStatesTheOperatorClassAndNotTheJobLabel(self) -> None:
        """Exactly what the flow server is entitled to state, and no more.

        The operator class is not derivable from anything the backend can see --
        only the flow server reads the cluster's provider placement -- so it is
        stated. The
        job label *is* derivable: the backend builds it from the workload's own
        job id and rejects a restated value that disagrees with it, so restating
        it would only create a way for the two sides to disagree.
        """
        workload = _buildWorkload()
        # Asserted first so the checks below cannot pass vacuously: an unset
        # placement would report every field inside it absent, and the test
        # would read as a pass for the wrong reason.
        self.assertTrue(workload.HasField("kubernetes_placement"))
        self.assertTrue(
            workload.kubernetes_placement.HasField("scheduling_identity")
        )
        identity = workload.kubernetes_placement.scheduling_identity
        self.assertEqual(
            dict(identity.node_selector),
            {_OPERATOR_CLASS_KEY: "operator"},
        )
        self.assertEqual(identity.job_label_key, "")
        self.assertEqual(identity.job_label_value, "")

    def test_runtimeIdentityCarriesTheOperatorAndInstanceIds(self) -> None:
        workload = _buildWorkload()
        self.assertEqual(workload.runtime_identity.operator_name, "even-odd-sorter")
        self.assertEqual(workload.runtime_identity.instance_id, _NODE_ID)
        self.assertEqual(workload.runtime_identity.logging_app_id, "even-odd-app")

    def test_missingSidecarImageIsRejectedNamingTheKey(self) -> None:
        with self.assertRaises(
            kubernetes_launch.KubernetesLaunchConfigurationError
        ) as caught:
            _buildWorkload(settings=_buildSettings(sidecarImage="  "))
        self.assertIn(kubernetes_launch.SIDECAR_IMAGE_CONFIG_KEY, str(caught.exception))

    def test_missingOperatorResourcesAreRejectedNamingEveryKey(self) -> None:
        with self.assertRaises(
            kubernetes_launch.KubernetesLaunchConfigurationError
        ) as caught:
            _buildWorkload(
                settings=_buildSettings(
                    operatorResources=kubernetes_launch.ContainerResourceSettings(),
                )
            )
        message = str(caught.exception)
        for configKey in (
            kubernetes_launch.OPERATOR_CPU_REQUEST_CONFIG_KEY,
            kubernetes_launch.OPERATOR_MEMORY_REQUEST_CONFIG_KEY,
            kubernetes_launch.OPERATOR_CPU_LIMIT_CONFIG_KEY,
            kubernetes_launch.OPERATOR_MEMORY_LIMIT_CONFIG_KEY,
        ):
            self.assertIn(configKey, message)

    def test_missingOperatorImageIsRejected(self) -> None:
        with self.assertRaises(kubernetes_launch.KubernetesLaunchConfigurationError):
            _buildWorkload(operatorImage="")

    def test_missingOperatorPortsAreRejected(self) -> None:
        with self.assertRaises(kubernetes_launch.KubernetesLaunchConfigurationError):
            _buildWorkload(opnetPortSpecs=[])

    def test_anUnstatedPlacementIsAcceptedAndEmittedAsEmpty(self) -> None:
        """The none-of-them arm: the local executor backend's workload.

        That backend has no Kubernetes under it, discards
        `kubernetes_placement` wholesale, and is never given
        `cluster.control_namespace` -- the only input a legacy placement has --
        so `buildLegacyIdentityPlacement` states nothing and the launch must
        still build. This is the launch that `flow_job_lifecycle_test` and
        `scatter_gather_standalone_driver_test` make, and requiring the fields here
        failed every one of them.

        Asserted on the emitted message rather than through
        `KubernetesDeploymentBuilder`, because that builder never sees this
        workload: the local backend is the only one that receives an unstated
        placement, and the Kubernetes backend's own handling of one is its
        business and changes upstack. The end-to-end proof that such a launch
        runs is `legacy_operator_placement_test` and the two driver tests above.
        """
        workload = _buildWorkload(
            identityNamespace="",
            identityServiceAccountName="",
            identityHash="",
        )
        placement = workload.kubernetes_placement
        self.assertEqual(placement.identity_namespace, "")
        self.assertEqual(placement.identity_service_account_name, "")
        self.assertEqual(placement.identity_hash, "")
        # Still a *stated* placement message: the resources, runtime class and
        # scheduling identity on it are what every backend reads, and a workload
        # with no `kubernetes_placement` at all is refused by both of them.
        self.assertTrue(workload.HasField("kubernetes_placement"))


class WorkloadIsAcceptedByTheRealBuilderTest(unittest.TestCase):
    """The workload must be renderable by the code Executor Control runs."""

    def setUp(self) -> None:
        # The builder's configured namespace, which is now only a construction
        # argument: the workload carries its identity's namespace and that is
        # where the Deployment goes. Kept different from `_IDENTITY_NAMESPACE`
        # so a builder that ignored the workload would fail these assertions.
        self._builder = KubernetesDeploymentBuilder(namespace=_OPERATOR_NAMESPACE)

    def test_builderRendersTheWorkload(self) -> None:
        intended = self._builder.buildIntendedDeployment(_buildWorkload())
        self.assertEqual(intended.namespace, _IDENTITY_NAMESPACE)
        self.assertTrue(intended.canonicalSpecHash)
        self.assertEqual(
            intended.identityLabels[kubernetes_identity.LABEL_JOB_ID_KEY],
            _JOB_ID,
        )
        self.assertEqual(
            intended.identityLabels[kubernetes_identity.LABEL_EXECUTOR_ID_KEY],
            _EXECUTOR_ID,
        )

    def test_theBuilderPlacesThePodWhereTheWorkloadSaysNotWhereItIsConfigured(
        self,
    ) -> None:
        """The legacy placement, rendered by the real builder.

        The bypass of design §8.3 has to land somewhere real: with no Security
        Controller, Flow Server states the legacy operator namespace and the
        unprivileged operator ServiceAccount, and this is the assertion that the
        Deployment the executor would create actually goes there. The builder is
        configured with a third namespace on purpose -- Executor Control is
        started with one, and a builder configured with the expected answer
        could not tell a workload that stated its placement from one that stated
        nothing.
        """
        builder = KubernetesDeploymentBuilder(namespace="somewhere-else")
        intended = builder.buildIntendedDeployment(_buildLegacyWorkload())
        self.assertEqual(intended.namespace, _OPERATOR_NAMESPACE)
        self.assertEqual(intended.deployment.metadata.namespace, _OPERATOR_NAMESPACE)
        podSpec = intended.deployment.spec.template.spec
        self.assertEqual(
            podSpec.service_account_name,
            kubernetes_identity.OPERATOR_SERVICE_ACCOUNT_NAME,
        )
        self.assertFalse(podSpec.automount_service_account_token)
        self.assertEqual(
            intended.identityLabels[kubernetes_identity.LABEL_IDENTITY_KEY],
            kubernetes_launch.LEGACY_OPERATOR_IDENTITY_HASH,
        )

    def test_aPartlyStatedPlacementIsRefusedBeforeItIsBuilt(self) -> None:
        """Each of the three fields dropped, one at a time.

        The rule is the backend's rule -- all three or none of them -- enforced
        here so a caller that resolved an identity and then dropped part of the
        answer is stopped before the workload leaves Flow Server. Rendering that
        shape would put the Pod in one identity's namespace running as another
        identity's ServiceAccount.
        """
        for fieldName in (
            "identityNamespace",
            "identityServiceAccountName",
            "identityHash",
        ):
            with self.subTest(fieldName=fieldName):
                with self.assertRaises(
                    kubernetes_launch.KubernetesLaunchConfigurationError
                ) as caught:
                    _buildWorkload(**{fieldName: ""})
                self.assertIn(fieldName, str(caught.exception))

    def test_operatorEntrypointIsPreservedAsArgsNotCommand(self) -> None:
        intended = self._builder.buildIntendedDeployment(_buildWorkload())
        container = intended.deployment.spec.template.spec.containers[0]
        self.assertEqual(container.name, kubernetes_identity.OPERATOR_CONTAINER_NAME)
        self.assertIsNone(container.command)
        self.assertEqual(
            container.args,
            [f"--sidecar-uri={kubernetes_identity.OPNET_SOCKET_TARGET}"],
        )

    def test_theRenderedPodMountsTheTokenOnTheSidecarOnly(self) -> None:
        """Flow Server's workload through the real builder (design §10.6, §17.3)."""
        intended = self._builder.buildIntendedDeployment(_buildWorkload())
        podSpec = intended.deployment.spec.template.spec
        self.assertEqual(
            intended.nodeBindTokenSecretName, f"opnet-node-bind-token-{_NODE_ID}"
        )
        volume = next(
            volume
            for volume in podSpec.volumes
            if volume.name == kubernetes_identity.NODE_BIND_TOKEN_VOLUME_NAME
        )
        self.assertEqual(volume.secret.secret_name, f"opnet-node-bind-token-{_NODE_ID}")
        self.assertEqual(volume.secret.default_mode, 0o440)
        sidecar = podSpec.init_containers[0]
        sidecarMount = next(
            mount
            for mount in sidecar.volume_mounts
            if mount.name == kubernetes_identity.NODE_BIND_TOKEN_VOLUME_NAME
        )
        self.assertEqual(sidecarMount.mount_path, "/var/run/lumesof/opnet-node-bind")
        self.assertTrue(sidecarMount.read_only)
        self.assertIn(
            "--braft_opnet_sidecar_node_bind_token_path="
            "/var/run/lumesof/opnet-node-bind/token",
            sidecar.args,
        )
        operator = podSpec.containers[0]
        self.assertNotIn(
            kubernetes_identity.NODE_BIND_TOKEN_VOLUME_NAME,
            [mount.name for mount in operator.volume_mounts],
        )
        self.assertNotIn(
            _NODE_BIND_TOKEN,
            kubernetes_identity.serializeCanonically(intended.deployment),
        )

    def test_theSpecHashIsTheSameWhenOnlyTheTokenChanges(self) -> None:
        first = self._builder.buildIntendedDeployment(_buildWorkload())
        second = self._builder.buildIntendedDeployment(
            _buildWorkload(nodeBindToken="nbt-a-different-value")
        )
        self.assertEqual(first.canonicalSpecHash, second.canonicalSpecHash)

    def test_sidecarIsRenderedAsANativeSidecar(self) -> None:
        intended = self._builder.buildIntendedDeployment(_buildWorkload())
        podSpec = intended.deployment.spec.template.spec
        self.assertEqual(len(podSpec.init_containers), 1)
        sidecar = podSpec.init_containers[0]
        self.assertEqual(sidecar.name, kubernetes_identity.SIDECAR_CONTAINER_NAME)
        self.assertEqual(sidecar.restart_policy, "Always")
        self.assertIsNone(sidecar.command)

    def test_backendAppliesItsOwnSidecarResourceDefaults(self) -> None:
        intended = self._builder.buildIntendedDeployment(_buildWorkload())
        sidecar = intended.deployment.spec.template.spec.init_containers[0]
        self.assertEqual(sidecar.resources.requests["cpu"], "500m")
        self.assertEqual(sidecar.resources.limits["memory"], "4Gi")

    def test_placementSelectsAndToleratesTheOperatorClass(self) -> None:
        """The flow server states the placement, and it survives to the Pod.

        Both halves are asserted, because either one alone is a job that never
        runs: the nodeSelector is what puts the Pod on an operator node, and the
        toleration is what the operator taint requires before the scheduler
        will place it there. The rendered Pod spec is read back off the *real*
        deployment builder rather than the workload proto, so a backend that
        dropped either one fails here.

        `job_label_key`/`job_label_value` are left unset on purpose: the executor
        derives them from the workload's own job id and rejects a restated value
        that disagrees with it, so restating them buys nothing and adds a way for
        the two sides to disagree.
        """
        workload = _buildWorkload()

        identity = workload.kubernetes_placement.scheduling_identity
        self.assertEqual(dict(identity.node_selector), {_OPERATOR_CLASS_KEY: "operator"})
        self.assertEqual(
            (identity.toleration.key, identity.toleration.value, identity.toleration.effect),
            (_OPERATOR_CLASS_KEY, "operator", "NoSchedule"),
        )
        self.assertEqual(identity.job_label_key, "")
        self.assertEqual(identity.job_label_value, "")

        intended = self._builder.buildIntendedDeployment(workload)
        podSpec = intended.deployment.spec.template.spec
        self.assertEqual(podSpec.node_selector, {_OPERATOR_CLASS_KEY: "operator"})
        self.assertEqual(
            [(t.key, t.operator, t.value, t.effect) for t in podSpec.tolerations],
            [(_OPERATOR_CLASS_KEY, "Equal", "operator", "NoSchedule")],
        )

    def test_renderedSidecarArgvNamesTheControlNamespaceNotItsOwn(self) -> None:
        """The end-to-end check the string assertions could not make.

        The builder is constructed with the *operator* namespace, which is where
        the Pod really runs, so this renders the same asymmetry production has:
        the container is in one namespace and every OpNet Service it dials is in
        another. The argv the kubelet would exec is read back off the rendered
        init container rather than off the workload proto.
        """
        intended = self._builder.buildIntendedDeployment(
            _buildWorkload(
                configuredOpnetControllerTarget="tcp://192.168.49.2:30052",
                configuredNodeControlTarget="tcp://192.168.49.2:30062",
                configuredDataPlaneTarget="tcp://192.168.49.2:30062",
            )
        )
        self.assertEqual(intended.namespace, _IDENTITY_NAMESPACE)
        sidecar = intended.deployment.spec.template.spec.init_containers[0]
        targetFlags = [
            argument
            for argument in sidecar.args
            if argument.startswith("--braft_opnet_sidecar_")
            and argument.endswith(tuple(f":{port}" for port in (50052, 50062)))
        ]
        self.assertEqual(len(targetFlags), 3, msg=str(sidecar.args))
        for argument in targetFlags:
            _, _, target = argument.partition("=")
            host = NetTarget.parseTarget(target).getHost()
            labels = host.split(".")
            self.assertGreater(
                len(labels),
                1,
                msg=f"{argument!r} dials a bare Service name from namespace "
                f"{intended.namespace}, which is NXDOMAIN",
            )
            self.assertEqual(labels[1], _CONTROL_NAMESPACE, msg=argument)
            self.assertNotEqual(labels[1], intended.namespace, msg=argument)

    def test_renderedSidecarCarriesLogIdentityAndNoOtlpEndpoint(self) -> None:
        """The env the kubelet would set, read off the rendered init container.

        This used to assert the opposite: that the OTLP endpoint reached the
        container namespace-qualified, because the collector Service lived in
        the control namespace while the Pod runs in the operator namespace. The
        endpoint is gone -- the sidecar writes JSON to stderr and the node's log
        agent collects it -- and the assertion is inverted rather than deleted,
        because rendering an endpoint again would silently point the sidecar at
        a Service that no longer exists.
        """
        intended = self._builder.buildIntendedDeployment(
            _buildWorkload(
                sidecarEnv=kubernetes_launch.buildSidecarEnv(
                    operatorName="even-odd-sorter",
                    logLevel="INFO",
                    otelServiceNameEnv="LUMESOF_OTEL_SERVICE_NAME",
                    logLevelEnv="LUMESOF_LOG_LEVEL",
                ),
            )
        )
        self.assertEqual(intended.namespace, _IDENTITY_NAMESPACE)
        sidecar = intended.deployment.spec.template.spec.init_containers[0]
        valueByName = {entry.name: entry.value for entry in sidecar.env}
        self.assertNotIn("LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT", valueByName)
        self.assertNotIn("OTEL_EXPORTER_OTLP_ENDPOINT", valueByName)
        # The two the sidecar's own JSON sink reads survive the removal.
        self.assertEqual(
            valueByName["LUMESOF_OTEL_SERVICE_NAME"],
            "braft-opnet-sidecar.even-odd-sorter",
        )
        self.assertEqual(valueByName["LUMESOF_LOG_LEVEL"], "INFO")

    def test_renderedSidecarCarriesNoVlogFlagByDefault(self) -> None:
        intended = self._builder.buildIntendedDeployment(_buildWorkload())
        sidecar = intended.deployment.spec.template.spec.init_containers[0]
        self.assertEqual(
            [argument for argument in sidecar.args if argument.startswith("-v")],
            [],
            msg=str(sidecar.args),
        )

    def test_renderedSidecarCarriesTheVlogFlagWhenTheClusterSetsIt(self) -> None:
        intended = self._builder.buildIntendedDeployment(
            _buildWorkload(settings=_buildSettings(sidecarVlogLevel="2"))
        )
        sidecar = intended.deployment.spec.template.spec.init_containers[0]
        self.assertIn("-v=2", sidecar.args, msg=str(sidecar.args))
        # It rides on the same argv as the sidecar's own flags rather than
        # replacing the image's entrypoint.
        self.assertIsNone(sidecar.command)

    def test_renderedSidecarCarriesNoReconnectDeadlineFlagByDefault(self) -> None:
        intended = self._builder.buildIntendedDeployment(_buildWorkload())
        sidecar = intended.deployment.spec.template.spec.init_containers[0]
        self.assertEqual(
            [
                argument
                for argument in sidecar.args
                if argument.startswith("--opnet_substrate_stream_reconnect_attempt_deadline_ms")
            ],
            [],
            msg=str(sidecar.args),
        )

    def test_eachShapeRendersItsReconnectAttemptDeadlineIntoTheSidecarArgs(self) -> None:
        # From each built-in shape's `spec.opnet.timing`, through the config
        # value the cluster exports (milliseconds, as a string), to the flag the
        # sidecar's stream client reads.
        for name in BUILTIN_SHAPE_NAMES:
            with self.subTest(shape=name):
                deadlineMs = (
                    loadBuiltinShape(name).spec.opnet.timing.reconnectAttemptDeadlineMillis()
                )
                intended = self._builder.buildIntendedDeployment(
                    _buildWorkload(
                        settings=_buildSettings(
                            sidecarReconnectAttemptDeadlineMs=str(deadlineMs)
                        )
                    )
                )
                sidecar = intended.deployment.spec.template.spec.init_containers[0]
                self.assertIn(
                    f"--opnet_substrate_stream_reconnect_attempt_deadline_ms={deadlineMs}",
                    sidecar.args,
                    msg=str(sidecar.args),
                )
        self.assertEqual(
            {
                name: loadBuiltinShape(name).spec.opnet.timing.reconnectAttemptDeadlineMillis()
                for name in BUILTIN_SHAPE_NAMES
            },
            {"test": 1000, "small": 500, "standard": 500},
        )

    def test_malformedOrTooShortReconnectDeadlineIsAConfigurationError(self) -> None:
        for value in ("2s", "-1", "499", "abc"):
            with self.subTest(value=value):
                with self.assertRaises(kubernetes_launch.KubernetesLaunchConfigurationError):
                    _buildSettings(sidecarReconnectAttemptDeadlineMs=value).validate()
        self.assertEqual(
            _buildSettings(
                sidecarReconnectAttemptDeadlineMs=" 500 "
            ).resolveSidecarReconnectAttemptDeadlineMs(),
            500,
        )
        self.assertEqual(_buildSettings().resolveSidecarReconnectAttemptDeadlineMs(), 0)

    def test_gvisorRuntimeClassReachesThePodSpec(self) -> None:
        intended = self._builder.buildIntendedDeployment(
            _buildWorkload(settings=_buildSettings(runtimeClass="gvisor"))
        )
        self.assertEqual(
            intended.deployment.spec.template.spec.runtime_class_name,
            "gvisor",
        )


class ProviderPlacementRenderTest(unittest.TestCase):
    """Provider placement, per provider, through the real Deployment builder.

    The settings are built from the values the cluster package renders for each
    provider (`resolveOperatorNodeClass`, `resolveIdentityAntiAffinity` -- the
    two `materialize_cluster_manifests` writes into the cluster config), not
    from literals, so a provider whose placement changed there changes here.
    The assertions read the rendered Pod spec off the real builder, the object
    Executor Control would create, and use literal keys: the keys are the
    contract with the nodes and with other Pods' labels.
    """

    _POOL_KEY = "lumeflow.io/operator-node-pool"
    _CLASS_KEY = _OPERATOR_CLASS_KEY

    def _renderForProvider(self, providerId: str):
        settings = _buildSettings(
            operatorNodeClass=kubernetes_executor_provisioning.resolveOperatorNodeClass(
                provider_id=providerId
            ),
            identityAntiAffinity=(
                kubernetes_executor_provisioning.resolveIdentityAntiAffinity(
                    provider_id=providerId
                )
            ),
        )
        workload = _buildWorkload(settings=settings)
        builder = KubernetesDeploymentBuilder(namespace=_OPERATOR_NAMESPACE)
        return workload, builder.buildIntendedDeployment(workload).deployment

    def _requiredAntiAffinityTerms(self, podSpec):
        antiAffinity = podSpec.affinity.pod_anti_affinity
        if antiAffinity is None:
            return []
        return list(
            antiAffinity.required_during_scheduling_ignored_during_execution or []
        )

    def test_gkePlacesByTheOperatorClassWithTheIdentityAntiAffinity(self) -> None:
        workload, deployment = self._renderForProvider("gke")
        self.assertTrue(workload.kubernetes_placement.require_identity_anti_affinity)
        podSpec = deployment.spec.template.spec

        self.assertEqual(podSpec.node_selector, {self._CLASS_KEY: "operator"})
        self.assertEqual(len(podSpec.tolerations), 1)
        toleration = podSpec.tolerations[0]
        self.assertEqual(
            (toleration.key, toleration.operator, toleration.value, toleration.effect),
            (self._CLASS_KEY, "Equal", "operator", "NoSchedule"),
        )
        # No pool anywhere: neither the job's nor the cluster default.
        self.assertNotIn(self._POOL_KEY, podSpec.node_selector)

        terms = self._requiredAntiAffinityTerms(podSpec)
        self.assertEqual(len(terms), 1)
        term = terms[0]
        self.assertEqual(term.topology_key, "kubernetes.io/hostname")
        self.assertEqual(
            term.namespace_selector.match_labels,
            {"lumesof.dev/identity-namespace": "true"},
        )
        self.assertEqual(term.label_selector.match_labels, {"app": "lumeflow-operator"})
        expressions = [
            (e.key, e.operator, list(e.values))
            for e in term.label_selector.match_expressions
        ]
        # NotIn the Pod's *own* identity key, read off the Pod's own label.
        ownKey = deployment.spec.template.metadata.labels["lumeflow-identity"]
        self.assertEqual(ownKey, _IDENTITY_HASH)
        self.assertEqual(expressions, [("lumeflow-identity", "NotIn", [ownKey])])

    def test_localPlacesByTheOperatorClassWithNoIdentityAntiAffinity(self) -> None:
        workload, deployment = self._renderForProvider("local")
        self.assertFalse(workload.kubernetes_placement.require_identity_anti_affinity)
        podSpec = deployment.spec.template.spec

        self.assertEqual(podSpec.node_selector, {self._CLASS_KEY: "operator"})
        self.assertEqual(
            [(t.key, t.value, t.effect) for t in podSpec.tolerations],
            [(self._CLASS_KEY, "operator", "NoSchedule")],
        )
        self.assertNotIn(self._POOL_KEY, podSpec.node_selector)
        self.assertEqual(self._requiredAntiAffinityTerms(podSpec), [])

    def test_kubeconfigPlacesByTheOperatorClassWithTheIdentityAntiAffinity(self) -> None:
        workload, deployment = self._renderForProvider("kubeconfig")
        self.assertTrue(workload.kubernetes_placement.require_identity_anti_affinity)
        podSpec = deployment.spec.template.spec

        self.assertEqual(podSpec.node_selector, {self._CLASS_KEY: "operator"})
        self.assertEqual(
            [(t.key, t.value, t.effect) for t in podSpec.tolerations],
            [(self._CLASS_KEY, "operator", "NoSchedule")],
        )
        terms = self._requiredAntiAffinityTerms(podSpec)
        self.assertEqual(len(terms), 1)
        self.assertEqual(
            [
                (e.key, e.operator, list(e.values))
                for e in terms[0].label_selector.match_expressions
            ],
            [("lumeflow-identity", "NotIn", [_IDENTITY_HASH])],
        )

    def test_malformedProviderPlacementIsAConfigurationError(self) -> None:
        for overrides, key in (
            ({"operatorNodeClass": "operators"}, "operator_node_class"),
            # The retired pool placement's absent class is no longer a value.
            ({"operatorNodeClass": "pool"}, "operator_node_class"),
            ({"identityAntiAffinity": "yes"}, "identity_anti_affinity"),
        ):
            with self.subTest(overrides=overrides):
                with self.assertRaises(
                    kubernetes_launch.KubernetesLaunchConfigurationError
                ) as caught:
                    _buildSettings(**overrides).validate()
                self.assertIn(f"executor.kubernetes.{key}", str(caught.exception))


class StatusClassificationTest(unittest.TestCase):
    def setUp(self) -> None:
        self._bound = kubernetes_launch.KubernetesPollBound()

    def _classify(self, status, **kwargs):
        return kubernetes_launch.classifyKubernetesWorkloadStatus(
            status,
            pollBound=self._bound,
            **kwargs,
        )

    def test_pendingOnSchedulingKeepsWaiting(self) -> None:
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                phase="Pending",
                reason="Unschedulable",
                schedulingReason="0/2 nodes are available",
            )
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_WAIT)
        self.assertEqual(
            decision.reasonName,
            kubernetes_launch.REASON_SCHEDULING_PENDING,
        )
        self.assertIn("0/2 nodes are available", decision.detail)

    def test_pendingOnSchedulingNeverBecomesTerminalHoweverLongItWaits(self) -> None:
        for _ in range(20):
            decision = self._classify(
                _buildStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                    phase="Pending",
                    reason="Unschedulable",
                    schedulingReason="0/2 nodes are available",
                )
            )
            self.assertEqual(decision.action, kubernetes_launch.ACTION_WAIT)

    def test_imagePullFailureWaitsUntilTheBoundThenFails(self) -> None:
        status = _buildStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            phase="Pending",
            reason="ImagePullBackOff",
        )
        first = self._classify(status, imagePullPollBound=3)
        second = self._classify(status, imagePullPollBound=3)
        third = self._classify(status, imagePullPollBound=3)
        self.assertEqual(first.action, kubernetes_launch.ACTION_WAIT)
        self.assertEqual(second.action, kubernetes_launch.ACTION_WAIT)
        self.assertEqual(third.action, kubernetes_launch.ACTION_FAIL)
        self.assertEqual(
            third.reasonName,
            kubernetes_launch.REASON_IMAGE_PULL_FAILURE,
        )

    def test_imagePullBoundSurvivesTheKubeletsReasonAlternation(self) -> None:
        # The kubelet alternates within the image-pull family while it retries:
        # ErrImagePull right after a failed attempt, ImagePullBackOff while
        # backing off. Counting the exact string would reset the run on every
        # alternation, so the bound would never trip and the launch would wait
        # out the whole readiness deadline instead of failing.
        errPull = _buildStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            phase="Pending",
            reason="ErrImagePull",
        )
        backOff = _buildStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            phase="Pending",
            reason="ImagePullBackOff",
        )
        first = self._classify(errPull, imagePullPollBound=3)
        second = self._classify(backOff, imagePullPollBound=3)
        third = self._classify(errPull, imagePullPollBound=3)
        self.assertEqual(first.action, kubernetes_launch.ACTION_WAIT)
        self.assertEqual(second.action, kubernetes_launch.ACTION_WAIT)
        self.assertEqual(third.action, kubernetes_launch.ACTION_FAIL)
        self.assertEqual(
            third.reasonName, kubernetes_launch.REASON_IMAGE_PULL_FAILURE
        )

    def test_imagePullBoundResetsWhenThePullStopsFailing(self) -> None:
        # A reason outside the image-pull family does reset it: the pull
        # succeeded and the workload moved on, so a later failure starts a new
        # run rather than inheriting the old count.
        pulling = _buildStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            phase="Pending",
            reason="ErrImagePull",
        )
        self._classify(pulling, imagePullPollBound=3)
        self._classify(pulling, imagePullPollBound=3)
        self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                phase="Pending",
                reason="ContainerCreating",
            ),
            imagePullPollBound=3,
        )
        resumed = self._classify(pulling, imagePullPollBound=3)
        self.assertEqual(resumed.action, kubernetes_launch.ACTION_WAIT)

    def test_everyImagePullFailureReasonIsRecognized(self) -> None:
        from lumecode.actgraph.runtime.v1.executor.kubernetes import workload_status

        for reason in sorted(workload_status.IMAGE_PULL_FAILURE_REASONS):
            bound = kubernetes_launch.KubernetesPollBound()
            decision = kubernetes_launch.classifyKubernetesWorkloadStatus(
                _buildStatus(
                    runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                    phase="Pending",
                    reason=reason,
                ),
                pollBound=bound,
                imagePullPollBound=1,
            )
            self.assertEqual(
                decision.reasonName,
                kubernetes_launch.REASON_IMAGE_PULL_FAILURE,
                msg=reason,
            )

    def test_restartLoopIsReportedRatherThanRetried(self) -> None:
        # A real CrashLoopBackOff: non-zero exits *and* a climbing restart count,
        # with the phase still Running. It must reach the restart-loop branch
        # rather than being classified terminal by the termination detail, or the
        # restart-loop path is dead for the only case that produces it.
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                phase="Running",
                reason="CrashLoopBackOff",
                sidecarRestarts=4,
                termination={"exitCode": 1, "reason": "Error"},
            ),
            restartLoopThreshold=3,
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_FAIL)
        self.assertEqual(decision.reasonName, kubernetes_launch.REASON_RESTART_LOOP)
        self.assertIn("sidecar_restarts=4", decision.detail)
        self.assertIn("last_exit_code=1", decision.detail)
        self.assertIn(
            decision.reasonName,
            kubernetes_launch.NON_RETRYABLE_REASONS,
        )

    def test_oneNonZeroSidecarRestartIsNotATerminalFailure(self) -> None:
        # The defect this test pins. `last_termination` is populated on every
        # restart, so a sidecar that crashed once with exit 1 and came back
        # carries a non-zero exit code while the Pod is still Running. That is
        # the single restart the design expects the operator to reconnect
        # through, so it must be a wait -- not a permanent failure, and not a
        # restart loop at a threshold of three.
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                phase="Running",
                reason="ContainersNotReady",
                sidecarRestarts=1,
                termination={"exitCode": 1, "reason": "Error"},
            ),
            restartLoopThreshold=3,
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_WAIT)
        self.assertNotEqual(
            decision.reasonName,
            kubernetes_launch.REASON_TERMINAL_CONTAINER_FAILURE,
        )
        self.assertNotEqual(
            decision.reasonName, kubernetes_launch.REASON_RESTART_LOOP
        )

    def test_oneSidecarRestartIsNotARestartLoop(self) -> None:
        # A sidecar restart is expected and the operator's stream supervisor
        # reconnects to it, so one restart must not fail the launch. The fixture
        # supplies the termination the mapper would set for that restart.
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
                phase="Running",
                sidecarRestarts=1,
            ),
            restartLoopThreshold=3,
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_WAIT)

    def test_nonZeroRestartBelowThresholdStaysAWaitAcrossManyPolls(self) -> None:
        # Not merely one poll: a workload that restarted once and is slow to
        # report must keep waiting for as long as the readiness deadline allows.
        status = _buildStatus(
            runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            phase="Running",
            reason="ContainersNotReady",
            sidecarRestarts=2,
            termination={"exitCode": 137, "reason": "Error"},
        )
        for _ in range(20):
            decision = self._classify(status, restartLoopThreshold=3)
            self.assertEqual(decision.action, kubernetes_launch.ACTION_WAIT)

    def test_terminalContainerFailureIsNotRetried(self) -> None:
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                phase="Failed",
                reason="Error",
                termination={"exitCode": 2, "reason": "Error"},
            )
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_FAIL)
        self.assertEqual(
            decision.reasonName,
            kubernetes_launch.REASON_TERMINAL_CONTAINER_FAILURE,
        )
        self.assertIn("exit_code=2", decision.detail)

    def test_terminationWithExitZeroDuringRunningIsNotTerminal(self) -> None:
        # A clean previous termination is how a gracefully restarted sidecar
        # looks. It must not be read as a terminal container failure.
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
                phase="Running",
                sidecarRestarts=1,
                termination={"exitCode": 0, "reason": "Completed"},
            )
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_WAIT)

    def test_terminalStatusesCarryTheTerminationDetailInTheMessage(self) -> None:
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_FAILED,
                phase="Failed",
                reason="Error",
                sidecarRestarts=2,
                termination={"exitCode": 9, "reason": "OOMKilled", "signal": 9},
            )
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_FAIL)
        self.assertEqual(
            decision.reasonName,
            kubernetes_launch.REASON_TERMINAL_CONTAINER_FAILURE,
        )
        self.assertIn("exit_code=9", decision.detail)
        self.assertIn("OOMKilled", decision.detail)

    def test_exitedAndTerminatedAreTerminal(self) -> None:
        for runtimeStatus in (
            executor_control_service_pb2.RUNTIME_STATUS_EXITED,
            executor_control_service_pb2.RUNTIME_STATUS_TERMINATED,
        ):
            decision = kubernetes_launch.classifyKubernetesWorkloadStatus(
                _buildStatus(runtimeStatus=runtimeStatus, phase="Running"),
                pollBound=kubernetes_launch.KubernetesPollBound(),
            )
            self.assertEqual(decision.action, kubernetes_launch.ACTION_FAIL)
            self.assertEqual(
                decision.reasonName,
                kubernetes_launch.REASON_TERMINAL_CONTAINER_FAILURE,
            )

    def test_runningButNotReadyIsDistinctFromSchedulingPending(self) -> None:
        # Design goal 6: Flow Server must be able to tell "pending on scheduling"
        # from "running but not yet ready". Both arrive as PENDING, so the phase
        # is what separates them.
        notReady = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                phase="Running",
                reason="ContainersNotReady",
            )
        )
        self.assertEqual(notReady.action, kubernetes_launch.ACTION_WAIT)
        self.assertEqual(notReady.reasonName, kubernetes_launch.REASON_NOT_READY)

        unscheduled = kubernetes_launch.classifyKubernetesWorkloadStatus(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                phase="Pending",
                reason="Unschedulable",
                schedulingReason="0/2 nodes are available",
            ),
            pollBound=kubernetes_launch.KubernetesPollBound(),
        )
        self.assertEqual(
            unscheduled.reasonName, kubernetes_launch.REASON_SCHEDULING_PENDING
        )
        self.assertNotEqual(notReady.reasonName, unscheduled.reasonName)

    def test_notReadyIsRecognizedFromTheReasonEvenWithoutThePhase(self) -> None:
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                phase="",
                reason="ContainersNotReady",
            )
        )
        self.assertEqual(decision.reasonName, kubernetes_launch.REASON_NOT_READY)

    def test_runningWorkloadIsNeverReportedAsReady(self) -> None:
        # Deployment readiness is a Kubernetes-level signal, not Flow readiness.
        # This classifier must never be able to say "the operator is live"; the
        # OpNet heartbeat is the only authority for that.
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
                phase="Running",
                reason="",
            )
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_WAIT)
        self.assertNotEqual(decision.action, kubernetes_launch.ACTION_READY)

    def test_statusWithoutDetailStillClassifies(self) -> None:
        decision = self._classify(
            _buildStatus(
                runtimeStatus=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
                withDetail=False,
            )
        )
        self.assertEqual(decision.action, kubernetes_launch.ACTION_WAIT)
        self.assertEqual(
            decision.reasonName,
            kubernetes_launch.REASON_SCHEDULING_PENDING,
        )


class MetricsTest(unittest.TestCase):
    def test_decisionsAreFoldedIntoTheRightCounters(self) -> None:
        metrics = kubernetes_launch.KubernetesLaunchMetrics()
        metrics.recordDecision(
            kubernetes_launch.KubernetesStatusDecision(
                action=kubernetes_launch.ACTION_WAIT,
                reasonName=kubernetes_launch.REASON_SCHEDULING_PENDING,
            )
        )
        metrics.recordDecision(
            kubernetes_launch.KubernetesStatusDecision(
                action=kubernetes_launch.ACTION_WAIT,
                reasonName=kubernetes_launch.REASON_IMAGE_PULL_FAILURE,
            )
        )
        metrics.recordDecision(
            kubernetes_launch.KubernetesStatusDecision(
                action=kubernetes_launch.ACTION_FAIL,
                reasonName=kubernetes_launch.REASON_IMAGE_PULL_FAILURE,
            )
        )
        metrics.recordDecision(
            kubernetes_launch.KubernetesStatusDecision(
                action=kubernetes_launch.ACTION_FAIL,
                reasonName=kubernetes_launch.REASON_RESTART_LOOP,
            )
        )
        metrics.recordDecision(
            kubernetes_launch.KubernetesStatusDecision(
                action=kubernetes_launch.ACTION_FAIL,
                reasonName=kubernetes_launch.REASON_TERMINAL_CONTAINER_FAILURE,
            )
        )
        self.assertEqual(metrics.schedulingPendingObservations, 1)
        # Two image-pull observations, one of which tripped the bound. The
        # failure counter must count the fault, not the poll cadence.
        self.assertEqual(metrics.imagePullWaitObservations, 2)
        self.assertEqual(metrics.imagePullFailures, 1)
        self.assertEqual(metrics.restartLoopsReported, 1)
        self.assertEqual(metrics.terminalContainerFailures, 1)

    def test_notReadyObservationsAreCountedSeparately(self) -> None:
        metrics = kubernetes_launch.KubernetesLaunchMetrics()
        metrics.recordDecision(
            kubernetes_launch.KubernetesStatusDecision(
                action=kubernetes_launch.ACTION_WAIT,
                reasonName=kubernetes_launch.REASON_NOT_READY,
            )
        )
        self.assertEqual(metrics.notReadyObservations, 1)
        self.assertEqual(metrics.schedulingPendingObservations, 0)

    def test_incompleteDestroyIsCounted(self) -> None:
        metrics = kubernetes_launch.KubernetesLaunchMetrics()
        metrics.recordDestroyIncomplete()
        metrics.recordDestroyTimeout()
        self.assertEqual(metrics.destroyIncomplete, 1)
        self.assertEqual(metrics.destroyTimeouts, 1)

    def test_latencyAggregatesAreRunningRatherThanSampled(self) -> None:
        metrics = kubernetes_launch.KubernetesLaunchMetrics()
        metrics.recordLaunch(latencySeconds=0.5)
        metrics.recordLaunch(latencySeconds=1.5)
        self.assertEqual(metrics.workloadLaunches, 2)
        self.assertEqual(metrics.launchLatencyMaxSeconds, 1.5)
        self.assertEqual(metrics.launchLatencyLastSeconds, 1.5)
        self.assertAlmostEqual(metrics.getLaunchLatencyMeanSeconds(), 1.0)

    def test_schedulingLatencyIsTracked(self) -> None:
        metrics = kubernetes_launch.KubernetesLaunchMetrics()
        metrics.recordSchedulingLatency(latencySeconds=2.0)
        self.assertEqual(metrics.schedulingLatencyObservations, 1)
        self.assertAlmostEqual(metrics.getSchedulingLatencyMeanSeconds(), 2.0)

    def test_debugPreservationCountsJobsAndExecutors(self) -> None:
        metrics = kubernetes_launch.KubernetesLaunchMetrics()
        metrics.recordDebugPreservation(preservedExecutors=3)
        metrics.recordDebugPreservation(preservedExecutors=1)
        self.assertEqual(metrics.debugPreservedJobs, 2)
        self.assertEqual(metrics.debugPreservedExecutors, 4)


if __name__ == "__main__":
    import logging

    logging.basicConfig(level=logging.INFO)
    unittest.main()
