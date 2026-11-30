"""Tests for the runtime Deployment builder."""

from __future__ import annotations

import copy
import logging
import unittest
import uuid

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.kubernetes import (
    deployment_builder,
    kubernetes_identity,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
    NATIVE_SIDECAR_RESTART_POLICY,
    SIDECAR_DEFAULT_CPU_LIMIT,
    SIDECAR_DEFAULT_CPU_REQUEST,
    SIDECAR_DEFAULT_MEMORY_LIMIT,
    SIDECAR_DEFAULT_MEMORY_REQUEST,
    KubernetesDeploymentBuilder,
    WorkloadValidationError,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.workload_fixtures import (
    IDENTITY_HASH,
    IDENTITY_NAMESPACE,
    IDENTITY_SERVICE_ACCOUNT_NAME,
    SIDECAR_BIND_TARGET,
    buildIdentityPlacedWorkload,
    buildOperatorWorkload,
    buildOperatorResources,
    buildUnplacedWorkload,
)

logging.basicConfig(level=logging.INFO)

NAMESPACE = "lumeflow-operators"


class DeploymentShapeTests(unittest.TestCase):
    def setUp(self) -> None:
        self._builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)
        self._jobId = str(uuid.uuid4())
        self._executorId = str(uuid.uuid4())
        self._workload = buildOperatorWorkload(
            jobId=self._jobId,
            executorId=self._executorId,
        )
        self._intended = self._builder.buildIntendedDeployment(self._workload)
        self._deployment = self._intended.deployment
        self._podSpec = self._deployment.spec.template.spec

    def test_deploymentIsSingleReplicaWithRecreateStrategy(self) -> None:
        self.assertEqual(self._deployment.spec.replicas, 1)
        self.assertEqual(self._deployment.spec.strategy.type, "Recreate")
        self.assertEqual(self._deployment.api_version, "apps/v1")
        self.assertEqual(self._deployment.kind, "Deployment")

    def test_metadataCarriesTheDeterministicNameAndNamespace(self) -> None:
        self.assertEqual(
            self._deployment.metadata.name,
            kubernetes_identity.buildDeploymentName(
                jobId=self._jobId,
                executorId=self._executorId,
            ),
        )
        # The identity's namespace, not the backend's configured one: every
        # workload now carries placement, so `NAMESPACE` never names a Pod.
        self.assertEqual(self._deployment.metadata.namespace, IDENTITY_NAMESPACE)

    def test_selectorTemplateAndMetadataShareTheIdentityLabels(self) -> None:
        expected = kubernetes_identity.buildIdentityLabels(
            jobId=self._jobId,
            executorId=self._executorId,
            operatorName="sorter",
            identityHash=IDENTITY_HASH,
        )
        self.assertEqual(self._deployment.metadata.labels, expected)
        self.assertEqual(self._deployment.spec.selector.match_labels, expected)
        self.assertEqual(self._deployment.spec.template.metadata.labels, expected)

    def test_sidecarIsANativeSidecarUnderInitContainers(self) -> None:
        self.assertEqual(len(self._podSpec.init_containers), 1)
        sidecar = self._podSpec.init_containers[0]
        self.assertEqual(sidecar.name, kubernetes_identity.SIDECAR_CONTAINER_NAME)
        # restartPolicy Always on an initContainers entry is what makes it a
        # native sidecar rather than a run-to-completion init container.
        self.assertEqual(sidecar.restart_policy, NATIVE_SIDECAR_RESTART_POLICY)
        self.assertEqual(len(self._podSpec.containers), 1)
        self.assertEqual(
            self._podSpec.containers[0].name,
            kubernetes_identity.OPERATOR_CONTAINER_NAME,
        )

    def test_sidecarStartupProbeIsTheGateOnOperatorStart(self) -> None:
        """The startup probe is the reason this is a native sidecar at all.

        Native-sidecar ordering alone only guarantees the sidecar process
        started. Without this probe the operator container can start before the
        sidecar is serving and its first OpNet call races an unbound socket.
        """
        sidecar = self._podSpec.init_containers[0]
        probe = sidecar.startup_probe
        self.assertIsNotNone(probe)
        # Exec, because the health service is on a UDS: no HTTP, TCP, or the
        # built-in grpc probe type can reach it.
        self.assertIsNone(probe.http_get)
        self.assertIsNone(probe.tcp_socket)
        command = probe._exec.command
        self.assertEqual(
            command[0], kubernetes_identity.SIDECAR_HEALTHCHECK_BINARY_PATH
        )
        self.assertIn(
            f"{kubernetes_identity.SIDECAR_HEALTHCHECK_PROBE_FLAG}="
            f"{kubernetes_identity.SIDECAR_PROBE_STARTUP}",
            command,
        )
        self.assertIn(
            f"{kubernetes_identity.SIDECAR_HEALTHCHECK_TARGET_FLAG}="
            f"{SIDECAR_BIND_TARGET}",
            command,
        )
        self.assertEqual(
            probe.failure_threshold,
            kubernetes_identity.SIDECAR_STARTUP_PROBE_FAILURE_THRESHOLD,
        )
        self.assertEqual(
            probe.period_seconds,
            kubernetes_identity.SIDECAR_STARTUP_PROBE_PERIOD_SECONDS,
        )

    def test_aZeroInitialDelayIsRenderedAsUnsetNotAsAnExplicitZero(self) -> None:
        """`initialDelaySeconds` is omitempty, so an explicit 0 vanishes on the wire.

        A real API server returns it absent and the client parses None, so an
        intended object carrying an explicit 0 would never match the served one's
        canonical hash. The value means exactly what its absence means, so it is
        rendered as unset. This is the one asymmetry a hash comparison cannot see
        coming, because both sides look correct in isolation.
        """
        sidecar = self._podSpec.init_containers[0]
        self.assertEqual(
            kubernetes_identity.SIDECAR_STARTUP_PROBE_INITIAL_DELAY_SECONDS, 0
        )
        self.assertIsNone(sidecar.startup_probe.initial_delay_seconds)

    def test_aNonZeroInitialDelayIsStillRendered(self) -> None:
        # Only the no-op zero is elided. A meaningful delay does round trip on the
        # wire, so it must stay in the rendered object and therefore in the hash.
        probe = deployment_builder._buildSidecarProbe(
            probe=kubernetes_identity.SIDECAR_PROBE_STARTUP,
            target=SIDECAR_BIND_TARGET,
            periodSeconds=2,
            failureThreshold=60,
            initialDelaySeconds=5,
        )
        self.assertEqual(probe.initial_delay_seconds, 5)

    def test_theBuilderNeverSetsEnableServiceLinks(self) -> None:
        # Server-defaulted to true, and excluded from the canonical hash on that
        # basis. If this builder ever starts setting it, the exclusion becomes a
        # blind spot and this test is the thing that says so.
        self.assertIsNone(self._podSpec.enable_service_links)

    def test_everyProbePassesItsKindExplicitly(self) -> None:
        """An omitted probe kind would fall back to liveness.

        Liveness answers SERVING from server start, so a startup probe that did
        not name its kind would pass immediately and open the gate before the
        cold path finished -- the exact failure the flag's lack of a default
        exists to prevent.
        """
        sidecar = self._podSpec.init_containers[0]
        expected = {
            "startup_probe": kubernetes_identity.SIDECAR_PROBE_STARTUP,
            "readiness_probe": kubernetes_identity.SIDECAR_PROBE_READINESS,
            "liveness_probe": kubernetes_identity.SIDECAR_PROBE_LIVENESS,
        }
        for attribute, probeKind in expected.items():
            with self.subTest(probe=attribute):
                probe = getattr(sidecar, attribute)
                self.assertIsNotNone(probe)
                self.assertIn(
                    f"{kubernetes_identity.SIDECAR_HEALTHCHECK_PROBE_FLAG}="
                    f"{probeKind}",
                    probe._exec.command,
                )

    def test_livenessToleratesUpstreamLossLongerThanReadiness(self) -> None:
        """Liveness must be the slower of the two to trip.

        Upstream substrate loss is reversible and belongs to readiness. If
        liveness tripped first, a brief substrate blip would restart every
        sidecar in the cluster at once and turn a recoverable outage into a
        crash loop.
        """
        sidecar = self._podSpec.init_containers[0]
        livenessBudget = (
            sidecar.liveness_probe.period_seconds
            * sidecar.liveness_probe.failure_threshold
        )
        readinessBudget = (
            sidecar.readiness_probe.period_seconds
            * sidecar.readiness_probe.failure_threshold
        )
        self.assertGreater(livenessBudget, readinessBudget)

    def test_readinessIsRestoredByASingleSuccess(self) -> None:
        # Readiness has to be reversible: a one-way latch would leave the
        # sidecar permanently not-ready after one transient blip.
        sidecar = self._podSpec.init_containers[0]
        self.assertEqual(
            sidecar.readiness_probe.success_threshold,
            kubernetes_identity.SIDECAR_READINESS_PROBE_SUCCESS_THRESHOLD,
        )
        self.assertEqual(sidecar.readiness_probe.success_threshold, 1)

    def test_kubeletExecTimeoutExceedsTheProbeRpcDeadline(self) -> None:
        # Otherwise the kubelet kills a slow Check before the binary can report
        # it, turning a diagnosable probe failure into an opaque one.
        sidecar = self._podSpec.init_containers[0]
        rpcTimeoutSeconds = kubernetes_identity.SIDECAR_PROBE_RPC_TIMEOUT_MS / 1000
        for attribute in ("startup_probe", "readiness_probe", "liveness_probe"):
            with self.subTest(probe=attribute):
                probe = getattr(sidecar, attribute)
                self.assertGreater(probe.timeout_seconds, rpcTimeoutSeconds)

    def test_probesFollowTheSocketTheSidecarActuallyBinds(self) -> None:
        """A workload may bind another filename on the shared mount.

        Probing a hardcoded default in that case would fail every time, so the
        startup gate would never open and the operator container would never be
        started -- with nothing in Pod status naming the cause.
        """
        customTarget = (
            f"unix://{kubernetes_identity.OPNET_VOLUME_MOUNT_PATH}/alt.sock"
        )
        workload = buildOperatorWorkload(
            jobId=self._jobId,
            executorId=self._executorId,
            sidecarBindTarget=customTarget,
        )
        sidecar = (
            self._builder.buildIntendedDeployment(workload)
            .deployment.spec.template.spec.init_containers[0]
        )
        for attribute in ("startup_probe", "readiness_probe", "liveness_probe"):
            with self.subTest(probe=attribute):
                self.assertIn(
                    f"{kubernetes_identity.SIDECAR_HEALTHCHECK_TARGET_FLAG}="
                    f"{customTarget}",
                    getattr(sidecar, attribute)._exec.command,
                )

    def test_theOperatorContainerCarriesNoProbes(self) -> None:
        # The operator image is customer-supplied, so this builder cannot know
        # any health surface to probe. Operator liveness is the OpNet heartbeat.
        operator = self._podSpec.containers[0]
        self.assertIsNone(operator.startup_probe)
        self.assertIsNone(operator.readiness_probe)
        self.assertIsNone(operator.liveness_probe)

    def test_operatorArgvIsAppendedAsArgsSoTheEntrypointSurvives(self) -> None:
        operator = self._podSpec.containers[0]
        self.assertIsNone(operator.command)
        self.assertEqual(
            operator.args,
            ["--opnet-target", self._workload.opnet_targets.sidecar_bind_target],
        )

    def test_sharedVolumeIsMemoryBackedBoundedAndMountedInBothContainers(self) -> None:
        volume = self._volumeNamed(kubernetes_identity.OPNET_VOLUME_NAME)
        self.assertEqual(volume.empty_dir.medium, "Memory")
        self.assertEqual(volume.empty_dir.size_limit, "16Mi")
        for container in (self._podSpec.containers[0], self._podSpec.init_containers[0]):
            mounts = {mount.name: mount for mount in container.volume_mounts}
            self.assertIn(kubernetes_identity.OPNET_VOLUME_NAME, mounts)
            self.assertEqual(
                mounts[kubernetes_identity.OPNET_VOLUME_NAME].mount_path,
                kubernetes_identity.OPNET_VOLUME_MOUNT_PATH,
            )

    def _volumeNamed(self, name: str):
        matching = [
            volume for volume in self._podSpec.volumes if volume.name == name
        ]
        self.assertEqual(len(matching), 1, f"expected exactly one {name} volume")
        return matching[0]

    def test_podSecurityContextSetsFsGroupRatherThanAUid(self) -> None:
        self.assertEqual(self._podSpec.security_context.fs_group, 65532)
        self.assertIsNone(self._podSpec.security_context.run_as_user)

    def test_runtimeClassIsPassedThroughAndOmittedWhenEmpty(self) -> None:
        self.assertEqual(self._podSpec.runtime_class_name, "gvisor")
        withoutClass = self._builder.buildIntendedDeployment(
            buildOperatorWorkload(runtimeClass="")
        )
        self.assertIsNone(withoutClass.deployment.spec.template.spec.runtime_class_name)

    def test_unsetSchedulingIdentityRendersNoNodeSelector(self) -> None:
        """No scheduling identity, no nodeSelector.

        The executor states no placement of its own. A default invented here
        would be a constraint no caller asked for and no caller can see, which
        on a cluster whose nodes do not carry that label is an operator Pod that
        stays Pending with nothing in the workload naming the cause.
        """
        self.assertIsNone(self._podSpec.node_selector)

    def test_explicitNodeSelectorIsHonored(self) -> None:
        intended = self._builder.buildIntendedDeployment(
            buildOperatorWorkload(
                nodeSelector={
                    "lumeflow.io/operator-node-pool": "team-a",
                    "kubernetes.io/os": "linux",
                }
            )
        )
        self.assertEqual(
            intended.deployment.spec.template.spec.node_selector,
            {
                "kubernetes.io/os": "linux",
                "lumeflow.io/operator-node-pool": "team-a",
            },
        )

    def test_unsetSchedulingIdentityRendersNoTolerations(self) -> None:
        self.assertIsNone(self._podSpec.tolerations)

    def test_explicitTolerationIsPassedThroughVerbatim(self) -> None:
        intended = self._builder.buildIntendedDeployment(
            buildOperatorWorkload(
                nodeSelector={"lumeflow.io/operator-node-pool": "team-a"},
                tolerationKey="lumeflow.io/operator-node-pool",
                tolerationValue="team-a",
                tolerationEffect="NoSchedule",
            )
        )
        tolerations = intended.deployment.spec.template.spec.tolerations
        self.assertEqual(len(tolerations), 1)
        toleration = tolerations[0]
        self.assertEqual(toleration.key, "lumeflow.io/operator-node-pool")
        self.assertEqual(toleration.operator, "Equal")
        self.assertEqual(toleration.value, "team-a")
        self.assertEqual(toleration.effect, "NoSchedule")

    def test_aTolerationWithNoKeyRendersNoToleration(self) -> None:
        """An empty toleration submessage is not a toleration.

        `Equal` with an empty key is not a wildcard -- the API rejects it -- so a
        placement that set the submessage and nothing else must render nothing
        rather than a malformed term.
        """
        workload = buildOperatorWorkload()
        workload.kubernetes_placement.scheduling_identity.toleration.SetInParent()
        intended = self._builder.buildIntendedDeployment(workload)
        self.assertIsNone(intended.deployment.spec.template.spec.tolerations)

    def test_noRequiredAntiAffinityIsRenderedUnlessTheWorkloadAsksForIt(self) -> None:
        """No required term of the builder's own.

        The one-job-per-node rule is gone -- on a fixed pool it capped
        concurrency at the pool's node count -- and the identity anti-affinity is
        the workload's to ask for (`IdentityAntiAffinityTests`). This fixture
        does not ask.
        """
        self.assertIsNone(self._podSpec.affinity.pod_anti_affinity)

    def test_preferredAffinityPacksTheSameJobOntoOneHost(self) -> None:
        weighted = (
            self._podSpec.affinity.pod_affinity
            .preferred_during_scheduling_ignored_during_execution
        )
        self.assertEqual(len(weighted), 1)
        self.assertGreater(weighted[0].weight, 0)
        term = weighted[0].pod_affinity_term
        self.assertEqual(term.topology_key, "kubernetes.io/hostname")
        expression = term.label_selector.match_expressions[0]
        self.assertEqual(expression.key, "lumeflow-job-id")
        self.assertEqual(expression.operator, "In")
        self.assertEqual(expression.values, [self._jobId])

    def test_thePodSelectorIsASubsetOfTheRenderedLabels(self) -> None:
        """The invariant Pod selection actually needs.

        The selector is built from the ids alone, so it must always be a subset of
        what the rendered Pods carry -- otherwise a status read finds no Pod for a
        healthy workload. Asserting the subset relation rather than equality is
        the point: equality is what coupled the selector to the workload-derived
        operator name in the first place.
        """
        rendered = self._deployment.spec.template.metadata.labels
        selectorLabels = kubernetes_identity.buildSelectorLabels(
            jobId=self._jobId,
            executorId=self._executorId,
        )
        self.assertLessEqual(set(selectorLabels.items()), set(rendered.items()))
        self.assertNotIn(
            kubernetes_identity.LABEL_OPERATOR_NAME_KEY, selectorLabels
        )

    def test_operatorResourcesAreRenderedVerbatim(self) -> None:
        resources = self._podSpec.containers[0].resources
        self.assertEqual(resources.requests, {"cpu": "1", "memory": "2Gi"})
        self.assertEqual(resources.limits, {"cpu": "2", "memory": "4Gi"})

    def test_sidecarResourcesFallBackToTheClusterDefaults(self) -> None:
        resources = self._podSpec.init_containers[0].resources
        self.assertEqual(
            resources.requests,
            {
                "cpu": SIDECAR_DEFAULT_CPU_REQUEST,
                "memory": SIDECAR_DEFAULT_MEMORY_REQUEST,
            },
        )
        self.assertEqual(
            resources.limits,
            {"cpu": SIDECAR_DEFAULT_CPU_LIMIT, "memory": SIDECAR_DEFAULT_MEMORY_LIMIT},
        )

    def test_explicitSidecarResourcesOverrideTheDefaults(self) -> None:
        intended = self._builder.buildIntendedDeployment(
            buildOperatorWorkload(
                sidecarResources=executor_control_service_pb2.ContainerResources(
                    cpu_request="250m",
                    memory_request="512Mi",
                    cpu_limit="1",
                    memory_limit="2Gi",
                )
            )
        )
        resources = intended.deployment.spec.template.spec.init_containers[0].resources
        self.assertEqual(resources.requests, {"cpu": "250m", "memory": "512Mi"})
        self.assertEqual(resources.limits, {"cpu": "1", "memory": "2Gi"})

    def test_environmentIsRenderedKeySortedForBothContainers(self) -> None:
        intended = self._builder.buildIntendedDeployment(
            buildOperatorWorkload(
                operatorEnv={"Z_LAST": "z", "A_FIRST": "a"},
            )
        )
        operatorEnv = intended.deployment.spec.template.spec.containers[0].env
        self.assertEqual([entry.name for entry in operatorEnv], ["A_FIRST", "Z_LAST"])


class ValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)

    def test_missingOperatorImageIsRejected(self) -> None:
        workload = buildOperatorWorkload()
        workload.operator_container.image = ""
        with self.assertRaises(WorkloadValidationError) as ctx:
            self._builder.buildIntendedDeployment(workload)
        self.assertIn("operator_container.image", str(ctx.exception))

    def test_missingSidecarImageIsRejected(self) -> None:
        workload = buildOperatorWorkload()
        workload.sidecar_container.image = ""
        with self.assertRaises(WorkloadValidationError):
            self._builder.buildIntendedDeployment(workload)

    def test_missingKubernetesPlacementIsRejected(self) -> None:
        """An omitted placement is rejected, not rendered with defaults.

        Presence is tracked on the message field, so "the caller decided
        nothing" is distinguishable from "the caller decided every value is
        empty", and only the first reaches this check -- the second is caught by
        the operator-resource validation below.
        """
        workload = buildOperatorWorkload()
        workload.ClearField("kubernetes_placement")
        with self.assertRaises(WorkloadValidationError) as ctx:
            self._builder.buildIntendedDeployment(workload)
        self.assertIn(
            "kubernetes_placement must be provided", str(ctx.exception)
        )

    def test_eachMissingOperatorResourceSettingIsRejected(self) -> None:
        for fieldName in ("cpu_request", "memory_request", "cpu_limit", "memory_limit"):
            with self.subTest(field=fieldName):
                resources = buildOperatorResources()
                setattr(resources, fieldName, "")
                workload = buildOperatorWorkload(operatorResources=resources)
                with self.assertRaises(WorkloadValidationError) as ctx:
                    self._builder.buildIntendedDeployment(workload)
                self.assertIn(fieldName, str(ctx.exception))

    def test_missingJobIdIsRejected(self) -> None:
        workload = buildOperatorWorkload()
        workload.job_id = ""
        with self.assertRaises(WorkloadValidationError):
            self._builder.buildIntendedDeployment(workload)

    def test_missingExecutorIdIsRejected(self) -> None:
        workload = buildOperatorWorkload()
        workload.executor_id = ""
        with self.assertRaises(WorkloadValidationError):
            self._builder.buildIntendedDeployment(workload)

    def test_sidecarBindSocketOutsideTheSharedVolumeIsRejected(self) -> None:
        workload = buildOperatorWorkload(
            sidecarBindTarget="unix:///tmp/sidecar.sock"
        )
        with self.assertRaises(WorkloadValidationError) as ctx:
            self._builder.buildIntendedDeployment(workload)
        self.assertIn(kubernetes_identity.OPNET_VOLUME_MOUNT_PATH, str(ctx.exception))

    def test_malformedSidecarBindTargetIsRejected(self) -> None:
        workload = buildOperatorWorkload(sidecarBindTarget="not-a-target")
        with self.assertRaises(WorkloadValidationError):
            self._builder.buildIntendedDeployment(workload)

    def test_unsetSidecarBindTargetIsRejected(self) -> None:
        workload = buildOperatorWorkload()
        workload.opnet_targets.sidecar_bind_target = ""
        with self.assertRaises(WorkloadValidationError):
            self._builder.buildIntendedDeployment(workload)

    def test_malformedOpnetControllerTargetIsRejected(self) -> None:
        workload = buildOperatorWorkload()
        workload.opnet_targets.opnet_controller_target = "opnet-server:50052"
        with self.assertRaises(WorkloadValidationError):
            self._builder.buildIntendedDeployment(workload)

    def test_tcpSidecarBindTargetIsRejected(self) -> None:
        """§9.1: the operator reaches its sidecar over a UDS only.

        A tcp:// target produces no socket and no 0660 chmod, and the probes
        would be rendered against a target nothing serves -- the exact failure
        _validateSidecarBindTarget exists to prevent.
        """
        with self.assertRaises(WorkloadValidationError) as ctx:
            self._builder.buildIntendedDeployment(
                buildOperatorWorkload(sidecarBindTarget="tcp://127.0.0.1:50100")
            )
        self.assertIn("unix:///", str(ctx.exception))

    def test_divergentJobLabelKeyIsRejected(self) -> None:
        workload = buildOperatorWorkload(jobLabelKey="job")
        with self.assertRaises(WorkloadValidationError) as ctx:
            self._builder.buildIntendedDeployment(workload)
        self.assertIn("lumeflow-job-id", str(ctx.exception))

    def test_divergentJobLabelValueIsRejected(self) -> None:
        workload = buildOperatorWorkload(
            jobLabelKey="lumeflow-job-id",
            jobLabelValue="some-other-job",
        )
        with self.assertRaises(WorkloadValidationError):
            self._builder.buildIntendedDeployment(workload)

    def test_agreeingJobLabelIsAccepted(self) -> None:
        jobId = str(uuid.uuid4())
        intended = self._builder.buildIntendedDeployment(
            buildOperatorWorkload(
                jobId=jobId,
                jobLabelKey="lumeflow-job-id",
                jobLabelValue=jobId,
            )
        )
        self.assertEqual(
            intended.identityLabels[kubernetes_identity.LABEL_JOB_ID_KEY], jobId
        )

    def test_builderRequiresANamespace(self) -> None:
        with self.assertRaises(ValueError):
            KubernetesDeploymentBuilder(namespace="   ")


class IdentityPlacementTests(unittest.TestCase):
    """The rendered Deployment as the Security Controller's answer places it."""

    def setUp(self) -> None:
        self._builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)
        self._jobId = str(uuid.uuid4())
        self._executorId = str(uuid.uuid4())
        self._intended = self._builder.buildIntendedDeployment(
            buildIdentityPlacedWorkload(
                jobId=self._jobId, executorId=self._executorId
            )
        )
        self._deployment = self._intended.deployment
        self._podSpec = self._deployment.spec.template.spec

    def _volumeNamed(self, name: str):
        matching = [v for v in self._podSpec.volumes if v.name == name]
        self.assertEqual(len(matching), 1, f"expected exactly one {name} volume")
        return matching[0]

    def test_deploymentIsPlacedInTheIdentityNamespaceUnderItsServiceAccount(
        self,
    ) -> None:
        """The golden placement: namespace, ServiceAccount, and identity label.

        All three come from the workload rather than from this backend's
        configuration, which is the whole of §7.5's identity placement. The
        configured operator namespace is deliberately a different string, so a
        builder that ignored the workload would fail here.
        """
        self.assertNotEqual(IDENTITY_NAMESPACE, NAMESPACE)
        self.assertEqual(self._deployment.metadata.namespace, IDENTITY_NAMESPACE)
        self.assertEqual(self._intended.namespace, IDENTITY_NAMESPACE)
        self.assertEqual(
            self._podSpec.service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME
        )
        self.assertNotEqual(
            IDENTITY_SERVICE_ACCOUNT_NAME,
            kubernetes_identity.OPERATOR_SERVICE_ACCOUNT_NAME,
        )
        # The token stays disabled: the identity credential is the projected
        # volume below, never an ambient API token.
        self.assertFalse(self._podSpec.automount_service_account_token)
        for labels in (
            self._deployment.metadata.labels,
            self._deployment.spec.selector.match_labels,
            self._deployment.spec.template.metadata.labels,
        ):
            self.assertEqual(labels[kubernetes_identity.LABEL_IDENTITY_KEY], IDENTITY_HASH)

    def test_identityTokenVolumeCarriesTheExactAudienceExpiryAndPath(self) -> None:
        """The values the Security Controller's exchange validates against.

        Each is asserted against its own literal rather than against the constant
        the builder read, so a change to any of them has to be made in the design
        and here, not silently in one module.
        """
        volume = self._volumeNamed("lumesof-identity-token")
        self.assertIsNone(volume.empty_dir)
        sources = volume.projected.sources
        self.assertEqual(len(sources), 1)
        projection = sources[0].service_account_token
        self.assertIsNotNone(projection)
        self.assertEqual(projection.audience, "security-controller")
        self.assertEqual(projection.expiration_seconds, 600)
        self.assertEqual(projection.path, "token")
        # Left to the API server, which defaults it to 0644, and dropped from the
        # canonical form at that path.
        self.assertIsNone(volume.projected.default_mode)

    def test_identityTokenIsMountedReadOnlyOnTheOperatorContainerOnly(self) -> None:
        """The sidecar has no workload credential to fetch, so it does not mount it."""
        operatorMounts = {
            mount.name: mount for mount in self._podSpec.containers[0].volume_mounts
        }
        self.assertIn("lumesof-identity-token", operatorMounts)
        mount = operatorMounts["lumesof-identity-token"]
        self.assertEqual(mount.mount_path, "/var/run/lumesof/identity/")
        self.assertTrue(mount.read_only)

        sidecarMounts = {
            mount.name: mount
            for mount in self._podSpec.init_containers[0].volume_mounts
        }
        self.assertNotIn("lumesof-identity-token", sidecarMounts)
        self.assertEqual(
            set(sidecarMounts),
            {
                kubernetes_identity.OPNET_VOLUME_NAME,
                kubernetes_identity.NODE_BIND_TOKEN_VOLUME_NAME,
            },
        )

    def test_theAffinityTermSpansEveryIdentityNamespace(self) -> None:
        """The correctness requirement of §8.2, inspected on the rendered term.

        A term without a `namespaceSelector` matches only the Pod's own
        namespace. Once operators span identity namespaces that would make the
        same-job packing preference blind to the job's Pods running under
        another identity, with nothing failing to signal it -- so this asserts
        on what was rendered rather than on the builder's intent. This
        workload does not ask for the identity anti-affinity, so there is no
        required term; `IdentityAntiAffinityTests` checks that one's selector.
        """
        expected = {"lumesof.dev/identity-namespace": "true"}
        self.assertIsNone(self._podSpec.affinity.pod_anti_affinity)

        preferred = (
            self._podSpec.affinity.pod_affinity
            .preferred_during_scheduling_ignored_during_execution
        )
        self.assertEqual(len(preferred), 1)
        for weighted in preferred:
            term = weighted.pod_affinity_term
            self.assertIsNotNone(
                term.namespace_selector,
                "a preferred affinity term without a namespaceSelector silently "
                "stops seeing the same job's Pods in other identity namespaces",
            )
            self.assertEqual(term.namespace_selector.match_labels, expected)

    def test_theIdentityLabelIsPartOfWhatAConflictIsResolvedAgainst(self) -> None:
        """A relaunch under a different identity must not adopt this Deployment.

        `_requireMatchingResource` compares `extractIdentityLabels` of the served
        object against the intended set, so the identity label has to be in that
        set or a Deployment running as another identity's ServiceAccount would
        look like a duplicate Launch.
        """
        extracted = kubernetes_identity.extractIdentityLabels(self._deployment)
        self.assertEqual(extracted[kubernetes_identity.LABEL_IDENTITY_KEY], IDENTITY_HASH)
        self.assertEqual(extracted, dict(self._intended.identityLabels))


class IdentityAntiAffinityTests(unittest.TestCase):
    """The required identity anti-affinity of cluster shapes design §6.3."""

    def setUp(self) -> None:
        self._builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)

    def _render(self, *, required: bool, identityHash: str = IDENTITY_HASH):
        workload = buildIdentityPlacedWorkload(identityHash=identityHash)
        workload.kubernetes_placement.require_identity_anti_affinity = required
        return self._builder.buildIntendedDeployment(workload)

    def test_theRequiredTermExcludesOnlyOtherIdentitiesOnTheHost(self) -> None:
        podSpec = self._render(required=True).deployment.spec.template.spec
        required = (
            podSpec.affinity.pod_anti_affinity
            .required_during_scheduling_ignored_during_execution
        )
        self.assertEqual(len(required), 1)
        term = required[0]
        self.assertEqual(term.topology_key, "kubernetes.io/hostname")
        # Literal keys, not the constants: the term is a contract with the
        # scheduler and with every other operator Pod's labels, and a renamed
        # constant would rename both sides of an assertion against it.
        self.assertEqual(
            term.namespace_selector.match_labels,
            {"lumesof.dev/identity-namespace": "true"},
        )
        self.assertEqual(
            term.label_selector.match_labels, {"app": "lumeflow-operator"}
        )
        self.assertEqual(len(term.label_selector.match_expressions), 1)
        expression = term.label_selector.match_expressions[0]
        self.assertEqual(expression.key, "lumeflow-identity")
        self.assertEqual(expression.operator, "NotIn")
        # Its *own* key -- the value the Pod's own label carries -- so Pods of
        # the same identity may share a node and no other identity's may.
        self.assertEqual(expression.values, [IDENTITY_HASH])
        self.assertEqual(
            self._render(required=True)
            .deployment.spec.template.metadata.labels["lumeflow-identity"],
            IDENTITY_HASH,
        )

    def test_theSameJobPreferenceIsKeptBesideIt(self) -> None:
        podSpec = self._render(required=True).deployment.spec.template.spec
        preferred = (
            podSpec.affinity.pod_affinity
            .preferred_during_scheduling_ignored_during_execution
        )
        self.assertEqual(len(preferred), 1)
        self.assertEqual(
            preferred[0].pod_affinity_term.label_selector.match_expressions[0].key,
            "lumeflow-job-id",
        )

    def test_notAskedForRendersNoRequiredTerm(self) -> None:
        podSpec = self._render(required=False).deployment.spec.template.spec
        self.assertIsNone(podSpec.affinity.pod_anti_affinity)

    def test_theTermIsInsideTheSpecHash(self) -> None:
        # A workload relaunched with the term on must not adopt a Deployment
        # rendered without it: the two are different intended specs.
        self.assertNotEqual(
            self._render(required=True).canonicalSpecHash,
            self._render(required=False).canonicalSpecHash,
        )


class IdentityPlacementHashTests(unittest.TestCase):
    """Identity placement is inside the canonical spec hash, per §7.5."""

    def setUp(self) -> None:
        self._builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)
        self._jobId = str(uuid.uuid4())
        self._executorId = str(uuid.uuid4())

    def _hashFor(self, **overrides) -> str:
        return self._builder.buildIntendedDeployment(
            buildIdentityPlacedWorkload(
                jobId=self._jobId,
                executorId=self._executorId,
                **overrides,
            )
        ).canonicalSpecHash

    def test_reRenderingTheSameWorkloadHashesIdentically(self) -> None:
        """The baseline the three assertions below are differences against."""
        self.assertEqual(self._hashFor(), self._hashFor())

    def test_hashMovesWhenTheServiceAccountChanges(self) -> None:
        """Which account a Pod runs as is part of what the object is.

        Without this the idempotency path would accept a Deployment running as a
        different identity's ServiceAccount as already-correct.
        """
        self.assertNotEqual(
            self._hashFor(),
            self._hashFor(identityServiceAccountName="other-operator"),
        )

    def test_hashMovesWhenTheIdentityNamespaceChanges(self) -> None:
        self.assertNotEqual(
            self._hashFor(),
            self._hashFor(
                identityNamespace="lumeflow-id-0000111122223333",
                identityHash="0000111122223333",
            ),
        )

    def test_hashMovesWhenTheIdentityTokenVolumeIsAltered(self) -> None:
        """Mutate the rendered volume rather than re-rendering it differently.

        The builder offers no way to ask for a different audience, which is the
        point; so the check that the volume is inside the hash has to be made
        against a mutated copy of the object it produced.
        """
        intended = self._builder.buildIntendedDeployment(
            buildIdentityPlacedWorkload(
                jobId=self._jobId, executorId=self._executorId
            )
        )
        mutated = copy.deepcopy(intended.deployment)
        podSpec = mutated.spec.template.spec
        volume = next(
            v for v in podSpec.volumes if v.name == "lumesof-identity-token"
        )
        volume.projected.sources[0].service_account_token.audience = "not-the-sc"
        self.assertNotEqual(
            kubernetes_identity.computeCanonicalSpecHash(mutated),
            intended.canonicalSpecHash,
        )

        dropped = copy.deepcopy(intended.deployment)
        droppedSpec = dropped.spec.template.spec
        droppedSpec.volumes = [
            v for v in droppedSpec.volumes if v.name != "lumesof-identity-token"
        ]
        self.assertNotEqual(
            kubernetes_identity.computeCanonicalSpecHash(dropped),
            intended.canonicalSpecHash,
        )


class UnplacedWorkloadTests(unittest.TestCase):
    """A workload with no identity placement is refused, not defaulted.

    Flow Server now resolves a service identity for every operator, has the
    Security Controller admit it, and calls `ResolveServiceAccount` immediately
    before each `Launch`, so a workload without placement is a caller that
    skipped that -- not a caller from before it existed. Rendering it into the
    configured operator namespace under the default account would produce a Pod
    that starts, mounts a projected token nothing maps to a principal, and fails
    at its first token exchange, a long way from the mistake.
    """

    def setUp(self) -> None:
        self._builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)

    def test_anUnplacedWorkloadIsRejectedRatherThanRenderedIntoTheDefault(
        self,
    ) -> None:
        with self.assertRaises(WorkloadValidationError) as ctx:
            self._builder.buildIntendedDeployment(buildUnplacedWorkload())
        message = str(ctx.exception)
        self.assertIn("kubernetes_placement.identity_namespace", message)
        # And it says the workload carries none at all, rather than reporting it
        # as the partial case, which is a different mistake with a different fix.
        self.assertIn("carries no identity placement at all", message)

    def test_theConfiguredNamespaceIsNoLongerAFallback(self) -> None:
        """No arm of the builder can put an unplaced Pod in `NAMESPACE`.

        Asserted by the absence of a rendered Deployment rather than by reading
        the code: a future edit that restores the fallback would make this pass
        an object back and fail here.
        """
        with self.assertRaises(WorkloadValidationError):
            self._builder.buildIntendedDeployment(buildUnplacedWorkload())


class PartialIdentityPlacementTests(unittest.TestCase):
    """Some fields set and others empty is the one shape that is never valid.

    It is a caller that resolved an identity and dropped part of the answer.
    Rendering it would put the Pod in one identity's namespace running as
    another's ServiceAccount, which is exactly what the namespace split exists to
    prevent, so it is refused before any API call.
    """

    def setUp(self) -> None:
        self._builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)

    def _assertRejectedNaming(self, fieldName: str, **overrides) -> None:
        with self.assertRaises(WorkloadValidationError) as ctx:
            self._builder.buildIntendedDeployment(
                buildIdentityPlacedWorkload(**overrides)
            )
        self.assertIn(f"kubernetes_placement.{fieldName}", str(ctx.exception))

    def test_missingIdentityNamespaceIsRejectedByName(self) -> None:
        self._assertRejectedNaming("identity_namespace", identityNamespace="")

    def test_missingIdentityServiceAccountNameIsRejectedByName(self) -> None:
        self._assertRejectedNaming(
            "identity_service_account_name", identityServiceAccountName=""
        )

    def test_missingIdentityHashIsRejectedByName(self) -> None:
        self._assertRejectedNaming("identity_hash", identityHash="")

    def test_whitespaceIsNotAValue(self) -> None:
        """A blank-but-present field is the missing case, not the placed one."""
        self._assertRejectedNaming("identity_namespace", identityNamespace="   ")

    def test_anIdentityHashThatIsNotALabelValueIsRejectedByName(self) -> None:
        """The hash is the Pod's label and the anti-affinity's `NotIn` as given.

        `--` normalizes to nothing, which would drop the label; `key/x`
        normalizes to `key-x`, which would make the label and the `NotIn` value
        name a key the identity does not have. Both are refused, with the
        anti-affinity on and off, rather than rendered or raised as a bare
        `KeyError`.
        """
        for identityHash in ("--", "key/x"):
            for requireAntiAffinity in (False, True):
                with self.subTest(
                    identityHash=identityHash, requireAntiAffinity=requireAntiAffinity
                ):
                    workload = buildIdentityPlacedWorkload(identityHash=identityHash)
                    workload.kubernetes_placement.require_identity_anti_affinity = (
                        requireAntiAffinity
                    )
                    with self.assertRaises(WorkloadValidationError) as ctx:
                        self._builder.buildIntendedDeployment(workload)
                    self.assertIn(
                        "kubernetes_placement.identity_hash", str(ctx.exception)
                    )


if __name__ == "__main__":
    unittest.main()
