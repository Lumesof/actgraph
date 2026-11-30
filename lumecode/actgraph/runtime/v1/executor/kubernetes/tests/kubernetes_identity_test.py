"""Tests for the design's concrete identity values, naming, and the spec hash."""

from __future__ import annotations

import copy
import datetime
import json
import logging
import unittest
import uuid

from kubernetes.client.models.v1_deployment_status import V1DeploymentStatus

from lumecode.actgraph.runtime.v1.executor.kubernetes import kubernetes_identity
from lumecode.actgraph.runtime.v1.executor.kubernetes.deployment_builder import (
    KubernetesDeploymentBuilder,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.workload_fixtures import (
    IDENTITY_SERVICE_ACCOUNT_NAME,
    buildOperatorWorkload,
)

logging.basicConfig(level=logging.INFO)

NAMESPACE = "lumeflow-operators"


class ConcreteValueTests(unittest.TestCase):
    """Pins the values the design decides.

    These exist because two documents' worth of consumers read them: this
    executor computes a spec hash over them, and the cluster manifest builder
    renders NetworkPolicies and a Role that select on them. A silent edit here
    would let the hash and the policies drift apart with nothing failing, so the
    values are asserted literally rather than referenced.
    """

    def test_nodeSelectionValuesMatchTheDesign(self) -> None:
        self.assertEqual(
            kubernetes_identity.OPERATOR_NODE_CLASS_LABEL_KEY, "lumesof.dev/workload"
        )
        self.assertEqual(kubernetes_identity.OPERATOR_NODE_CLASS_OPERATOR, "operator")
        self.assertEqual(
            kubernetes_identity.OPERATOR_NODE_CLASS_TAINT_EFFECT, "NoSchedule"
        )

    def test_theExecutorNamesNoDefaultNodeSelection(self) -> None:
        """The absence is the contract, so it is asserted rather than assumed.

        Placement is stated by the flow server. A default reintroduced here
        would be applied to every operator Pod on every cluster with no caller
        able to see it, which is exactly the drift the concrete-values module
        exists to prevent.
        """
        for removedName in (
            "DEFAULT_OPERATOR_NODE_SELECTOR",
            "NODE_ROLE_LABEL_KEY",
            "NODE_ROLE_OPERATOR_VALUE",
            "NODE_ROLE_CONTROL_VALUE",
            "OPERATOR_TAINT_EFFECT",
            # The retired pool placement (cluster shapes design section 9).
            "OPERATOR_NODE_POOL_LABEL_KEY",
            "OPERATOR_NODE_POOL_TAINT_EFFECT",
            "OPERATOR_NODE_POOL_CONFIG_KEY",
        ):
            with self.subTest(name=removedName):
                self.assertFalse(hasattr(kubernetes_identity, removedName))

    def test_podLabelKeysMatchTheDesign(self) -> None:
        self.assertEqual(kubernetes_identity.LABEL_APP_KEY, "app")
        self.assertEqual(kubernetes_identity.LABEL_APP_VALUE, "lumeflow-operator")
        self.assertEqual(kubernetes_identity.LABEL_JOB_ID_KEY, "lumeflow-job-id")
        self.assertEqual(
            kubernetes_identity.LABEL_EXECUTOR_ID_KEY, "lumeflow-executor-id"
        )
        self.assertEqual(
            kubernetes_identity.LABEL_OPERATOR_NAME_KEY, "lumeflow-operator-name"
        )

    def test_volumeAndAnnotationValuesMatchTheDesign(self) -> None:
        self.assertEqual(kubernetes_identity.OPNET_VOLUME_NAME, "opnet-uds")
        self.assertEqual(kubernetes_identity.OPNET_VOLUME_MEDIUM, "Memory")
        self.assertEqual(kubernetes_identity.OPNET_VOLUME_SIZE_LIMIT, "16Mi")
        self.assertEqual(
            kubernetes_identity.OPNET_VOLUME_MOUNT_PATH, "/var/run/lumeflow/opnet"
        )
        self.assertEqual(kubernetes_identity.POD_FS_GROUP, 65532)
        self.assertEqual(
            kubernetes_identity.SPEC_HASH_ANNOTATION_KEY, "lumeflow-spec-hash"
        )

    def test_topologyKeyMatchesTheDesign(self) -> None:
        self.assertEqual(
            kubernetes_identity.HOSTNAME_TOPOLOGY_KEY, "kubernetes.io/hostname"
        )


class SidecarHealthcheckCommandTests(unittest.TestCase):
    """The exec argv is a contract with the sidecar design's Pod-contract section.

    Every string here is quoted from that section rather than derived, so a
    change to the sidecar's flag names or binary path breaks these tests instead
    of silently producing probes that always fail.
    """

    def test_commandCarriesTheBinaryAndAllThreeFlags(self) -> None:
        command = kubernetes_identity.buildSidecarHealthcheckCommand(
            probe=kubernetes_identity.SIDECAR_PROBE_STARTUP
        )
        self.assertEqual(
            command,
            [
                "/app/.bin/sidecar_main.runfiles/_main/lumecode/actgraph/runtime/"
                "v1/opnet/braft_opnet/sidecar/sidecar_healthcheck",
                "--braft_opnet_sidecar_healthcheck_target="
                "unix:///var/run/lumeflow/opnet/sidecar.sock",
                "--braft_opnet_sidecar_healthcheck_probe=startup",
                "--braft_opnet_sidecar_healthcheck_timeout_ms=2000",
            ],
        )

    def test_socketTargetIsBuiltFromTheMountPath(self) -> None:
        # One definition, so the probe target and the volume mount cannot drift.
        self.assertEqual(
            kubernetes_identity.OPNET_SOCKET_TARGET,
            "unix:///var/run/lumeflow/opnet/sidecar.sock",
        )
        self.assertTrue(
            kubernetes_identity.OPNET_SOCKET_PATH.startswith(
                kubernetes_identity.OPNET_VOLUME_MOUNT_PATH
            )
        )

    def test_unknownProbeKindIsRejected(self) -> None:
        # A misspelled kind must not silently become a passing liveness probe.
        with self.assertRaises(ValueError):
            kubernetes_identity.buildSidecarHealthcheckCommand(probe="startuo")

    def test_nonPositiveTimeoutIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            kubernetes_identity.buildSidecarHealthcheckCommand(
                probe=kubernetes_identity.SIDECAR_PROBE_LIVENESS, timeoutMs=0
            )


class DeterministicNamingTests(unittest.TestCase):
    def test_buildDeploymentNameUsesThePrefixedJobAndExecutorForm(self) -> None:
        jobId = "11111111-2222-3333-4444-555555555555"
        executorId = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        name = kubernetes_identity.buildDeploymentName(
            jobId=jobId,
            executorId=executorId,
        )
        self.assertEqual(name, "lf-op-11111111-aaaaaaaa")

    def test_nameIsStableAcrossCallsAndDistinctPerExecutor(self) -> None:
        jobId = str(uuid.uuid4())
        firstExecutor = str(uuid.uuid4())
        secondExecutor = str(uuid.uuid4())
        first = kubernetes_identity.buildDeploymentName(
            jobId=jobId, executorId=firstExecutor
        )
        self.assertEqual(
            first,
            kubernetes_identity.buildDeploymentName(
                jobId=jobId, executorId=firstExecutor
            ),
        )
        self.assertNotEqual(
            first,
            kubernetes_identity.buildDeploymentName(
                jobId=jobId, executorId=secondExecutor
            ),
        )

    def test_nameSatisfiesDnsLabelRules(self) -> None:
        name = kubernetes_identity.buildDeploymentName(
            jobId=str(uuid.uuid4()),
            executorId=str(uuid.uuid4()),
        )
        self.assertLessEqual(len(name), kubernetes_identity.MAX_DNS_LABEL_LENGTH)
        self.assertTrue(name[0].isalnum() or name[0].islower())
        self.assertRegex(name, r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")

    def test_nonUuidIdsAreSanitizedDeterministically(self) -> None:
        first = kubernetes_identity.normalizeIdPrefix("Job_ID/With Junk")
        second = kubernetes_identity.normalizeIdPrefix("Job_ID/With Junk")
        self.assertEqual(first, second)
        self.assertRegex(first, r"^[a-z0-9][a-z0-9-]*$")

    def test_idWithNoUsableLeadingCharacterFallsBackToADigest(self) -> None:
        prefix = kubernetes_identity.normalizeIdPrefix("___")
        self.assertRegex(prefix, r"^[0-9a-f]{8}$")
        self.assertEqual(prefix, kubernetes_identity.normalizeIdPrefix("___"))

    def test_emptyIdIsRejected(self) -> None:
        with self.assertRaises(ValueError):
            kubernetes_identity.normalizeIdPrefix("  ")


class IdentityLabelTests(unittest.TestCase):
    def test_labelsCarryFullIdsRatherThanTruncatedOnes(self) -> None:
        jobId = str(uuid.uuid4())
        executorId = str(uuid.uuid4())
        labels = kubernetes_identity.buildIdentityLabels(
            jobId=jobId,
            executorId=executorId,
            operatorName="sorter",
        )
        self.assertEqual(labels[kubernetes_identity.LABEL_JOB_ID_KEY], jobId)
        self.assertEqual(labels[kubernetes_identity.LABEL_EXECUTOR_ID_KEY], executorId)
        self.assertEqual(labels[kubernetes_identity.LABEL_APP_KEY], "lumeflow-operator")
        self.assertEqual(
            labels[kubernetes_identity.LABEL_OPERATOR_NAME_KEY], "sorter"
        )

    def test_operatorNameLabelIsOmittedWhenTheNameIsEmpty(self) -> None:
        labels = kubernetes_identity.buildIdentityLabels(
            jobId=str(uuid.uuid4()),
            executorId=str(uuid.uuid4()),
            operatorName="",
        )
        self.assertNotIn(kubernetes_identity.LABEL_OPERATOR_NAME_KEY, labels)

    def test_labelSelectorIsKeySortedAndComplete(self) -> None:
        labels = {"b": "2", "a": "1", "c": "3"}
        self.assertEqual(
            kubernetes_identity.buildLabelSelector(labels), "a=1,b=2,c=3"
        )

    def test_extractorsToleratePartiallyPopulatedObjects(self) -> None:
        class _NoMetadata:
            metadata = None

        self.assertEqual(kubernetes_identity.extractIdentityLabels(_NoMetadata()), {})
        self.assertEqual(kubernetes_identity.extractSpecHashAnnotation(_NoMetadata()), "")


class CanonicalSpecHashTests(unittest.TestCase):
    def setUp(self) -> None:
        self._builder = KubernetesDeploymentBuilder(namespace=NAMESPACE)
        self._workload = buildOperatorWorkload()

    def test_hashIsStableAcrossIdenticalBuilds(self) -> None:
        first = self._builder.buildIntendedDeployment(self._workload)
        second = self._builder.buildIntendedDeployment(self._workload)
        self.assertEqual(first.canonicalSpecHash, second.canonicalSpecHash)
        self.assertRegex(first.canonicalSpecHash, r"^[0-9a-f]{64}$")

    def test_annotationCarriesTheHashOfTheObjectWithoutTheAnnotation(self) -> None:
        intended = self._builder.buildIntendedDeployment(self._workload)
        annotated = intended.deployment.metadata.annotations[
            kubernetes_identity.SPEC_HASH_ANNOTATION_KEY
        ]
        self.assertEqual(annotated, intended.canonicalSpecHash)
        # Recomputing over the annotated object must reproduce the same value, or
        # the annotation would change the thing it describes.
        self.assertEqual(
            kubernetes_identity.computeCanonicalSpecHash(intended.deployment),
            intended.canonicalSpecHash,
        )

    def test_serverPopulatedFieldsDoNotMoveTheHash(self) -> None:
        intended = self._builder.buildIntendedDeployment(self._workload)
        served = copy.deepcopy(intended.deployment)
        served.metadata.uid = "uid-1"
        served.metadata.resource_version = "4711"
        served.metadata.generation = 3
        served.metadata.creation_timestamp = datetime.datetime(
            2026, 8, 22, tzinfo=datetime.timezone.utc
        )
        served.status = V1DeploymentStatus(replicas=1, ready_replicas=1)
        # And the spec fields a real API server defaults, which the earlier
        # version of this test omitted -- it asserted the property while only
        # exercising metadata, so it would have passed against a drop-set that
        # covered none of these.
        served.spec.revision_history_limit = 10
        served.spec.progress_deadline_seconds = 600
        podSpec = served.spec.template.spec
        podSpec.restart_policy = "Always"
        podSpec.termination_grace_period_seconds = 30
        podSpec.dns_policy = "ClusterFirst"
        podSpec.scheduler_name = "default-scheduler"
        podSpec.enable_service_links = True
        # The deprecated alias the API server mirrors `serviceAccountName` into.
        # Without it in the drop set, every read of an unchanged object would
        # hash differently from the object that was submitted.
        podSpec.service_account = (
            kubernetes_identity.OPERATOR_SERVICE_ACCOUNT_NAME
        )
        for container in list(podSpec.init_containers) + list(podSpec.containers):
            container.image_pull_policy = "IfNotPresent"
            container.termination_message_path = "/dev/termination-log"
            container.termination_message_policy = "File"
        sidecar = podSpec.init_containers[0]
        sidecar.startup_probe.success_threshold = 1
        sidecar.liveness_probe.success_threshold = 1
        # `SetDefaults_Volume` fills the projected token volume's file mode in
        # with 0644. Without it in the drop set, every read of an unchanged
        # object would hash differently from the object that was submitted, and
        # a duplicate Launch would be resolved as a spec conflict.
        identityVolume = next(
            volume
            for volume in podSpec.volumes
            if volume.name == kubernetes_identity.IDENTITY_TOKEN_VOLUME_NAME
        )
        self.assertIsNone(identityVolume.projected.default_mode)
        identityVolume.projected.default_mode = 420
        self.assertEqual(
            kubernetes_identity.computeCanonicalSpecHash(served),
            intended.canonicalSpecHash,
        )

    def test_podIdentityFieldsAreInsideTheHash(self) -> None:
        """Which account a Pod runs as, and whether it mounts a token, is identity.

        The no-ambient-identity guarantee is a property of the object Launch
        creates. If these fields were outside the hash, an object that mounted an
        API token would be indistinguishable from one that did not, and the
        idempotency path would accept it as already-correct.
        """
        intended = self._builder.buildIntendedDeployment(self._workload)
        podSpec = intended.deployment.spec.template.spec
        # The identity's ServiceAccount, which is what the workload carries now
        # that Flow Server resolves one before every launch.
        self.assertEqual(
            podSpec.service_account_name, IDENTITY_SERVICE_ACCOUNT_NAME
        )
        self.assertIs(podSpec.automount_service_account_token, False)

        for mutate in (
            lambda spec: setattr(spec, "service_account_name", "default"),
            lambda spec: setattr(spec, "automount_service_account_token", True),
            lambda spec: setattr(spec, "automount_service_account_token", None),
        ):
            with self.subTest(mutation=mutate):
                mutated = copy.deepcopy(intended.deployment)
                mutate(mutated.spec.template.spec)
                self.assertNotEqual(
                    kubernetes_identity.computeCanonicalSpecHash(mutated),
                    intended.canonicalSpecHash,
                )

    def test_userMapKeysNamedLikeServerFieldsStayInsideTheHash(self) -> None:
        """The last place the name rule used to overreach.

        Server-populated fields are all model attributes. A plain mapping in the
        tree is user data, so a nodeSelector key that happens to be spelled
        `generation` is a real scheduling constraint and must be part of the
        object's identity.
        """
        intended = self._builder.buildIntendedDeployment(self._workload)
        mutated = copy.deepcopy(intended.deployment)
        mutated.spec.template.spec.node_selector = {
            **(mutated.spec.template.spec.node_selector or {}),
            "generation": "v2",
        }
        self.assertNotEqual(
            kubernetes_identity.computeCanonicalSpecHash(mutated),
            intended.canonicalSpecHash,
        )
        # And a label spelled `status` likewise.
        relabelled = copy.deepcopy(intended.deployment)
        relabelled.spec.template.metadata.labels = {
            **relabelled.spec.template.metadata.labels,
            "status": "canary",
        }
        self.assertNotEqual(
            kubernetes_identity.computeCanonicalSpecHash(relabelled),
            intended.canonicalSpecHash,
        )

    def test_theNativeSidecarRestartPolicyStaysInsideTheHash(self) -> None:
        """The trap in dropping `restartPolicy` by name at any depth.

        `restartPolicy` on the Pod spec is a server default and is excluded. On an
        init container it is the one field that makes the sidecar a native sidecar,
        so it must remain part of the object's identity -- otherwise the hash
        cannot tell a native sidecar from a run-to-completion init container and
        the whole startup-ordering guarantee could be silently changed.
        """
        intended = self._builder.buildIntendedDeployment(self._workload)
        mutated = copy.deepcopy(intended.deployment)
        mutated.spec.template.spec.init_containers[0].restart_policy = None
        self.assertNotEqual(
            kubernetes_identity.computeCanonicalSpecHash(mutated),
            intended.canonicalSpecHash,
        )

    def test_readinessSuccessThresholdStaysInsideTheHash(self) -> None:
        # Server-defaulted on the startup and liveness probes, deliberately set on
        # readiness, where it is what keeps readiness reversible. Path-scoping is
        # what lets the same field name be excluded in one place and kept here.
        intended = self._builder.buildIntendedDeployment(self._workload)
        mutated = copy.deepcopy(intended.deployment)
        mutated.spec.template.spec.init_containers[0].readiness_probe.success_threshold = 3
        self.assertNotEqual(
            kubernetes_identity.computeCanonicalSpecHash(mutated),
            intended.canonicalSpecHash,
        )

    def test_changingTheOperatorImageChangesTheHash(self) -> None:
        baseline = self._builder.buildIntendedDeployment(self._workload)
        changed = self._builder.buildIntendedDeployment(
            buildOperatorWorkload(
                jobId=self._workload.job_id,
                executorId=self._workload.executor_id,
                operatorImage="registry.example.com/operator@sha256:" + "c" * 64,
            )
        )
        self.assertEqual(baseline.deploymentName, changed.deploymentName)
        self.assertNotEqual(baseline.canonicalSpecHash, changed.canonicalSpecHash)

    def test_changingTheSidecarImageChangesTheHash(self) -> None:
        baseline = self._builder.buildIntendedDeployment(self._workload)
        changed = self._builder.buildIntendedDeployment(
            buildOperatorWorkload(
                jobId=self._workload.job_id,
                executorId=self._workload.executor_id,
                sidecarImage="registry.example.com/opnet-sidecar@sha256:" + "d" * 64,
            )
        )
        self.assertNotEqual(baseline.canonicalSpecHash, changed.canonicalSpecHash)

    def test_canonicalFormIsKeySortedJsonWithNoUnsetFields(self) -> None:
        intended = self._builder.buildIntendedDeployment(self._workload)
        serialized = kubernetes_identity.serializeCanonically(intended.deployment)
        decoded = json.loads(serialized)
        self.assertEqual(list(decoded), sorted(decoded))
        self.assertNotIn("status", decoded)
        self.assertNotIn("creationTimestamp", decoded["metadata"])
        self.assertEqual(
            serialized,
            json.dumps(decoded, sort_keys=True, separators=(",", ":")),
        )

    def test_canonicalizeRejectsNonKubernetesObjects(self) -> None:
        class _NotAModel:
            pass

        with self.assertRaises(TypeError):
            kubernetes_identity.canonicalizeResource(_NotAModel())


if __name__ == "__main__":
    unittest.main()
