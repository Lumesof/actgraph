"""Core unit/integration tests for executor controllers and implementations."""

from __future__ import annotations

import unittest
import uuid

from google.protobuf import timestamp_pb2
from grpclib import GRPCError
from grpclib.const import Status

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2
from lumecode.actgraph.runtime.v1.executor.executor_control_service import (
    ExecutorControlService,
    _ExecutorMetadata,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import KubernetesApi
from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_executor_controller import (
    KubernetesExecutorController,
)


class ExecutorControlContractTests(unittest.TestCase):
    """Wire-contract tests for the restructured executor control messages."""

    def test_launchRequestCarriesASingularWorkloadAndNoOneof(self) -> None:
        """The payload is one message field, not a discriminated arm.

        The oneof is gone, so the property it was introduced to buy is carried by
        message-field presence instead: an unset workload has to stay
        distinguishable from an empty one, or an empty Pod launches silently.
        """
        descriptor = executor_control_service_pb2.LaunchRequest.DESCRIPTOR
        self.assertEqual([oneof.name for oneof in descriptor.oneofs], [])
        self.assertEqual(
            sorted(descriptor.fields_by_name),
            ["executor_id", "workload"],
        )

        request = executor_control_service_pb2.LaunchRequest(executor_id="executor-1")
        self.assertFalse(request.HasField("workload"))

        request.workload.operator_container.image = "registry/op@sha256:abc"
        self.assertTrue(request.HasField("workload"))

    def test_launchRequestPresenceSeparatesUnsetFromEmpty(self) -> None:
        """An empty workload is present; an absent one is not.

        This is the whole reason the payload is a message field rather than the
        flat fields it started as. `async_launch` refuses the absent case, and it
        can only tell the two apart through presence.
        """
        empty = executor_control_service_pb2.LaunchRequest(executor_id="executor-1")
        empty.workload.SetInParent()
        self.assertTrue(empty.HasField("workload"))
        self.assertEqual(
            executor_control_service_pb2.LaunchRequest(
                executor_id="executor-1"
            ).HasField("workload"),
            False,
        )

    def test_launchRequestCarriesNoCasFieldsAtAnyLevel(self) -> None:
        request = executor_control_service_pb2.LaunchRequest(executor_id="executor-1")
        for removedField in ("hash_scheme", "hash_value", "params", "cas_payload"):
            with self.assertRaises(AttributeError):
                getattr(request, removedField)

    def test_createRequestKeepsItsOwnParamsField(self) -> None:
        request = executor_control_service_pb2.CreateRequest(
            executor_name="executor-1",
            job_id=str(uuid.uuid4()),
            params={"--user": "runner"},
        )
        self.assertEqual(dict(request.params), {"--user": "runner"})

    def test_operatorWorkloadCarriesTypedSpecsAndRoundTrips(self) -> None:
        sidecarBindTarget = "unix:///var/run/lumeflow/opnet/sidecar.sock"
        opnetControllerTarget = "tcp://10.0.0.7:50051"
        workload = executor_control_service_pb2.OperatorWorkload(
            operator_container=executor_control_service_pb2.WorkloadContainerSpec(
                image=f"registry/operator@sha256:{'a' * 64}",
                argv=["--opnet-target", sidecarBindTarget],
                env={"LUMESOF_LOG_LEVEL": "INFO"},
            ),
            sidecar_container=executor_control_service_pb2.WorkloadContainerSpec(
                image=f"registry/opnet-sidecar@sha256:{'b' * 64}",
                argv=["--bind", sidecarBindTarget],
                env={"LUMESOF_LOG_LEVEL": "INFO"},
            ),
            runtime_identity=executor_control_service_pb2.OperatorRuntimeIdentity(
                operator_name="sorter",
                instance_id="sorter-0",
                logging_app_id="sorter-app",
            ),
            job_id=str(uuid.uuid4()),
            executor_id=str(uuid.uuid4()),
            opnet_targets=executor_control_service_pb2.OpNetTargets(
                sidecar_bind_target=sidecarBindTarget,
                opnet_controller_target=opnetControllerTarget,
                node_control_target="tcp://10.0.0.7:50052",
                data_plane_target="tcp://10.0.0.7:50053",
            ),
            kubernetes_placement=executor_control_service_pb2.KubernetesPlacement(
                operator_resources=executor_control_service_pb2.ContainerResources(
                    cpu_request="1",
                    memory_request="2Gi",
                    cpu_limit="2",
                    memory_limit="4Gi",
                ),
                sidecar_resources=executor_control_service_pb2.ContainerResources(
                    cpu_request="500m",
                    memory_request="1Gi",
                    cpu_limit="2",
                    memory_limit="4Gi",
                ),
                runtime_class="gvisor",
                scheduling_identity=(
                    executor_control_service_pb2.WorkloadSchedulingIdentity(
                        node_selector={
                            "lumeflow.io/operator-node-pool": "team-a"
                        },
                        toleration=executor_control_service_pb2.SchedulingToleration(
                            key="lumeflow.io/operator-node-pool",
                            value="team-a",
                            effect="NoSchedule",
                        ),
                        job_label_key="lumeflow-job-id",
                        job_label_value="job-1",
                    )
                ),
            ),
        )

        decoded = executor_control_service_pb2.OperatorWorkload()
        decoded.ParseFromString(workload.SerializeToString())

        self.assertEqual(decoded, workload)
        self.assertEqual(
            NetTarget.parseTarget(decoded.opnet_targets.sidecar_bind_target).getPath(),
            "/var/run/lumeflow/opnet/sidecar.sock",
        )
        parsedController = NetTarget.parseTarget(decoded.opnet_targets.opnet_controller_target)
        self.assertEqual(parsedController.getHost(), "10.0.0.7")
        self.assertEqual(parsedController.getPort(), 50051)
        placement = decoded.kubernetes_placement
        self.assertEqual(placement.operator_resources.cpu_request, "1")
        self.assertEqual(placement.sidecar_resources.cpu_request, "500m")
        self.assertEqual(placement.runtime_class, "gvisor")
        self.assertEqual(
            dict(placement.scheduling_identity.node_selector),
            {"lumeflow.io/operator-node-pool": "team-a"},
        )
        # The backend-neutral half of the workload carries nothing a non-
        # Kubernetes backend must know to ignore: resources, runtime class, and
        # scheduling identity are reachable only through the placement.
        for removedField in ("runtime_class", "scheduling_identity"):
            with self.assertRaises(AttributeError):
                getattr(decoded, removedField)
        with self.assertRaises(AttributeError):
            getattr(decoded.operator_container, "resources")

    def test_executorMetadataDefaultsToReconcileUnknown(self) -> None:
        metadata = executor_control_service_pb2.ExecutorMetadata(
            executor_id=str(uuid.uuid4()),
            executor_name="executor-1",
            executor_type=executor_control_service_pb2.KUBERNETES_EXECUTOR,
        )
        self.assertEqual(
            metadata.reconcile_state,
            executor_control_service_pb2.RECONCILE_UNKNOWN,
        )
        self.assertEqual(int(executor_control_service_pb2.RECONCILE_UNKNOWN), 0)
        self.assertEqual(int(executor_control_service_pb2.RECONCILE_INTENDED), 1)
        self.assertEqual(int(executor_control_service_pb2.RECONCILE_OBSERVED), 2)
        self.assertEqual(int(executor_control_service_pb2.RECONCILE_DESTROYING), 3)

    def test_executorMetadataCarriesResourceRefAndSpecHash(self) -> None:
        metadata = executor_control_service_pb2.ExecutorMetadata(
            executor_id=str(uuid.uuid4()),
            executor_name="executor-1",
            executor_type=executor_control_service_pb2.KUBERNETES_EXECUTOR,
            reconcile_state=executor_control_service_pb2.RECONCILE_OBSERVED,
            kubernetes_resource=executor_control_service_pb2.KubernetesResourceRef(
                namespace="lumeflow-operators",
                deployment_name="lf-op-1a2b3c4d-5e6f7a8b",
            ),
            canonical_spec_hash="c" * 64,
        )

        decoded = executor_control_service_pb2.ExecutorMetadata()
        decoded.ParseFromString(metadata.SerializeToString())

        self.assertEqual(decoded, metadata)
        self.assertEqual(decoded.kubernetes_resource.namespace, "lumeflow-operators")
        self.assertEqual(decoded.kubernetes_resource.deployment_name, "lf-op-1a2b3c4d-5e6f7a8b")
        self.assertEqual(decoded.canonical_spec_hash, "c" * 64)
        self.assertEqual(
            decoded.reconcile_state,
            executor_control_service_pb2.RECONCILE_OBSERVED,
        )

    def test_getStatusResponseRoundTripsWithWorkloadDetailUnset(self) -> None:
        response = executor_control_service_pb2.GetStatusResponse(
            executor_type=executor_control_service_pb2.LOCAL_EXECUTOR,
            job_id=str(uuid.uuid4()),
            process_group_id=4242,
            status=executor_control_service_pb2.RUNTIME_STATUS_RUNNING,
            message="running",
        )
        self.assertFalse(response.HasField("workload_detail"))

        encoded = response.SerializeToString()
        decoded = executor_control_service_pb2.GetStatusResponse()
        decoded.ParseFromString(encoded)

        self.assertEqual(decoded, response)
        self.assertEqual(decoded.SerializeToString(), encoded)
        self.assertFalse(decoded.HasField("workload_detail"))
        self.assertEqual(decoded.process_group_id, 4242)
        self.assertEqual(decoded.message, "running")

    def test_getStatusResponseWorkloadDetailCarriesBackendNeutralFields(self) -> None:
        detailType = executor_control_service_pb2.GetStatusResponse.WorkloadStatusDetail
        finishedAt = timestamp_pb2.Timestamp()
        finishedAt.FromSeconds(1_750_000_000)
        response = executor_control_service_pb2.GetStatusResponse(
            executor_type=executor_control_service_pb2.KUBERNETES_EXECUTOR,
            status=executor_control_service_pb2.RUNTIME_STATUS_PENDING,
            workload_detail=detailType(
                operator_restart_count=3,
                sidecar_restart_count=1,
                workload_phase="Pending",
                workload_reason="ContainersNotReady",
                scheduling_reason="Insufficient cpu",
                last_termination=detailType.TerminationDetail(
                    exit_code=137,
                    reason="OOMKilled",
                    signal=9,
                    finished_at=finishedAt,
                ),
            ),
        )

        decoded = executor_control_service_pb2.GetStatusResponse()
        decoded.ParseFromString(response.SerializeToString())

        self.assertTrue(decoded.HasField("workload_detail"))
        self.assertEqual(decoded.workload_detail.operator_restart_count, 3)
        self.assertEqual(decoded.workload_detail.sidecar_restart_count, 1)
        self.assertEqual(decoded.workload_detail.workload_phase, "Pending")
        self.assertEqual(decoded.workload_detail.workload_reason, "ContainersNotReady")
        self.assertEqual(decoded.workload_detail.scheduling_reason, "Insufficient cpu")
        self.assertEqual(decoded.workload_detail.last_termination.exit_code, 137)
        self.assertEqual(decoded.workload_detail.last_termination.reason, "OOMKilled")
        self.assertEqual(decoded.workload_detail.last_termination.signal, 9)
        self.assertEqual(
            decoded.workload_detail.last_termination.finished_at.ToSeconds(),
            1_750_000_000,
        )

    def test_executorTypesIncludeKubernetesExecutorAtFour(self) -> None:
        self.assertEqual(int(executor_control_service_pb2.KUBERNETES_EXECUTOR), 4)
        self.assertEqual(int(executor_control_service_pb2.LOCAL_EXECUTOR), 3)

    def test_vmExecutorTypeAndItsMetadataFieldsAreGone(self) -> None:
        """The VM arm is removed from the wire, not merely unused in code.

        Asserted on the descriptor rather than on behaviour: a leftover enumerator
        or field would keep compiling and keep round-tripping, and only a peer
        still sending it would notice.
        """
        self.assertNotIn(
            "VM_EXECUTOR",
            executor_control_service_pb2.ExecutorType.keys(),
        )
        metadataFields = (
            executor_control_service_pb2.ExecutorMetadata.DESCRIPTOR.fields_by_name
        )
        self.assertNotIn("vm_id", metadataFields)
        self.assertNotIn("ctld_address", metadataFields)

    def test_casPayloadAndCapabilityNegotiationAreGoneFromTheContract(self) -> None:
        """Removed from the wire, not merely unused in code.

        Asserted on the descriptor for the same reason the VM case above is: a
        leftover message, enum, RPC, or field keeps compiling and keeps
        round-tripping, and only a peer still sending it would ever notice.
        """
        for removedMessage in ("CasLaunchPayload", "GetCapabilitiesRequest",
                               "GetCapabilitiesResponse"):
            self.assertFalse(
                hasattr(executor_control_service_pb2, removedMessage),
                f"{removedMessage} is still on the wire",
            )
        self.assertFalse(hasattr(executor_control_service_pb2, "LaunchPayloadMode"))
        self.assertNotIn(
            "launch_backend",
            executor_control_service_pb2.ExecutorMetadata.DESCRIPTOR.fields_by_name,
        )
        serviceDescriptor = (
            executor_control_service_pb2.DESCRIPTOR.services_by_name[
                "ExecutorControlService"
            ]
        )
        self.assertEqual(
            sorted(method.name for method in serviceDescriptor.methods),
            ["Create", "Destroy", "GetStatus", "Launch"],
        )


class _RecordingKubernetesApi:
    """The narrow protocol, recording calls, with no cluster behind it.

    Deliberately a real class with exactly the protocol's executor verbs --
    `EXECUTOR_VERBS` below, which `RecordingKubernetesApiShapeTests` pins against
    the protocol -- rather than a mock: the assertions below are all of the form
    "this path made no Kubernetes call", and an object that answers every
    attribute could not fail them.
    """

    EXECUTOR_VERBS = (
        "async_createDeployment",
        "async_readDeployment",
        "async_listPods",
        "async_deleteDeployment",
        "async_createOwnedSecret",
        "async_close",
    )

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.closed = False

    async def async_createDeployment(self, *, namespace, deployment):
        self.calls.append("create")
        raise AssertionError("no Kubernetes call was expected on this path.")

    async def async_readDeployment(self, *, namespace, name):
        self.calls.append("read")
        raise AssertionError("no Kubernetes call was expected on this path.")

    async def async_listPods(self, *, namespace, labelSelector):
        self.calls.append("list")
        raise AssertionError("no Kubernetes call was expected on this path.")

    async def async_deleteDeployment(
        self,
        *,
        namespace,
        name,
        propagationPolicy="Foreground",
    ):
        self.calls.append("delete")
        raise AssertionError("no Kubernetes call was expected on this path.")

    async def async_createOwnedSecret(
        self,
        *,
        namespace,
        secret,
        ownerDeploymentName,
        ownerDeploymentUid,
    ):
        self.calls.append("create_owned_secret")
        raise AssertionError("no Kubernetes call was expected on this path.")

    async def async_close(self) -> None:
        self.closed = True


class RecordingKubernetesApiShapeTests(unittest.TestCase):
    """The recorder carries exactly the executor's verbs, each on the protocol.

    Every verb the executor reaches must be one the recorder refuses, or a path
    that reached a new verb would fail with `AttributeError` rather than with
    the "no Kubernetes call was expected" this file asserts.
    """

    #: The protocol's verbs Executor Control never holds: the Security
    #: Controller's (`kubernetes_api.py` module docstring). The recorder need
    #: not refuse them, because no executor path can reach them.
    SECURITY_CONTROLLER_VERBS = frozenset(
        (
            "async_getNamespace",
            "async_createNamespace",
            "async_deleteNamespace",
            "async_createServiceAccount",
            "async_getServiceAccount",
            "async_setServiceAccountPullPosture",
            "async_deleteServiceAccount",
            "async_createRoleBinding",
            "async_getSecret",
            "async_getConfigMap",
            "async_createOrReplaceSecret",
            "async_replaceSecret",
            "async_createNetworkPolicy",
            "async_deleteNetworkPolicy",
            "async_listDeployments",
            "async_createTokenReview",
        )
    )

    def test_theRecorderDefinesExactlyTheExecutorVerbsOfTheProtocol(self) -> None:
        protocolVerbs = {
            name
            for name in vars(KubernetesApi)
            if name.startswith("async_") and callable(getattr(KubernetesApi, name))
        }
        defined = {
            name
            for name, value in vars(_RecordingKubernetesApi).items()
            if name.startswith("async_") and callable(value)
        }
        self.assertEqual(defined, set(_RecordingKubernetesApi.EXECUTOR_VERBS))
        # Every recorded verb is a protocol verb.
        self.assertEqual(sorted(defined - protocolVerbs), [])
        # And every protocol verb is either recorded here or one the executor
        # never holds -- the Security Controller's, named below. A verb added
        # to the protocol fails here until it is placed on one side.
        self.assertEqual(
            sorted(protocolVerbs - defined - self.SECURITY_CONTROLLER_VERBS), []
        )
        self.assertEqual(sorted(self.SECURITY_CONTROLLER_VERBS - protocolVerbs), [])


class WorkloadDispatchTests(unittest.IsolatedAsyncioTestCase):
    """Audits the admission decisions both workload-contract backends share.

    The guards these exercise were once written as `!= VM_EXECUTOR`, which is not
    the same as "not VM" and admitted a Kubernetes executor by default. There is
    one dispatch branch now, so what is left to protect is that the decision to
    take it is made from the workload-contract set rather than from an equality
    test against one member of it -- the failure mode that once let a
    `LOCAL_EXECUTOR` reach the metadata delete with its container still running.
    """

    def setUp(self) -> None:
        self.api = _RecordingKubernetesApi()
        self.controller = KubernetesExecutorController(
            namespace="lumeflow-operators",
            api=self.api,
        )
        self.service = ExecutorControlService(
            self.controller,
            session_maker=None,
            controllerConfig={"type": "kubernetes"},
        )
        self.metadata = _ExecutorMetadata(
            executor_id=str(uuid.uuid4()),
            executor_name="operator-executor",
            executor_type=executor_control_service_pb2.KUBERNETES_EXECUTOR,
            job_id=str(uuid.uuid4()),
        )

    def test_bothWorkloadExecutorTypesAreAdmittedToTheOneBranch(self) -> None:
        """One dispatch branch for two substrates, and the types stay distinct."""
        for admittedType in (
            executor_control_service_pb2.KUBERNETES_EXECUTOR,
            executor_control_service_pb2.LOCAL_EXECUTOR,
        ):
            self.service._requireWorkloadContractExecutor(
                executorType=admittedType,
                executorId="executor-1",
            )

    def test_unrecognizedExecutorTypeIsRefusedRatherThanDefaulted(self) -> None:
        """A stale row or a misspelled config value must not launch anything.

        `_parseExecutorType` maps anything it does not recognize onto
        `UNKNOWN_EXECUTOR`, so this is the guard that stops a typo in the
        controller configuration from reaching a substrate nobody asked for.
        """
        with self.assertRaises(GRPCError) as ctx:
            self.service._requireWorkloadContractExecutor(
                executorType=executor_control_service_pb2.UNKNOWN_EXECUTOR,
                executorId="executor-1",
            )
        self.assertEqual(ctx.exception.status, Status.FAILED_PRECONDITION)

    def test_storedExecutorTypeStringRoundTrips(self) -> None:
        self.assertEqual(
            ExecutorControlService._parseExecutorType("KUBERNETES_EXECUTOR"),
            executor_control_service_pb2.KUBERNETES_EXECUTOR,
        )

    def test_anExecutorThatWasNeverLaunchedIsStillReadable(self) -> None:
        """"Created, never launched" is a normal state, not an error.

        It used to be expressible only by deriving a backend for a job the
        launch registry had no entry for. There is no registry left to consult,
        so what has to hold now is that the admission test passes on metadata
        carrying no launch at all -- for both substrates.
        """
        for executorType in (
            executor_control_service_pb2.KUBERNETES_EXECUTOR,
            executor_control_service_pb2.LOCAL_EXECUTOR,
        ):
            neverLaunched = _ExecutorMetadata(
                executor_id=str(uuid.uuid4()),
                executor_name="operator-executor",
                executor_type=executorType,
                job_id=str(uuid.uuid4()),
            )
            self.assertEqual(
                neverLaunched.reconcileState,
                executor_control_service_pb2.RECONCILE_UNKNOWN,
            )
            self.service._requireWorkloadContractExecutor(
                executorType=neverLaunched.executor_type,
                executorId=neverLaunched.executor_id,
            )

    def test_snapshotRebuildPreservesTheReconciliationFields(self) -> None:
        """No single lifecycle write may drop a field another one already wrote.

        The reconciliation state and the resource reference are exactly what a
        partial rebuild would lose, and losing either makes restart recovery
        undecidable.
        """
        self.metadata.reconcileState = (
            executor_control_service_pb2.RECONCILE_OBSERVED
        )
        self.metadata.kubernetesNamespace = "lumeflow-operators"
        self.metadata.kubernetesDeploymentName = "lf-op-1a2b3c4d-5e6f7a8b"
        self.metadata.canonicalSpecHash = "c" * 64
        snapshot = self.service._buildExecutorSnapshotFromMetadata(self.metadata)
        decoded = executor_control_service_pb2.ExecutorMetadata()
        decoded.ParseFromString(snapshot.SerializeToString())
        self.assertEqual(
            decoded.reconcile_state,
            executor_control_service_pb2.RECONCILE_OBSERVED,
        )
        self.assertEqual(decoded.kubernetes_resource.namespace, "lumeflow-operators")
        self.assertEqual(
            decoded.kubernetes_resource.deployment_name, "lf-op-1a2b3c4d-5e6f7a8b"
        )
        self.assertEqual(decoded.canonical_spec_hash, "c" * 64)

    def test_snapshotRebuildLeavesKubernetesFieldsUnsetForOtherBackends(self) -> None:
        localMetadata = _ExecutorMetadata(
            executor_id=str(uuid.uuid4()),
            executor_name="local-executor",
            executor_type=executor_control_service_pb2.LOCAL_EXECUTOR,
            job_id=str(uuid.uuid4()),
        )
        snapshot = self.service._buildExecutorSnapshotFromMetadata(localMetadata)
        self.assertFalse(snapshot.HasField("kubernetes_resource"))
        self.assertEqual(snapshot.canonical_spec_hash, "")
        self.assertEqual(
            snapshot.reconcile_state,
            executor_control_service_pb2.RECONCILE_UNKNOWN,
        )

    def test_workloadIdentityDisagreementIsRejected(self) -> None:
        executorId = str(uuid.uuid4())
        jobId = str(uuid.uuid4())
        with self.assertRaises(GRPCError):
            ExecutorControlService._requireWorkloadIdentityAgrees(
                workload=executor_control_service_pb2.OperatorWorkload(
                    executor_id=str(uuid.uuid4()),
                    job_id=jobId,
                ),
                requestExecutorId=executorId,
                jobId=jobId,
            )
        with self.assertRaises(GRPCError):
            ExecutorControlService._requireWorkloadIdentityAgrees(
                workload=executor_control_service_pb2.OperatorWorkload(
                    executor_id=executorId,
                    job_id=str(uuid.uuid4()),
                ),
                requestExecutorId=executorId,
                jobId=jobId,
            )
        ExecutorControlService._requireWorkloadIdentityAgrees(
            workload=executor_control_service_pb2.OperatorWorkload(
                executor_id=executorId,
                job_id=jobId,
            ),
            requestExecutorId=executorId,
            jobId=jobId,
        )


if __name__ == "__main__":
    unittest.main()
