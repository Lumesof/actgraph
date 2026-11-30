"""Workload fixtures for the local backend's tests.

The argv here is shaped exactly the way Flow Server renders it -- the ports flag
populated, the bind flag naming the Pod-contract socket -- because a fixture that
carries a payload the real caller never sends proves nothing. In particular the
ports flag is present in the default fixture and absent only in the fixture
built to assert that its absence is refused.
"""

from __future__ import annotations

from typing import Mapping, Sequence

from lumecode.actgraph.runtime.v1.executor import executor_control_service_pb2

#: The Pod-contract socket target, restated so the fixtures do not depend on the
#: Kubernetes identity module either. `local_launch_spec_test` pins it.
OPNET_SOCKET_TARGET = "unix:///var/run/lumeflow/opnet/sidecar.sock"

DEFAULT_JOB_ID = "11111111-2222-3333-4444-555555555555"
DEFAULT_EXECUTOR_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
DEFAULT_OPERATOR_NAME = "even-odd-sync-sorter"
DEFAULT_OPERATOR_IMAGE = "registry.example/operators/even-odd:1"
#: The OpNet node id, which Flow Server sends as `runtime_identity.instance_id`
#: and renders into the sidecar's `--braft_opnet_sidecar_node_id`.
DEFAULT_NODE_ID = "30000000-0000-4000-8000-000000000001"
#: An opaque per-node secret, in the workload's own field, as Flow Server sends
#: it from the OpNet manager.
DEFAULT_NODE_BIND_TOKEN = "nbt-6c1f0e9a2d4b47b8a3e5f0c1d2e3f4a5"


def buildSidecarArgv(
    *,
    opnetPorts: str = "in:1;out:2",
    bindTarget: str = OPNET_SOCKET_TARGET,
    separateBindValue: bool = False,
    shutdownGraceMs: int | None = None,
) -> list[str]:
    argv: list[str] = []
    if separateBindValue:
        argv.extend(["--braft_opnet_sidecar_bind", bindTarget])
    else:
        argv.append(f"--braft_opnet_sidecar_bind={bindTarget}")
    argv.extend(
        [
            f"--braft_opnet_sidecar_node_id={DEFAULT_NODE_ID}",
            "--braft_opnet_sidecar_job_id=opnet-job-1",
            "--braft_opnet_sidecar_node_control_target=unix:///tmp/node.sock",
            "--braft_opnet_sidecar_data_plane_target=unix:///tmp/node.sock",
            "--braft_opnet_sidecar_opnet_controller_target=unix:///tmp/ctl.sock",
        ]
    )
    if opnetPorts is not None:
        argv.append(f"--braft_opnet_sidecar_opnet_ports={opnetPorts}")
    if shutdownGraceMs is not None:
        argv.append(f"--braft_opnet_sidecar_shutdown_grace_ms={shutdownGraceMs}")
    return argv


def buildWorkload(
    *,
    jobId: str = DEFAULT_JOB_ID,
    executorId: str = DEFAULT_EXECUTOR_ID,
    operatorName: str = DEFAULT_OPERATOR_NAME,
    operatorImage: str = DEFAULT_OPERATOR_IMAGE,
    operatorArgv: Sequence[str] | None = None,
    operatorEnv: Mapping[str, str] | None = None,
    sidecarArgv: Sequence[str] | None = None,
    sidecarEnv: Mapping[str, str] | None = None,
    sidecarImage: str = "registry.example/lumeflow/opnet-sidecar@sha256:abc",
    bindTarget: str = OPNET_SOCKET_TARGET,
    nodeBindToken: str = DEFAULT_NODE_BIND_TOKEN,
) -> executor_control_service_pb2.OperatorWorkload:
    return executor_control_service_pb2.OperatorWorkload(
        operator_container=executor_control_service_pb2.WorkloadContainerSpec(
            image=operatorImage,
            argv=list(
                operatorArgv
                if operatorArgv is not None
                else [f"--sidecar-uri={OPNET_SOCKET_TARGET}"]
            ),
            env=dict(
                operatorEnv
                if operatorEnv is not None
                else {
                    "LUMEFLOW_OPERATOR_CONNECT_MAX_ATTEMPTS": "60",
                    "LUMEFLOW_OPERATOR_CONNECT_BACKOFF_MS": "500",
                }
            ),
        ),
        sidecar_container=executor_control_service_pb2.WorkloadContainerSpec(
            image=sidecarImage,
            argv=list(sidecarArgv if sidecarArgv is not None else buildSidecarArgv()),
            env=dict(sidecarEnv if sidecarEnv is not None else {"LUMESOF_LOG_LEVEL": "INFO"}),
        ),
        runtime_identity=executor_control_service_pb2.OperatorRuntimeIdentity(
            operator_name=operatorName,
            instance_id=DEFAULT_NODE_ID,
            logging_app_id="app-1",
        ),
        job_id=jobId,
        executor_id=executorId,
        opnet_targets=executor_control_service_pb2.OpNetTargets(
            sidecar_bind_target=bindTarget,
            opnet_controller_target="unix:///tmp/ctl.sock",
            node_control_target="unix:///tmp/node.sock",
            data_plane_target="unix:///tmp/node.sock",
        ),
        kubernetes_placement=executor_control_service_pb2.KubernetesPlacement(
            operator_resources=executor_control_service_pb2.ContainerResources(
                cpu_request="100m",
                memory_request="128Mi",
                cpu_limit="2",
                memory_limit="2Gi",
            ),
            runtime_class="gvisor",
        ),
        node_bind_token=nodeBindToken,
    )
