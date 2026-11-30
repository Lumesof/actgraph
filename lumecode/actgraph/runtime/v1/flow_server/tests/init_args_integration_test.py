"""Integration test for the operator init_args end-to-end chain.

Covers: FlowGraph.createOperator(init_args=...) -> dag proto -> the typed
operator workload's own argv -> operator constructor.
No live cluster or database required.

The middle of this chain moved. It used to run through the sidecar: Flow Server
serialized init_args into `--operator-init-args` on the *sidecar's* argv as JSON,
and the sidecar expanded that JSON into `--key value` tokens when it launched the
operator process. Nothing expands anything now -- the sidecar launches no
operator -- so Flow Server renders the final tokens straight onto the operator
container's argv and the operator's own argparse is the only consumer. The two
ends of the chain are unchanged, which is why this test still exists rather than
being deleted with the sidecar expansion step.
"""

import asyncio
import unittest
import uuid
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from lumecode.actgraph.runtime.v1.flow_server import kubernetes_launch
from lumecode.actgraph.runtime.v1.flow_server.flow_server import FlowServerService
from lumecode.actgraph.runtime.v1.graph.flow_graph import FlowGraph
from lumecode.actgraph.runtime.v1.operator.tests.even_odd_sync_sorter_operator import (
    EvenOddSyncSorterOperator,
)

_SIDECAR_TARGET = "unix:///tmp/lumesof-init-args-opnet.sock"

# Handed in directly rather than resolved from a config service: this test stands
# up no cluster, and `launchSettings` exists precisely so a caller that already
# knows them skips a lookup that has no source.
_LAUNCH_SETTINGS = kubernetes_launch.KubernetesLaunchSettings(
    sidecarImage="registry.example/lumeflow/opnet-sidecar@sha256:" + "b" * 64,
    controlNamespace="lumeflow-test",
    operatorNodeClass="operator",
    operatorResources=kubernetes_launch.ContainerResourceSettings(
        cpuRequest="100m",
        memoryRequest="128Mi",
        cpuLimit="2",
        memoryLimit="2Gi",
    ),
    # A subprocess-on-this-machine sidecar, so the configured unix targets are
    # the only reachable ones and must not be rewritten onto Service DNS.
    inClusterOpNetTargets=False,
)


def _makeService() -> FlowServerService:
    client = MagicMock()
    return FlowServerService(
        session_maker=MagicMock(),
        cluster_id=uuid.uuid4(),
        opnet_manager_client=client,
        executor_control_client=client,
        enableCreateLoop=False,
        opnetControllerTarget=_SIDECAR_TARGET,
        sidecarBraftSubstrateTarget=_SIDECAR_TARGET,
        sidecarBraftControlTarget=_SIDECAR_TARGET,
        launchSettings=_LAUNCH_SETTINGS,
    )


class InitArgsIntegrationTests(unittest.TestCase):
    def test_initArgsFlowsEndToEnd(self) -> None:
        # Step 1: build a DAG with init_args via the DAG authoring API.
        flow = FlowGraph()
        sorter = flow.createOperator(
            name="sorter",
            info={"url": "sorter:latest"},
            is_entrypoint=True,
            init_args={"threshold": "5"},
        )
        sink = flow.createOperator(name="sink", info={"url": "sink:latest"})
        # A workload with no operator port is refused, so the operator carrying
        # the init_args needs a real one. A single link is the smallest DAG the
        # authoring API derives ports from.
        payloadType = flow.protoPayload("type://example")
        flow.getLink(name="inject").setLinkType(linkType="SYNC_INJECTOR").addConsumer(
            sorter, port="inject-in", payload_type=payloadType
        )
        flow.getLink(name="L").addProducer(
            sorter, port="out", payload_type=payloadType
        ).addConsumer(sink, port="in", payload_type=payloadType)
        dag = flow.createDag()
        sorterProto = next(op for op in dag.operators if op.name == "sorter")
        self.assertEqual(dict(sorterProto.init_args), {"threshold": "5"})

        # Step 2: flow server renders init_args onto the operator's own argv.
        service = _makeService()
        request = asyncio.run(
            service._async_buildKubernetesLaunchRequest(
                jobId=uuid.uuid4(),
                sidecarJobId=uuid.uuid4(),
                executorId="exec-1",
                nodeId="node-1",
                nodeBindToken="nbt-node-1",
                operator=sorterProto,
                dag=dag,
                substrate="braft",
                loggingAppId="",
            )
        )
        operatorArgv = list(request.workload.operator_container.argv)

        # Step 3: the tokens are already expanded -- no JSON payload survives for
        # a later step to expand, because there is no later step.
        self.assertNotIn("--operator-init-args", operatorArgv)
        self.assertNotIn(
            "--braft_opnet_sidecar_operator_init_args",
            list(request.workload.sidecar_container.argv),
        )
        self.assertIn("--threshold", operatorArgv)
        thresholdIndex = operatorArgv.index("--threshold")
        self.assertEqual(operatorArgv[thresholdIndex + 1], "5")

        # Step 4: runMain parses that exact argv and passes the flag to
        # __init__ as a typed kwarg.
        constructed: list[Any] = []

        def _capturingInit(self_op: Any, threshold: int = 0, handle_delay_ms: int = 0) -> None:
            constructed.append((threshold, handle_delay_ms))

        with (
            patch.object(EvenOddSyncSorterOperator, "__init__", _capturingInit),
            patch.object(EvenOddSyncSorterOperator, "async_runUntilStopped", new=AsyncMock()),
        ):
            EvenOddSyncSorterOperator.runMain(operatorArgv)
        # handle_delay_ms is not in init_args, so its default of 0 arrives.
        self.assertEqual(constructed, [(5, 0)])


if __name__ == "__main__":
    unittest.main()
