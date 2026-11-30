from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from lumecode.actgraph.cluster.deployment_plan_executor import (
    DeploymentPlan,
    DeploymentPlanExecutor,
    loadDeploymentPlan,
)
from lumecode.actgraph.cluster.models import ApplyDeploymentPlanRequest


LoadDeploymentPlanFn = Callable[..., DeploymentPlan]
DeploymentPlanExecutorFactory = Callable[..., DeploymentPlanExecutor]


def applyDeploymentPlan(
    *,
    request: ApplyDeploymentPlanRequest,
    load_plan: LoadDeploymentPlanFn = loadDeploymentPlan,
    executor_factory: DeploymentPlanExecutorFactory = DeploymentPlanExecutor,
) -> DeploymentPlan:
    manifest_root_dir = Path(request.manifest_root_dir)
    if not manifest_root_dir.exists():
        raise FileNotFoundError(f"manifest root directory does not exist: {manifest_root_dir}")

    plan_path = Path(request.plan_path) if request.plan_path else manifest_root_dir / "deployment_plan.json"
    plan = load_plan(plan_path=plan_path)

    executor = executor_factory(
        kubectl_bin=str(request.kubectl_bin),
        context=str(request.context),
        namespace=str(request.namespace),
        access_token=str(request.access_token),
        max_parallelism=int(request.max_parallelism),
        # Only when set, so an executor factory written before the seam existed
        # is still called with the arguments it accepts.
        **({"kubeconfig": request.kubeconfig} if request.kubeconfig else {}),
    )
    executor.executePlan(plan=plan, manifest_root_dir=manifest_root_dir)
    return plan
