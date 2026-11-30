import argparse
from pathlib import Path
import tempfile
import unittest

from lumecode.actgraph.cluster import apply_deployment_plan
from lumecode.actgraph.cluster import apply_deployment_plan_main
from lumecode.actgraph.cluster.deployment_plan_executor import DeploymentPlan


class ApplyDeploymentPlanMainTests(unittest.TestCase):
    def test_buildParserParsesFlags(self) -> None:
        parser = apply_deployment_plan_main.buildParser()
        args = parser.parse_args(["--manifest-root-dir=/tmp/manifests"])

        self.assertEqual(args.manifest_root_dir, "/tmp/manifests")
        self.assertEqual(args.plan_path, "")
        self.assertEqual(args.kubectl_bin, "kubectl")
        self.assertEqual(args.context, "")
        self.assertEqual(args.namespace, "")
        self.assertEqual(args.max_parallelism, 4)

    def test_requestFromArgsMapsFlagsToRequest(self) -> None:
        args = argparse.Namespace(
            manifest_root_dir="/tmp/manifests",
            plan_path="/tmp/manifests/custom-plan.json",
            kubectl_bin="custom-kubectl",
            context="minikube",
            namespace="lumeflow-local",
            max_parallelism=7,
        )

        request = apply_deployment_plan_main.requestFromArgs(args=args)

        self.assertEqual(request.manifest_root_dir, "/tmp/manifests")
        self.assertEqual(request.plan_path, "/tmp/manifests/custom-plan.json")
        self.assertEqual(request.kubectl_bin, "custom-kubectl")
        self.assertEqual(request.context, "minikube")
        self.assertEqual(request.namespace, "lumeflow-local")
        self.assertEqual(request.max_parallelism, 7)

    def test_applyDeploymentPlanUsesRequestSettings(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            (root / "deployment_plan.json").write_text('{"provider_id":"local","steps":[]}\n', encoding="utf-8")
            observed: dict[str, object] = {}

            def loadPlan(*, plan_path: Path) -> DeploymentPlan:
                observed["plan_path"] = plan_path
                return DeploymentPlan(provider_id="local", steps=())

            class FakeExecutor:
                def __init__(
                    self,
                    *,
                    kubectl_bin: str,
                    context: str,
                    namespace: str,
                    access_token: str,
                    max_parallelism: int,
                ) -> None:
                    observed["kubectl_bin"] = kubectl_bin
                    observed["context"] = context
                    observed["namespace"] = namespace
                    observed["access_token"] = access_token
                    observed["max_parallelism"] = max_parallelism

                def executePlan(self, *, plan: DeploymentPlan, manifest_root_dir: Path) -> None:
                    observed["plan"] = plan
                    observed["manifest_root_dir"] = manifest_root_dir

            request = apply_deployment_plan_main.requestFromArgs(
                args=argparse.Namespace(
                    manifest_root_dir=str(root),
                    plan_path="",
                    kubectl_bin="custom-kubectl",
                    context="kind-local",
                    namespace="demo",
                    max_parallelism=6,
                )
            )

            plan = apply_deployment_plan.applyDeploymentPlan(
                request=request,
                load_plan=loadPlan,
                executor_factory=FakeExecutor,
            )

            self.assertEqual(plan.provider_id, "local")
            self.assertEqual(observed["plan_path"], root / "deployment_plan.json")
            self.assertEqual(observed["kubectl_bin"], "custom-kubectl")
            self.assertEqual(observed["context"], "kind-local")
            self.assertEqual(observed["namespace"], "demo")
            self.assertEqual(observed["access_token"], "")
            self.assertEqual(observed["max_parallelism"], 6)
            self.assertEqual(observed["manifest_root_dir"], root)
            self.assertIs(observed["plan"], plan)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
