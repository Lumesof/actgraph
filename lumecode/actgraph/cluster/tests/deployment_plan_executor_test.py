import contextlib
import io
import json
import subprocess
from pathlib import Path
import threading
import tempfile
import time
import unittest

from lumecode.actgraph.cluster.deployment_plan_executor import (
    DeploymentPlan,
    DeploymentPlanExecutor,
    PlanStep,
    PlanWaitRule,
    _observeJobStatus,
    loadDeploymentPlan,
)


class _RecordingKubectl:
    """Stands in for the kubectl binary behind both executor runner seams.

    Every argv, mutation or read, is recorded in call order. `respond` answers
    a command with its stdout or raises `CalledProcessError` for a non-zero
    exit, the way `subprocess.run(..., check=True)` does.
    """

    def __init__(self, respond=None) -> None:
        self.commands: list[list[str]] = []
        self._lock = threading.Lock()
        self._respond = respond or (lambda command: "")

    def run(self, command: list[str]) -> None:
        with self._lock:
            self.commands.append(list(command))
        self._respond(command)

    def output(self, command: list[str]) -> str:
        with self._lock:
            self.commands.append(list(command))
        return self._respond(command)

    def verbs(self) -> list[str]:
        return [_verbOf(command) for command in self.commands]


def _verbOf(command: list[str]) -> str:
    """The kubectl subcommand: the first argument after the global flags."""
    index = 1
    while index < len(command):
        argument = command[index]
        if argument.startswith("--kubeconfig="):
            index += 1
        elif argument in ("--context", "--token", "-n"):
            index += 2
        else:
            return argument
    raise AssertionError(f"no kubectl verb in {command}")


def _exit(command: list[str], *, stderr: str, returncode: int = 1) -> None:
    """Fail as `subprocess.run(..., check=True, capture_output=True)` does.

    The stderr rides on the exception, as it does for the real runner; the
    executor tells "not there yet" from "cannot observe" by reading it.
    """
    raise subprocess.CalledProcessError(returncode=returncode, cmd=command, output="", stderr=stderr)


# What kubectl prints for an object that is not there, for a rollout not done
# within `--timeout=1s`, and for a credential the API server refuses.
def _notFound(kind: str, name: str) -> str:
    return f'Error from server (NotFound): {kind} "{name}" not found\n'


_ROLLOUT_TIMED_OUT = "error: timed out waiting for the condition\n"
_UNAUTHORIZED = "error: You must be logged in to the server (Unauthorized)\n"


class _FakeClock:
    """A monotonic clock that only `sleep` advances."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _isLiveJobRead(command: list[str], name: str) -> bool:
    return (
        command[-4:-1] == ["job", name, "-o"]
        and command[-1] == "jsonpath={.spec.template.spec.containers[*].image}|{.status.succeeded}"
    )


def _isJobStatusRead(command: list[str], name: str) -> bool:
    return (
        command[-4:-1] == ["job", name, "-o"]
        and command[-1] == _JOB_STATUS_JSONPATH
    )


_JOB_STATUS_JSONPATH = (
    "jsonpath={.status.succeeded}"
    ',{.status.conditions[?(@.type=="Failed")].status}'
    ',{.status.conditions[?(@.type=="Failed")].reason}'
)


def _isRenderedImagesRead(command: list[str]) -> bool:
    return "create" in command and "--dry-run=client" in command


_MIGRATE_JOB_MANIFEST = """apiVersion: v1
kind: ConfigMap
metadata:
  name: migrate-config
---
apiVersion: batch/v1
kind: Job
metadata:
  name: migrate
spec:
  template:
    spec:
      restartPolicy: Never
      containers:
      - name: migrate
        image: registry.example/migrate@sha256:1111
---
apiVersion: batch/v1
kind: Job
metadata:
  name: seed
spec:
  template:
    spec:
      restartPolicy: Never
      containers:
      - name: seed
        image: registry.example/seed@sha256:9999
"""

# What `kubectl create --dry-run=client -o jsonpath=...` prints for the
# manifest above: one line per object, with the template's missing keys empty.
_MIGRATE_JOB_RENDERED = (
    "ConfigMap|migrate-config|\n"
    "Job|migrate|registry.example/migrate@sha256:1111\n"
    "Job|seed|registry.example/seed@sha256:9999\n"
)


def _migratePlan(*, root: Path, manifest_text: str = _MIGRATE_JOB_MANIFEST) -> DeploymentPlan:
    manifest = root / "manifests" / "components" / "migrate.yaml"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(manifest_text, encoding="utf-8")
    return DeploymentPlan(
        provider_id="local",
        steps=(
            PlanStep(
                step_index=1,
                component_id="migrate",
                dependencies=(),
                manifest_path="manifests/components/migrate.yaml",
                wait_rules=(
                    PlanWaitRule(
                        wait_type="job_complete",
                        resource_kind="Job",
                        resource_name="migrate",
                        timeout_seconds=600,
                    ),
                ),
                stabilization_seconds=0,
            ),
        ),
    )


def _step(
    *,
    index: int,
    component_id: str,
    dependencies: tuple[str, ...] = (),
    wait_rules: tuple[PlanWaitRule, ...] = (),
    stabilization_seconds: int = 0,
) -> PlanStep:
    return PlanStep(
        step_index=index,
        component_id=component_id,
        dependencies=dependencies,
        manifest_path=f"manifests/components/{component_id}.yaml",
        wait_rules=wait_rules,
        stabilization_seconds=stabilization_seconds,
    )


class DeploymentPlanExecutorTests(unittest.TestCase):
    def test_kubectlCommandIncludesExplicitAccessToken(self) -> None:
        commands: list[list[str]] = []
        executor = DeploymentPlanExecutor(
            context="gke_test",
            namespace="lumeflow-demo",
            access_token="token-123",
            command_runner=commands.append,
        )

        executor._runKubectl(args=["get", "pods"])

        self.assertEqual(
            commands,
            [[
                "kubectl",
                "--context",
                "gke_test",
                "--token",
                "token-123",
                "-n",
                "lumeflow-demo",
                "get",
                "pods",
            ]],
        )

    def test_executePlanMatchesPreviousOrderAndWaits(self) -> None:
        """Apply, wait, stabilize, then the dependent -- the order of old.

        The waits are now short observations polled once a second, and the
        stabilization is observed time rather than one long sleep; the Job of
        the dependent step, absent before its apply, is deleted (a no-op with
        --ignore-not-found) and then applied.
        """
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            alpha_manifest = root / "manifests" / "components" / "alpha.yaml"
            beta_manifest = root / "manifests" / "components" / "beta.yaml"
            alpha_manifest.parent.mkdir(parents=True, exist_ok=True)
            alpha_manifest.write_text(
                "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: alpha\n",
                encoding="utf-8",
            )
            beta_manifest.write_text(
                "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: beta\n",
                encoding="utf-8",
            )

            plan = DeploymentPlan(
                provider_id="local",
                steps=(
                    PlanStep(
                        step_index=1,
                        component_id="alpha",
                        dependencies=(),
                        manifest_path="manifests/components/alpha.yaml",
                        wait_rules=(
                            PlanWaitRule(
                                wait_type="deployment_rollout",
                                resource_kind="Deployment",
                                resource_name="alpha",
                                timeout_seconds=120,
                            ),
                        ),
                        stabilization_seconds=3,
                    ),
                    PlanStep(
                        step_index=2,
                        component_id="beta",
                        dependencies=("alpha",),
                        manifest_path="manifests/components/beta.yaml",
                        wait_rules=(
                            PlanWaitRule(
                                wait_type="job_complete",
                                resource_kind="Job",
                                resource_name="beta-job",
                                timeout_seconds=240,
                            ),
                        ),
                        stabilization_seconds=0,
                    ),
                ),
            )

            clock = _FakeClock()
            beta_status_reads = {"count": 0}

            def respond(command: list[str]) -> str:
                if _isLiveJobRead(command, "beta-job"):
                    # Not there before the first deploy.
                    _exit(command, stderr=_notFound("jobs.batch", "beta-job"))
                if _isJobStatusRead(command, "beta-job"):
                    beta_status_reads["count"] += 1
                    return "1,," if beta_status_reads["count"] >= 2 else ",,"
                return ""

            kubectl = _RecordingKubectl(respond)
            executor = DeploymentPlanExecutor(
                kubectl_bin="kubectl",
                context="minikube",
                namespace="lumeflow-local",
                command_runner=kubectl.run,
                output_runner=kubectl.output,
                sleep_fn=clock.sleep,
                clock_fn=clock.clock,
            )
            executor.executePlan(plan=plan, manifest_root_dir=root)

            prefix = ["kubectl", "--context", "minikube", "-n", "lumeflow-local"]
            rollout = prefix + ["rollout", "status", "deployment/alpha", "--timeout=1s"]
            beta_status = prefix + [
                "get",
                "job",
                "beta-job",
                "-o",
                _JOB_STATUS_JSONPATH,
            ]
            self.assertEqual(
                kubectl.commands,
                [
                    prefix + ["apply", "-f", str(alpha_manifest)],
                    # Rolled out at once, then observed through 3 s of
                    # stabilization before beta may start.
                    rollout,
                    rollout,
                    rollout,
                    rollout,
                    prefix
                    + [
                        "get",
                        "job",
                        "beta-job",
                        "-o",
                        "jsonpath={.spec.template.spec.containers[*].image}|{.status.succeeded}",
                    ],
                    prefix
                    + [
                        "delete",
                        "job",
                        "beta-job",
                        "--ignore-not-found",
                        "--cascade=foreground",
                        "--wait=true",
                    ],
                    prefix + ["apply", "-f", str(beta_manifest)],
                    beta_status,
                    beta_status,
                ],
            )
            self.assertEqual(clock.sleeps, [1.0, 1.0, 1.0, 1.0])

    def test_serviceAvailableWaitRetriesUntilSuccess(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            alpha_manifest = root / "manifests" / "components" / "alpha.yaml"
            alpha_manifest.parent.mkdir(parents=True, exist_ok=True)
            alpha_manifest.write_text(
                "apiVersion: v1\nkind: Service\nmetadata:\n  name: alpha-service\n",
                encoding="utf-8",
            )

            plan = DeploymentPlan(
                provider_id="local",
                steps=(
                    PlanStep(
                        step_index=1,
                        component_id="alpha",
                        dependencies=(),
                        manifest_path="manifests/components/alpha.yaml",
                        wait_rules=(
                            PlanWaitRule(
                                wait_type="service_available",
                                resource_kind="Service",
                                resource_name="alpha-service",
                                timeout_seconds=5,
                            ),
                        ),
                        stabilization_seconds=0,
                    ),
                ),
            )

            get_attempts = {"count": 0}
            now = {"value": 0.0}
            sleeps: list[float] = []

            def runCommand(command: list[str]) -> str:
                if command[-2:] == ["get", "service/alpha-service"]:
                    get_attempts["count"] += 1
                    if get_attempts["count"] < 3:
                        _exit(command, stderr=_notFound("services", "alpha-service"))
                return ""

            def sleepFn(duration: float) -> None:
                sleeps.append(duration)
                now["value"] += duration

            def clockFn() -> float:
                return now["value"]

            executor = DeploymentPlanExecutor(
                command_runner=runCommand,
                output_runner=runCommand,
                sleep_fn=sleepFn,
                clock_fn=clockFn,
            )
            executor.executePlan(plan=plan, manifest_root_dir=root)

            self.assertEqual(get_attempts["count"], 3)
            self.assertEqual(sleeps, [1.0, 1.0])

    def test_executePlanSkipsApplyForEmptyManifest(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            empty_manifest = root / "manifests" / "components" / "empty.yaml"
            empty_manifest.parent.mkdir(parents=True, exist_ok=True)
            empty_manifest.write_text("\n", encoding="utf-8")

            plan = DeploymentPlan(
                provider_id="local",
                steps=(
                    PlanStep(
                        step_index=1,
                        component_id="empty",
                        dependencies=(),
                        manifest_path="manifests/components/empty.yaml",
                        wait_rules=(),
                        stabilization_seconds=0,
                    ),
                ),
            )

            commands: list[list[str]] = []

            def runCommand(command: list[str]) -> None:
                commands.append(command)

            executor = DeploymentPlanExecutor(
                kubectl_bin="kubectl",
                context="minikube",
                namespace="lumeflow-local",
                command_runner=runCommand,
            )
            executor.executePlan(plan=plan, manifest_root_dir=root)
            self.assertEqual(commands, [])

    def test_executePlanRunsIndependentStepsInParallelWhenAllowed(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            alpha_manifest = root / "manifests" / "components" / "alpha.yaml"
            beta_manifest = root / "manifests" / "components" / "beta.yaml"
            alpha_manifest.parent.mkdir(parents=True, exist_ok=True)
            alpha_manifest.write_text("kind: ConfigMap\nmetadata:\n  name: alpha\n", encoding="utf-8")
            beta_manifest.write_text("kind: ConfigMap\nmetadata:\n  name: beta\n", encoding="utf-8")

            plan = DeploymentPlan(
                provider_id="local",
                steps=(
                    PlanStep(
                        step_index=1,
                        component_id="alpha",
                        dependencies=(),
                        manifest_path="manifests/components/alpha.yaml",
                        wait_rules=(),
                        stabilization_seconds=0,
                    ),
                    PlanStep(
                        step_index=2,
                        component_id="beta",
                        dependencies=(),
                        manifest_path="manifests/components/beta.yaml",
                        wait_rules=(),
                        stabilization_seconds=0,
                    ),
                ),
            )

            lock = threading.Lock()
            started_condition = threading.Condition()
            started_count = {"value": 0}
            active = {"value": 0}
            max_active = {"value": 0}
            commands: list[list[str]] = []

            def runCommand(command: list[str]) -> None:
                with lock:
                    active["value"] += 1
                    max_active["value"] = max(max_active["value"], active["value"])
                commands.append(command)

                # Make overlap deterministic: the first command waits until the second
                # command has started (or times out), rather than relying on scheduler timing.
                with started_condition:
                    started_count["value"] += 1
                    if started_count["value"] == 1:
                        started_in_time = started_condition.wait_for(
                            lambda: started_count["value"] >= 2,
                            timeout=2.0,
                        )
                        if not started_in_time:
                            raise AssertionError("Second command did not start while first command was active")
                    else:
                        started_condition.notify_all()

                time.sleep(0.05)
                with lock:
                    active["value"] -= 1

            executor = DeploymentPlanExecutor(
                max_parallelism=2,
                command_runner=runCommand,
            )
            executor.executePlan(plan=plan, manifest_root_dir=root)

            self.assertEqual(len(commands), 2)
            self.assertGreaterEqual(max_active["value"], 2)

    def test_executePlanWithMaxParallelismOneIsSequential(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            alpha_manifest = root / "manifests" / "components" / "alpha.yaml"
            beta_manifest = root / "manifests" / "components" / "beta.yaml"
            alpha_manifest.parent.mkdir(parents=True, exist_ok=True)
            alpha_manifest.write_text("kind: ConfigMap\nmetadata:\n  name: alpha\n", encoding="utf-8")
            beta_manifest.write_text("kind: ConfigMap\nmetadata:\n  name: beta\n", encoding="utf-8")

            plan = DeploymentPlan(
                provider_id="local",
                steps=(
                    PlanStep(
                        step_index=1,
                        component_id="alpha",
                        dependencies=(),
                        manifest_path="manifests/components/alpha.yaml",
                        wait_rules=(),
                        stabilization_seconds=0,
                    ),
                    PlanStep(
                        step_index=2,
                        component_id="beta",
                        dependencies=(),
                        manifest_path="manifests/components/beta.yaml",
                        wait_rules=(),
                        stabilization_seconds=0,
                    ),
                ),
            )

            lock = threading.Lock()
            active = {"value": 0}
            max_active = {"value": 0}
            commands: list[list[str]] = []

            def runCommand(command: list[str]) -> None:
                with lock:
                    active["value"] += 1
                    max_active["value"] = max(max_active["value"], active["value"])
                commands.append(command)
                time.sleep(0.05)
                with lock:
                    active["value"] -= 1

            executor = DeploymentPlanExecutor(
                max_parallelism=1,
                command_runner=runCommand,
            )
            executor.executePlan(plan=plan, manifest_root_dir=root)

            self.assertEqual(len(commands), 2)
            self.assertEqual(max_active["value"], 1)

    def test_executePlanFailsWhenManifestMissing(self) -> None:
        plan = DeploymentPlan(
            provider_id="local",
            steps=(
                PlanStep(
                    step_index=1,
                    component_id="missing",
                    dependencies=(),
                    manifest_path="manifests/components/missing.yaml",
                    wait_rules=(),
                    stabilization_seconds=0,
                ),
            ),
        )

        executor = DeploymentPlanExecutor(command_runner=lambda command: None)
        with tempfile.TemporaryDirectory() as output_dir:
            with self.assertRaises(FileNotFoundError):
                executor.executePlan(plan=plan, manifest_root_dir=Path(output_dir))

    def test_jobDeletionUsesWaitRuleNamespaceOverride(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            manifest = root / "manifests" / "components" / "migrate.yaml"
            manifest.parent.mkdir(parents=True, exist_ok=True)
            manifest.write_text(
                "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: migrate\n",
                encoding="utf-8",
            )

            plan = DeploymentPlan(
                provider_id="local",
                steps=(
                    PlanStep(
                        step_index=1,
                        component_id="migrate",
                        dependencies=(),
                        manifest_path="manifests/components/migrate.yaml",
                        wait_rules=(
                            PlanWaitRule(
                                wait_type="job_complete",
                                resource_kind="Job",
                                resource_name="migrate",
                                timeout_seconds=600,
                                resource_namespace="other-ns",
                            ),
                        ),
                        stabilization_seconds=0,
                    ),
                ),
            )

            def respond(command: list[str]) -> str:
                if _isLiveJobRead(command, "migrate"):
                    _exit(command, stderr=_notFound("jobs.batch", "migrate"))
                return "1,,"

            kubectl = _RecordingKubectl(respond)
            executor = DeploymentPlanExecutor(
                namespace="lumeflow-demo",
                command_runner=kubectl.run,
                output_runner=kubectl.output,
            )
            executor.executePlan(plan=plan, manifest_root_dir=root)

        self.assertEqual(kubectl.verbs(), ["get", "delete", "apply", "get"])
        for command in (kubectl.commands[0], kubectl.commands[1], kubectl.commands[3]):
            self.assertIn("other-ns", command)
            self.assertNotIn("lumeflow-demo", command)

    def test_nonJobStepIsNotDeletedBeforeApply(self) -> None:
        """Only job_complete waits trigger deletion; rollouts must not."""
        commands: list[list[str]] = []
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            manifest = root / "manifests" / "components" / "flow-db.yaml"
            manifest.parent.mkdir(parents=True, exist_ok=True)
            manifest.write_text(
                "apiVersion: apps/v1\nkind: StatefulSet\nmetadata:\n  name: flow-db\n",
                encoding="utf-8",
            )

            plan = DeploymentPlan(
                provider_id="local",
                steps=(
                    PlanStep(
                        step_index=1,
                        component_id="flow-db",
                        dependencies=(),
                        manifest_path="manifests/components/flow-db.yaml",
                        wait_rules=(
                            PlanWaitRule(
                                wait_type="statefulset_rollout",
                                resource_kind="StatefulSet",
                                resource_name="flow-db",
                                timeout_seconds=600,
                            ),
                        ),
                        stabilization_seconds=0,
                    ),
                ),
            )

            executor = DeploymentPlanExecutor(
                namespace="lumeflow-demo",
                command_runner=commands.append,
                output_runner=lambda command: commands.append(command) or "",
            )
            executor.executePlan(plan=plan, manifest_root_dir=root)

        self.assertNotIn("delete", [command[command.index("lumeflow-demo") + 1] for command in commands])

    def test_loadDeploymentPlanParsesJson(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            plan_path = Path(output_dir) / "deployment_plan.json"
            plan_path.write_text(
                """
{
  "provider_id": "local",
  "steps": [
    {
      "component_id": "flow-db",
      "dependencies": [],
      "manifest_path": "manifests/components/flow-db.yaml",
      "stabilization_seconds": 10,
      "step_index": 1,
      "wait_rules": [
        {
          "resource_kind": "Deployment",
          "resource_name": "flow-db",
          "resource_namespace": "",
          "timeout_seconds": 300,
          "wait_type": "deployment_rollout"
        }
      ]
    }
  ]
}
                """.strip(),
                encoding="utf-8",
            )

            plan = loadDeploymentPlan(plan_path=plan_path)
            self.assertEqual(plan.provider_id, "local")
            self.assertEqual(len(plan.steps), 1)
            self.assertEqual(plan.steps[0].component_id, "flow-db")
            self.assertEqual(plan.steps[0].wait_rules[0].wait_type, "deployment_rollout")


class DeploymentPlanStepNamespaceTests(unittest.TestCase):
    """A step may name a namespace other than the executor's own.

    kubectl refuses an object whose metadata.namespace disagrees with an explicit
    --namespace rather than retargeting it, so the operator namespace's manifest
    has to be applied with the operator namespace.
    """

    def test_stepNamespaceIsUsedForApplyAndWaits(self) -> None:
        commands: list[list[str]] = []
        with tempfile.TemporaryDirectory() as manifest_root:
            manifest_path = Path(manifest_root) / "operators.yaml"
            manifest_path.write_text("kind: Namespace\n", encoding="utf-8")
            executor = DeploymentPlanExecutor(
                namespace="lumeflow-local",
                command_runner=commands.append,
                sleep_fn=lambda _seconds: None,
            )
            executor.executePlan(
                plan=DeploymentPlan(
                    provider_id="local",
                    steps=(
                        PlanStep(
                            step_index=1,
                            component_id="kubernetes-operator-executor",
                            dependencies=(),
                            manifest_path="operators.yaml",
                            wait_rules=(),
                            stabilization_seconds=0,
                            namespace="lumeflow-local-operators",
                        ),
                    ),
                ),
                manifest_root_dir=Path(manifest_root),
            )

        self.assertEqual(len(commands), 1)
        self.assertIn("-n", commands[0])
        self.assertEqual(
            commands[0][commands[0].index("-n") + 1], "lumeflow-local-operators"
        )

    def test_stepWithoutNamespaceKeepsTheExecutorNamespace(self) -> None:
        commands: list[list[str]] = []
        with tempfile.TemporaryDirectory() as manifest_root:
            manifest_path = Path(manifest_root) / "control.yaml"
            manifest_path.write_text("kind: ConfigMap\n", encoding="utf-8")
            executor = DeploymentPlanExecutor(
                namespace="lumeflow-local",
                command_runner=commands.append,
                sleep_fn=lambda _seconds: None,
            )
            executor.executePlan(
                plan=DeploymentPlan(
                    provider_id="local",
                    steps=(
                        PlanStep(
                            step_index=1,
                            component_id="runtime-config",
                            dependencies=(),
                            manifest_path="control.yaml",
                            wait_rules=(),
                            stabilization_seconds=0,
                        ),
                    ),
                ),
                manifest_root_dir=Path(manifest_root),
            )

        self.assertEqual(
            commands[0][commands[0].index("-n") + 1], "lumeflow-local"
        )

    def test_loadDeploymentPlanReadsTheStepNamespace(self) -> None:
        with tempfile.TemporaryDirectory() as plan_dir:
            plan_path = Path(plan_dir) / "deployment_plan.json"
            plan_path.write_text(
                json.dumps(
                    {
                        "provider_id": "local",
                        "steps": [
                            {
                                "step_index": 1,
                                "component_id": "kubernetes-operator-executor",
                                "dependencies": [],
                                "manifest_path": "operators.yaml",
                                "namespace": "lumeflow-local-operators",
                                "wait_rules": [],
                                "stabilization_seconds": 0,
                            },
                            {
                                "step_index": 2,
                                "component_id": "runtime-config",
                                "dependencies": [],
                                "manifest_path": "control.yaml",
                                "wait_rules": [],
                                "stabilization_seconds": 0,
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            plan = loadDeploymentPlan(plan_path=plan_path)

        self.assertEqual(plan.steps[0].namespace, "lumeflow-local-operators")
        # A plan written before steps carried a namespace still loads.
        self.assertEqual(plan.steps[1].namespace, "")

    def test_serverSideApplyStepIsAppliedServerSideAndOthersAreNot(self) -> None:
        kubectl = _RecordingKubectl()
        with tempfile.TemporaryDirectory() as manifest_root:
            for name in ("operator.yaml", "control.yaml"):
                (Path(manifest_root) / name).write_text("kind: ConfigMap\n", encoding="utf-8")
            operator_step = PlanStep(
                step_index=1,
                component_id="cnpg-operator",
                dependencies=(),
                manifest_path="operator.yaml",
                wait_rules=(),
                stabilization_seconds=0,
                namespace="cnpg-system",
                server_side_apply=True,
            )
            control_step = PlanStep(
                step_index=2,
                component_id="runtime-config",
                dependencies=(),
                manifest_path="control.yaml",
                wait_rules=(),
                stabilization_seconds=0,
            )
            plan = DeploymentPlan(provider_id="local", steps=(operator_step, control_step))
            executor = DeploymentPlanExecutor(
                namespace="lumeflow-local",
                command_runner=kubectl.run,
                output_runner=kubectl.output,
                max_parallelism=1,
            )
            executor.applyWave(plan=plan, wave=(operator_step, control_step), manifest_root_dir=Path(manifest_root))

        self.assertEqual(
            kubectl.commands,
            [
                [
                    "kubectl",
                    "-n",
                    "cnpg-system",
                    "apply",
                    "--server-side",
                    "--force-conflicts",
                    "--field-manager=lumesof-deploy",
                    "-f",
                    str(Path(manifest_root) / "operator.yaml"),
                ],
                ["kubectl", "-n", "lumeflow-local", "apply", "-f", str(Path(manifest_root) / "control.yaml")],
            ],
        )

    def test_loadDeploymentPlanReadsServerSideApplyAsAJsonBoolean(self) -> None:
        def _plan(**extra: object) -> dict:
            step = {
                "step_index": 1,
                "component_id": "cnpg-operator",
                "dependencies": [],
                "manifest_path": "operator.yaml",
                "wait_rules": [],
                "stabilization_seconds": 0,
            }
            step.update(extra)
            return {"provider_id": "local", "steps": [step]}

        with tempfile.TemporaryDirectory() as plan_dir:
            plan_path = Path(plan_dir) / "deployment_plan.json"
            plan_path.write_text(json.dumps(_plan(server_side_apply=True)), encoding="utf-8")
            self.assertTrue(loadDeploymentPlan(plan_path=plan_path).steps[0].server_side_apply)
            # A plan written before steps carried the flag applies client-side.
            plan_path.write_text(json.dumps(_plan()), encoding="utf-8")
            self.assertFalse(loadDeploymentPlan(plan_path=plan_path).steps[0].server_side_apply)
            # `bool("false")` is True; a string is refused rather than guessed at.
            plan_path.write_text(json.dumps(_plan(server_side_apply="false")), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "server_side_apply must be a boolean"):
                loadDeploymentPlan(plan_path=plan_path)


class DeploymentPlanWaveTests(unittest.TestCase):
    """The re-entrant calls: readyWave, applyWave, observeWave."""

    def test_readyWaveFollowsDependenciesAndStepIndex(self) -> None:
        # A diamond (alpha -> {bravo, charlie} -> delta) with a third child of
        # alpha, echo, so the middle wave has more ready steps than slots.
        plan = DeploymentPlan(
            provider_id="local",
            steps=(
                _step(index=1, component_id="alpha"),
                _step(index=3, component_id="bravo", dependencies=("alpha",)),
                _step(index=2, component_id="charlie", dependencies=("alpha",)),
                _step(index=5, component_id="delta", dependencies=("bravo", "charlie")),
                _step(index=4, component_id="echo", dependencies=("alpha",)),
            ),
        )
        executor = DeploymentPlanExecutor(max_parallelism=2)

        def ids(wave: tuple[PlanStep, ...]) -> list[str]:
            return [step.component_id for step in wave]

        done: frozenset[str] = frozenset()
        first = executor.readyWave(plan=plan, done=done)
        self.assertEqual(ids(first), ["alpha"])
        done |= frozenset(ids(first))
        second = executor.readyWave(plan=plan, done=done)
        # Lowest step_index first, cut at max_parallelism: echo waits.
        self.assertEqual(ids(second), ["charlie", "bravo"])
        done |= frozenset(ids(second))
        third = executor.readyWave(plan=plan, done=done)
        self.assertEqual(ids(third), ["echo", "delta"])
        done |= frozenset(ids(third))
        self.assertEqual(executor.readyWave(plan=plan, done=done), ())

    def test_readyWaveRaisesOnUnresolvedDependencies(self) -> None:
        plan = DeploymentPlan(
            provider_id="local",
            steps=(
                _step(index=1, component_id="alpha"),
                _step(index=2, component_id="bravo", dependencies=("charlie",)),
                _step(index=3, component_id="charlie", dependencies=("bravo",)),
            ),
        )
        executor = DeploymentPlanExecutor()

        with self.assertRaisesRegex(
            ValueError,
            "deployment plan contains unresolved dependencies for components: bravo, charlie",
        ):
            executor.readyWave(plan=plan, done=frozenset({"alpha"}))

    def _applyMigrateWave(
        self,
        *,
        live_job: str | None,
        manifest_text: str = _MIGRATE_JOB_MANIFEST,
        rendered: str = _MIGRATE_JOB_RENDERED,
    ) -> _RecordingKubectl:
        """Apply the one-step migrate wave against a Job in the given live state.

        `live_job` is what `get job migrate` prints, or None for a Job that is
        not there (kubectl exits non-zero). `rendered` is what
        `create --dry-run=client` prints for `manifest_text`.
        """

        def respond(command: list[str]) -> str:
            if _isLiveJobRead(command, "migrate"):
                if live_job is None:
                    _exit(command, stderr=_notFound("jobs.batch", "migrate"))
                return live_job
            if _isRenderedImagesRead(command):
                return rendered
            return ""

        kubectl = _RecordingKubectl(respond)
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            plan = _migratePlan(root=root, manifest_text=manifest_text)
            executor = DeploymentPlanExecutor(
                namespace="lumeflow-demo",
                command_runner=kubectl.run,
                output_runner=kubectl.output,
            )
            executor.applyWave(plan=plan, wave=plan.steps, manifest_root_dir=root)
            self.manifest = str(root / "manifests" / "components" / "migrate.yaml")
        return kubectl

    def _assertDeletedThenApplied(self, kubectl: _RecordingKubectl) -> None:
        deletes = [command for command in kubectl.commands if _verbOf(command) == "delete"]
        self.assertEqual(
            deletes,
            [[
                "kubectl",
                "-n",
                "lumeflow-demo",
                "delete",
                "job",
                "migrate",
                "--ignore-not-found",
                "--cascade=foreground",
                "--wait=true",
            ]],
        )
        self.assertEqual(kubectl.verbs()[-2:], ["delete", "apply"])
        self.assertEqual(kubectl.commands[-1][-3:], ["apply", "-f", self.manifest])

    def test_applyWaveKeepsSucceededJobWithSameImage(self) -> None:
        kubectl = self._applyMigrateWave(live_job="registry.example/migrate@sha256:1111|1")

        self.assertEqual(kubectl.verbs(), ["get", "create", "apply"])
        self.assertEqual(
            kubectl.commands[1],
            [
                "kubectl",
                "-n",
                "lumeflow-demo",
                "create",
                "--dry-run=client",
                "-o",
                r'jsonpath={.kind}|{.metadata.name}|{.spec.template.spec.containers[*].image}{"\n"}',
                "-f",
                self.manifest,
            ],
        )
        self.assertEqual(kubectl.commands[2][-3:], ["apply", "-f", self.manifest])

    def test_kubectlArgvNeverCarriesANewline(self) -> None:
        # Every argv the keep path emits, the jsonpath template included,
        # reaches kubectl without a raw newline (kubectl rejects one).
        kubectl = self._applyMigrateWave(live_job="registry.example/migrate@sha256:1111|1")
        self.assertEqual(kubectl.verbs(), ["get", "create", "apply"])
        for command in kubectl.commands:
            for part in command:
                self.assertNotIn("\n", part, command)

        executor = DeploymentPlanExecutor(namespace="lumeflow-demo")
        with self.assertRaisesRegex(ValueError, "kubectl argv carries a newline"):
            executor._kubectlCommand(args=["get", "job", "migrate\nseed"])

    def test_applyWaveRerunsSucceededJobWithTagRefs(self) -> None:
        # A tag can move: the same tag on both sides is not the same image.
        kubectl = self._applyMigrateWave(
            live_job="registry.example/migrate:dev|1",
            manifest_text=_MIGRATE_JOB_MANIFEST.replace(
                "registry.example/migrate@sha256:1111", "registry.example/migrate:dev"
            ),
            rendered=_MIGRATE_JOB_RENDERED.replace(
                "registry.example/migrate@sha256:1111", "registry.example/migrate:dev"
            ),
        )

        self.assertEqual(kubectl.verbs(), ["get", "create", "delete", "apply"])
        self._assertDeletedThenApplied(kubectl)

    def test_applyWaveRerunsJobWithDifferentImage(self) -> None:
        kubectl = self._applyMigrateWave(live_job="registry.example/migrate@sha256:0000|1")

        self.assertEqual(kubectl.verbs(), ["get", "create", "delete", "apply"])
        self._assertDeletedThenApplied(kubectl)

    def test_applyWaveRerunsFailedJob(self) -> None:
        # Same image, but it never succeeded: `.status.succeeded` is absent.
        kubectl = self._applyMigrateWave(live_job="registry.example/migrate@sha256:1111|")

        self.assertEqual(kubectl.verbs(), ["get", "delete", "apply"])
        self._assertDeletedThenApplied(kubectl)

    def test_applyWaveRerunsAbsentJob(self) -> None:
        kubectl = self._applyMigrateWave(live_job=None)

        self.assertEqual(kubectl.verbs(), ["get", "delete", "apply"])
        self._assertDeletedThenApplied(kubectl)

    def test_observeWaveReportsRollingDoneAndFailed(self) -> None:
        rollout_rule = PlanWaitRule(
            wait_type="deployment_rollout",
            resource_kind="Deployment",
            resource_name="flow-server",
            timeout_seconds=300,
        )
        plan = DeploymentPlan(
            provider_id="local",
            steps=(
                _step(index=1, component_id="flow-server", wait_rules=(rollout_rule,)),
                _step(
                    index=2,
                    component_id="flow-db-migrate",
                    wait_rules=(
                        PlanWaitRule(
                            wait_type="job_complete",
                            resource_kind="Job",
                            resource_name="flow-db-migrate",
                            timeout_seconds=600,
                        ),
                    ),
                    stabilization_seconds=5,
                ),
                _step(
                    index=4,
                    component_id="seed",
                    wait_rules=(
                        PlanWaitRule(
                            wait_type="job_complete",
                            resource_kind="Job",
                            resource_name="seed-job",
                            timeout_seconds=600,
                        ),
                    ),
                ),
                _step(
                    index=3,
                    component_id="bootstrap",
                    wait_rules=(
                        PlanWaitRule(
                            wait_type="job_complete",
                            resource_kind="Job",
                            resource_name="bootstrap-job",
                            timeout_seconds=600,
                        ),
                    ),
                ),
            ),
        )
        rolled_out = {"value": False}
        migrate_status = {"value": "1,,"}

        def respond(command: list[str]) -> str:
            if command[-3:] == ["status", "deployment/flow-server", "--timeout=1s"]:
                if not rolled_out["value"]:
                    _exit(command, stderr=_ROLLOUT_TIMED_OUT)
                return ""
            if _isJobStatusRead(command, "flow-db-migrate"):
                return migrate_status["value"]
            if _isJobStatusRead(command, "seed-job"):
                return ",,"  # Neither succeeded nor Failed: still running.
            if _isJobStatusRead(command, "bootstrap-job"):
                return ",True,BackoffLimitExceeded"
            raise AssertionError(f"unexpected kubectl call {command}")

        clock = _FakeClock()
        kubectl = _RecordingKubectl(respond)
        executor = DeploymentPlanExecutor(
            namespace="lumeflow-demo",
            command_runner=kubectl.run,
            output_runner=kubectl.output,
            clock_fn=clock.clock,
        )
        wave = plan.steps[:2]

        # The rollout is not finished: one 1 s observation, no blocking wait.
        rolling = executor.observeWave(plan=plan, wave=wave)
        self.assertEqual(rolling.state, "ROLLING")
        self.assertEqual(rolling.failed, ())
        self.assertEqual(
            rolling.rolling, (("flow-server", "error: timed out waiting for the condition"),)
        )
        self.assertEqual(
            kubectl.commands,
            [
                ["kubectl", "-n", "lumeflow-demo", "rollout", "status", "deployment/flow-server", "--timeout=1s"],
                [
                    "kubectl",
                    "-n",
                    "lumeflow-demo",
                    "get",
                    "job",
                    "flow-db-migrate",
                    "-o",
                    _JOB_STATUS_JSONPATH,
                ],
            ],
        )
        # The Job succeeded at t=0; its 5 s of stabilization start then.
        self.assertEqual(dict(rolling.observed_done_at), {"flow-db-migrate": 0.0})

        rolled_out["value"] = True
        clock.now = 4.0
        stabilizing = executor.observeWave(
            plan=plan, wave=wave, observed_done_at=rolling.observed_done_at
        )
        self.assertEqual(stabilizing.state, "ROLLING")
        self.assertEqual(
            dict(stabilizing.observed_done_at), {"flow-db-migrate": 0.0, "flow-server": 4.0}
        )

        clock.now = 5.0
        done = executor.observeWave(
            plan=plan, wave=wave, observed_done_at=stabilizing.observed_done_at
        )
        self.assertEqual(done.state, "DONE")

        # The Job regresses (re-run, still running): done -> rolling. Its
        # entry goes, so its 5 s of stabilization start over when it is done
        # again rather than counting from t=0.
        migrate_status["value"] = ",,"
        clock.now = 6.0
        regressed = executor.observeWave(plan=plan, wave=wave, observed_done_at=done.observed_done_at)
        self.assertEqual(regressed.state, "ROLLING")
        self.assertEqual(regressed.rolling, (("flow-db-migrate", ""),))
        self.assertEqual(dict(regressed.observed_done_at), {"flow-server": 4.0})

        migrate_status["value"] = "1,,"
        clock.now = 7.0
        redone = executor.observeWave(plan=plan, wave=wave, observed_done_at=regressed.observed_done_at)
        self.assertEqual(redone.state, "ROLLING")
        self.assertEqual(dict(redone.observed_done_at), {"flow-db-migrate": 7.0, "flow-server": 4.0})
        clock.now = 11.9
        still_stabilizing = executor.observeWave(
            plan=plan, wave=wave, observed_done_at=redone.observed_done_at
        )
        self.assertEqual(still_stabilizing.state, "ROLLING")
        clock.now = 12.0
        self.assertEqual(
            executor.observeWave(
                plan=plan, wave=wave, observed_done_at=still_stabilizing.observed_done_at
            ).state,
            "DONE",
        )

        # Restarting from an empty map restarts the stabilization clock.
        self.assertEqual(executor.observeWave(plan=plan, wave=wave).state, "ROLLING")

        running = executor.observeWave(plan=plan, wave=(plan.steps[2],))
        self.assertEqual(running.state, "ROLLING")
        self.assertEqual(running.failed, ())

        failed = executor.observeWave(plan=plan, wave=(plan.steps[0], plan.steps[1], plan.steps[3]))
        self.assertEqual(failed.state, "FAILED")
        self.assertEqual(len(failed.failed), 1)
        self.assertEqual(failed.failed[0][0], "bootstrap")
        self.assertEqual(failed.failed[0][1], "job/bootstrap-job failed: BackoffLimitExceeded")

    def _observeWavePlan(self) -> DeploymentPlan:
        return DeploymentPlan(
            provider_id="local",
            steps=(
                _step(
                    index=1,
                    component_id="flow-server",
                    wait_rules=(
                        PlanWaitRule(
                            wait_type="deployment_rollout",
                            resource_kind="Deployment",
                            resource_name="flow-server",
                            timeout_seconds=300,
                        ),
                        PlanWaitRule(
                            wait_type="service_available",
                            resource_kind="Service",
                            resource_name="flow-server",
                            timeout_seconds=300,
                        ),
                    ),
                ),
                _step(
                    index=2,
                    component_id="flow-db-migrate",
                    wait_rules=(
                        PlanWaitRule(
                            wait_type="job_complete",
                            resource_kind="Job",
                            resource_name="flow-db-migrate",
                            timeout_seconds=600,
                        ),
                    ),
                ),
            ),
        )

    def test_observeWaveTreatsNotFoundAndWaitingAsRolling(self) -> None:
        plan = self._observeWavePlan()

        def respond(command: list[str]) -> str:
            if command[-3:] == ["status", "deployment/flow-server", "--timeout=1s"]:
                _exit(command, stderr=_ROLLOUT_TIMED_OUT)
            if command[-2:] == ["get", "service/flow-server"]:
                _exit(command, stderr=_notFound("services", "flow-server"))
            if _isJobStatusRead(command, "flow-db-migrate"):
                _exit(command, stderr=_notFound("jobs.batch", "flow-db-migrate"))
            raise AssertionError(f"unexpected kubectl call {command}")

        kubectl = _RecordingKubectl(respond)
        executor = DeploymentPlanExecutor(
            namespace="lumeflow-demo",
            command_runner=kubectl.run,
            output_runner=kubectl.output,
        )

        status = executor.observeWave(plan=plan, wave=plan.steps)

        self.assertEqual(status.state, "ROLLING")
        self.assertEqual(status.failed, ())
        self.assertEqual(
            status.rolling,
            (
                # The step's last pending rule's stderr.
                ("flow-server", 'Error from server (NotFound): services "flow-server" not found'),
                (
                    "flow-db-migrate",
                    'Error from server (NotFound): jobs.batch "flow-db-migrate" not found',
                ),
            ),
        )

    def test_observeWaveRaisesOnAuthOrConnectivityErrors(self) -> None:
        plan = self._observeWavePlan()
        failures = {
            "unauthorized": _UNAUTHORIZED,
            "forbidden": (
                'Error from server (Forbidden): jobs.batch "flow-db-migrate" is forbidden: '
                'User "deployer" cannot get resource "jobs"\n'
            ),
            "connection refused": (
                "The connection to the server 10.0.0.1:443 was refused - "
                "did you specify the right host or port?\n"
            ),
            "missing context": 'error: context "gke_missing" does not exist\n',
            # A client-side "not found" is not the server's NotFound.
            "missing exec plugin": (
                "Unable to connect to the server: getting credentials: exec: executable "
                "gke-gcloud-auth-plugin not found\n"
            ),
        }
        for label, stderr in failures.items():
            with self.subTest(label):

                def respond(command: list[str], stderr: str = stderr) -> str:
                    if command[-3:] == ["status", "deployment/flow-server", "--timeout=1s"]:
                        return ""
                    if command[-2:] == ["get", "service/flow-server"]:
                        return ""
                    if _isJobStatusRead(command, "flow-db-migrate"):
                        _exit(command, stderr=stderr)
                    raise AssertionError(f"unexpected kubectl call {command}")

                kubectl = _RecordingKubectl(respond)
                executor = DeploymentPlanExecutor(
                    namespace="lumeflow-demo",
                    command_runner=kubectl.run,
                    output_runner=kubectl.output,
                )
                with self.assertRaises(subprocess.CalledProcessError) as caught:
                    executor.observeWave(plan=plan, wave=plan.steps)
                self.assertEqual(caught.exception.stderr, stderr)

    def test_executePlanTimeoutCarriesTheLastKubectlError(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            manifest = root / "manifests" / "components" / "server.yaml"
            manifest.parent.mkdir(parents=True, exist_ok=True)
            manifest.write_text(
                "apiVersion: v1\nkind: Service\nmetadata:\n  name: server\n",
                encoding="utf-8",
            )
            cases = {
                "deployment_rollout": ("Deployment", subprocess.CalledProcessError, _ROLLOUT_TIMED_OUT),
                "service_available": ("Service", TimeoutError, _notFound("services", "server")),
            }
            for wait_type, (resource_kind, error_type, stderr) in cases.items():
                with self.subTest(wait_type):
                    plan = DeploymentPlan(
                        provider_id="local",
                        steps=(
                            PlanStep(
                                step_index=1,
                                component_id="server",
                                dependencies=(),
                                manifest_path="manifests/components/server.yaml",
                                wait_rules=(
                                    PlanWaitRule(
                                        wait_type=wait_type,
                                        resource_kind=resource_kind,
                                        resource_name="server",
                                        timeout_seconds=3,
                                    ),
                                ),
                                stabilization_seconds=0,
                            ),
                        ),
                    )

                    def respond(command: list[str], stderr: str = stderr) -> str:
                        if _verbOf(command) == "apply":
                            return ""
                        _exit(command, stderr=stderr)

                    kubectl = _RecordingKubectl(respond)
                    clock = _FakeClock()
                    executor = DeploymentPlanExecutor(
                        command_runner=kubectl.run,
                        output_runner=kubectl.output,
                        sleep_fn=clock.sleep,
                        clock_fn=clock.clock,
                    )
                    with self.assertRaises(error_type) as caught:
                        executor.executePlan(plan=plan, manifest_root_dir=root)
                    message = (
                        caught.exception.output
                        if isinstance(caught.exception, subprocess.CalledProcessError)
                        else str(caught.exception)
                    )
                    self.assertIn(f"last kubectl error: {stderr.strip()}", message)
                    self.assertEqual(clock.sleeps, [1.0, 1.0, 1.0])

    def test_executePlanTimeoutReportsOnlyTheLatestObservation(self) -> None:
        # Each case scripts the timed-out rule's observations in order; the
        # fourth (at t=3s) is the last before the 3 s timeout fires.
        cases = {
            "not found then running": (
                "job_complete",
                "Job",
                (
                    _notFound("jobs.batch", "server"),
                    ",,",
                    ",,",
                    ",,",
                ),
                "",
            ),
            "running then timed out": (
                "deployment_rollout",
                "Deployment",
                ("", "", "", _ROLLOUT_TIMED_OUT),
                _ROLLOUT_TIMED_OUT.strip(),
            ),
        }
        for label, (wait_type, resource_kind, observations, expected_reason) in cases.items():
            with self.subTest(label), tempfile.TemporaryDirectory() as output_dir:
                root = Path(output_dir)
                manifest = root / "manifests" / "components" / "server.yaml"
                manifest.parent.mkdir(parents=True, exist_ok=True)
                manifest.write_text(
                    f"apiVersion: v1\nkind: {resource_kind}\nmetadata:\n  name: server\n",
                    encoding="utf-8",
                )
                plan = DeploymentPlan(
                    provider_id="local",
                    steps=(
                        PlanStep(
                            step_index=1,
                            component_id="server",
                            dependencies=(),
                            manifest_path="manifests/components/server.yaml",
                            wait_rules=(
                                PlanWaitRule(
                                    wait_type=wait_type,
                                    resource_kind=resource_kind,
                                    resource_name="server",
                                    timeout_seconds=3,
                                ),
                            ),
                            # Long enough that a rolled-out rollout keeps the
                            # wave rolling until it regresses.
                            stabilization_seconds=60,
                        ),
                    ),
                )
                remaining = list(observations)

                def respond(command: list[str], remaining: list[str] = remaining) -> str:
                    if _isLiveJobRead(command, "server"):
                        _exit(command, stderr=_notFound("jobs.batch", "server"))
                    if _verbOf(command) in ("apply", "delete"):
                        return ""
                    if _isJobStatusRead(command, "server") or command[-3:] == [
                        "status",
                        "deployment/server",
                        "--timeout=1s",
                    ]:
                        observation = remaining.pop(0)
                        if observation.startswith(("Error", "error")):
                            _exit(command, stderr=observation)
                        return observation
                    raise AssertionError(f"unexpected kubectl call {command}")

                kubectl = _RecordingKubectl(respond)
                clock = _FakeClock()
                executor = DeploymentPlanExecutor(
                    command_runner=kubectl.run,
                    output_runner=kubectl.output,
                    sleep_fn=clock.sleep,
                    clock_fn=clock.clock,
                )
                with self.assertRaises(subprocess.CalledProcessError) as caught:
                    executor.executePlan(plan=plan, manifest_root_dir=root)
                self.assertEqual(remaining, [])
                self.assertEqual(clock.sleeps, [1.0, 1.0, 1.0])
                self.assertEqual(caught.exception.stderr, expected_reason)
                if expected_reason:
                    self.assertIn(f"last kubectl error: {expected_reason}", caught.exception.output)
                else:
                    self.assertNotIn("last kubectl error", caught.exception.output)
                    self.assertNotIn("NotFound", caught.exception.output)

    def test_observeJobStatusAcceptsTwoOrThreeFields(self) -> None:
        # The printer prints three fields; an older two-field reading still parses.
        for output in ("1,", "1,,"):
            with self.subTest(output):
                self.assertEqual(
                    _observeJobStatus(resource_name="migrate", output=output).state, "DONE"
                )

    def test_executePlanRaisesNamingTheFailedComponent(self) -> None:
        def respond(command: list[str]) -> str:
            if _isLiveJobRead(command, "migrate"):
                _exit(command, stderr=_notFound("jobs.batch", "migrate"))
            if _isJobStatusRead(command, "migrate"):
                return ",True,BackoffLimitExceeded"
            return ""

        kubectl = _RecordingKubectl(respond)
        clock = _FakeClock()
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            executor = DeploymentPlanExecutor(
                command_runner=kubectl.run,
                output_runner=kubectl.output,
                sleep_fn=clock.sleep,
                clock_fn=clock.clock,
            )
            with self.assertRaisesRegex(RuntimeError, "migrate: job/migrate failed: BackoffLimitExceeded"):
                executor.executePlan(plan=_migratePlan(root=root), manifest_root_dir=root)

    def test_executorPassesKubeconfigToEveryCall(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            root = Path(output_dir)
            migrate_plan = _migratePlan(root=root)
            (root / "manifests" / "components" / "server.yaml").write_text(
                "apiVersion: v1\nkind: Service\nmetadata:\n  name: server\n",
                encoding="utf-8",
            )
            plan = DeploymentPlan(
                provider_id="gke",
                steps=migrate_plan.steps
                + (
                    PlanStep(
                        step_index=2,
                        component_id="server",
                        dependencies=("migrate",),
                        manifest_path="manifests/components/server.yaml",
                        wait_rules=(
                            PlanWaitRule(
                                wait_type="deployment_rollout",
                                resource_kind="Deployment",
                                resource_name="server",
                                timeout_seconds=60,
                            ),
                            PlanWaitRule(
                                wait_type="service_available",
                                resource_kind="Service",
                                resource_name="server",
                                timeout_seconds=60,
                            ),
                        ),
                        stabilization_seconds=0,
                    ),
                ),
            )

            def respond(command: list[str]) -> str:
                if _isLiveJobRead(command, "migrate"):
                    # Succeeded, of another image: every Job call is made.
                    return "registry.example/migrate@sha256:0000|1"
                if _isRenderedImagesRead(command):
                    return _MIGRATE_JOB_RENDERED
                if _isJobStatusRead(command, "migrate"):
                    return "1,,"
                return ""

            for kubeconfig in ("/tmp/x", None):
                kubectl = _RecordingKubectl(respond)
                DeploymentPlanExecutor(
                    context="gke_project_zone_cluster",
                    namespace="lumeflow-gke",
                    access_token="token-123",
                    command_runner=kubectl.run,
                    output_runner=kubectl.output,
                    sleep_fn=lambda seconds: None,
                    kubeconfig=kubeconfig,
                ).executePlan(plan=plan, manifest_root_dir=root)

                self.assertEqual(
                    kubectl.verbs(),
                    ["get", "create", "delete", "apply", "get", "apply", "rollout", "get"],
                )
                for command in kubectl.commands:
                    if kubeconfig is None:
                        self.assertFalse(
                            any(argument.startswith("--kubeconfig") for argument in command),
                            command,
                        )
                    else:
                        self.assertEqual(command[1], "--kubeconfig=/tmp/x", command)
                        self.assertEqual(
                            [argument for argument in command if argument.startswith("--kubeconfig")],
                            ["--kubeconfig=/tmp/x"],
                        )


# What the API server says when it could not call an admission webhook (here:
# the CloudNativePG webhook Service has no ready endpoint yet), when a webhook
# was called and rejected the object, and when the credential is refused.
_WEBHOOK_UNREACHABLE = (
    'Error from server (InternalError): error when creating "x.yaml": Internal error occurred: '
    'failed calling webhook "vcluster.cnpg.io": failed to call webhook: Post '
    '"https://cnpg-webhook-service.cnpg-system.svc:443/validate-postgresql-cnpg-io-v1-cluster?timeout=10s": '
    "dial tcp 10.0.0.1:443: connect: connection refused"
)
_WEBHOOK_DENIED = (
    'Error from server (Forbidden): error when creating "x.yaml": admission webhook '
    '"vcluster.cnpg.io" denied the request: spec.instances: Invalid value'
)
_NOT_LOGGED_IN = "error: You must be logged in to the server (Unauthorized)"
_DEPRECATION_WARNING = "Warning: policy/v1beta1 PodSecurityPolicy is deprecated"


class DeploymentPlanWebhookRetryTests(unittest.TestCase):
    """An apply refused with an admission webhook that could not be called is
    retried until `webhook_wait_seconds` has passed since the first such
    refusal; every other apply failure is raised at once."""

    _PLAN_STEP = PlanStep(
        step_index=1,
        component_id="flow-db",
        dependencies=(),
        manifest_path="flow-db.yaml",
        wait_rules=(),
        stabilization_seconds=0,
    )

    def _applyFlowDb(self, executor: DeploymentPlanExecutor) -> None:
        plan = DeploymentPlan(provider_id="gke", steps=(self._PLAN_STEP,))
        with tempfile.TemporaryDirectory() as manifest_root:
            (Path(manifest_root) / "flow-db.yaml").write_text(
                "apiVersion: postgresql.cnpg.io/v1\nkind: Cluster\nmetadata:\n  name: flow-db\n",
                encoding="utf-8",
            )
            executor.applyWave(plan=plan, wave=(self._PLAN_STEP,), manifest_root_dir=Path(manifest_root))

    def _failingApplies(self, *, stderr: str, failures: int | None) -> _RecordingKubectl:
        """A kubectl whose first `failures` applies (every apply when None)
        exit 1 with `stderr`."""
        applies = [0]

        def _respond(command: list[str]) -> str:
            if _verbOf(command) == "apply":
                applies[0] += 1
                if failures is None or applies[0] <= failures:
                    _exit(command, stderr=stderr)
            return ""

        return _RecordingKubectl(respond=_respond)

    def _executor(self, kubectl: _RecordingKubectl, clock: _FakeClock, **kwargs) -> DeploymentPlanExecutor:
        return DeploymentPlanExecutor(
            namespace="lumeflow",
            command_runner=kubectl.run,
            output_runner=kubectl.output,
            sleep_fn=clock.sleep,
            clock_fn=clock.clock,
            **kwargs,
        )

    def test_applyRetriesWhileAWebhookIsUnreachable(self) -> None:
        kubectl = self._failingApplies(stderr=_WEBHOOK_UNREACHABLE, failures=2)
        clock = _FakeClock()

        self._applyFlowDb(self._executor(kubectl, clock))

        self.assertEqual(kubectl.verbs(), ["apply", "apply", "apply"])
        self.assertEqual(clock.sleeps, [2.0, 2.0])

    def test_applyRaisesWhenTheWebhookStaysUnreachablePastTheWait(self) -> None:
        kubectl = self._failingApplies(stderr=_WEBHOOK_UNREACHABLE, failures=None)
        clock = _FakeClock()

        with self.assertRaises(subprocess.CalledProcessError) as raised:
            self._applyFlowDb(self._executor(kubectl, clock, webhook_wait_seconds=10))

        self.assertEqual(raised.exception.stderr, _WEBHOOK_UNREACHABLE)
        self.assertGreaterEqual(len(kubectl.verbs()), 2)
        self.assertEqual(set(kubectl.verbs()), {"apply"})
        self.assertTrue(all(seconds == 2.0 for seconds in clock.sleeps), clock.sleeps)
        self.assertGreaterEqual(clock.now, 10.0)
        self.assertEqual(len(kubectl.verbs()), len(clock.sleeps) + 1)

    def test_applyDoesNotRetryAWebhookThatDeniedTheRequest(self) -> None:
        kubectl = self._failingApplies(stderr=_WEBHOOK_DENIED, failures=None)
        clock = _FakeClock()

        with self.assertRaises(subprocess.CalledProcessError) as raised:
            self._applyFlowDb(self._executor(kubectl, clock))

        self.assertEqual(raised.exception.stderr, _WEBHOOK_DENIED)
        self.assertEqual(kubectl.verbs(), ["apply"])
        self.assertEqual(clock.sleeps, [])

    def test_applyDoesNotRetryOtherFailures(self) -> None:
        kubectl = self._failingApplies(stderr=_NOT_LOGGED_IN, failures=None)
        clock = _FakeClock()

        with self.assertRaises(subprocess.CalledProcessError) as raised:
            self._applyFlowDb(self._executor(kubectl, clock))

        self.assertEqual(raised.exception.stderr, _NOT_LOGGED_IN)
        self.assertEqual(kubectl.verbs(), ["apply"])
        self.assertEqual(clock.sleeps, [])

    def test_defaultRunnerCarriesKubectlStderr(self) -> None:
        """The executor's own runner, as lumectl's `executePlan` uses it, over
        an executable standing in for kubectl: the first apply prints the
        webhook refusal on stderr and exits 1, the second exits 0. The marker
        reaches the retry only if the runner captured stderr."""
        with tempfile.TemporaryDirectory() as tool_dir:
            counter = Path(tool_dir) / "applies"
            stderr_file = Path(tool_dir) / "stderr.txt"
            stderr_file.write_text(_WEBHOOK_UNREACHABLE, encoding="utf-8")
            fake_kubectl = Path(tool_dir) / "kubectl"
            fake_kubectl.write_text(
                "#!/bin/sh\n"
                # printf, not echo: the argv starts with `-n`, which sh's echo
                # takes as its own flag.
                f'printf "%s\\n" "$*" >> "{counter}"\n'
                f'if [ "$(wc -l < "{counter}")" -le 1 ]; then\n'
                f'  cat "{stderr_file}" >&2\n'
                "  exit 1\n"
                "fi\n"
                "exit 0\n",
                encoding="utf-8",
            )
            fake_kubectl.chmod(0o755)
            clock = _FakeClock()
            executor = DeploymentPlanExecutor(
                kubectl_bin=str(fake_kubectl),
                namespace="lumeflow",
                sleep_fn=clock.sleep,
                clock_fn=clock.clock,
            )

            self._applyFlowDb(executor)

            invocations = counter.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(invocations), 2, invocations)
        self.assertTrue(all("apply" in line.split() for line in invocations), invocations)
        self.assertEqual(clock.sleeps, [2.0])

    def test_defaultRunnerWritesKubectlStderrThroughOnSuccess(self) -> None:
        """The executor's own runner over an executable standing in for kubectl
        that exits 0 and prints a deprecation warning on stderr: the apply
        succeeds, and the warning still reaches the user's stderr although the
        runner captured it."""
        with tempfile.TemporaryDirectory() as tool_dir:
            fake_kubectl = Path(tool_dir) / "kubectl"
            fake_kubectl.write_text(
                "#!/bin/sh\n"
                f'printf "%s\\n" "{_DEPRECATION_WARNING}" >&2\n'
                "exit 0\n",
                encoding="utf-8",
            )
            fake_kubectl.chmod(0o755)
            clock = _FakeClock()
            executor = DeploymentPlanExecutor(
                kubectl_bin=str(fake_kubectl),
                namespace="lumeflow",
                sleep_fn=clock.sleep,
                clock_fn=clock.clock,
            )
            captured = io.StringIO()

            with contextlib.redirect_stderr(captured):
                self._applyFlowDb(executor)

        self.assertIn(_DEPRECATION_WARNING, captured.getvalue())
        self.assertEqual(clock.sleeps, [])

    def test_webhookWaitSecondsMustBePositive(self) -> None:
        with self.assertRaises(ValueError):
            DeploymentPlanExecutor(webhook_wait_seconds=0)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
