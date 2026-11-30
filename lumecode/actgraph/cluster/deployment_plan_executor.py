from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
import subprocess
import sys
import time
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path
from typing import Literal


CommandRunner = Callable[[list[str]], None]
OutputRunner = Callable[[list[str]], str]
SleepFn = Callable[[float], None]
ClockFn = Callable[[], float]
WaveState = Literal["DONE", "ROLLING", "FAILED"]

_JOB_COMPLETE = "job_complete"
# One read of a Job's outcome: its succeeded count, then the status and reason
# of its `Failed` condition -- the Job controller's own terminal signal, so the
# executor never re-derives it from backoffLimit arithmetic.
_JOB_STATUS_JSONPATH = (
    "jsonpath={.status.succeeded}"
    ',{.status.conditions[?(@.type=="Failed")].status}'
    ',{.status.conditions[?(@.type=="Failed")].reason}'
)
# How long one observation lets `kubectl rollout status` wait. An observation
# must not block beyond one short kubectl call per wait rule.
_ROLLOUT_OBSERVE_TIMEOUT = "--timeout=1s"
# One line per object of a manifest. `{"\n"}` is the two-character jsonpath
# escape, not a newline: kubectl rejects a template with a raw newline in it.
_RENDERED_IMAGES_JSONPATH = (
    r'jsonpath={.kind}|{.metadata.name}|{.spec.template.spec.containers[*].image}{"\n"}'
)
# What a failed observation's stderr says when the object is merely not there
# yet, or (for `rollout status`) not rolled out within the 1 s observation.
# Not there yet is the API server's answer, `Error from server (NotFound): ...`;
# a client-side "not found" (a missing exec plugin or binary) is not. A rollout
# not done within the 1 s observation ends `error: timed out waiting for the
# condition` (or a context `deadline exceeded`); the `Waiting for ...` progress
# lines go to stdout. Every other kubectl failure -- Unauthorized, Forbidden, a
# refused connection, a missing context or credential plugin, a rollout that
# `exceeded its progress deadline` -- is raised, not polled until the wait rule
# times out.
_NOT_YET_PRESENT_MARKERS = ("(NotFound)",)
_ROLLOUT_PENDING_MARKERS = ("timed out", "deadline exceeded")
# How much of a failed observation's stderr a ROLLING reason keeps.
_REASON_TAIL_CHARS = 300
# How often `executePlan` re-observes a wave that is still rolling.
_OBSERVE_INTERVAL_SECONDS = 1.0
# The field manager a server-side-applied step's objects are owned by.
# `--force-conflicts` lets a re-apply take back fields an earlier client-side
# apply or a hand edit left under another manager, so the plan stays the owner.
SERVER_SIDE_APPLY_FIELD_MANAGER = "lumesof-deploy"
# The API server's wording when it could not call an admission webhook at all
# (connection refused, no endpoints, TLS/x509, the webhook's own timeout). A
# webhook that was called and rejected the object says `denied the request`
# instead, and that is not retried.
_WEBHOOK_UNAVAILABLE_MARKER = "failed calling webhook"
# How long `_applyStep` waits between applies refused for an unreachable webhook.
_WEBHOOK_RETRY_INTERVAL_SECONDS = 2.0
# How long an apply is retried while an admission webhook stays unreachable.
DEFAULT_WEBHOOK_WAIT_SECONDS = 120.0


@dataclass(frozen=True)
class PlanWaitRule:
    wait_type: str
    resource_kind: str
    resource_name: str
    timeout_seconds: int
    resource_namespace: str = ""


@dataclass(frozen=True)
class PlanStep:
    step_index: int
    component_id: str
    dependencies: tuple[str, ...]
    manifest_path: str
    wait_rules: tuple[PlanWaitRule, ...]
    stabilization_seconds: int
    # Empty means the executor's own namespace. A step that names another one --
    # the operator namespace -- must be applied with that namespace, because
    # kubectl refuses an object whose metadata.namespace disagrees with an
    # explicit --namespace rather than quietly retargeting it.
    namespace: str = ""
    # Apply with `kubectl apply --server-side` under this executor's own field
    # manager, taking over fields another manager holds. For manifests whose
    # objects exceed client-side apply's annotation limit.
    server_side_apply: bool = False


@dataclass(frozen=True)
class DeploymentPlan:
    provider_id: str
    steps: tuple[PlanStep, ...]


@dataclass(frozen=True)
class WaveStatus:
    """What one observation of a wave found.

    `failed` names each failed step as (component id, reason). A step whose
    wait rules are all satisfied counts as done only once its
    `stabilization_seconds` have passed since `observed_done_at` first
    recorded it; the caller passes the returned map back on the next
    observation, so the executor keeps no state between calls. A step that
    regresses to rolling loses its entry, so its stabilization starts again.
    """

    state: WaveState
    failed: tuple[tuple[str, str], ...] = ()
    observed_done_at: Mapping[str, float] = field(default_factory=dict)
    # Each step with a wait rule still pending, as (component id, reason):
    # the last kubectl stderr among its pending rules, empty when kubectl
    # succeeded and the object is simply not ready yet.
    rolling: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class _RuleObservation:
    state: WaveState
    reason: str = ""


class DeploymentPlanExecutor:
    """Applies a deployment plan wave by wave.

    `readyWave`, `applyWave` and `observeWave` are each a pure function of the
    plan and what they read from the cluster, so a caller can stop between any
    two of them and resume in another process. `executePlan` is the blocking
    composition of the three for a caller that holds one process throughout.
    An apply that fails with an admission webhook that could not be called
    (`failed calling webhook`) is retried for up to `webhook_wait_seconds`. A
    multi-object apply whose error also carries another failure is retried for
    the same bounded window before that error is raised.
    """

    def __init__(
        self,
        *,
        kubectl_bin: str = "kubectl",
        context: str = "",
        namespace: str = "",
        access_token: str = "",
        max_parallelism: int = 4,
        command_runner: CommandRunner | None = None,
        output_runner: OutputRunner | None = None,
        sleep_fn: SleepFn = time.sleep,
        clock_fn: ClockFn = time.monotonic,
        kubeconfig: str | None = None,
        webhook_wait_seconds: float = DEFAULT_WEBHOOK_WAIT_SECONDS,
    ) -> None:
        if max_parallelism <= 0:
            raise ValueError("max_parallelism must be > 0")
        if webhook_wait_seconds <= 0:
            raise ValueError("webhook_wait_seconds must be > 0")
        self._kubectl_bin = kubectl_bin
        self._kubeconfig = (kubeconfig or "").strip()
        self._context = context.strip()
        self._namespace = namespace.strip()
        self._access_token = access_token.strip()
        self._maxParallelism = int(max_parallelism)
        self._command_runner = command_runner or self._runCommand
        self._output_runner = output_runner or self._runCommandForOutput
        self._sleepFn = sleep_fn
        self._clockFn = clock_fn
        self._webhookWaitSeconds = float(webhook_wait_seconds)

    def executePlan(self, *, plan: DeploymentPlan, manifest_root_dir: Path) -> None:
        done: frozenset[str] = frozenset()
        while True:
            wave = self.readyWave(plan=plan, done=done)
            if not wave:
                return
            self.applyWave(plan=plan, wave=wave, manifest_root_dir=manifest_root_dir)
            self._awaitWave(plan=plan, wave=wave)
            done = done | frozenset(step.component_id for step in wave)

    def readyWave(self, *, plan: DeploymentPlan, done: frozenset[str]) -> tuple[PlanStep, ...]:
        """The steps to apply next: not done, every dependency done.

        Lowest `step_index` first, at most `max_parallelism` of them. Empty
        when every step is done.
        """
        self._requireKnownDependencies(plan=plan)
        pending_steps = [
            step
            for step in sorted(plan.steps, key=lambda current: current.step_index)
            if step.component_id not in done
        ]
        ready_steps = [
            step
            for step in pending_steps
            if all(dependency_id in done for dependency_id in step.dependencies)
        ]
        if not ready_steps and pending_steps:
            raise ValueError(
                "deployment plan contains unresolved dependencies for components: "
                + ", ".join(step.component_id for step in pending_steps)
            )
        return tuple(ready_steps[: self._maxParallelism])

    def applyWave(
        self,
        *,
        plan: DeploymentPlan,
        wave: tuple[PlanStep, ...],
        manifest_root_dir: Path,
    ) -> None:
        """Apply every step of `wave`, concurrently up to `max_parallelism`.

        Does not wait for anything to become ready; `observeWave` does that.
        An apply that fails with an admission webhook that could not be called
        (`failed calling webhook`) is retried for up to `webhook_wait_seconds`.
        A multi-object apply whose error also carries another failure is
        retried for the same bounded window before that error is raised.
        """
        self._requireWaveInPlan(plan=plan, wave=wave)
        ordered_steps = sorted(wave, key=lambda current: current.step_index)
        if not ordered_steps:
            return
        with ThreadPoolExecutor(max_workers=self._maxParallelism) as executor:
            futures = [
                executor.submit(self._applyWaveStep, step=step, manifest_root_dir=manifest_root_dir)
                for step in ordered_steps
            ]
        for future in futures:
            future.result()

    def observeWave(
        self,
        *,
        plan: DeploymentPlan,
        wave: tuple[PlanStep, ...],
        observed_done_at: Mapping[str, float] | None = None,
    ) -> WaveStatus:
        """Observe `wave` with one non-blocking kubectl call per wait rule.

        `observed_done_at` maps a component id to the clock reading at which
        its wait rules were first all satisfied; pass back the map the
        previous observation returned. `observed_done_at` values come from
        `clock_fn`; a caller that checkpoints the map across processes must
        inject a wall clock (`time.time`).
        """
        status, _pending_rules = self._observeWave(
            plan=plan, wave=wave, observed_done_at=observed_done_at or {}
        )
        return status

    def _observeWave(
        self,
        *,
        plan: DeploymentPlan,
        wave: tuple[PlanStep, ...],
        observed_done_at: Mapping[str, float],
    ) -> tuple[WaveStatus, tuple[tuple[PlanStep, PlanWaitRule], ...]]:
        self._requireWaveInPlan(plan=plan, wave=wave)
        done_at = dict(observed_done_at)
        failed: list[tuple[str, str]] = []
        rolling: list[tuple[str, str]] = []
        pending_rules: list[tuple[PlanStep, PlanWaitRule]] = []
        all_done = True
        for step in sorted(wave, key=lambda current: current.step_index):
            rules_done = True
            rolling_reason: str | None = None
            for wait_rule in step.wait_rules:
                observation = self._observeRule(wait_rule=wait_rule, step=step)
                if observation.state == "FAILED":
                    failed.append((step.component_id, observation.reason))
                    rules_done = False
                elif observation.state == "ROLLING":
                    pending_rules.append((step, wait_rule))
                    rules_done = False
                    if observation.reason or rolling_reason is None:
                        rolling_reason = observation.reason
            if rolling_reason is not None:
                rolling.append((step.component_id, rolling_reason))
            if not rules_done:
                all_done = False
                # A step that was done and regressed stabilizes from scratch.
                done_at.pop(step.component_id, None)
                continue
            now = self._clockFn()
            first_done_at = done_at.setdefault(step.component_id, now)
            if now - first_done_at < float(step.stabilization_seconds):
                all_done = False
        if failed:
            state: WaveState = "FAILED"
        elif all_done:
            state = "DONE"
        else:
            state = "ROLLING"
        return (
            WaveStatus(
                state=state,
                failed=tuple(failed),
                observed_done_at=done_at,
                rolling=tuple(rolling),
            ),
            tuple(pending_rules),
        )

    def _awaitWave(self, *, plan: DeploymentPlan, wave: tuple[PlanStep, ...]) -> None:
        started_at = self._clockFn()
        observed_done_at: Mapping[str, float] = {}
        while True:
            status, pending_rules = self._observeWave(
                plan=plan, wave=wave, observed_done_at=observed_done_at
            )
            if status.state == "DONE":
                return
            if status.state == "FAILED":
                raise RuntimeError(
                    "deployment plan step failed: "
                    + "; ".join(f"{component_id}: {reason}" for component_id, reason in status.failed)
                )
            observed_done_at = status.observed_done_at
            # The latest observation's reason only: a reason an earlier poll
            # saw (say NotFound before the object existed) is not carried.
            current_reasons = dict(status.rolling)
            elapsed = self._clockFn() - started_at
            for step, wait_rule in pending_rules:
                if elapsed >= float(wait_rule.timeout_seconds):
                    self._raiseWaitTimeout(
                        wait_rule=wait_rule,
                        step=step,
                        last_reason=current_reasons.get(step.component_id, ""),
                    )
            self._sleepFn(_OBSERVE_INTERVAL_SECONDS)

    def _raiseWaitTimeout(self, *, wait_rule: PlanWaitRule, step: PlanStep, last_reason: str) -> None:
        resource_name = wait_rule.resource_name.strip()
        timeout = int(wait_rule.timeout_seconds)
        last_error = f"; last kubectl error: {last_reason}" if last_reason else ""
        if wait_rule.wait_type.strip() == "service_available":
            raise TimeoutError(
                f"Timed out waiting for service/{resource_name} to become available "
                f"after {timeout}s{last_error}"
            )
        raise subprocess.CalledProcessError(
            returncode=1,
            cmd=self._observeCommand(wait_rule=wait_rule, step=step),
            output=(
                f"timed out after {timeout}s waiting for {wait_rule.wait_type.strip()} "
                f"of {resource_name} (component {step.component_id}){last_error}"
            ),
            stderr=last_reason,
        )

    def _applyWaveStep(self, *, step: PlanStep, manifest_root_dir: Path) -> None:
        manifest_path = manifest_root_dir / step.manifest_path
        if not manifest_path.exists():
            raise FileNotFoundError(f"Missing component manifest for step {step.component_id}: {manifest_path}")
        for wait_rule in step.wait_rules:
            if wait_rule.wait_type.strip() != _JOB_COMPLETE:
                continue
            if not wait_rule.resource_name.strip():
                continue
            self._prepareJobForApply(step=step, wait_rule=wait_rule, manifest_path=manifest_path)
        self._applyStep(step=step, manifest_root_dir=manifest_root_dir)

    def _prepareJobForApply(self, *, step: PlanStep, wait_rule: PlanWaitRule, manifest_path: Path) -> None:
        """Keep a succeeded Job of the same images; otherwise delete it.

        A Job's pod template is immutable. Applying a manifest over a Job an
        earlier deploy left behind either fails with `field is immutable` (the
        image changed) or is a no-op whose `job_complete` wait then observes the
        previous run's success. So a Job is kept only when it already succeeded
        with exactly the images this step's manifest gives it, every one a
        digest ref -- a retried deploy then skips a migration it already ran.
        A tag ref is never kept, because a tag can move. Any other Job (absent,
        failed or still running, or of different images) is deleted, in the
        foreground so its pods are gone before the replacement starts, and the
        apply that follows runs the new one. Two migration runners against one
        database at once is not a state worth reasoning about.
        """
        resource_name = wait_rule.resource_name.strip()
        namespace = self._ruleNamespace(wait_rule=wait_rule, step=step)
        live_job = self._readLiveJob(resource_name=resource_name, namespace=namespace)
        if live_job is not None:
            live_images, live_succeeded = live_job
            if live_succeeded >= 1:
                rendered_images = self._renderedJobImages(
                    step=step, manifest_path=manifest_path, resource_name=resource_name
                )
                if live_images == rendered_images and all(
                    _isDigestRef(image) for image in live_images | rendered_images
                ):
                    print(f"Keeping succeeded job {resource_name}: its images are unchanged")
                    return
        print(f"Deleting job before re-apply: {resource_name}")
        self._runKubectl(
            args=[
                "delete",
                "job",
                resource_name,
                "--ignore-not-found",
                "--cascade=foreground",
                "--wait=true",
            ],
            namespace=namespace,
        )

    def _readLiveJob(self, *, resource_name: str, namespace: str) -> tuple[frozenset[str], int] | None:
        """The live Job's container images and succeeded count; None if absent."""
        try:
            output = self._runKubectl(
                args=[
                    "get",
                    "job",
                    resource_name,
                    "-o",
                    "jsonpath={.spec.template.spec.containers[*].image}|{.status.succeeded}",
                ],
                namespace=namespace,
                capture=True,
            )
        except subprocess.CalledProcessError:
            return None
        images, _, succeeded = output.strip().rpartition("|")
        return frozenset(images.split()), _parseCount(succeeded)

    def _renderedJobImages(self, *, step: PlanStep, manifest_path: Path, resource_name: str) -> frozenset[str]:
        """The container images the step's manifest gives the named Job.

        Read with `kubectl create --dry-run=client`, which prints each object
        of the manifest as written. `kubectl apply --dry-run=client` would not
        do: for an object that already exists it prints the live object, so the
        comparison would always find the images unchanged.
        """
        if self._isManifestEmpty(manifest_path):
            return frozenset()
        step_namespace = step.namespace.strip()
        output = self._runKubectl(
            args=[
                "create",
                "--dry-run=client",
                "-o",
                _RENDERED_IMAGES_JSONPATH,
                "-f",
                str(manifest_path),
            ],
            namespace=step_namespace or None,
            capture=True,
        )
        images: set[str] = set()
        for line in output.splitlines():
            kind, _, remainder = line.partition("|")
            name, _, line_images = remainder.partition("|")
            if kind.strip() == "Job" and name.strip() == resource_name:
                images.update(line_images.split())
        return frozenset(images)

    def _applyStep(self, *, step: PlanStep, manifest_root_dir: Path) -> None:
        manifest_path = manifest_root_dir / step.manifest_path
        if not manifest_path.exists():
            raise FileNotFoundError(f"Missing component manifest for step {step.component_id}: {manifest_path}")
        if self._isManifestEmpty(manifest_path):
            print(f"Skipping empty manifest for component {step.component_id}: {manifest_path}")
            return
        step_namespace = step.namespace.strip()
        if step_namespace:
            print(
                f"Applying component {step.component_id} from {manifest_path} "
                f"in namespace {step_namespace}"
            )
        else:
            print(f"Applying component {step.component_id} from {manifest_path}")
        apply_args = ["apply"]
        if step.server_side_apply:
            apply_args += [
                "--server-side",
                "--force-conflicts",
                f"--field-manager={SERVER_SIDE_APPLY_FIELD_MANAGER}",
            ]
        # Re-applying is safe: `kubectl apply` is idempotent, and the objects a
        # partial apply already wrote are re-applied with the same content.
        first_failure_at: float | None = None
        while True:
            try:
                self._runKubectl(
                    args=[*apply_args, "-f", str(manifest_path)],
                    namespace=step_namespace or None,
                )
                return
            except subprocess.CalledProcessError as error:
                if _WEBHOOK_UNAVAILABLE_MARKER not in _stderrText(error):
                    raise
                now = self._clockFn()
                if first_failure_at is None:
                    first_failure_at = now
                if now - first_failure_at >= self._webhookWaitSeconds:
                    raise
                print(
                    f"Component {step.component_id}: an admission webhook is not reachable yet; "
                    "retrying the apply"
                )
                self._sleepFn(_WEBHOOK_RETRY_INTERVAL_SECONDS)

    def _isManifestEmpty(self, manifest_path: Path) -> bool:
        return manifest_path.read_text(encoding="utf-8").strip() == ""

    def _ruleNamespace(self, *, wait_rule: PlanWaitRule, step: PlanStep) -> str:
        return wait_rule.resource_namespace.strip() or step.namespace.strip() or self._namespace

    def _observeCommandArgs(self, *, wait_rule: PlanWaitRule) -> list[str]:
        wait_type = wait_rule.wait_type.strip()
        resource_name = wait_rule.resource_name.strip()
        if wait_type == "deployment_rollout":
            return ["rollout", "status", f"deployment/{resource_name}", _ROLLOUT_OBSERVE_TIMEOUT]
        if wait_type == "statefulset_rollout":
            return ["rollout", "status", f"statefulset/{resource_name}", _ROLLOUT_OBSERVE_TIMEOUT]
        if wait_type == _JOB_COMPLETE:
            return [
                "get",
                "job",
                resource_name,
                "-o",
                _JOB_STATUS_JSONPATH,
            ]
        if wait_type == "service_available":
            return ["get", f"service/{resource_name}"]
        raise ValueError(f"Unsupported wait_type: {wait_type}")

    def _observeCommand(self, *, wait_rule: PlanWaitRule, step: PlanStep) -> list[str]:
        return self._kubectlCommand(
            args=self._observeCommandArgs(wait_rule=wait_rule),
            namespace=self._ruleNamespace(wait_rule=wait_rule, step=step),
        )

    def _observeRule(self, *, wait_rule: PlanWaitRule, step: PlanStep) -> _RuleObservation:
        args = self._observeCommandArgs(wait_rule=wait_rule)
        namespace = self._ruleNamespace(wait_rule=wait_rule, step=step)
        try:
            output = self._runKubectl(args=args, namespace=namespace, capture=True)
        except subprocess.CalledProcessError as error:
            stderr = _stderrText(error)
            if not self._isNotReadyYet(wait_rule=wait_rule, stderr=stderr):
                raise
            return _RuleObservation(state="ROLLING", reason=stderr.strip()[-_REASON_TAIL_CHARS:])
        if wait_rule.wait_type.strip() != _JOB_COMPLETE:
            return _RuleObservation(state="DONE")
        return _observeJobStatus(resource_name=wait_rule.resource_name.strip(), output=output)

    def _isNotReadyYet(self, *, wait_rule: PlanWaitRule, stderr: str) -> bool:
        """Whether a failed observation means "not there or not ready yet".

        Anything else is a failure to observe at all, and is raised.
        """
        if any(marker in stderr for marker in _NOT_YET_PRESENT_MARKERS):
            return True
        if wait_rule.wait_type.strip() in ("deployment_rollout", "statefulset_rollout"):
            return any(marker in stderr for marker in _ROLLOUT_PENDING_MARKERS)
        return False

    def _requireKnownDependencies(self, *, plan: DeploymentPlan) -> None:
        component_ids = {step.component_id for step in plan.steps}
        for step in plan.steps:
            for dependency_id in step.dependencies:
                if dependency_id not in component_ids:
                    raise ValueError(
                        f"deployment plan step {step.component_id} depends on unknown component {dependency_id}"
                    )

    def _requireWaveInPlan(self, *, plan: DeploymentPlan, wave: tuple[PlanStep, ...]) -> None:
        plan_steps = set(plan.steps)
        for step in wave:
            if step not in plan_steps:
                raise ValueError(f"wave step {step.component_id} is not a step of the deployment plan")

    def _kubectlCommand(self, *, args: list[str], namespace: str | None = None) -> list[str]:
        command = [self._kubectl_bin]
        if self._kubeconfig:
            command.append(f"--kubeconfig={self._kubeconfig}")
        if self._context:
            command.extend(["--context", self._context])
        if self._access_token:
            command.extend(["--token", self._access_token])
        target_namespace = self._namespace if namespace is None else namespace.strip()
        if target_namespace:
            command.extend(["-n", target_namespace])
        command.extend(args)
        for part in command:
            if "\n" in part:
                raise ValueError(f"kubectl argv carries a newline: {part!r}")
        return command

    def _runKubectl(self, *, args: list[str], namespace: str | None = None, capture: bool = False) -> str:
        command = self._kubectlCommand(args=args, namespace=namespace)
        if capture:
            return self._output_runner(command)
        self._command_runner(command)
        return ""

    def _runCommand(self, command: list[str]) -> None:
        # stderr is captured so a failure carries it (the apply retry reads it),
        # and it is written through on success and on failure alike, so the user
        # still sees every message kubectl printed (a deprecation warning on a
        # successful apply, the error on a failed one).
        try:
            completed = subprocess.run(command, check=True, stderr=subprocess.PIPE, text=True)
        except subprocess.CalledProcessError as error:
            sys.stderr.write(_stderrText(error))
            raise
        if completed.stderr:
            sys.stderr.write(completed.stderr)

    def _runCommandForOutput(self, command: list[str]) -> str:
        return subprocess.run(command, check=True, capture_output=True, text=True).stdout


def _isDigestRef(image: str) -> bool:
    return "@sha256:" in image


def _stderrText(error: subprocess.CalledProcessError) -> str:
    stderr = error.stderr
    if isinstance(stderr, bytes):
        return stderr.decode("utf-8", errors="replace")
    return stderr or ""


def _parseCount(raw: str) -> int:
    cleaned = raw.strip()
    return int(cleaned) if cleaned else 0


def _observeJobStatus(*, resource_name: str, output: str) -> _RuleObservation:
    succeeded, _, remainder = output.strip().partition(",")
    failed_status, _, failed_reason = remainder.partition(",")
    if _parseCount(succeeded) >= 1:
        return _RuleObservation(state="DONE")
    if failed_status.strip() == "True":
        reason = failed_reason.strip() or "Failed"
        return _RuleObservation(state="FAILED", reason=f"job/{resource_name} failed: {reason}")
    return _RuleObservation(state="ROLLING")


def _parsePlanBool(raw: object, *, field_name: str) -> bool:
    # A JSON boolean only: `bool("false")` is True, and a plan that says
    # anything else was not written by `materializer._writeDeploymentPlan`.
    if not isinstance(raw, bool):
        raise ValueError(f"deployment plan {field_name} must be a boolean, got {raw!r}")
    return raw


def loadDeploymentPlan(*, plan_path: Path) -> DeploymentPlan:
    payload = json.loads(plan_path.read_text(encoding="utf-8"))
    provider_id = str(payload.get("provider_id", "")).strip()
    if not provider_id:
        raise ValueError("deployment plan is missing provider_id")

    raw_steps = payload.get("steps", [])
    steps: list[PlanStep] = []
    for raw_step in raw_steps:
        step_index = int(raw_step.get("step_index", 0))
        component_id = str(raw_step.get("component_id", "")).strip()
        if step_index <= 0:
            raise ValueError(f"deployment plan has invalid step_index={step_index} for component={component_id}")
        if not component_id:
            raise ValueError(f"deployment plan has empty component_id for step_index={step_index}")

        dependencies = tuple(
            dependency.strip()
            for dependency in raw_step.get("dependencies", [])
            if str(dependency).strip()
        )
        manifest_path = str(raw_step.get("manifest_path", "")).strip()
        if not manifest_path:
            raise ValueError(f"deployment plan step {component_id} is missing manifest_path")

        wait_rules: list[PlanWaitRule] = []
        for raw_wait_rule in raw_step.get("wait_rules", []):
            wait_rules.append(
                PlanWaitRule(
                    wait_type=str(raw_wait_rule.get("wait_type", "")).strip(),
                    resource_kind=str(raw_wait_rule.get("resource_kind", "")).strip(),
                    resource_name=str(raw_wait_rule.get("resource_name", "")).strip(),
                    timeout_seconds=int(raw_wait_rule.get("timeout_seconds", 0)),
                    resource_namespace=str(raw_wait_rule.get("resource_namespace", "")).strip(),
                )
            )

        steps.append(
            PlanStep(
                step_index=step_index,
                component_id=component_id,
                dependencies=dependencies,
                manifest_path=manifest_path,
                wait_rules=tuple(wait_rules),
                stabilization_seconds=int(raw_step.get("stabilization_seconds", 0)),
                namespace=str(raw_step.get("namespace", "")).strip(),
                server_side_apply=_parsePlanBool(
                    raw_step.get("server_side_apply", False),
                    field_name=f"step {component_id} server_side_apply",
                ),
            )
        )

    return DeploymentPlan(provider_id=provider_id, steps=tuple(steps))
