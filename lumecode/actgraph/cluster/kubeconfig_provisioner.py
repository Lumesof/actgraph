"""The kubeconfig provisioner: read a cluster ActGraph did not create.

`lumectl clusters ... --provider=kubeconfig` deploys onto a cluster that already
exists, reached through a kubectl context. Nothing here creates a cluster, so
`provision` is the preflight: it reads the cluster, runs the decision table in
`kubeconfig_preflight`, prints what degraded or warned, and raises when a check
refuses.

Every command this module issues is read-only, with these exceptions:

- `create namespace <ns>-operators`, so the egress probe has somewhere to run.
- The egress probe Pod in that namespace: `delete`, `apply`, `wait`, `delete`.
- `delete namespace` for the two ActGraph namespaces, in `teardown`.

Nodes, the CNI, RuntimeClasses, StorageClasses and CRDs are never written. The
cluster's administrator labels the control node and labels and taints the
operator nodes (cluster shapes design section 8); the preflight prints the
commands when they are missing.

The command runner is the same shape as `LocalProvisioner`: four small methods
that a test overrides to answer by exact command string.
"""

from __future__ import annotations

import json
import subprocess

from lumecode.actgraph.cluster import kubernetes_executor_provisioning as kubernetesExecutor
from lumecode.actgraph.cluster.cluster_shape import DEFAULT_SHAPE_NAME
from lumecode.actgraph.cluster import namespace_posture as namespacePosture
from lumecode.actgraph.cluster.kubeconfig_preflight import (
    CLUSTER_DNS_POD_SELECTOR,
    KNOWN_NETWORK_POLICY_AGENTS,
    KUBECONFIG_RBAC_CHECKS,
    KubeconfigClusterFacts,
    KubeconfigNodeFacts,
    KubeconfigPreflightOptions,
    KubeconfigPreflightOutcome,
    KubeconfigRbacDenial,
    KubeconfigStorageClassFacts,
    PROVIDER_ID,
    buildKubeconfigNodeFacts,
    buildKubeconfigRejectionMessage,
    buildRbacDenial,
    describeKubeconfigPreflightChanges,
    describeRbacCheck,
    evaluateKubeconfigPreflight,
    formatKubeconfigPreflightSummary,
)
from lumecode.actgraph.cluster.models import (
    ClusterRuntimeContext,
    ProvisionRequest,
    ProvisionResult,
)
from lumecode.actgraph.cluster.image_pinning import (
    ImageDigestResolver,
    LookupOutcome,
    missingReleaseTagMessage,
    resolveImageDigest,
    unreachableWarning,
)
from lumecode.actgraph.cluster.materialize_cluster_manifests import IMAGE_SOURCE_RELEASE
from lumecode.actgraph.cluster.oci_registry import (
    joinRegistryImage,
    resolveClusterOciRegistryBase,
)
from lumecode.actgraph.cluster.provisioner import ClusterProvisioner
from lumecode.actgraph.cluster.release_images import mirroredImageByKey


#: The control namespace a kubeconfig deploy uses when `--namespace` is absent.
DEFAULT_KUBECONFIG_NAMESPACE = "actgraph"

#: The Flow DB profile used when the request names none (the `test` shape's).
DEFAULT_FLOW_DB_HA_PROFILE = "single"

#: The annotations that mark a StorageClass as the cluster default. The
#: DefaultStorageClass admission plugin honours both, and clusters set up from
#: older addon manifests carry only the beta one.
STORAGE_CLASS_DEFAULT_ANNOTATIONS = (
    "storageclass.kubernetes.io/is-default-class",
    "storageclass.beta.kubernetes.io/is-default-class",
)

#: The label selector that finds the kube-apiserver Pod on a self-managed
#: control plane. A managed control plane runs no such Pod and the read comes
#: back empty, which the decision table treats as an unreadable Service range.
KUBE_APISERVER_POD_SELECTOR = "component=kube-apiserver"

#: The kube-apiserver flag that names the Service range. It is written either
#: as `--flag=value` or as two tokens, so both forms are read.
SERVICE_CIDR_FLAG = "--service-cluster-ip-range"

#: The namespaces a NetworkPolicy agent runs in. Calico installed by hand runs
#: in kube-system; installed through the Tigera operator it runs in
#: calico-system.
NETWORK_POLICY_AGENT_NAMESPACES = ("kube-system", "calico-system")

#: The egress probe. One Pod that opens TCP 443 to a public address and exits.
#: `busybox` is small and has `nc`.
EGRESS_PROBE_POD_NAME = "lumeflow-egress-probe"
#: The tag-mode probe image, pulled from Docker Hub, so each pull counts
#: against its rate limit. Release mode pulls the SDK registry mirror instead
#: (RELEASE_DESIGN.md §6).
EGRESS_PROBE_IMAGE = mirroredImageByKey("egress_probe").source_ref
_EGRESS_PROBE_KEY = "egress_probe"
EGRESS_PROBE_TARGET_HOST = "1.1.1.1"
EGRESS_PROBE_TARGET_PORT = "443"
EGRESS_PROBE_CONNECT_TIMEOUT_SECONDS = "5"
EGRESS_PROBE_WAIT_TIMEOUT = "60s"

#: The Pod phase a probe that reached the Internet ends in.
_POD_PHASE_SUCCEEDED = "Succeeded"

#: Container `waiting` reasons that mean the probe container never started, so
#: the run says nothing about egress. `ImagePullBackOff` is the Docker Hub
#: rate-limit case, and it can itself be a symptom of blocked egress; either
#: way it needs its own name rather than "the probe could not open TCP 443".
EGRESS_PROBE_BLOCKED_WAITING_REASONS = (
    "ImagePullBackOff",
    "ErrImagePull",
    "InvalidImageName",
    "CreateContainerConfigError",
    "CreateContainerError",
)

#: The Pod condition that says the scheduler could not place the Pod.
_POD_CONDITION_SCHEDULED = "PodScheduled"

#: Config keys `lumectl` puts the provider's own flags under.
CONFIG_KEY_STORAGE_CLASS = "kubeconfig.storage_class"
CONFIG_KEY_POD_CIDR = "kubeconfig.pod_cidr"
CONFIG_KEY_SERVICE_CIDR = "kubeconfig.service_cidr"
CONFIG_KEY_EPHEMERAL_SUBSTRATE = "kubeconfig.ephemeral_substrate"
CONFIG_KEY_ALLOW_NO_EGRESS = "kubeconfig.allow_no_egress"
CONFIG_KEY_FLOW_DB_HA_PROFILE = "flow_db_ha_profile"

#: The strings a `"true"`/`"false"` config value counts as true.
_TRUE_TEXTS = ("true", "1", "yes")

def _shapeName(request: ProvisionRequest) -> str:
    """The shape the printed create names: the request's, else the default `test`."""
    return request.shape.metadata.name if request.shape is not None else DEFAULT_SHAPE_NAME


class KubeconfigProvisioner(ClusterProvisioner):
    """Deploys onto a cluster reached through a kubectl context.

    Holds the last preflight outcome so `resolveRuntimeContext` can carry the
    resolved StorageClass and the ephemeral-substrate decision into the
    renderer. Before a preflight has run, both come from the flags instead.
    """

    def __init__(
        self, *, image_digest_resolver: ImageDigestResolver = resolveImageDigest
    ) -> None:
        self._imageDigestResolver = image_digest_resolver
        self._preflightOutcome: KubeconfigPreflightOutcome | None = None
        # What this run changed on the cluster. The refusal and the pass line
        # both report these, so neither names a namespace or a Pod that this
        # run did not create.
        self._namespaceCreated = False
        self._probeRan = False

    def providerId(self) -> str:
        return PROVIDER_ID

    # --- lifecycle -------------------------------------------------------

    def provision(self, *, request: ProvisionRequest) -> ProvisionResult:
        """Run the preflight. Creates no cluster, writes no node, returns `created=False`."""
        self.preflightKubernetesExecutorOptIn(request=request)
        outcome = self._preflightOutcome
        context = self.resolveRuntimeContext(request=request)
        return ProvisionResult(
            runtime_context=context,
            created=False,
            message=(
                formatKubeconfigPreflightSummary(outcome) if outcome is not None else ""
            ),
        )

    def teardown(self, *, request: ProvisionRequest) -> None:
        """Delete the two ActGraph namespaces. Nothing else.

        ActGraph did not create this cluster, so tearing it down means removing
        what ActGraph put on it. The nodes, the CNI and the StorageClasses stay.

        A namespace that is already gone is success (`--ignore-not-found`).
        Both deletes are attempted; any that exits non-zero (the cluster
        unreachable, the credential expired, the context gone) is raised, so
        a caller never takes a namespace that is still there for removed.

        Raises:
            RuntimeError: a `kubectl delete namespace` exited non-zero; the
                message names each failed command.
        """
        namespace = self._namespace(request=request)
        failures: list[str] = []
        for target in (namespace, kubernetesExecutor.buildOperatorNamespace(namespace)):
            print(f"==> Deleting namespace {target}...")
            command = self._kubectlCommand(
                request=request,
                args=["delete", "namespace", target, "--ignore-not-found"],
            )
            completed = self._runCommand(command=command, check=False)
            if completed.returncode != 0:
                failures.append(f"{' '.join(command)} exited {completed.returncode}")
        if failures:
            raise RuntimeError(
                f"could not delete the ActGraph namespaces: {'; '.join(failures)}"
            )

    def resolveRuntimeContext(self, *, request: ProvisionRequest) -> ClusterRuntimeContext:
        """The runtime context a deploy renders from.

        The StorageClass and the ephemeral-substrate decision come from the
        preflight when one has run, because the preflight is what resolved the
        cluster's default class. Otherwise they come from the flags.
        """
        kube_context = self._kubeContext(request=request)
        public_host = self._publicHost(request=request)
        outcome = self._preflightOutcome
        if outcome is not None:
            storage_class = outcome.stateful_storage_class
            ephemeral_substrate = outcome.ephemeral_substrate
        else:
            storage_class = self._configText(request=request, key=CONFIG_KEY_STORAGE_CLASS)
            ephemeral_substrate = self._configFlag(
                request=request, key=CONFIG_KEY_EPHEMERAL_SUBSTRATE
            )
        return ClusterRuntimeContext(
            provider_id=self.providerId(),
            # TLS is off on this provider. The only certificate issuer ActGraph
            # can reach is a Lumesof-hosted one, and a bring-your-own cluster
            # must not have to call it.
            require_tls=False,
            kube_context=kube_context,
            namespace=self._namespace(request=request),
            public_host=public_host,
            executor_type=self._executorType(request=request),
            # No second subnet range to name: the operator Pods use the
            # cluster's own Pod CIDR.
            executor_operator_pod_range_name="",
            oci_registry_type=request.oci_registry_type or "none",
            cluster_id="",
            cluster_name=request.cluster_name,
            stateful_storage_class=storage_class,
            ephemeral_substrate=ephemeral_substrate,
        )

    def renderLaunchCommand(
        self,
        *,
        request: ProvisionRequest,
        context: ClusterRuntimeContext,
    ) -> str:
        """The summary and the `clusters create` command `print-launch-command` prints."""
        executor_type = (
            str(context.executor_type).strip() or kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES
        )
        deploy_lines = [
            "  lumectl clusters create \\",
            f"    --provider={PROVIDER_ID} \\",
            f"    --context={context.kube_context} \\",
            f"    --namespace={context.namespace} \\",
            f"    --public-host={context.public_host} \\",
            f"    --oci-registry-type={context.oci_registry_type} \\",
            f"    --shape={_shapeName(request)} \\",
        ]
        if context.stateful_storage_class:
            deploy_lines.append(f"    --storage-class={context.stateful_storage_class} \\")
        if context.ephemeral_substrate:
            deploy_lines.append("    --ephemeral-substrate \\")
        deploy_lines.append("    --release=stable")
        return (
            "==> Kubeconfig cluster preflight passed. Nothing was created.\n\n"
            f"Kubectl context: {context.kube_context}\n"
            f"Namespace: {context.namespace}\n"
            f"Public host: {context.public_host}\n"
            f"Executor type: {executor_type}\n"
            f"Stateful StorageClass: {context.stateful_storage_class or '<none>'}\n"
            f"Ephemeral substrate: {'yes' if context.ephemeral_substrate else 'no'}\n\n"
            "Create with:\n" + "\n".join(deploy_lines) + "\n\n"
            # Named as the create above records it: by its context, since that
            # command gives it no name argument. The namespaces come from the
            # record.
            "When you are done, remove ActGraph from the cluster with:\n"
            "  bazel run //lumecode/actgraph/lumectl:lumectl -- \\\n"
            f"    clusters delete {context.kube_context} \\\n"
            f"    --provider={PROVIDER_ID}\n"
        )

    def prepareLaunchCommand(self, *, request: ProvisionRequest) -> str:
        """Render the launch guidance without touching the cluster."""
        return self.renderLaunchCommand(
            request=request,
            context=self.resolveRuntimeContext(request=request),
        )

    # --- preflight -------------------------------------------------------

    def preflightKubernetesExecutorOptIn(
        self,
        *,
        request: ProvisionRequest,
        resolved_region: str = "",
    ) -> None:
        """Read the cluster, decide, print, and refuse when a check fails.

        `resolved_region` is unused: a kubeconfig cluster has no cloud region
        ActGraph resolves. The outcome is kept on the instance so
        `resolveRuntimeContext` can carry the StorageClass and the
        ephemeral-substrate decision into the renderer.
        """
        _ = resolved_region
        options = self._preflightOptions(request=request)
        facts = self.readClusterFacts(request=request)
        outcome = evaluateKubeconfigPreflight(facts, options)
        self._preflightOutcome = outcome
        for degradation in outcome.degradations:
            print(f"==> degraded: {degradation}")
        for warning in outcome.warnings:
            print(f"==> warning: {warning}")
        if not outcome.ok:
            raise RuntimeError(
                buildKubeconfigRejectionMessage(
                    kube_context=options.kube_context,
                    outcome=outcome,
                    namespace_created=self._namespaceCreated,
                    probe_ran=self._probeRan,
                )
            )
        print(f"==> Kubeconfig preflight passed. {self._describeChanges()}")

    def _describeChanges(self) -> str:
        """What this run changed on the cluster, as one sentence."""
        return describeKubeconfigPreflightChanges(
            namespace_created=self._namespaceCreated,
            probe_ran=self._probeRan,
        )

    def readClusterFacts(self, *, request: ProvisionRequest) -> KubeconfigClusterFacts:
        """Read everything the decision table needs, one call per fact group."""
        options = self._preflightOptions(request=request)
        # This read is where the namespace and the probe Pod are written, so the
        # record of both starts empty here.
        self._namespaceCreated = False
        self._probeRan = False
        nodes_json = self._captureKubectl(request=request, args=["get", "nodes", "-o", "json"])
        return KubeconfigClusterFacts(
            server_version=self._readServerVersion(request=request),
            nodes=self._readNodeFacts(nodes_json=nodes_json),
            dns_pod_count=self._readDnsPodCount(request=request),
            missing_rbac=self._readRbacDenials(options=options),
            pod_cidrs=self._readPodCidrs(nodes_json=nodes_json),
            service_cluster_ip=self._readServiceClusterIp(request=request),
            service_cidr_from_apiserver=self._readServiceCidrFromApiserver(request=request),
            storage_classes=self._readStorageClasses(request=request),
            csi_drivers=self._readCsiDrivers(request=request),
            network_agents_found=self._readNetworkPolicyAgents(request=request),
            egress_probe=self._runEgressProbe(request=request, options=options),
        )

    def _readServerVersion(self, *, request: ProvisionRequest) -> str:
        parsed = self._captureJson(request=request, args=["version", "-o", "json"])
        return str((parsed.get("serverVersion", {}) or {}).get("gitVersion", ""))

    @staticmethod
    def _readNodeFacts(*, nodes_json: str) -> tuple[KubeconfigNodeFacts, ...]:
        """Every node, as the decision table's own node facts."""
        return tuple(
            buildKubeconfigNodeFacts(
                name=node.name,
                kubelet_version=node.kubelet_version,
                labels=node.labels,
                taints=node.taints,
                ready=node.ready,
            )
            for node in kubernetesExecutor.parseNodeFacts(nodes_json)
        )

    @staticmethod
    def _readPodCidrs(*, nodes_json: str) -> tuple[str, ...]:
        """The Pod range each node was assigned, without repeats.

        Read from the same `get nodes` output as the node facts, so the two
        cannot describe different reads of the cluster.
        """
        parsed = json.loads(nodes_json) if str(nodes_json).strip() else {}
        cidrs: list[str] = []
        for item in parsed.get("items", []) or []:
            spec = item.get("spec", {}) or {}
            candidates = [spec.get("podCIDR", "")]
            candidates.extend(spec.get("podCIDRs", []) or [])
            for candidate in candidates:
                text = str(candidate or "").strip()
                if text and text not in cidrs:
                    cidrs.append(text)
        return tuple(cidrs)

    def _readDnsPodCount(self, *, request: ProvisionRequest) -> int:
        parsed = self._captureJson(
            request=request,
            args=[
                "-n",
                "kube-system",
                "get",
                "pods",
                "-l",
                CLUSTER_DNS_POD_SELECTOR,
                "-o",
                "json",
            ],
        )
        return len(parsed.get("items", []) or [])

    def _readRbacDenials(
        self,
        *,
        options: KubeconfigPreflightOptions,
    ) -> tuple[KubeconfigRbacDenial, ...]:
        """One `auth can-i` per required permission; the denied ones come back.

        The command comes from `describeRbacCheck`, which is also what a refusal
        prints, so the command a user is told to re-run is the one that was run.

        `kubectl auth can-i` exits 0 and prints `yes` when the check is allowed,
        and exits 1 with `no` when it is denied. Any other answer means the
        check itself did not run -- an unreachable API server, an expired
        credential, a cluster that does not allow SelfSubjectAccessReview -- and
        raises. Reading that as allowed would pass the preflight and fail the
        deploy on the first `create`.
        """
        denials: list[KubeconfigRbacDenial] = []
        for entry in KUBECONFIG_RBAC_CHECKS:
            command = describeRbacCheck(entry, options).split(" ")
            code, output, error_output = self._captureCommandStatus(command=command)
            answer = output.strip().lower()
            if code == 0 and answer.startswith("yes"):
                continue
            if code == 1 and answer.startswith("no"):
                denials.append(buildRbacDenial(entry, options))
                continue
            raise self._commandFailure(command=command, detail=error_output or output)
        return tuple(denials)

    def _readServiceClusterIp(self, *, request: ProvisionRequest) -> str:
        return self._captureKubectl(
            request=request,
            args=["get", "svc", "kubernetes", "-o", "jsonpath={.spec.clusterIP}"],
            check=False,
        ).strip()

    def _readServiceCidrFromApiserver(self, *, request: ProvisionRequest) -> str:
        """The Service range as the kube-apiserver Pod's own flag states it.

        A managed control plane runs no kube-apiserver Pod, so an empty read is
        normal; the decision table falls back to the
        `kubernetes` Service ClusterIP and to `--service-cidr`.
        """
        parsed = self._captureJson(
            request=request,
            args=[
                "-n",
                "kube-system",
                "get",
                "pods",
                "-l",
                KUBE_APISERVER_POD_SELECTOR,
                "-o",
                "json",
            ],
            check=False,
        )
        for item in parsed.get("items", []) or []:
            containers = (item.get("spec", {}) or {}).get("containers", []) or []
            for container in containers:
                tokens = [str(token) for token in (container.get("command", []) or [])]
                tokens.extend(str(token) for token in (container.get("args", []) or []))
                for index, token in enumerate(tokens):
                    if token.startswith(f"{SERVICE_CIDR_FLAG}="):
                        return token.split("=", 1)[1].strip()
                    if token == SERVICE_CIDR_FLAG and index + 1 < len(tokens):
                        return tokens[index + 1].strip()
        return ""

    def _readStorageClasses(
        self, *, request: ProvisionRequest
    ) -> tuple[KubeconfigStorageClassFacts, ...]:
        parsed = self._captureJson(request=request, args=["get", "storageclass", "-o", "json"])
        classes: list[KubeconfigStorageClassFacts] = []
        for item in parsed.get("items", []) or []:
            metadata = item.get("metadata", {}) or {}
            annotations = metadata.get("annotations", {}) or {}
            classes.append(
                KubeconfigStorageClassFacts(
                    name=str(metadata.get("name", "")),
                    is_default=any(
                        str(annotations.get(annotation, "")).strip().lower() == "true"
                        for annotation in STORAGE_CLASS_DEFAULT_ANNOTATIONS
                    ),
                    provisioner=str(item.get("provisioner", "")),
                )
            )
        return tuple(classes)

    def _readCsiDrivers(self, *, request: ProvisionRequest) -> dict[str, str]:
        """Each CSI driver's `fsGroupPolicy`, keyed by driver name.

        A CSIDriver object is named after the provisioner a StorageClass names,
        so the decision table looks the resolved class's provisioner up here.
        """
        parsed = self._captureJson(
            request=request, args=["get", "csidriver", "-o", "json"], check=False
        )
        drivers: dict[str, str] = {}
        for item in parsed.get("items", []) or []:
            name = str((item.get("metadata", {}) or {}).get("name", ""))
            if not name:
                continue
            drivers[name] = str((item.get("spec", {}) or {}).get("fsGroupPolicy", ""))
        return drivers

    def _readNetworkPolicyAgents(self, *, request: ProvisionRequest) -> tuple[str, ...]:
        """Which known NetworkPolicy agents run on the cluster, by workload name.

        Reads every namespace in `NETWORK_POLICY_AGENT_NAMESPACES`, because the
        same agent lives in a different namespace depending on how it was
        installed. This check only warns, so a namespace that does not exist is
        skipped, not reported.
        """
        found: list[str] = []
        for namespace in NETWORK_POLICY_AGENT_NAMESPACES:
            parsed = self._captureJson(
                request=request,
                args=["-n", namespace, "get", "daemonsets,deployments", "-o", "json"],
                check=False,
            )
            for item in parsed.get("items", []) or []:
                name = str((item.get("metadata", {}) or {}).get("name", ""))
                if name in KNOWN_NETWORK_POLICY_AGENTS and name not in found:
                    found.append(name)
        return tuple(sorted(found))

    # --- egress probe ----------------------------------------------------

    def _runEgressProbe(
        self,
        *,
        request: ProvisionRequest,
        options: KubeconfigPreflightOptions,
    ) -> bool | None:
        """Open TCP 443 to a public address from one Pod, then delete the Pod.

        Returns True when the Pod succeeded, False when the Pod ran and did not
        reach `Succeeded`, and None when `--allow-no-egress` skipped the probe.

        A Pod that could not be created at all is neither of those: it means the
        cluster rejected the create, so this raises instead of reporting "no
        egress", whose printed fix is `--allow-no-egress` and would not help.

        The Pod is deleted before it is applied as well as after. `kubectl
        apply` of the same spec onto an existing Pod changes nothing, so a Pod
        left behind by an interrupted run would answer with its old phase.
        """
        if options.allow_no_egress:
            return None
        namespace = options.resolvedOperatorNamespace
        # Resolve the image first, so a release tag the registry does not have
        # raises before the namespace is created.
        probe_image = self._egressProbeImage(request=request)
        self._ensureNamespace(request=request, namespace=namespace)
        print(f"==> Running the egress probe Pod in namespace {namespace}...")
        self._deleteEgressProbePod(request=request, namespace=namespace)
        try:
            apply_command = self._kubectlCommand(
                request=request, args=["-n", namespace, "apply", "-f", "-"]
            )
            code, output, error_output = self._captureCommandStatus(
                command=apply_command,
                input_text=self._egressProbeManifest(image=probe_image),
            )
            if code != 0:
                raise self._commandFailure(
                    command=apply_command, detail=error_output or output
                )
            # The Pod now exists. It is deleted below, and the refusal and the
            # pass line both say so.
            self._probeRan = True
            waited = self._runCommand(
                command=self._kubectlCommand(
                    request=request,
                    args=[
                        "-n",
                        namespace,
                        "wait",
                        f"--for=jsonpath={{.status.phase}}={_POD_PHASE_SUCCEEDED}",
                        f"pod/{EGRESS_PROBE_POD_NAME}",
                        f"--timeout={EGRESS_PROBE_WAIT_TIMEOUT}",
                    ],
                ),
                check=False,
            )
            status = self._readEgressProbeStatus(request=request, namespace=namespace)
            phase = str(status.get("phase", "")).strip()
            if waited.returncode == 0 and phase == _POD_PHASE_SUCCEEDED:
                return True
            blocked = self._egressProbeBlockedReason(status=status)
            if blocked:
                raise RuntimeError(
                    f"the egress probe Pod {EGRESS_PROBE_POD_NAME} in namespace "
                    f"{namespace} never started: {blocked}. This run says nothing "
                    "about whether the cluster has egress. Fix the cause, or re-run "
                    "with --allow-no-egress to skip the probe."
                )
            print(f"==> The egress probe Pod ended in phase {phase or '<unknown>'}.")
            return False
        finally:
            self._deleteEgressProbePod(request=request, namespace=namespace)

    def _readEgressProbeStatus(self, *, request: ProvisionRequest, namespace: str) -> dict:
        """The probe Pod's `.status`, or an empty mapping when it cannot be read."""
        parsed = self._captureJson(
            request=request,
            args=["-n", namespace, "get", "pod", EGRESS_PROBE_POD_NAME, "-o", "json"],
            check=False,
        )
        status = parsed.get("status", {}) or {}
        return status if isinstance(status, dict) else {}

    @staticmethod
    def _egressProbeBlockedReason(*, status: dict) -> str:
        """Why the probe container never started, or "" when it did start.

        A Pod that could not pull its image or could not be scheduled produced
        no egress result at all. Reporting that as "no egress" would print
        `--allow-no-egress` as the fix, which hides the real fault.
        """
        for container in status.get("containerStatuses", []) or []:
            waiting = (container.get("state", {}) or {}).get("waiting", {}) or {}
            reason = str(waiting.get("reason", "")).strip()
            if reason in EGRESS_PROBE_BLOCKED_WAITING_REASONS:
                detail = str(waiting.get("message", "")).strip()
                return f"{reason}: {detail}" if detail else reason
        for condition in status.get("conditions", []) or []:
            if str(condition.get("type", "")) != _POD_CONDITION_SCHEDULED:
                continue
            if str(condition.get("status", "")) == "True":
                continue
            reason = str(condition.get("reason", "")).strip() or "the Pod was not scheduled"
            detail = str(condition.get("message", "")).strip()
            return f"{reason}: {detail}" if detail else reason
        return ""

    def _deleteEgressProbePod(self, *, request: ProvisionRequest, namespace: str) -> None:
        """Remove the probe Pod and wait for it to go. Quiet when it is absent."""
        self._runCommand(
            command=self._kubectlCommand(
                request=request,
                args=[
                    "-n",
                    namespace,
                    "delete",
                    "pod",
                    EGRESS_PROBE_POD_NAME,
                    "--ignore-not-found",
                    "--wait",
                ],
            ),
            check=False,
        )

    def _egressProbeImage(self, *, request: ProvisionRequest) -> str:
        """The probe image: the override, else the SDK mirror in release mode.

        In release mode the mirror's tag is pinned to a digest when
        `pin_images` is set. A tag the registry answers with 404 raises; any
        other failed lookup warns and keeps the tag. Tag mode uses Docker Hub.
        """
        override = dict(request.image_overrides).get(_EGRESS_PROBE_KEY, "")
        if override:
            return override
        if request.image_source != IMAGE_SOURCE_RELEASE:
            return EGRESS_PROBE_IMAGE
        registry_base = resolveClusterOciRegistryBase(build=False)
        repository = mirroredImageByKey(_EGRESS_PROBE_KEY).sdk_repository
        tag_ref = joinRegistryImage(
            registry_base=registry_base, image_path=repository, image_tag=request.release_tag
        )
        if not request.pin_images:
            return tag_ref
        lookup = self._imageDigestResolver(tag_ref)
        if lookup.outcome is LookupOutcome.MISSING:
            raise RuntimeError(
                missingReleaseTagMessage(
                    release_tag=request.release_tag, missing=((_EGRESS_PROBE_KEY, tag_ref),)
                )
            )
        if lookup.outcome is not LookupOutcome.FOUND:
            print(unreachableWarning(ref=tag_ref, key=_EGRESS_PROBE_KEY, reason=lookup.reason))
            return tag_ref
        return f"{registry_base.rstrip('/')}/{repository}@{lookup.digest}"

    @staticmethod
    def _egressProbeManifest(*, image: str) -> str:
        """The probe Pod, as JSON. `kubectl apply` reads JSON as well as YAML."""
        return json.dumps(
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": EGRESS_PROBE_POD_NAME,
                    # The probe carries the operator Pod labels so that, on a
                    # cluster that already has the operator NetworkPolicies, it
                    # is judged by the same egress policy an operator Pod gets.
                    "labels": dict(namespacePosture.OPERATOR_POD_LABELS),
                },
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "probe",
                            "image": image,
                            "command": [
                                "nc",
                                "-z",
                                "-w",
                                EGRESS_PROBE_CONNECT_TIMEOUT_SECONDS,
                                EGRESS_PROBE_TARGET_HOST,
                                EGRESS_PROBE_TARGET_PORT,
                            ],
                        }
                    ],
                },
            }
        )

    def _ensureNamespace(self, *, request: ProvisionRequest, namespace: str) -> None:
        """Create the namespace when it is absent. Reads first, so a repeat is quiet."""
        present = self._runCommand(
            command=self._kubectlCommand(request=request, args=["get", "namespace", namespace]),
            check=False,
            quiet=True,
        )
        if present.returncode == 0:
            return
        print(f"==> Creating namespace {namespace}...")
        self._runCommand(
            command=self._kubectlCommand(request=request, args=["create", "namespace", namespace]),
            check=False,
        )
        self._namespaceCreated = True

    # --- request reading -------------------------------------------------

    def _preflightOptions(self, *, request: ProvisionRequest) -> KubeconfigPreflightOptions:
        """The flags and namespaces the decision table reads.

        Built before any command runs, so a request with no context or no
        public host fails without touching a cluster.
        """
        namespace = self._namespace(request=request)
        return KubeconfigPreflightOptions(
            kube_context=self._kubeContext(request=request),
            public_host=self._publicHost(request=request),
            control_namespace=namespace,
            operator_namespace=kubernetesExecutor.buildOperatorNamespace(namespace),
            storage_class=self._configText(request=request, key=CONFIG_KEY_STORAGE_CLASS),
            pod_cidr=self._configText(request=request, key=CONFIG_KEY_POD_CIDR),
            service_cidr=self._configText(request=request, key=CONFIG_KEY_SERVICE_CIDR),
            ephemeral_substrate=self._configFlag(
                request=request, key=CONFIG_KEY_EPHEMERAL_SUBSTRATE
            ),
            allow_no_egress=self._configFlag(request=request, key=CONFIG_KEY_ALLOW_NO_EGRESS),
            flow_db_ha_profile=(
                self._configText(request=request, key=CONFIG_KEY_FLOW_DB_HA_PROFILE)
                or DEFAULT_FLOW_DB_HA_PROFILE
            ),
        )

    def _kubeContext(self, *, request: ProvisionRequest) -> str:
        """The kubectl context. There is no default: a guess would deploy elsewhere."""
        context = str(request.kube_context).strip()
        if not context:
            raise ValueError(f"--context is required with --provider={PROVIDER_ID}")
        return context

    def _publicHost(self, *, request: ProvisionRequest) -> str:
        """The node address the deploy records as the cluster's host. Clients
        reach the cluster only through its cluster API gateway, by
        port-forward; no Service is exposed on this address."""
        public_host = str(request.public_host).strip()
        if not public_host:
            raise ValueError(f"--public-host is required with --provider={PROVIDER_ID}")
        return public_host

    def _namespace(self, *, request: ProvisionRequest) -> str:
        return str(request.namespace).strip() or DEFAULT_KUBECONFIG_NAMESPACE

    def _executorType(self, *, request: ProvisionRequest) -> str:
        return (
            str(request.executor_type).strip().lower()
            or kubernetesExecutor.EXECUTOR_TYPE_KUBERNETES
        )

    @staticmethod
    def _configText(*, request: ProvisionRequest, key: str) -> str:
        return str(request.config.get(key, "") or "").strip()

    @staticmethod
    def _configFlag(*, request: ProvisionRequest, key: str) -> bool:
        """A `"true"`/`"false"` config value as a bool. A real bool passes through."""
        value = request.config.get(key, False)
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in _TRUE_TEXTS

    # --- command runner --------------------------------------------------

    def _kubectlCommand(self, *, request: ProvisionRequest, args: list[str]) -> list[str]:
        return ["kubectl", "--context", self._kubeContext(request=request), *args]

    def _runCommand(
        self,
        *,
        command: list[str],
        check: bool = True,
        quiet: bool = False,
    ) -> subprocess.CompletedProcess[bytes]:
        """Run one command. `quiet` discards its output."""
        return subprocess.run(
            command,
            check=check,
            stdout=subprocess.DEVNULL if quiet else None,
            stderr=subprocess.DEVNULL if quiet else None,
        )

    def _captureCommand(self, *, command: list[str], check: bool = True) -> str:
        """Run one command and return its stdout."""
        completed = subprocess.run(command, check=check, capture_output=True, text=True)
        return completed.stdout.strip()

    def _captureCommandStatus(
        self, *, command: list[str], input_text: str = ""
    ) -> tuple[int, str, str]:
        """Run one command and return its exit code, stdout and stderr.

        Used where the exit code carries meaning of its own: `kubectl auth can-i`
        answers `yes`/`no` on stdout and 0/1 on exit, and the probe `apply` has
        to tell a rejected create from a Pod that ran and failed.
        """
        completed = subprocess.run(
            command,
            check=False,
            input=input_text if input_text else None,
            capture_output=True,
            text=True,
        )
        return completed.returncode, completed.stdout, completed.stderr

    @staticmethod
    def _commandFailure(*, command: list[str], detail: str) -> RuntimeError:
        """One failed command as an error that names the command and the reason.

        A bare `CalledProcessError` prints a traceback and an exit code. The
        user needs the command to re-run and what the cluster said about it.
        """
        reason = str(detail or "").strip() or "no error output"
        return RuntimeError(f"{' '.join(command)} failed: {reason}")

    def _captureCommandOrFail(self, *, command: list[str], check: bool = True) -> str:
        """Run one command and turn a failure into an error that names it.

        Every read goes through here, so a `get nodes` that the cluster refuses
        reads the same way wherever it was called from.
        """
        try:
            return self._captureCommand(command=command, check=check)
        except subprocess.CalledProcessError as error:
            raise self._commandFailure(command=command, detail=error.stderr) from error

    def _captureKubectl(
        self,
        *,
        request: ProvisionRequest,
        args: list[str],
        check: bool = True,
    ) -> str:
        """One kubectl read. A required read that fails raises a named error."""
        return self._captureCommandOrFail(
            command=self._kubectlCommand(request=request, args=args), check=check
        )

    def _captureJson(
        self,
        *,
        request: ProvisionRequest,
        args: list[str],
        check: bool = True,
    ) -> dict:
        """One kubectl read, parsed as JSON. Unreadable output reads as empty."""
        raw = self._captureKubectl(request=request, args=args, check=check)
        if not raw.strip():
            return {}
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
