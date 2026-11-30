from __future__ import annotations

import copy
from typing import Mapping

from lumecode.actgraph.cluster.models import BuildContext
from lumecode.actgraph.cluster.provider import Provider
from lumecode.actgraph.cluster.resource_model import K8sResource, ServiceExposure


# Provider-neutral disk tiers. "balanced" is the cost/perf middle tier,
# "ssd" the low-latency tier; each provider maps them to its own class name.
_DISK_TYPES = {"balanced", "ssd"}

# The Flow DB `durable` profile's class on GKE: a regional Persistent Disk,
# synchronously replicated across two zones of the region
# (CLUSTER_SHAPE_SCHEMA_DESIGN.md section 4.4). GKE ships no regional class, so
# the render carries one.
GKE_REPLICATED_STORAGE_CLASS_NAME = "lumesof-flow-db-regional"


class _BaseProvider(Provider):
    def __init__(
        self,
        *,
        provider_id: str,
        capabilities: set[str],
        external_service_type: str,
        stateful_storage_class: str | None,
    ) -> None:
        if not provider_id.strip():
            raise ValueError("provider_id must be non-empty.")
        if external_service_type not in {"NodePort", "ClusterIP", "LoadBalancer"}:
            raise ValueError(f"Unsupported external_service_type={external_service_type!r}.")
        if stateful_storage_class is not None and not stateful_storage_class.strip():
            raise ValueError("stateful_storage_class must be non-empty when provided.")
        self._provider_id = provider_id
        self._capabilities = set(capabilities)
        self._external_service_type = external_service_type
        self._stateful_storage_class = stateful_storage_class
        self._storage_class_by_disk_type: dict[str, str] = {}

    def providerId(self) -> str:
        return self._provider_id

    def capabilities(self) -> set[str]:
        return set(self._capabilities)

    def defaultServiceExposure(self, service_role: str) -> ServiceExposure:
        cleaned_role = service_role.strip().lower()
        if cleaned_role in {"external", "public", "ingress"}:
            return ServiceExposure(
                service_type=self._external_service_type,
                annotations=self._defaultExternalServiceAnnotations(),
            )
        # No internal load-balancer role: no cluster Service is one
        # (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13), so any other role
        # is in-cluster only.
        return ServiceExposure(service_type="ClusterIP")

    def defaultStorageClass(self, workload_class: str) -> str | None:
        cleaned_workload_class = workload_class.strip().lower()
        if cleaned_workload_class in {"stateful", "database", "vector-store"}:
            return self._stateful_storage_class
        return None

    def storageClassForDiskType(self, disk_type: str) -> str | None:
        cleaned = disk_type.strip().lower()
        if not cleaned:
            return None
        if cleaned not in _DISK_TYPES:
            raise ValueError(
                f"Unsupported disk_type={disk_type!r}; expected one of {sorted(_DISK_TYPES)}."
            )
        return self._storage_class_by_disk_type.get(cleaned)

    def defaultRequireTls(self) -> bool:
        return False

    def applyResourcePolicy(
        self,
        *,
        component_id: str,
        resources: list[K8sResource],
        ctx: BuildContext,
    ) -> list[K8sResource]:
        _ = (component_id, ctx)
        return [self._applyPolicyToResource(resource, ctx=ctx) for resource in resources]

    def _applyPolicyToResource(self, resource: K8sResource, *, ctx: BuildContext) -> K8sResource:
        copied_resource: K8sResource = copy.deepcopy(resource)
        self._applyServicePolicy(copied_resource, ctx=ctx)
        self._applyStatefulSetPolicy(copied_resource)
        self._applyProviderOverlay(copied_resource)
        return copied_resource

    def _applyServicePolicy(self, resource: K8sResource, *, ctx: BuildContext) -> None:
        if resource.get("kind") != "Service":
            return
        metadata = resource.setdefault("metadata", {})
        labels = _mappingValue(metadata.get("labels"))
        service_role = str(labels.get("service-role", "internal"))
        exposure = self.defaultServiceExposure(service_role)

        spec = resource.setdefault("spec", {})
        if "type" not in spec:
            spec["type"] = exposure.service_type

        annotations = dict(_mappingValue(metadata.get("annotations")))
        for annotation_key, annotation_value in exposure.annotations.items():
            annotations.setdefault(annotation_key, annotation_value)
        if annotations:
            metadata["annotations"] = annotations

    def _applyStatefulSetPolicy(self, resource: K8sResource) -> None:
        if resource.get("kind") != "StatefulSet":
            return
        metadata = resource.setdefault("metadata", {})
        labels = _mappingValue(metadata.get("labels"))
        workload_class = str(labels.get("workload-class", "stateful"))
        storage_class = self.defaultStorageClass(workload_class)
        if storage_class is None:
            return
        spec = _mappingValue(resource.setdefault("spec", {}))
        volume_claim_templates = spec.get("volumeClaimTemplates")
        if not isinstance(volume_claim_templates, list):
            return
        for template in volume_claim_templates:
            if not isinstance(template, dict):
                continue
            template_spec = template.setdefault("spec", {})
            template_spec.setdefault("storageClassName", storage_class)

    def _defaultExternalServiceAnnotations(self) -> Mapping[str, str]:
        return {}

    def _applyProviderOverlay(self, resource: K8sResource) -> None:
        raise NotImplementedError("Provider subclasses must implement _applyProviderOverlay.")

    def _externalServiceType(self) -> str:
        return self._external_service_type


class LocalProvider(_BaseProvider):
    def __init__(
        self,
        *,
        external_service_type: str = "NodePort",
        stateful_storage_class: str | None = None,
    ) -> None:
        super().__init__(
            provider_id="local",
            capabilities={"basic", "nodeport", "stateful-storage", "cnpg-operator"},
            external_service_type=external_service_type,
            stateful_storage_class=stateful_storage_class,
        )

    def applyResourcePolicy(
        self,
        *,
        component_id: str,
        resources: list[K8sResource],
        ctx: BuildContext,
    ) -> list[K8sResource]:
        policied = super().applyResourcePolicy(
            component_id=component_id,
            resources=resources,
            ctx=ctx,
        )
        return _stripLocalSubstrateClaimStorage(policied)

    def _applyProviderOverlay(self, resource: K8sResource) -> None:
        _setProviderLabel(resource, provider_label_value="local")
        _stripSubstratePlacementPolicy(resource)


class KubeconfigProvider(_BaseProvider):
    """Render policy for a cluster ActGraph did not create.

    The provider creates nothing, so nothing about the cluster can be assumed:
    the storage class and the ephemeral-substrate choice are handed in by the
    preflight that read the cluster, not baked in here. A cluster reached
    through a kubeconfig context has no cloud integration ActGraph can rely on,
    so the capability set never carries `loadbalancer`, `pd-ssd` or
    `cnpg-operator`: a LoadBalancer Service would stay Pending without a cloud
    controller, `pd-ssd` names a GCP disk type, and CloudNativePG is a managed
    profile (plan decision 5). No Service is exposed outside the cluster, and TLS
    is off because the only issuer wired today is GCP Certificate Authority
    Service, which a self-hosted cluster must not be made to call (decision 7).

    Substrate zone placement is stripped, as on `LocalProvider`: nothing has
    labelled these nodes with `topology.kubernetes.io/zone`, and a strict spread
    constraint over a key no node carries leaves every substrate Pod Pending.
    See `_stripSubstratePlacementPolicy`.
    """

    def __init__(
        self,
        *,
        stateful_storage_class: str | None = None,
        ephemeral_substrate: bool = False,
        external_service_type: str = "NodePort",
    ) -> None:
        capabilities = {"basic", "nodeport"}
        if stateful_storage_class is not None and stateful_storage_class.strip():
            capabilities.add("stateful-storage")
        super().__init__(
            provider_id="kubeconfig",
            capabilities=capabilities,
            external_service_type=external_service_type,
            stateful_storage_class=stateful_storage_class,
        )
        self._ephemeral_substrate = bool(ephemeral_substrate)
        # One class covers both tiers: the preflight resolves a single usable
        # StorageClass, and a cluster ActGraph did not build makes no promise
        # that a second, faster class exists. With no class named at all both
        # tiers fall through to the cluster default.
        if self._stateful_storage_class is not None:
            self._storage_class_by_disk_type = {
                "balanced": self._stateful_storage_class,
                "ssd": self._stateful_storage_class,
            }

    def applyResourcePolicy(
        self,
        *,
        component_id: str,
        resources: list[K8sResource],
        ctx: BuildContext,
    ) -> list[K8sResource]:
        """Base policy, plus the substrate claim strip when asked for.

        `ephemeral_substrate` is set by the preflight when the cluster's only
        usable StorageClass is backed by an in-tree or hostPath provisioner.
        Those volumes never get the kubelet's fsGroup ownership pass -- the same
        failure `_stripLocalSubstrateClaimStorage` documents for minikube -- so
        the substrate's raft directory would be unwritable by the container
        user. The claim goes back to an emptyDir, trading durability across a
        Pod restart for a substrate that starts at all.
        """
        policied = super().applyResourcePolicy(
            component_id=component_id,
            resources=resources,
            ctx=ctx,
        )
        if not self._ephemeral_substrate:
            return policied
        return _stripLocalSubstrateClaimStorage(policied)

    def defaultRequireTls(self) -> bool:
        return False

    def _applyProviderOverlay(self, resource: K8sResource) -> None:
        _setProviderLabel(resource, provider_label_value="kubeconfig")
        _stripSubstratePlacementPolicy(resource)


class GkeProvider(_BaseProvider):
    def __init__(
        self,
        *,
        external_service_type: str = "NodePort",
        # GKE's SSD-backed CSI StorageClass. "pd-ssd" is a disk type, not a
        # StorageClass name -- GKE ships standard, standard-rwo and
        # premium-rwo, so a claim naming pd-ssd stays Pending forever.
        stateful_storage_class: str = "premium-rwo",
    ) -> None:
        super().__init__(
            provider_id="gke",
            capabilities={"basic", "nodeport", "loadbalancer", "stateful-storage", "pd-ssd", "cnpg-operator"},
            external_service_type=external_service_type,
            stateful_storage_class=stateful_storage_class,
        )
        # GKE's built-in classes: standard-rwo is pd-balanced, premium-rwo is
        # pd-ssd. The pd-* names are disk types, not StorageClass names -- a
        # claim naming pd-balanced stays Pending forever.
        self._storage_class_by_disk_type = {
            "balanced": "standard-rwo",
            "ssd": "premium-rwo",
        }

    def _defaultExternalServiceAnnotations(self) -> Mapping[str, str]:
        if self._externalServiceType() == "LoadBalancer":
            return {"cloud.google.com/load-balancer-type": "External"}
        return {}

    def defaultRequireTls(self) -> bool:
        return True

    def replicatedStorageClass(self) -> K8sResource | None:
        """A regional pd-ssd class.

        `WaitForFirstConsumer` lets the scheduler place the pod first; GKE then
        provisions the disk in the pod's zone and a second zone of the region,
        and the volume's node affinity steers a rescheduled pod into either.
        No allowed topology: the render does not know the zones, and the disk
        follows the pod. `Delete`, the lifecycle of the `single` profile's
        premium-rwo claim: the disk goes with its claim, never leaked.
        """
        return {
            "apiVersion": "storage.k8s.io/v1",
            "kind": "StorageClass",
            "metadata": {"name": GKE_REPLICATED_STORAGE_CLASS_NAME},
            "provisioner": "pd.csi.storage.gke.io",
            "parameters": {"type": "pd-ssd", "replication-type": "regional-pd"},
            "volumeBindingMode": "WaitForFirstConsumer",
            "allowVolumeExpansion": True,
            "reclaimPolicy": "Delete",
        }

    def _applyProviderOverlay(self, resource: K8sResource) -> None:
        _setProviderLabel(resource, provider_label_value="gke")


def _setProviderLabel(resource: K8sResource, *, provider_label_value: str) -> None:
    metadata = resource.setdefault("metadata", {})
    labels = dict(_mappingValue(metadata.get("labels")))
    labels.setdefault("lumeflow.provider", provider_label_value)
    metadata["labels"] = labels


def _stripSubstratePlacementPolicy(resource: K8sResource) -> None:
    """Drop the substrate's topology spread and its zone node-affinity.

    `BraftOpnetSubstrateComponent` attaches a `topology.kubernetes.io/zone`
    spread constraint with `whenUnsatisfiable: DoNotSchedule` under the default
    strict policy. kube-scheduler's PodTopologySpread filter rejects every node
    that does not carry the topology key, so on a cluster whose nodes are not
    zone-labelled the constraint is unsatisfiable everywhere and every substrate
    Pod sits Pending -- a failure that reports itself only as an unschedulable
    event on the Pod, never as a render error.

    Zone placement is therefore kept only where the provisioner *knows* the
    zones, which today means GKE: `GkeProvisioner` resolves the zones it created
    node pools in, so those nodes carry the label by construction. minikube is
    one node in one zone, and a cluster reached through a kubeconfig context
    makes no promise at all -- kind, k3s and kubeadm commonly label no zones --
    so both of those providers strip it.

    Note what this removes: the whole `topologySpreadConstraints` list, not only
    its zone-keyed entries, so the `kubernetes.io/hostname` spread goes with it
    and replicas may land on one node. That is deliberately the pre-existing
    `local` behaviour rather than a narrower filter written for this caller: on
    a single-node minikube the hostname spread is unsatisfiable too, and the two
    providers that strip are exactly the two that cannot promise more than one
    schedulable node. A multi-node kubeconfig cluster gives up an anti-affinity
    it could have honoured; recovering it means filtering by topology key, which
    changes `local` as well and wants its own change.
    """
    if not _isSubstrateDeployment(resource):
        return
    template_spec = _substratePodSpec(resource)

    template_spec.pop("topologySpreadConstraints", None)

    affinity = _mappingValue(template_spec.get("affinity"))
    node_affinity = _mappingValue(affinity.get("nodeAffinity"))
    required = _mappingValue(node_affinity.get("requiredDuringSchedulingIgnoredDuringExecution"))
    node_selector_terms = required.get("nodeSelectorTerms")
    if isinstance(node_selector_terms, list):
        filtered_terms: list[dict[str, object]] = []
        for term in node_selector_terms:
            if not isinstance(term, dict):
                filtered_terms.append(term)
                continue
            match_expressions = term.get("matchExpressions")
            if not isinstance(match_expressions, list):
                filtered_terms.append(term)
                continue
            remaining_expressions = [
                expression
                for expression in match_expressions
                if not (
                    isinstance(expression, dict)
                    and expression.get("key") == "topology.kubernetes.io/zone"
                )
            ]
            if remaining_expressions:
                updated_term = dict(term)
                updated_term["matchExpressions"] = remaining_expressions
                filtered_terms.append(updated_term)
        if filtered_terms:
            required["nodeSelectorTerms"] = filtered_terms
        else:
            node_affinity.pop("requiredDuringSchedulingIgnoredDuringExecution", None)

    if not node_affinity:
        affinity.pop("nodeAffinity", None)
    if not affinity:
        template_spec.pop("affinity", None)


# The substrate flag naming the replica's claim (substrate design section 5.3).
_SUBSTRATE_CLAIM_NAME_ARG_PREFIX = "--braft_opnet_substrate_claim_name="


def _stripLocalSubstrateClaimStorage(resources: list[K8sResource]) -> list[K8sResource]:
    """Put the substrate's raft data back on an emptyDir for local clusters.

    minikube's default "standard" class provisions in-tree hostPath volumes.
    Its provisioner creates the directory with MkdirAll(0777) under umask 022,
    so it lands 0755 root:root, and the in-tree plugin reports Managed: false
    -- which is what gates the kubelet's SetVolumeOwnership, the pass that
    applies fsGroup. The chown therefore never happens, appuser (uid/gid 1001)
    cannot create /var/lib/opnet-substrate/log, and braft aborts with
    FILE_ERROR_ACCESS_DENIED. fsGroupChangePolicy does not help: the default
    OnRootMismatch already sees a mismatched root here and still skips.

    GKE keeps the claim. Its claims bind to pd.csi.storage.gke.io, whose
    fsGroupPolicy defaults to File, so the ownership pass runs and the mount is
    writable. The emptyDir is only the pre-claim shape restored where the
    claim cannot be made to work.

    Matching the dropped claims by name is safe only because materializeCluster
    calls applyResourcePolicy once per component, so this filter never sees a
    resource belonging to a component other than the one whose Deployment named
    the claim; a batched call would need the claims matched by owner instead.
    """
    detached_claim_names: set[str] = set()
    for resource in resources:
        detached_claim_names |= _detachSubstrateClaimVolumes(resource)
    if not detached_claim_names:
        return resources
    return [
        resource
        for resource in resources
        if not _isDetachedClaim(resource, detached_claim_names=detached_claim_names)
    ]


def _detachSubstrateClaimVolumes(resource: K8sResource) -> set[str]:
    """Swap the substrate pod's claim volumes for emptyDirs; return their names.

    The returned names are the claims that no longer have a referent and so
    must be dropped from the rendered set.
    """
    if not _isSubstrateDeployment(resource):
        return set()
    template_spec = _substratePodSpec(resource)

    detached_claim_names: set[str] = set()
    volumes = template_spec.get("volumes")
    if isinstance(volumes, list):
        for volume in volumes:
            if not isinstance(volume, dict):
                continue
            claim = volume.get("persistentVolumeClaim")
            if not isinstance(claim, dict):
                continue
            claim_name = str(claim.get("claimName", "")).strip()
            if claim_name:
                detached_claim_names.add(claim_name)
            volume.pop("persistentVolumeClaim", None)
            # kubelet creates an emptyDir 0777, so the container user can write
            # it without the fsGroup pass that never runs on hostPath.
            volume["emptyDir"] = {}

    # The claim-name flag names the claim just dropped; the replica now has no
    # claim, so it reports none.
    if detached_claim_names:
        containers = template_spec.get("containers")
        if isinstance(containers, list):
            for container in containers:
                if not isinstance(container, dict):
                    continue
                args = container.get("args")
                if isinstance(args, list):
                    container["args"] = [
                        arg
                        for arg in args
                        if not (isinstance(arg, str) and arg.startswith(_SUBSTRATE_CLAIM_NAME_ARG_PREFIX))
                    ]

    security_context = template_spec.get("securityContext")
    if isinstance(security_context, dict):
        security_context.pop("fsGroup", None)
        if not security_context:
            template_spec.pop("securityContext", None)
    return detached_claim_names


def _isDetachedClaim(resource: K8sResource, *, detached_claim_names: set[str]) -> bool:
    if resource.get("kind") != "PersistentVolumeClaim":
        return False
    metadata = _mappingValue(resource.get("metadata"))
    return str(metadata.get("name", "")) in detached_claim_names


def _isSubstrateDeployment(resource: K8sResource) -> bool:
    if resource.get("kind") != "Deployment":
        return False
    spec = _mappingValue(resource.get("spec"))
    template = _mappingValue(spec.get("template"))
    template_metadata = _mappingValue(template.get("metadata"))
    template_labels = _mappingValue(template_metadata.get("labels"))
    return template_labels.get("opnet-substrate-cluster") == "opnet-substrate"


def _substratePodSpec(resource: K8sResource) -> dict[str, object]:
    spec = _mappingValue(resource.get("spec"))
    template = _mappingValue(spec.get("template"))
    template_spec = template.get("spec")
    if isinstance(template_spec, dict):
        return template_spec
    return {}


def _mappingValue(value: object) -> Mapping[str, object]:
    if isinstance(value, dict):
        return value
    return {}
