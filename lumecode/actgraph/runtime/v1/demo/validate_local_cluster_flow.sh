#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../../.." && pwd)"

SMOKE_TEST_BIN="${LUMEFLOW_SMOKE_TEST_BIN:-${REPO_ROOT}/lumecode/test_apps/smoke_test/even_odd/launch_test.sh}"
KUBECTL_BIN="${LUMEFLOW_KUBECTL_BIN:-kubectl}"
MINIKUBE_BIN="${LUMEFLOW_MINIKUBE_BIN:-minikube}"
# The smoke app reaches the cluster only through its cluster API, over a
# port-forward to the gateway started after the deploy.
# shellcheck source=cluster_api_port_forward.sh
source "${SCRIPT_DIR}/cluster_api_port_forward.sh"

CONTEXT="minikube"
NAMESPACE="actgraph"
# The organization the local smoke cluster belongs to; see the deploy arguments
# below for why it is stated here.
SMOKE_ORGANIZATION_ID="${LUMEFLOW_SMOKE_ORGANIZATION_ID:-22222222-2222-2222-2222-222222222222}"
OCI_REGISTRY_TYPE="gcr"
IMAGE_TAG="$(whoami)-latest"
PUBLIC_HOST=""
BUILD=false
CLEAN=true
KEEP_CLUSTER=false

function _usage() {
  cat <<EOF
Usage:
  ./lumecode/actgraph/runtime/v1/demo/validate_local_cluster_flow.sh \\
    [--context=<kubectl-context>] \\
    [--namespace=<namespace>] \\
    [--public-host=<host-or-ip>] \\
    [--oci-registry-type=<none|gcr>] \\
    [--image-tag=<tag>] \\
    [--build] \\
    [--no-clean] \\
    [--keep-cluster]

This validation runs the required local consolidation gate:
1. create the local cluster through lumectl clusters create, which provisions
   minikube and deploys onto it (or redeploy it when it is recorded already)
2. read the cluster's UUID from lumectl clusters list
3. port-forward the gateway's cluster-api Service and run the smoke_test app
   against it (--cluster-api-url, --cluster-id)
4. delete the local cluster unless --keep-cluster is set

Kubernetes is the only cluster executor: operators run as Pods in the cluster's
dedicated operator namespace. This script supplies the required operator
resource settings, and a --build run loads the sidecar and sample operator images into
Minikube so no shared registry is needed.
EOF
}

function _cleanup() {
  local exit_status="$1"
  trap - EXIT
  _stopClusterApiPortForward

  if [[ "${KEEP_CLUSTER}" == "true" ]]; then
    exit "${exit_status}"
  fi

  echo "==> Deleting local cluster..."
  # Create and deploy both record the cluster under its --context; there is no
  # terminal to type the confirmation on, so it is passed.
  local delete_status=0
  _runLumectlClusters delete "${CONTEXT}" --provider=local "--yolo-confirm=local:${CONTEXT}" \
    || delete_status=$?
  # 11 is lumectl's configuration exit. Here it means no record to delete from
  # -- a create that failed after starting the profile and before recording
  # it -- but it also covers a local state database lumectl cannot read and a
  # record whose provision inputs are unknown or another provider's, so the
  # message names the exit, not a cause. The fallback deletes only the
  # minikube profile this script asked create for (no --purge, which would
  # take every other profile too), never the record: a record left behind
  # makes the next run's `create` exit 15 until `clusters delete` removes it.
  # The common case of a record whose profile is gone is handled before the
  # deploy, below, by deleting the record and creating the cluster again.
  if [[ "${delete_status}" -eq 11 ]]; then
    echo "==> clusters delete exited 11; deleting the minikube profile ${CONTEXT} directly..."
    delete_status=0
    "${MINIKUBE_BIN}" "--profile=${CONTEXT}" delete || delete_status=$?
  fi
  if [[ "${exit_status}" -eq 0 && "${delete_status}" -ne 0 ]]; then
    exit_status="${delete_status}"
  fi

  exit "${exit_status}"
}

# The status is lumectl's own, in the EXIT trap too: there a bare `return`
# would return the status of the command that ran before the trap, so the
# cleanup's delete could never fail.
function _runLumectlClusters() {
  if [[ -n "${LUMEFLOW_LUMECTL_BIN:-}" ]]; then
    "${LUMEFLOW_LUMECTL_BIN}" clusters "$@"
  else
    (
      cd "${REPO_ROOT}"
      bazel run //lumecode/actgraph/lumectl:lumectl -- clusters "$@"
    )
  fi
}

for arg in "$@"; do
  case "$arg" in
    --context=*) CONTEXT="${arg#*=}" ;;
    --namespace=*) NAMESPACE="${arg#*=}" ;;
    --public-host=*) PUBLIC_HOST="${arg#*=}" ;;
    --oci-registry-type=*) OCI_REGISTRY_TYPE="${arg#*=}" ;;
    --image-tag=*) IMAGE_TAG="${arg#*=}" ;;
    --build) BUILD=true ;;
    --no-clean) CLEAN=false ;;
    --keep-cluster) KEEP_CLUSTER=true ;;
    -h|--help)
      _usage
      exit 0
      ;;
    *)
      echo "Unknown flag: ${arg}" >&2
      _usage
      exit 1
      ;;
  esac
done

trap '_cleanup "$?"' EXIT

deploy_extra_args=()
if [[ "${BUILD}" == "true" ]]; then
  deploy_extra_args+=("--build")
fi
if [[ "${CLEAN}" == "true" ]]; then
  deploy_extra_args+=("--clean")
fi

# The cluster's UUID as `clusters list` shows it for the local cluster named
# CONTEXT, or nothing. `create` generates it; the smoke app takes it as
# --cluster-id, the UUID a submit finds the cluster's fixed token by.
function _recordedClusterUuid() {
  local listing
  if [[ -n "${LUMEFLOW_LUMECTL_BIN:-}" ]]; then
    listing="$("${LUMEFLOW_LUMECTL_BIN}" --output json clusters list)"
  else
    listing="$(cd "${REPO_ROOT}" && bazel run //lumecode/actgraph/lumectl:lumectl -- --output json clusters list)"
  fi
  python3 -c '
import json
import sys

payload = json.loads(sys.stdin.read().strip().splitlines()[-1])
for cluster in payload["data"]["clusters"]:
    if cluster["name"] == sys.argv[1] and cluster["provider"] == "local":
        print(cluster["clusterUuid"])
        break
' "${CONTEXT}" <<<"${listing}"
}

# The control namespace `clusters list` shows for the local cluster named
# CONTEXT: the one it was deployed into, or nothing when none is recorded.
function _recordedClusterNamespace() {
  local listing
  if [[ -n "${LUMEFLOW_LUMECTL_BIN:-}" ]]; then
    listing="$("${LUMEFLOW_LUMECTL_BIN}" --output json clusters list)"
  else
    listing="$(cd "${REPO_ROOT}" && bazel run //lumecode/actgraph/lumectl:lumectl -- --output json clusters list)"
  fi
  python3 -c '
import json
import sys

payload = json.loads(sys.stdin.read().strip().splitlines()[-1])
for cluster in payload["data"]["clusters"]:
    if cluster["name"] == sys.argv[1] and cluster["provider"] == "local":
        print(cluster.get("namespace", ""))
        break
' "${CONTEXT}" <<<"${listing}"
}

CLUSTER_ID="$(_recordedClusterUuid)"
if [[ -n "${CLUSTER_ID}" ]] && ! "${MINIKUBE_BIN}" status "--profile=${CONTEXT}" >/dev/null 2>&1; then
  # The record outlived its minikube profile (a reboot, `minikube stop` or
  # `minikube delete`). A redeploy provisions nothing, so it would wait on a
  # kube API that is not there; the record goes, through `clusters delete`
  # (tearing down an absent profile succeeds), and the cluster is created again.
  echo "==> The recorded local cluster ${CONTEXT} (${CLUSTER_ID}) has no running minikube profile; deleting the record and creating it again..."
  _runLumectlClusters delete "${CONTEXT}" --provider=local "--yolo-confirm=local:${CONTEXT}"
  CLUSTER_ID=""
fi
if [[ -n "${CLUSTER_ID}" ]]; then
  # A redeploy replays the record's namespace, while the port-forward below
  # uses ${NAMESPACE}. A cluster recorded before the control namespace became
  # `actgraph` would be redeployed where the port-forward does not look, so
  # the run refuses. The cluster is not this run's, so the cleanup keeps it.
  recorded_namespace="$(_recordedClusterNamespace)"
  if [[ -n "${recorded_namespace}" && "${recorded_namespace}" != "${NAMESPACE}" ]]; then
    KEEP_CLUSTER=true
    echo "ERROR: existing cluster ${CONTEXT} is in namespace ${recorded_namespace}; tear it down first (lumectl clusters delete ${CONTEXT} --provider=local)" >&2
    exit 1
  fi
  # A second `create` of a recorded cluster is refused; the record holds every
  # deploy input, so only the image tag and this run's build and clean go.
  echo "==> Redeploying the recorded local cluster ${CONTEXT} (${CLUSTER_ID})..."
  _runLumectlClusters redeploy "${CONTEXT}" --provider=local \
    "--image-tag=${IMAGE_TAG}" ${deploy_extra_args[@]+"${deploy_extra_args[@]}"}
else
  # One `create` provisions minikube, deploys Lumeflow onto it and records it.
  echo "==> Creating the local cluster and deploying Lumeflow to it..."
  create_args=(
    create
    --provider=local
    "--context=${CONTEXT}"
    "--namespace=${NAMESPACE}"
    "--oci-registry-type=${OCI_REGISTRY_TYPE}"
    "--image-tag=${IMAGE_TAG}"
    "--organization-id=${SMOKE_ORGANIZATION_ID}"
    "--cluster-default-workload-identity=service:default-wp@${SMOKE_ORGANIZATION_ID}-workloads.lumesof.dev"
  )
  if [[ -n "${PUBLIC_HOST}" ]]; then
    create_args+=("--public-host=${PUBLIC_HOST}")
  fi
  _runLumectlClusters "${create_args[@]}" ${deploy_extra_args[@]+"${deploy_extra_args[@]}"}
  CLUSTER_ID="$(_recordedClusterUuid)"
fi
if [[ -z "${CLUSTER_ID}" ]]; then
  echo "ERROR: lumectl clusters list shows no local cluster named ${CONTEXT}." >&2
  exit 1
fi

_startClusterApiPortForward "${NAMESPACE}" "--context=${CONTEXT}"

echo "==> Running the smoke test app..."
smoke_args=(
  "--cluster-api-url=${CLUSTER_API_URL}"
  "--cluster-id=${CLUSTER_ID}"
  "--image-tag=${IMAGE_TAG}"
)
if [[ "${BUILD}" == "true" ]]; then
  smoke_args+=("--build")
fi
"${SMOKE_TEST_BIN}" "${smoke_args[@]}"

echo "==> Local cluster validation passed."
