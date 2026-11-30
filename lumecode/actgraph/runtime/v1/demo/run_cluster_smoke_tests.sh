#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../../.." && pwd)"
# The smoke apps and the reliability test reach the cluster only through its
# cluster API, over a port-forward to the gateway this script starts after the
# deploy (cluster_api_port_forward.sh).
# shellcheck source=cluster_api_port_forward.sh
source "${SCRIPT_DIR}/cluster_api_port_forward.sh"

EVEN_ODD_SMOKE_TEST_BIN="${LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN:-${REPO_ROOT}/lumecode/test_apps/smoke_test/even_odd/launch_test.sh}"
SCATTER_GATHER_SMOKE_TEST_BIN="${LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN:-${REPO_ROOT}/lumecode/test_apps/scatter_gather_smoketest/launch_test.sh}"
PROMISE_SMOKE_TEST_BIN="${LUMEFLOW_PROMISE_SMOKE_TEST_BIN:-${REPO_ROOT}/lumecode/test_apps/promise_smoketest/launch_test.sh}"
LANGGRAPH_SMOKE_TEST_BIN="${LUMEFLOW_LANGGRAPH_SMOKE_TEST_BIN:-${REPO_ROOT}/lumecode/test_apps/langgraph_smoketest/launch_test.sh}"
SDK_BUILD_SMOKE_TEST_BIN="${LUMEFLOW_SDK_BUILD_SMOKE_TEST_BIN:-${REPO_ROOT}/lumecode/test_apps/sdk_build_smoke/launch_test.sh}"
OPNET_RELIABILITY_TEST_BIN="${LUMEFLOW_OPNET_RELIABILITY_TEST_BIN:-${REPO_ROOT}/lumecode/test_apps/opnet_reliability_test/launch_test.sh}"

COMMAND="smoke_test"
PROVIDER=""
USER_NAME="${USER:-$(whoami)}"
FAST_MODE=""
EXECUTOR_ARGS=()
# The operator's CPU and memory come from the cluster's shape (the default,
# test: 250m / 512Mi requested). The sidecar's are this script's: six sample
# operators plus their sidecars have to fit on two operator nodes, and the
# sidecar is the larger half. It runs as a
# native sidecar, so the scheduler adds its requests to the operator
# container's rather than taking the maximum, and the executor default asks for
# 500m -- twice the operator. The arithmetic on an e2-standard-2 operator node:
#
#   allocatable                     1930m
#   GKE system daemons              -499m   (node-local-dns, DPv2 agent, ...)
#   available                       1431m
#   per Pod at the defaults          750m   (500m sidecar + 250m operator)
#                                 => 1 Pod per node, so 2 across both nodes
#
# scatter-gather alone runs four operators, so at the defaults two of them can
# never schedule and sit Pending on Insufficient cpu. At 200m the sidecar
# brings a Pod to 450m, which fits three per node and keeps the six-operator
# claim above true.
#
# These are requests, which are a scheduling floor and not a cap: the limits
# stay high enough for either container to burst well past them.
KUBERNETES_EXECUTOR_ARGS=(
  --executor-sidecar-cpu-request=200m
  --executor-sidecar-memory-request=512Mi
  --executor-sidecar-cpu-limit=1
  --executor-sidecar-memory-limit=1Gi
)
KUBECTL_BIN="${LUMEFLOW_KUBECTL_BIN:-kubectl}"
MINIKUBE_BIN="${LUMEFLOW_MINIKUBE_BIN:-minikube}"
DOCKER_BIN="${LUMEFLOW_DOCKER_BIN:-docker}"
CURL_BIN="${LUMEFLOW_CURL_BIN:-curl}"
PYTHON3_BIN="${LUMEFLOW_PYTHON3_BIN:-python3}"
# The operator registry the sdk-build smoke test pushes to. It runs as a
# container on this machine, outside the cluster: the test pushes to localhost
# and minikube nodes pull from the host at the gateway of the Docker `bridge`
# network, which lumectl starts minikube on. Minikube does not define
# host.minikube.internal on that network. The registry speaks plain HTTP, so
# every minikube profile this script creates is told to trust it. The image
# and the addresses are the ones operator design §6.2
# (lumesof/OPERATOR_IMAGE_BUILD_DESIGN.md) names.
SMOKE_REGISTRY_CONTAINER="lumesof-smoke-registry"
SMOKE_REGISTRY_IMAGE="distribution/distribution:3.0.0"
SMOKE_REGISTRY_PORT="5000"
SMOKE_REGISTRY_PUSH_URL="http://localhost:${SMOKE_REGISTRY_PORT}/operators"
# Set by _resolveSmokeRegistryGateway from the bridge gateway, and left empty
# when it cannot be read.
SMOKE_REGISTRY_PULL_HOST=""
SMOKE_REGISTRY_PULL_URL=""
INSECURE_REGISTRY_ARGS=()
# True only when this run started the container, so a container someone else
# started is never removed.
SMOKE_REGISTRY_STARTED=false
# The label every operator Pod carries, from `LABEL_APP_KEY` and
# `LABEL_APP_VALUE` in
# //lumecode/actgraph/runtime/v1/executor/kubernetes/kubernetes_identity.py.
OPERATOR_POD_LABEL_SELECTOR="app=lumeflow-operator"
# The label on every identity namespace, from `IDENTITY_NAMESPACE_LABEL_KEY` and
# `IDENTITY_NAMESPACE_LABEL_VALUE` in the same file.
IDENTITY_NAMESPACE_LABEL_SELECTOR="lumesof.dev/identity-namespace=true"
# --provider=kubeconfig deploys onto a cluster this script did not create, so it
# takes the context and the public host instead of reading them from
# print-launch-command. Both default for minikube, which is the cluster the
# repeatable run uses.
KUBECONFIG_CONTEXT_DEFAULT="minikube"
# Not `actgraph`: the kubeconfig run shares the minikube profile with the local
# run, which deploys into `actgraph`. The SDK's workload-connection credentials
# (`googleCredentials`) dial `security-controller.actgraph`, which has no
# override, so they do not work in this deployment: alone on the profile that
# name does not resolve, and beside the local cluster it names the local
# cluster's Security Controller. No smoke app calls them.
KUBECONFIG_NAMESPACE="lumeflow-kubeconfig"
# The name each provider's cluster is recorded under, which is how this script
# finds it again in `lumectl clusters list`: local by the kube context the local
# provider defaults to (`create` is given no name argument or --context),
# kubeconfig by --context, gke by create's name argument. A cluster recorded under that
# name is redeployed; otherwise it is created. Its UUID -- generated by
# `create` -- is read back from the list, and every smoke launcher takes it as
# --cluster-id, which is the UUID a submit finds the cluster's fixed token by.
LOCAL_CLUSTER_NAME="minikube"
# How this script starts the minikube profile a kubeconfig run on the minikube
# context deploys onto: the arguments `LocalProvisioner.minikubeStartArgs`
# passes for the Kubernetes executor (DEFAULT_MINIKUBE_DOCKER_NETWORK, and
# MINIKUBE_TOTAL_NODE_COUNT, MINIKUBE_CNI and DEFAULT_MINIKUBE_KUBERNETES_VERSION
# in kubernetes_executor_provisioning.py), and the addons it enables after.
# The node size is `minikubeNodeSize` of the built-in `test` shape in
# local_provisioner.py (CLUSTER_SHAPES_DESIGN.md section 8);
# local_provisioner_test fails if the two differ.
MINIKUBE_START_ARGS=(
  --install-addons=false
  --network=bridge
  --nodes=3
  --cni=calico
  --kubernetes-version=v1.29.0
  --memory=9g
  --cpus=3
)
MINIKUBE_ADDONS=(default-storageclass storage-provisioner metrics-server)
# The minikube profile this run deploys onto (local, or kubeconfig on the
# minikube context), and whether it was running before the run touched it.
MINIKUBE_PROFILE=""
MINIKUBE_PROFILE_WAS_RUNNING="false"
# The node labels and taint a kubeconfig cluster's administrator gives its nodes
# (CLUSTER_SHAPES_DESIGN.md section 8): the control label on the first node, the
# operator class's label and taint on the rest. `LocalProvisioner` gives
# minikube's nodes the same split.
CONTROL_NODE_LABEL="lumesof.dev/control-pool=true"
OPERATOR_NODE_LABEL="lumesof.dev/workload=operator"
OPERATOR_NODE_TAINT="lumesof.dev/workload=operator:NoSchedule"
CLUSTER_NAME=""
CLUSTER_ID=""
CONTEXT=""
PUBLIC_HOST_OVERRIDE=""
# The workload identity a smoke operator runs as, and the organization it
# belongs to. Every cluster renders a Security Controller, and the deploy
# refuses to start one without a default identity: `lumectl` generates the
# authority's keys and credentials in `fake` mode but never invents who a job
# runs as, so this script states it. `default-wp` is the fallback identity
# every organization holds: it always exists, cannot be deleted, and is what a
# cluster falls back to when nothing names an identity. Nobody is advised to
# run anything as it on purpose. The organization is passed too, rather than
# left for the deploy to derive, so the identity's domain can be written down
# here in the workload form, `service:<name>@<org-uuid>-workloads.lumesof.dev`.
# The fake authority certifies any canonical principal; the values only have
# to be stable across redeploys of the same cluster.
SMOKE_ORGANIZATION_ID="${LUMEFLOW_SMOKE_ORGANIZATION_ID:-22222222-2222-2222-2222-222222222222}"
SMOKE_DEFAULT_WORKLOAD_IDENTITY="service:default-wp@${SMOKE_ORGANIZATION_ID}-workloads.lumesof.dev"
WORKLOAD_IDENTITY_ARGS=(
  "--organization-id=${SMOKE_ORGANIZATION_ID}"
  "--cluster-default-workload-identity=${SMOKE_DEFAULT_WORKLOAD_IDENTITY}"
)
GCLOUD_ACCESS_TOKEN="${GCLOUD_ACCESS_TOKEN:-}"
RELIABILITY_ARGS=()

function _ensureGkeAccessToken() {
  if [[ -n "${GCLOUD_ACCESS_TOKEN//[[:space:]]/}" ]]; then
    return
  fi
  if ! command -v gcloud >/dev/null 2>&1; then
    echo "ERROR: gcloud is required to obtain a Google access token. Run 'gcloud auth login' after installing gcloud." >&2
    exit 1
  fi
  if ! GCLOUD_ACCESS_TOKEN="$(gcloud auth print-access-token 2>/dev/null)"; then
    echo "ERROR: unable to obtain a Google access token. Run 'gcloud auth login' and retry." >&2
    exit 1
  fi
  if [[ -z "${GCLOUD_ACCESS_TOKEN//[[:space:]]/}" ]]; then
    echo "ERROR: gcloud returned an empty access token. Run 'gcloud auth login' and retry." >&2
    exit 1
  fi
}

function _managedSubnetworkName() {
  local sanitized_user
  sanitized_user="$(tr '[:upper:]' '[:lower:]' <<<"${USER_NAME}" | sed -E 's/[^a-z0-9-]+/-/g; s/-+/-/g; s/^-+//; s/-+$//')"
  if [[ -z "${sanitized_user}" ]]; then
    echo "ERROR: failed to derive managed subnetwork name from USER=${USER_NAME}" >&2
    exit 1
  fi
  if [[ ! "${sanitized_user}" =~ ^[a-z] ]]; then
    sanitized_user="u-${sanitized_user}"
  fi
  sanitized_user="${sanitized_user:0:51}"
  sanitized_user="$(sed -E 's/-+$//' <<<"${sanitized_user}")"
  if [[ -z "${sanitized_user}" ]]; then
    echo "ERROR: failed to derive managed subnetwork name from USER=${USER_NAME}" >&2
    exit 1
  fi
  echo "${sanitized_user}-k8s-subnet"
}

function _ensureKubeconfigClusterAndPublicHost() {
  # Where a kubeconfig run gets its cluster and its images.
  #
  # The provider creates nothing, so on the minikube context this script starts
  # the minikube profile itself when it is not running, with the arguments the
  # local provider starts one with (`LocalProvisioner.minikubeStartArgs`: three
  # nodes, Calico, the pinned Kubernetes version, each node sized for the
  # `test` shape) and the addons it enables. It
  # does not run `clusters create --provider=local`: that create deploys
  # ActGraph too, and a second deployment on the cluster the kubeconfig run
  # deploys onto breaks the one-deployment-per-cluster rule. lumectl writes
  # nothing to a kubeconfig cluster's nodes, so this script labels and taints
  # the nodes of a profile it started the way a cluster's administrator would:
  # the first the control node, the others operator nodes (cluster shapes
  # design section 8). `teardown` deletes the profile again.
  #
  # Images come from the Lumesof dev registry, the same place the local run
  # pulls them from, so the deploy below passes --oci-registry-type=gcr. That
  # is a developer flow and lumectl says so: the control-plane images have no
  # side-load path, and a self-hosted install pulls them from the public SDK
  # registry at the release tag (RELEASE_DESIGN.md §6). Only the operator
  # images are side-loaded into the profile, by the deploy, under --build.
  if [[ "${CONTEXT}" != "${KUBECONFIG_CONTEXT_DEFAULT}" ]]; then
    return
  fi
  if [[ "${MINIKUBE_PROFILE_WAS_RUNNING}" != "true" ]]; then
    echo "==> No ${CONTEXT} cluster is running; starting minikube profile ${CONTEXT}..."
    "${MINIKUBE_BIN}" start "--profile=${CONTEXT}" "${MINIKUBE_START_ARGS[@]}" \
      ${INSECURE_REGISTRY_ARGS[@]+"${INSECURE_REGISTRY_ARGS[@]}"}
    local addon
    for addon in "${MINIKUBE_ADDONS[@]}"; do
      "${MINIKUBE_BIN}" addons enable "${addon}" "--profile=${CONTEXT}"
    done
    "${KUBECTL_BIN}" "--context=${CONTEXT}" wait --for=condition=Ready nodes --all --timeout=600s
    local -a started_nodes
    mapfile -t started_nodes < <(
      "${MINIKUBE_BIN}" node list "--profile=${CONTEXT}" | awk '{print $1}'
    )
    if [[ "${#started_nodes[@]}" -eq 0 ]]; then
      echo "ERROR: minikube profile ${CONTEXT} lists no nodes after the start." >&2
      exit 1
    fi
    local node
    "${KUBECTL_BIN}" "--context=${CONTEXT}" label node "${started_nodes[0]}" \
      "${CONTROL_NODE_LABEL}" --overwrite
    for node in "${started_nodes[@]:1}"; do
      "${KUBECTL_BIN}" "--context=${CONTEXT}" label node "${node}" \
        "${OPERATOR_NODE_LABEL}" --overwrite
      "${KUBECTL_BIN}" "--context=${CONTEXT}" taint node "${node}" \
        "${OPERATOR_NODE_TAINT}" --overwrite
    done
  fi
  if [[ -n "${KUBECONFIG_PUBLIC_HOST}" ]]; then
    return
  fi
  if ! KUBECONFIG_PUBLIC_HOST="$("${MINIKUBE_BIN}" ip "--profile=${CONTEXT}" 2>/dev/null)"; then
    echo "ERROR: unable to read the minikube IP. Start the cluster, or pass --public-host=<host>." >&2
    exit 1
  fi
  if [[ -z "${KUBECONFIG_PUBLIC_HOST}" ]]; then
    echo "ERROR: minikube returned no IP. Start the cluster, or pass --public-host=<host>." >&2
    exit 1
  fi
}

function _usage() {
  cat <<EOF
Usage:
  ./lumecode/actgraph/runtime/v1/demo/run_cluster_smoke_tests.sh [smoke_test|reliability_test|teardown] --provider=<local|gke|kubeconfig> [--context=<ctx>] [--public-host=<host>] [--fast-code|--fast-config] [-- reliability arguments]

Providers:
  --provider=local   creates a minikube cluster and deploys onto it.
  --provider=gke     creates a GKE cluster and deploys onto it.
  --provider=kubeconfig
    deploys onto a cluster this script did not create, reached through a
    kubectl context. \`create\` runs the preflight and deploys, provisioning
    nothing, and \`teardown\` deletes only the two ActGraph namespaces. The run uses namespace
    ${KUBECONFIG_NAMESPACE} and the same job checks the local provider runs.

    On the ${KUBECONFIG_CONTEXT_DEFAULT} context, and only there, the script
    starts the minikube profile itself when none is running (with no ActGraph
    deployment of its own on it), and \`teardown\` deletes that profile too,
    unless a local cluster recorded under that name runs on it.
    Images come from the Lumesof dev registry, which is a developer flow; a
    self-hosted install pulls them from the public SDK registry.

  --context=<ctx>
    Kubectl context for --provider=kubeconfig. Defaults to
    ${KUBECONFIG_CONTEXT_DEFAULT}.

  --public-host=<host>
    Address the smoke clients reach the cluster's NodePort Services on, for
    --provider=kubeconfig. Read from \`minikube ip\` when the context is
    ${KUBECONFIG_CONTEXT_DEFAULT}, and required otherwise.

Executor:
  Kubernetes is the only cluster executor: operators run as Pods in the
  cluster's dedicated operator namespace on every provider. This script
  supplies the required operator resource settings.

Commands:
  smoke_test
    1. creates the cluster through lumectl, which provisions it and deploys
       Lumeflow with hardcoded smoke-test settings -- or, when this machine has
       the provider's cluster recorded already, redeploys it (a recorded
       minikube cluster whose profile is not running is deleted and created
       again)
    2. resolves the cluster's UUID from \`lumectl clusters list\` and its launch
       context from print-launch-command
    3. runs the even-odd smoke test
    4. runs the sdk-build smoke test, on local and on the
       ${KUBECONFIG_CONTEXT_DEFAULT} kubeconfig context only. It starts a
       registry container (${SMOKE_REGISTRY_CONTAINER}, port ${SMOKE_REGISTRY_PORT})
       through docker, or reuses a running one, and removes it at exit if
       this run started it. The nodes pull from the gateway of the Docker
       bridge network, so the minikube profile is created with
       --insecure-registry=<gateway>:${SMOKE_REGISTRY_PORT}; on an existing
       profile created without it the step fails and says how to recreate it.
    5. runs the scatter-gather smoke test
    6. runs the Promise smoke test
    7. runs the LangGraph smoke test

  reliability_test
    creates (or redeploys) the cluster, then runs the long-lived OpNet Braft
    reliability experiment. Arguments after -- are forwarded to the experiment.

  teardown
    deletes the cluster for the selected provider, or on kubeconfig the two
    ActGraph namespaces (and, on the ${KUBECONFIG_CONTEXT_DEFAULT} context, the
    minikube profile)

Iteration modes (skip the slow LoadBalancer re-provisioning):
  --fast-code
    Skip --clean on deploy but keep --build; force a rollout of application
    Deployments so rebuilt images (which share a floating tag) actually
    restart running Pods. Excludes flow-db to preserve the bootstrap-Job-seeded
    cluster_id row. Use when iterating on code.
  --fast-config
    Skip both --clean and --build. Use when iterating only on manifest,
    env, or resource-limit changes.

WARNING (fast modes): kubectl apply does not prune removed resources and
in-memory CRDBs / opnet PVCs are not reset. If you rename or delete a
component, or need a fresh backing store, rerun without a fast flag.

The cluster is kept after the run for inspection.
EOF
}

function _runLumectlClusters() {
  _runLumectl clusters "$@"
}

# lumectl with the arguments as given, so a global flag can come before
# `clusters`.
function _runLumectl() {
  local arg
  for arg in "$@"; do
    if [[ "${arg}" == "--provider=gke" ]]; then
      _ensureGkeAccessToken
      set -- "$@" "--gcloud-access-token=${GCLOUD_ACCESS_TOKEN}"
      break
    fi
  done
  if [[ -n "${LUMEFLOW_LUMECTL_BIN:-}" ]]; then
    "${LUMEFLOW_LUMECTL_BIN}" "$@"
    return
  fi

  (
    cd "${REPO_ROOT}"
    bazel run //lumecode/actgraph/lumectl:lumectl -- "$@"
  )
}

function _extractLaunchValue() {
  local output="$1"
  local label="$2"
  sed -n "s/^${label}: //p" <<<"${output}" | head -n1
}

# The UUID `clusters list` shows for (name, provider), or nothing when this
# machine has no such cluster recorded.
function _recordedClusterUuid() {
  local name="$1"
  local provider="$2"
  local listing
  listing="$(_runLumectl --output json clusters list)"
  python3 -c '
import json
import sys

payload = json.loads(sys.stdin.read().strip().splitlines()[-1])
for cluster in payload["data"]["clusters"]:
    if cluster["name"] == sys.argv[1] and cluster["provider"] == sys.argv[2]:
        print(cluster["clusterUuid"])
        break
' "${name}" "${provider}" <<<"${listing}"
}

# The control namespace `clusters list` shows for (name, provider): the one the
# recorded cluster was deployed into, or nothing when none is recorded.
function _recordedClusterNamespace() {
  local name="$1"
  local provider="$2"
  local listing
  listing="$(_runLumectl --output json clusters list)"
  python3 -c '
import json
import sys

payload = json.loads(sys.stdin.read().strip().splitlines()[-1])
for cluster in payload["data"]["clusters"]:
    if cluster["name"] == sys.argv[1] and cluster["provider"] == sys.argv[2]:
        print(cluster.get("namespace", ""))
        break
' "${name}" "${provider}" <<<"${listing}"
}

function _resolveContextFromLaunchOutput() {
  local launch_output="$1"
  local context
  context="$(_extractLaunchValue "${launch_output}" "Kubectl context")"
  if [[ -z "${context}" ]]; then
    echo "ERROR: failed to resolve kubectl context from print-launch-command output." >&2
    exit 1
  fi
  echo "${context}"
}

function _resolvePublicHostFromLaunchOutput() {
  local launch_output="$1"
  local public_host
  public_host="$(_extractLaunchValue "${launch_output}" "Public host")"
  if [[ -z "${public_host}" ]]; then
    public_host="$(_extractLaunchValue "${launch_output}" "Node external IP (PUBLIC_HOST)")"
  fi
  if [[ -z "${public_host}" ]]; then
    echo "ERROR: failed to resolve public host from print-launch-command output." >&2
    exit 1
  fi
  echo "${public_host}"
}

function _runSmokeScript() {
  local label="$1"
  local script_path="$2"
  local cluster_api_url="$3"
  # Everything after the fixed three is passed through to the launcher
  # untouched, so a flag only one smoke test understands stays out of the
  # others' argv.
  local extra_args=("${@:4}")

  echo "==> Running ${label} smoke test..."
  local smoke_args=("--build" "--cluster-api-url=${cluster_api_url}" "--cluster-id=${CLUSTER_ID}")
  smoke_args+=(${extra_args[@]+"${extra_args[@]}"})
  "${script_path}" "${smoke_args[@]}"
}

function _passOrFail() {
  if [[ "$1" -eq 0 ]]; then
    echo "PASS"
  else
    echo "FAIL"
  fi
}

# The NodePorts the cluster published before its services became internal-only
# (MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md section 13): OpNet Manager, each
# substrate replica up to the largest quorum profile, Flow Server and Config
# Query. Nothing may answer on them any more; a deploy that left one open is a
# bypass of the cluster API, so the run fails before any smoke app starts.
RETIRED_NODE_PORTS=(30052 30062 30063 30064 30065 30066 30070 30074)
# A replacement for the TCP connect below, for tests: called as
# `<bin> <host> <port>`, it exits 0 when the port answers.
TCP_PROBE_BIN="${LUMEFLOW_TCP_PROBE_BIN:-}"

function _tcpPortAnswers() {
  local host="$1"
  local port="$2"
  if [[ -n "${TCP_PROBE_BIN}" ]]; then
    "${TCP_PROBE_BIN}" "${host}" "${port}"
    return
  fi
  timeout 3 bash -c "exec 3<>/dev/tcp/${host}/${port}" >/dev/null 2>&1
}

function _verifyRetiredNodePortsClosed() {
  local host="$1"
  local answering=()
  local port
  echo "==> Checking that the retired NodePorts are closed on ${host}..."
  for port in "${RETIRED_NODE_PORTS[@]}"; do
    if _tcpPortAnswers "${host}" "${port}"; then
      answering+=("${port}")
    fi
  done
  if [[ "${#answering[@]}" -gt 0 ]]; then
    echo "ERROR: ${host} still answers on retired NodePorts ${answering[*]}; the cluster's services must be reachable only through its cluster API." >&2
    return 1
  fi
  echo "    closed: ${RETIRED_NODE_PORTS[*]}"
}

function _kubectlAuthArgs() {
  # Echoed rather than kept in a global, so a caller that needs a token gets a
  # fresh one and a local run never touches gcloud.
  local args=("--context=${KUBE_CONTEXT}")
  if [[ "${PROVIDER}" == "gke" ]]; then
    _ensureGkeAccessToken
    args+=("--token=${GCLOUD_ACCESS_TOKEN}")
  fi
  printf '%s\n' "${args[@]}"
}

function _resolveSmokeRegistryGateway() {
  # Reads the gateway of the Docker bridge network, the address minikube nodes
  # reach this machine at. Runs before the profile is created, because the
  # create needs --insecure-registry. When it cannot be read, the profile is
  # created without the flag, and an sdk-build step on it fails with the reason.
  local gateway=""
  if command -v "${DOCKER_BIN}" >/dev/null 2>&1; then
    gateway="$("${DOCKER_BIN}" network inspect bridge -f '{{(index .IPAM.Config 0).Gateway}}' 2>/dev/null || true)"
    gateway="${gateway//[[:space:]]/}"
  fi
  if [[ -z "${gateway}" ]]; then
    echo "WARNING: could not read the Docker bridge gateway; the minikube profile is created without --insecure-registry, so an sdk-build step on it fails until the profile is recreated." >&2
    return 0
  fi
  SMOKE_REGISTRY_PULL_HOST="${gateway}:${SMOKE_REGISTRY_PORT}"
  SMOKE_REGISTRY_PULL_URL="${SMOKE_REGISTRY_PULL_HOST}/operators"
  INSECURE_REGISTRY_ARGS=("--insecure-registry=${SMOKE_REGISTRY_PULL_HOST}")
}

function _checkSmokeRegistryTools() {
  # docker runs the registry and reads the gateway, python3 reads the minikube
  # profile, and curl probes the registry.
  local tool
  for tool in "${DOCKER_BIN}" "${PYTHON3_BIN}" "${CURL_BIN}"; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
      echo "ERROR: ${tool} is required by the sdk-build step and was not found." >&2
      return 1
    fi
  done
  if [[ -z "${SMOKE_REGISTRY_PULL_HOST}" ]]; then
    echo "ERROR: could not read the gateway of the Docker bridge network (docker network inspect bridge -f '{{(index .IPAM.Config 0).Gateway}}' printed nothing). The minikube nodes pull from the registry at that address." >&2
    return 1
  fi
}

function _checkProfileTrustsSmokeRegistry() {
  # The nodes pull from the registry over plain HTTP, which works only when the
  # minikube profile was created with --insecure-registry for it. The setting
  # is fixed when the profile is created, so a profile made without it fails
  # every pull; this says so before anything is pushed.
  local profile="$1"
  local profiles_json
  if ! profiles_json="$("${MINIKUBE_BIN}" profile list -o json)"; then
    echo "ERROR: minikube profile list -o json failed, so the insecure registries of minikube profile ${profile} could not be read." >&2
    return 1
  fi
  # Prints yes or no, or unreadable when the output is not the expected JSON or
  # does not list the profile.
  local trusted
  trusted="$(
    "${PYTHON3_BIN}" -I -c '
import json, sys
profile, wanted = sys.argv[1], sys.argv[2]
try:
    parsed = json.loads(sys.stdin.read())
except json.JSONDecodeError:
    parsed = None
if not isinstance(parsed, dict):
    print("unreadable")
    sys.exit(0)
for group in ("valid", "invalid"):
    for entry in parsed.get(group) or []:
        if isinstance(entry, dict) and entry.get("Name") == profile:
            registries = (entry.get("Config") or {}).get("InsecureRegistry") or []
            print("yes" if wanted in registries else "no")
            sys.exit(0)
print("unreadable")
' "${profile}" "${SMOKE_REGISTRY_PULL_HOST}" <<<"${profiles_json}"
  )"
  if [[ "${trusted}" != "yes" && "${trusted}" != "no" ]]; then
    echo "ERROR: could not read the insecure registries of minikube profile ${profile} from minikube profile list -o json." >&2
    return 1
  fi
  if [[ "${trusted}" == "no" ]]; then
    echo "ERROR: minikube profile ${profile} was not created with --insecure-registry=${SMOKE_REGISTRY_PULL_HOST}, so its nodes cannot pull from the registry. The setting is fixed when the profile is created: run 'minikube delete --profile=${profile}' and rerun, and the script creates the profile with it." >&2
    return 1
  fi
}

function _waitForSmokeRegistry() {
  # `docker run -d` returns before the registry listens, so the push could be
  # refused. Waits up to about 10 seconds for the registry API to answer.
  local url="http://localhost:${SMOKE_REGISTRY_PORT}/v2/"
  local attempt
  for attempt in 1 2 3 4 5 6 7 8 9 10; do
    if "${CURL_BIN}" -fsS -o /dev/null --max-time 2 "${url}" 2>/dev/null; then
      return 0
    fi
    if [[ "${attempt}" -lt 10 ]]; then
      sleep 1
    fi
  done
  echo "ERROR: the registry container ${SMOKE_REGISTRY_CONTAINER} did not answer at ${url} within about 10 seconds." >&2
  return 1
}

function _startSmokeRegistry() {
  # Starts the registry container, or reuses one with the same name that is
  # already running. Returns non-zero with a message when it cannot.
  # _checkSmokeRegistryTools has already checked that docker exists.
  local running
  if ! running="$("${DOCKER_BIN}" ps -q --filter "name=^${SMOKE_REGISTRY_CONTAINER}\$")"; then
    echo "ERROR: docker ps failed, so the registry container ${SMOKE_REGISTRY_CONTAINER} could not be checked." >&2
    return 1
  fi
  if [[ -n "${running}" ]]; then
    echo "==> Reusing the running registry container ${SMOKE_REGISTRY_CONTAINER}."
    _waitForSmokeRegistry
    return
  fi
  echo "==> Starting the registry container ${SMOKE_REGISTRY_CONTAINER} on port ${SMOKE_REGISTRY_PORT}..."
  local output
  if ! output="$("${DOCKER_BIN}" run -d --rm --name "${SMOKE_REGISTRY_CONTAINER}" \
      -p "${SMOKE_REGISTRY_PORT}:${SMOKE_REGISTRY_PORT}" "${SMOKE_REGISTRY_IMAGE}" 2>&1)"; then
    if grep -q -E 'port is already allocated|address already in use' <<<"${output}"; then
      echo "ERROR: port ${SMOKE_REGISTRY_PORT} is taken, so the registry container ${SMOKE_REGISTRY_CONTAINER} could not start. Free the port and rerun." >&2
    else
      echo "ERROR: the registry container ${SMOKE_REGISTRY_CONTAINER} could not start." >&2
    fi
    echo "${output}" >&2
    return 1
  fi
  SMOKE_REGISTRY_STARTED=true
  # On EXIT, so the container is removed when the run fails or stops early too.
  # The cluster API port-forward is started before this and its stop was the
  # EXIT trap, so the trap keeps it.
  trap '_removeSmokeRegistry; _stopClusterApiPortForward' EXIT
  _waitForSmokeRegistry
}

function _removeSmokeRegistry() {
  if [[ "${SMOKE_REGISTRY_STARTED}" != "true" ]]; then
    return 0
  fi
  echo "==> Removing the registry container ${SMOKE_REGISTRY_CONTAINER}..."
  if ! "${DOCKER_BIN}" rm -f "${SMOKE_REGISTRY_CONTAINER}" >/dev/null; then
    echo "WARNING: the registry container ${SMOKE_REGISTRY_CONTAINER} was not removed; run: docker rm -f ${SMOKE_REGISTRY_CONTAINER}" >&2
  fi
}

function _wipeMinikubeDeploymentData() {
  # Minikube's hostPath provisioner keeps a volume's data on the node at
  # /tmp/hostpath-provisioner/<namespace>/<claim>, and a new claim with the same
  # namespace and name gets the same directory back. So `--clean` alone
  # redeploys onto the old flow database, and the Security Controller's stored
  # keys no longer unwrap under the newly generated cluster secret
  # (`key_unwrap_failed`). This removes that directory before a clean deploy.
  #
  # `deploy --clean` deletes the same namespaces, but only after this point. The
  # claims have to be gone before the directory is removed, so this deletes the
  # namespaces first, then the Released volumes, then the directory.
  #
  # It clears every node of the profile. The flow database has no nodeSelector
  # and the local nodes are untainted, so on a multi-node profile its volume
  # can sit on any node; clearing the primary node alone left the old
  # database in place when the Pod had run on a worker (2026-10-30).
  #
  # Only for a minikube cluster; never for gke or another kubeconfig cluster.
  local profile="$1"
  local -a auth_args
  mapfile -t auth_args < <(_kubectlAuthArgs)
  echo "==> Wiping the ${NAMESPACE} namespaces and volume data on minikube profile ${profile}..."
  local -a namespaces=("${NAMESPACE}" "${NAMESPACE}-operators")
  # Identity namespaces are `<namespace>-id-<key>`. The `-id-` infix is the
  # ownership test, the same one `deploy --clean` uses: `<namespace>-` alone
  # would also match a sibling deployment such as `<namespace>-scratch`.
  local -a identity_namespaces
  mapfile -t identity_namespaces < <(
    "${KUBECTL_BIN}" "${auth_args[@]}" get namespaces \
      -l "${IDENTITY_NAMESPACE_LABEL_SELECTOR}" \
      -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}' \
      | awk -v prefix="${NAMESPACE}-id-" 'index($1, prefix) == 1'
  )
  "${KUBECTL_BIN}" "${auth_args[@]}" delete namespace \
    --ignore-not-found --wait=true --timeout=600s \
    "${namespaces[@]}" ${identity_namespaces[@]+"${identity_namespaces[@]}"}
  local -a released_volumes
  mapfile -t released_volumes < <(
    "${KUBECTL_BIN}" "${auth_args[@]}" get persistentvolumes \
      -o 'jsonpath={range .items[*]}{.metadata.name}{" "}{.status.phase}{" "}{.spec.claimRef.namespace}{"\n"}{end}' \
      | awk -v claim_namespace="${NAMESPACE}" '$2 == "Released" && $3 == claim_namespace {print $1}'
  )
  if [[ "${#released_volumes[@]}" -gt 0 ]]; then
    "${KUBECTL_BIN}" "${auth_args[@]}" delete persistentvolumes \
      --ignore-not-found --wait=true "${released_volumes[@]}"
  fi
  local -a nodes
  mapfile -t nodes < <(
    "${MINIKUBE_BIN}" node list "--profile=${profile}" | awk '{print $1}'
  )
  if [[ "${#nodes[@]}" -eq 0 ]]; then
    echo "ERROR: minikube profile ${profile} lists no nodes; nothing was wiped." >&2
    exit 1
  fi
  local node
  for node in "${nodes[@]}"; do
    "${MINIKUBE_BIN}" ssh "--profile=${profile}" "--node=${node}" -- \
      sudo rm -rf "/tmp/hostpath-provisioner/${NAMESPACE}"
  done
}

forward_reliability_args=false
for arg in "$@"; do
  if [[ "${forward_reliability_args}" == "true" ]]; then
    RELIABILITY_ARGS+=("${arg}")
    continue
  fi
  case "$arg" in
    smoke_test|reliability_test|teardown)
      COMMAND="${arg}"
      ;;
    --)
      forward_reliability_args=true
      ;;
    --provider=*) PROVIDER="${arg#*=}" ;;
    --context=*) CONTEXT="${arg#*=}" ;;
    --public-host=*) PUBLIC_HOST_OVERRIDE="${arg#*=}" ;;
    --fast-code|--fast-config)
      if [[ -n "${FAST_MODE}" && "${FAST_MODE}" != "${arg}" ]]; then
        echo "ERROR: --fast-code and --fast-config are mutually exclusive." >&2
        exit 1
      fi
      FAST_MODE="${arg}"
      ;;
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

if [[ -z "${PROVIDER}" ]]; then
  echo "ERROR: --provider is required." >&2
  _usage
  exit 1
fi

case "${PROVIDER}" in
  local|gke|kubeconfig)
    ;;
  *)
    echo "ERROR: --provider must be one of: local, gke, kubeconfig." >&2
    exit 1
    ;;
esac

if [[ "${PROVIDER}" != "kubeconfig" && -n "${CONTEXT}" ]]; then
  echo "ERROR: --context requires --provider=kubeconfig." >&2
  exit 1
fi
if [[ "${PROVIDER}" != "kubeconfig" && -n "${PUBLIC_HOST_OVERRIDE}" ]]; then
  echo "ERROR: --public-host requires --provider=kubeconfig." >&2
  exit 1
fi

KUBECONFIG_PUBLIC_HOST="${PUBLIC_HOST_OVERRIDE}"
if [[ "${PROVIDER}" == "kubeconfig" ]]; then
  if [[ -z "${CONTEXT}" ]]; then
    CONTEXT="${KUBECONFIG_CONTEXT_DEFAULT}"
  fi
  # The minikube context is the one whose address this script can work out for
  # itself, and the only one it may create. Every other context names a cluster
  # this script must be told how to reach, and that is checked before any
  # cluster is read. Not on teardown, which reaches the cluster through the
  # context alone and deletes two namespaces by name.
  if [[ "${COMMAND}" != "teardown" && -z "${KUBECONFIG_PUBLIC_HOST}" && "${CONTEXT}" != "${KUBECONFIG_CONTEXT_DEFAULT}" ]]; then
    echo "ERROR: --public-host is required with --provider=kubeconfig unless --context=${KUBECONFIG_CONTEXT_DEFAULT}." >&2
    exit 1
  fi
fi

# Kubernetes on every provider, and the only backend there is.
EXECUTOR_ARGS=("${KUBERNETES_EXECUTOR_ARGS[@]}")

case "${PROVIDER}" in
  local)
    CLUSTER_NAME="${LOCAL_CLUSTER_NAME}"
    NAMESPACE="actgraph"
    ;;
  kubeconfig)
    CLUSTER_NAME="${CONTEXT}"
    NAMESPACE="${KUBECONFIG_NAMESPACE}"
    ;;
  gke)
    CLUSTER_NAME="${USER_NAME}"
    NAMESPACE="actgraph"
    ;;
esac

if [[ "${COMMAND}" == "teardown" ]]; then
  # `clusters delete` tears down the cluster its record names, from the inputs
  # `create` recorded, so it is named here exactly as `create` recorded it:
  # local by the default kube context, kubeconfig by --context, gke by
  # create's name argument. There is no terminal to type the confirmation on, so it is
  # passed as --yolo-confirm.
  if [[ "${PROVIDER}" == "local" ]]; then
    teardown_cluster_name="${LOCAL_CLUSTER_NAME}"
    echo "==> Deleting ${PROVIDER} cluster..."
  elif [[ "${PROVIDER}" == "kubeconfig" ]]; then
    # `clusters delete` removes the two ActGraph namespaces and the record and
    # leaves the rest of the cluster where it was. The cluster itself is this
    # script's to delete only on the minikube context, and only when no local
    # record names the profile (see below).
    teardown_cluster_name="${CONTEXT}"
    echo "==> Deleting the ActGraph namespaces from the ${CONTEXT} cluster..."
  else
    teardown_cluster_name="${USER_NAME}"
    echo "==> Deleting ${PROVIDER} cluster..."
  fi
  _runLumectlClusters \
    delete \
    "${teardown_cluster_name}" \
    "--provider=${PROVIDER}" \
    "--yolo-confirm=${PROVIDER}:${teardown_cluster_name}"
  if [[ "${PROVIDER}" == "kubeconfig" && "${CONTEXT}" == "${KUBECONFIG_CONTEXT_DEFAULT}" ]]; then
    # A kubeconfig run on this context starts the minikube profile itself when
    # none is running (see _ensureKubeconfigClusterAndPublicHost), but this
    # teardown is a separate invocation and cannot tell who started it. The
    # local provider's cluster lives on the same profile, so while a local
    # record names the profile it is kept: deleting it would destroy that
    # cluster and leave its record behind. Otherwise it goes too. No --purge:
    # that would take every other minikube profile with it. Read into a
    # variable so a listing that fails stops the teardown instead of reading
    # as "no local record".
    local_profile_owner="$(_recordedClusterUuid "${CONTEXT}" local)"
    if [[ -n "${local_profile_owner}" ]]; then
      echo "==> Keeping minikube profile ${CONTEXT}: the local cluster recorded as ${CONTEXT} runs on it. Only the kubeconfig deployment was removed."
    else
      echo "==> Deleting minikube profile ${CONTEXT}..."
      "${MINIKUBE_BIN}" delete "--profile=${CONTEXT}"
    fi
  fi
  echo "==> Cluster teardown completed."
  exit 0
fi

# Any run on minikube may create the profile, and the profile keeps its
# --insecure-registry setting for later smoke runs, so every such run reads the
# gateway. Teardown has already exited above.
if [[ "${PROVIDER}" == "local" || ( "${PROVIDER}" == "kubeconfig" && "${CONTEXT}" == "${KUBECONFIG_CONTEXT_DEFAULT}" ) ]]; then
  _resolveSmokeRegistryGateway
fi

deploy_extra_args=()
case "${FAST_MODE}" in
  "")
    deploy_extra_args+=("--build" "--clean")
    ;;
  --fast-code)
    deploy_extra_args+=("--build")
    echo "==> Fast-code mode: skipping --clean; will roll out rebuilt workloads after deploy."
    echo "    NOTE: kubectl apply does not prune removed resources. Rerun without --fast-code to reset."
    ;;
  --fast-config)
    echo "==> Fast-config mode: skipping --clean and --build."
    echo "    NOTE: the stable release images are reused."
    echo "    NOTE: existing images are reused; kubectl apply does not prune removed resources."
    ;;
esac

if [[ "${PROVIDER}" == "local" ]]; then
  MINIKUBE_PROFILE="${LOCAL_CLUSTER_NAME}"
elif [[ "${PROVIDER}" == "kubeconfig" && "${CONTEXT}" == "${KUBECONFIG_CONTEXT_DEFAULT}" ]]; then
  MINIKUBE_PROFILE="${CONTEXT}"
fi
if [[ -n "${MINIKUBE_PROFILE}" ]] \
  && "${MINIKUBE_BIN}" status "--profile=${MINIKUBE_PROFILE}" >/dev/null 2>&1; then
  MINIKUBE_PROFILE_WAS_RUNNING="true"
fi

if [[ "${PROVIDER}" == "kubeconfig" ]]; then
  _ensureKubeconfigClusterAndPublicHost
fi

# A run with no fast mode deploys with --clean, and only that deploy wipes. Only
# a running minikube profile has data to wipe: a cluster this run is about to
# create has none.
if [[ -z "${FAST_MODE}" ]]; then
  if [[ "${PROVIDER}" == "local" ]] \
    && "${MINIKUBE_BIN}" status "--profile=${LOCAL_CLUSTER_NAME}" >/dev/null 2>&1; then
    # The local provider's cluster is the minikube profile its context names.
    KUBE_CONTEXT="${LOCAL_CLUSTER_NAME}"
    _wipeMinikubeDeploymentData "${LOCAL_CLUSTER_NAME}"
  elif [[ "${PROVIDER}" == "kubeconfig" && "${CONTEXT}" == "${KUBECONFIG_CONTEXT_DEFAULT}" ]]; then
    # The minikube context names the minikube profile. Any other kubeconfig
    # context is a cluster this script did not create, and is never wiped.
    KUBE_CONTEXT="${CONTEXT}"
    _wipeMinikubeDeploymentData "${CONTEXT}"
  fi
fi

echo "==> Deploying Lumeflow to the ${PROVIDER} cluster..."
CLUSTER_ID="$(_recordedClusterUuid "${CLUSTER_NAME}" "${PROVIDER}")"
if [[ -n "${CLUSTER_ID}" && -n "${MINIKUBE_PROFILE}" && "${MINIKUBE_PROFILE_WAS_RUNNING}" != "true" ]]; then
  # The record outlived its minikube profile (a reboot, `minikube stop` or
  # `minikube delete`). A redeploy provisions nothing, so it would wait on a
  # kube API that is not there; the record goes, through `clusters delete`
  # (tearing down an absent profile succeeds), and the cluster is created again.
  echo "==> The recorded ${PROVIDER} cluster ${CLUSTER_NAME} (${CLUSTER_ID}) has no running minikube profile ${MINIKUBE_PROFILE}; deleting the record and creating it again..."
  _runLumectlClusters \
    delete \
    "${CLUSTER_NAME}" \
    "--provider=${PROVIDER}" \
    "--yolo-confirm=${PROVIDER}:${CLUSTER_NAME}"
  CLUSTER_ID=""
fi
if [[ -n "${CLUSTER_ID}" ]]; then
  # A redeploy replays the record's namespace, while the wipe, the port-forward
  # and the launchers below use ${NAMESPACE}. A cluster recorded before the
  # control namespace became `actgraph` (in `lumeflow-local` or `lumeflow-demo`)
  # would be redeployed where none of them look, and the SDK's default
  # Security Controller target would still not resolve on it, so the run
  # refuses rather than redeploying it.
  recorded_namespace="$(_recordedClusterNamespace "${CLUSTER_NAME}" "${PROVIDER}")"
  if [[ -n "${recorded_namespace}" && "${recorded_namespace}" != "${NAMESPACE}" ]]; then
    teardown_command="./lumecode/actgraph/runtime/v1/demo/run_cluster_smoke_tests.sh teardown --provider=${PROVIDER}"
    if [[ "${PROVIDER}" == "kubeconfig" ]]; then
      teardown_command+=" --context=${CONTEXT}"
    fi
    echo "ERROR: existing cluster ${CLUSTER_NAME} is in namespace ${recorded_namespace}; tear it down first (${teardown_command})" >&2
    exit 1
  fi
fi
if [[ -n "${CLUSTER_ID}" ]]; then
  # The record holds every deploy input `create` used; a redeploy takes only
  # this run's credential (added by _runLumectl on gke) and image and clean
  # overrides.
  echo "==> Redeploying the recorded ${PROVIDER} cluster ${CLUSTER_NAME} (${CLUSTER_ID})..."
  _runLumectlClusters \
    redeploy \
    "${CLUSTER_NAME}" \
    "--provider=${PROVIDER}" \
    ${deploy_extra_args[@]+"${deploy_extra_args[@]}"}
elif [[ "${PROVIDER}" == "local" ]]; then
  echo "==> Creating the local cluster..."
  _runLumectlClusters \
    create \
    --provider=local \
    ${INSECURE_REGISTRY_ARGS[@]+"${INSECURE_REGISTRY_ARGS[@]}"} \
    "--namespace=${NAMESPACE}" \
    "${EXECUTOR_ARGS[@]}" \
    "${WORKLOAD_IDENTITY_ARGS[@]}" \
    --oci-registry-type=gcr \
    ${deploy_extra_args[@]+"${deploy_extra_args[@]}"}
elif [[ "${PROVIDER}" == "kubeconfig" ]]; then
  # `create` creates nothing here: it runs the preflight, which refuses a
  # cluster ActGraph cannot deploy onto, then deploys.
  # --oci-registry-type=gcr: the same registry the local run pulls from. See
  # _ensureKubeconfigClusterAndPublicHost for why, and for what a self-hosted
  # install does instead.
  # --ephemeral-substrate: minikube's default StorageClass is the in-tree
  # hostPath provisioner, which cannot run the substrate volume's fsGroup pass.
  echo "==> Running the kubeconfig preflight against the ${CONTEXT} cluster and deploying..."
  _runLumectlClusters \
    create \
    --provider=kubeconfig \
    "--context=${CONTEXT}" \
    "--public-host=${KUBECONFIG_PUBLIC_HOST}" \
    "--namespace=${NAMESPACE}" \
    --oci-registry-type=gcr \
    --ephemeral-substrate \
    "${EXECUTOR_ARGS[@]}" \
    "${WORKLOAD_IDENTITY_ARGS[@]}" \
    ${deploy_extra_args[@]+"${deploy_extra_args[@]}"}
else
  echo "==> Creating the gke cluster..."
  _runLumectlClusters \
    create \
    "${USER_NAME}" \
    --provider=gke \
    "--namespace=${NAMESPACE}" \
    "--subnetwork-name=$(_managedSubnetworkName)" \
    --oci-registry-type=gcr \
    "${EXECUTOR_ARGS[@]}" \
    "${WORKLOAD_IDENTITY_ARGS[@]}" \
    ${deploy_extra_args[@]+"${deploy_extra_args[@]}"}
fi
if [[ -z "${CLUSTER_ID}" ]]; then
  CLUSTER_ID="$(_recordedClusterUuid "${CLUSTER_NAME}" "${PROVIDER}")"
fi
if [[ -z "${CLUSTER_ID}" ]]; then
  echo "ERROR: lumectl clusters list shows no ${PROVIDER} cluster named ${CLUSTER_NAME} after the deploy." >&2
  exit 1
fi
echo "==> ${PROVIDER} cluster ${CLUSTER_NAME} is ${CLUSTER_ID}"

echo "==> Resolving ${PROVIDER} launch context..."
if [[ "${PROVIDER}" == "kubeconfig" ]]; then
  # Nothing to resolve: the context and the public host came in on the command
  # line, because this script did not create the cluster they name.
  KUBE_CONTEXT="${CONTEXT}"
  PUBLIC_HOST="${KUBECONFIG_PUBLIC_HOST}"
else
  if [[ "${PROVIDER}" == "local" ]]; then
    launch_output="$(_runLumectlClusters print-launch-command --provider=local "${EXECUTOR_ARGS[@]}")"
  else
    launch_output="$(
      _runLumectlClusters \
        print-launch-command \
        --provider=gke \
        "--namespace=${NAMESPACE}" \
        "--cluster-name=${USER_NAME}" \
        "--subnetwork-name=$(_managedSubnetworkName)" \
        --oci-registry-type=gcr \
        "${EXECUTOR_ARGS[@]}"
    )"
  fi
  KUBE_CONTEXT="$(_resolveContextFromLaunchOutput "${launch_output}")"
  PUBLIC_HOST="$(_resolvePublicHostFromLaunchOutput "${launch_output}")"
fi

if [[ "${FAST_MODE}" == "--fast-code" ]]; then
  # Restart application workloads to pick up rebuilt images (which share a floating tag).
  # Exclusions:
  # - flow-db: an in-memory CRDB seeded once by the near-immutable
  #   flow-db-bootstrap-cluster Job. Restarting it wipes the seeded cluster_id row
  #   and causes flow-server to fail with FAILED_PRECONDITION on job submission.
  # - opnet-substrate-replica{0,1,2}: braft raft quorum. Restarting all three at once
  #   loses quorum for the entire rollout window and can leave the cluster leaderless
  #   (peers stuck in reconnect backoff). Use a --clean run if substrate code changed.
  fast_code_restart_exclude=(
    "flow-db"
    "opnet-substrate-replica0"
    "opnet-substrate-replica1"
    "opnet-substrate-replica2"
  )
  kubectl_auth_args=("--context=${KUBE_CONTEXT}")
  if [[ "${PROVIDER}" == "gke" ]]; then
    _ensureGkeAccessToken
    kubectl_auth_args+=("--token=${GCLOUD_ACCESS_TOKEN}")
  fi
  echo "==> Rolling out application Deployments in ${NAMESPACE} (excluding: ${fast_code_restart_exclude[*]})..."
  mapfile -t all_deployments < <(
    "${KUBECTL_BIN}" "${kubectl_auth_args[@]}" -n "${NAMESPACE}" \
      get deployments -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
  )
  restart_targets=()
  for dep in "${all_deployments[@]}"; do
    [[ -z "${dep}" ]] && continue
    skip=false
    for excluded in "${fast_code_restart_exclude[@]}"; do
      if [[ "${dep}" == "${excluded}" ]]; then
        skip=true
        break
      fi
    done
    if [[ "${skip}" == "true" ]]; then
      echo "    Skipping ${dep} (stateful/quorum; --fast-code must not restart in parallel)."
      continue
    fi
    restart_targets+=("deployment/${dep}")
  done
  if [[ "${#restart_targets[@]}" -gt 0 ]]; then
    "${KUBECTL_BIN}" "${kubectl_auth_args[@]}" -n "${NAMESPACE}" rollout restart "${restart_targets[@]}"
    for target in "${restart_targets[@]}"; do
      "${KUBECTL_BIN}" "${kubectl_auth_args[@]}" -n "${NAMESPACE}" rollout status "${target}" --timeout=600s
    done
  else
    echo "    No deployments to restart."
  fi
fi

_verifyRetiredNodePortsClosed "${PUBLIC_HOST}"

# Every provider the same way: the gateway's Service, port-forwarded with the
# same kubectl context (and, on gke, token) the rest of this script uses.
mapfile -t port_forward_auth_args < <(_kubectlAuthArgs)
trap '_stopClusterApiPortForward' EXIT
_startClusterApiPortForward "${NAMESPACE}" "${port_forward_auth_args[@]}"

if [[ "${COMMAND}" == "reliability_test" ]]; then
  echo "==> Running OpNet Braft reliability test..."
  set +e
  "${OPNET_RELIABILITY_TEST_BIN}" \
    --build \
    "--cluster-api-url=${CLUSTER_API_URL}" \
    "--kubectl-context=${KUBE_CONTEXT}" \
    "--namespace=${NAMESPACE}" \
    "--provider=${PROVIDER}" \
    "--cluster-id=${CLUSTER_ID}" \
    ${RELIABILITY_ARGS[@]+"${RELIABILITY_ARGS[@]}"}
  reliability_status=$?
  set -e
  exit "${reliability_status}"
fi

even_odd_status=0
sdk_build_status=0
scatter_gather_status=0
promise_status=0
langgraph_status=0

set +e
_runSmokeScript \
  "even-odd" \
  "${EVEN_ODD_SMOKE_TEST_BIN}" \
  "${CLUSTER_API_URL}"
even_odd_status=$?
# The SDK build smoke test pushes to the registry container on this machine,
# which only a minikube cluster can pull from. So it runs on local and on the
# minikube kubeconfig context, never on gke, and is skipped on any other
# kubeconfig context. It is called directly: it builds its own images. It
# reaches the job through the cluster API, as the other smoke tests do.
sdk_build_result=""
if [[ "${PROVIDER}" == "kubeconfig" && "${CONTEXT}" != "${KUBECONFIG_CONTEXT_DEFAULT}" ]]; then
  echo "==> Skipping sdk-build smoke test: context ${CONTEXT} is not minikube, so its nodes cannot reach the registry on this machine."
  sdk_build_result="SKIP"
elif [[ "${PROVIDER}" != "gke" ]]; then
  echo "==> Running sdk-build smoke test..."
  # The profile is the one the deploy used: on local the context
  # print-launch-command named, on kubeconfig the minikube context.
  if _checkSmokeRegistryTools \
    && _checkProfileTrustsSmokeRegistry "${KUBE_CONTEXT}" \
    && _startSmokeRegistry; then
    "${SDK_BUILD_SMOKE_TEST_BIN}" \
      "--cluster-api-url=${CLUSTER_API_URL}" \
      "--cluster-id=${CLUSTER_ID}" \
      "--push-url=${SMOKE_REGISTRY_PUSH_URL}" \
      "--pull-url=${SMOKE_REGISTRY_PULL_URL}"
    sdk_build_status=$?
  else
    sdk_build_status=1
  fi
  sdk_build_result="$(_passOrFail "${sdk_build_status}")"
fi
_runSmokeScript \
  "scatter-gather" \
  "${SCATTER_GATHER_SMOKE_TEST_BIN}" \
  "${CLUSTER_API_URL}"
scatter_gather_status=$?
_runSmokeScript \
  "promise" \
  "${PROMISE_SMOKE_TEST_BIN}" \
  "${CLUSTER_API_URL}"
promise_status=$?
_runSmokeScript \
  "langgraph" \
  "${LANGGRAPH_SMOKE_TEST_BIN}" \
  "${CLUSTER_API_URL}"
langgraph_status=$?
set -e

smoke_summary="even-odd=$(_passOrFail "${even_odd_status}")"
if [[ -n "${sdk_build_result}" ]]; then
  smoke_summary="${smoke_summary} sdk-build=${sdk_build_result}"
fi
smoke_summary="${smoke_summary} scatter-gather=$(_passOrFail "${scatter_gather_status}") promise=$(_passOrFail "${promise_status}") langgraph=$(_passOrFail "${langgraph_status}")"
if [[ "${even_odd_status}" -eq 0 && "${sdk_build_status}" -eq 0 && "${scatter_gather_status}" -eq 0 && "${promise_status}" -eq 0 && "${langgraph_status}" -eq 0 ]]; then
  echo "==> Cluster smoke tests passed: ${smoke_summary}"
  exit 0
fi

echo "==> Cluster smoke tests failed: ${smoke_summary}"
exit 1
