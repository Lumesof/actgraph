#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"  # lumesof/

# Kubernetes operator executor rendering options. Empty means "not forwarded",
# so an unset variable leaves the command exactly as it was before this wrapper
# learned about them.
EXECUTOR_SIDECAR_IMAGE="${EXECUTOR_SIDECAR_IMAGE:-}"
EXECUTOR_RUNTIME_CLASS="${EXECUTOR_RUNTIME_CLASS:-}"
EXECUTOR_SIDECAR_CPU_REQUEST="${EXECUTOR_SIDECAR_CPU_REQUEST:-}"
EXECUTOR_SIDECAR_MEMORY_REQUEST="${EXECUTOR_SIDECAR_MEMORY_REQUEST:-}"
EXECUTOR_SIDECAR_CPU_LIMIT="${EXECUTOR_SIDECAR_CPU_LIMIT:-}"
EXECUTOR_SIDECAR_MEMORY_LIMIT="${EXECUTOR_SIDECAR_MEMORY_LIMIT:-}"
EXECUTOR_SIDECAR_VLOG_LEVEL="${EXECUTOR_SIDECAR_VLOG_LEVEL:-}"

function _appendKubernetesExecutorArgs() {
  local -n target_args="$1"
  local pair
  for pair in \
    "--executor-sidecar-image=${EXECUTOR_SIDECAR_IMAGE}" \
    "--executor-runtime-class=${EXECUTOR_RUNTIME_CLASS}" \
    "--executor-sidecar-cpu-request=${EXECUTOR_SIDECAR_CPU_REQUEST}" \
    "--executor-sidecar-memory-request=${EXECUTOR_SIDECAR_MEMORY_REQUEST}" \
    "--executor-sidecar-cpu-limit=${EXECUTOR_SIDECAR_CPU_LIMIT}" \
    "--executor-sidecar-memory-limit=${EXECUTOR_SIDECAR_MEMORY_LIMIT}" \
    "--executor-sidecar-vlog-level=${EXECUTOR_SIDECAR_VLOG_LEVEL}"; do
    if [[ "${pair}" != *= ]]; then
      target_args+=("${pair}")
    fi
  done
}

function _usage() {
  cat <<EOF
Usage:
  ./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh create
  ./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh redeploy
  ./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh delete
  ./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh reconcile-host-routing
  ./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh print-launch-command

create provisions minikube and deploys ActGraph onto it, and records the
cluster as LOCAL_CLUSTER_NAME (default minikube); redeploy and delete find it
by that name (delete needs --yolo-confirm=local:<name> without a terminal).

Kubernetes operator executor options, forwarded only when set:
  EXECUTOR_SIDECAR_IMAGE, EXECUTOR_RUNTIME_CLASS,
  EXECUTOR_SIDECAR_{CPU,MEMORY}_{REQUEST,LIMIT}, EXECUTOR_SIDECAR_VLOG_LEVEL

The operator resources, like every other size, come from the cluster's shape
(--shape, default test).
EOF
}

if [[ -n "${LUMEFLOW_LUMECTL_BIN:-}" ]]; then
  CLUSTER_COMMAND=("${LUMEFLOW_LUMECTL_BIN}" clusters)
else
  CLUSTER_COMMAND=(bazel run //lumecode/actgraph/lumectl:lumectl -- clusters)
fi

ACTION="${1:-}"
case "${ACTION}" in
  create|redeploy|delete|reconcile-host-routing|print-launch-command)
    ;;
  -h|--help|"")
    _usage
    exit 0
    ;;
  *)
    _usage
    exit 1
    ;;
esac

# `redeploy` and `delete` find the recorded cluster by name and take no
# provisioning flags; the local cluster is named after the kube context the
# local provider defaults to. `delete` also needs `--yolo-confirm=local:<name>`
# when no terminal is attached, forwarded from the caller's arguments.
LOCAL_CLUSTER_NAME="${LOCAL_CLUSTER_NAME:-minikube}"
case "${ACTION}" in
  redeploy|delete)
    CLI_ARGS=("${ACTION}" "${LOCAL_CLUSTER_NAME}" --provider=local)
    ;;
  *)
    CLI_ARGS=("${ACTION}" --provider=local)
    _appendKubernetesExecutorArgs CLI_ARGS
    ;;
esac

cd "${REPO_ROOT}"
"${CLUSTER_COMMAND[@]}" "${CLI_ARGS[@]}" "${@:2}"
