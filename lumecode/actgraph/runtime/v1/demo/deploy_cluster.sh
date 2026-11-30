#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"  # lumesof/

# `clusters deploy` is retired: one `clusters create` provisions (local, gke)
# or preflights (kubeconfig) the cluster, deploys onto it and records it. A
# recorded cluster is deployed again with `clusters redeploy <name>`.
if [[ -n "${LUMEFLOW_LUMECTL_BIN:-}" ]]; then
  CLUSTER_COMMAND=("${LUMEFLOW_LUMECTL_BIN}" clusters create)
else
  CLUSTER_COMMAND=(bazel run //lumecode/actgraph/lumectl:lumectl -- clusters create)
fi

TRANSLATED_ARGS=()
while (($# > 0)); do
  case "$1" in
    --profile=*)
      TRANSLATED_ARGS+=("--provider=${1#--profile=}")
      shift
      ;;
    --profile)
      TRANSLATED_ARGS+=("--provider" "$2")
      shift 2
      ;;
    *)
      TRANSLATED_ARGS+=("$1")
      shift
      ;;
  esac
done

# The operator resources, like every other size, come from the cluster's
# shape (`--shape`, default test), so nothing is added to the caller's arguments.
cd "${REPO_ROOT}"
"${CLUSTER_COMMAND[@]}" \
  ${TRANSLATED_ARGS[@]+"${TRANSLATED_ARGS[@]}"}
