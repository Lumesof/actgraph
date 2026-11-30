#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

EVEN_ODD_PREFIX="us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumecode-lumeflow-runtime-v1"
SCATTER_GATHER_PREFIX="us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumecode-apps-scatter_gather_smoketest"
IMAGE_TAG="$(whoami)-latest"
BUILD=false
CLUSTER_API_URL=""
KUBECTL_CONTEXT=""
NAMESPACE=""
PROVIDER=""
RELIABILITY_ARGS=()

PUBLISH_TARGETS=(
  "//lumecode/actgraph/runtime/v1/operator:even_odd_sync_sorter_operator_publish"
  "//lumecode/actgraph/runtime/v1/operator:even_odd_sync_verifier_operator_publish"
  "//lumecode/test_apps/scatter_gather_smoketest:entrypoint_operator_publish"
  "//lumecode/test_apps/scatter_gather_smoketest:lcm_calculator_operator_publish"
  "//lumecode/test_apps/scatter_gather_smoketest:gcd_calculator_operator_publish"
  "//lumecode/test_apps/scatter_gather_smoketest:product_calculator_operator_publish"
)

function _usage() {
  cat <<EOF
Usage: launch_test.sh --cluster-api-url=<url> \\
  --kubectl-context=<context> --namespace=<namespace> --provider=<local|gke> \\
  [--build] [reliability runner arguments]

The workloads reach the cluster only through --cluster-api-url, its cluster
API. For a local or self-hosted cluster, port-forward its gateway:

  kubectl -n <namespace> port-forward svc/cluster-api 8080:80
  --cluster-api-url=http://127.0.0.1:8080
EOF
}

function _resolveCanonicalImageRef() {
  local image_ref="$1"
  if [[ "${image_ref}" == *"@sha256:"* ]]; then
    echo "${image_ref}"
    return
  fi
  local image_repo="${image_ref%:*}"
  local image_tag="${image_ref##*:}"
  local registry_host="${image_repo%%/*}"
  local registry_path="${image_repo#*/}"
  local access_token
  access_token="$(gcloud auth application-default print-access-token)"
  local digest
  digest="$(
    curl -fsSI \
      -H "Authorization: Bearer ${access_token}" \
      -H 'Accept: application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json' \
      "https://${registry_host}/v2/${registry_path}/manifests/${image_tag}" |
      tr -d '\r' |
      awk 'tolower($1)=="docker-content-digest:" {print $2}'
  )"
  if [[ -z "${digest}" ]]; then
    echo "ERROR: failed to resolve canonical digest for ${image_ref}" >&2
    return 1
  fi
  echo "${image_repo}@${digest}"
}

for arg in "$@"; do
  case "${arg}" in
    --build) BUILD=true ;;
    --cluster-api-url=*) CLUSTER_API_URL="${arg#*=}" ;;
    --flow-server=*|--config-service=*|--public-host=*|--tls-ca-cert-path=*)
      echo "ERROR: ${arg%%=*} no longer selects a cluster: the reliability test reaches a cluster only through its cluster API and dials no Flow Server, Config Query or NodePort target. Pass --cluster-api-url instead." >&2
      echo "       For a local or self-hosted cluster: kubectl -n <namespace> port-forward svc/cluster-api 8080:80, then --cluster-api-url=http://127.0.0.1:8080." >&2
      exit 1
      ;;
    --kubectl-context=*) KUBECTL_CONTEXT="${arg#*=}" ;;
    --namespace=*) NAMESPACE="${arg#*=}" ;;
    --provider=*) PROVIDER="${arg#*=}" ;;
    -h|--help) _usage; exit 0 ;;
    *) RELIABILITY_ARGS+=("${arg}") ;;
  esac
done

for required in CLUSTER_API_URL KUBECTL_CONTEXT NAMESPACE PROVIDER; do
  if [[ -z "${!required}" ]]; then
    echo "ERROR: --$(tr '[:upper:]_' '[:lower:]-' <<<"${required}") is required" >&2
    exit 1
  fi
done
if [[ "${PROVIDER}" != "local" && "${PROVIDER}" != "gke" ]]; then
  echo "ERROR: --provider must be local or gke" >&2
  exit 1
fi

if [[ "${BUILD}" == "true" ]]; then
  echo "==> Building and publishing reliability workload images..."
  for target in "${PUBLISH_TARGETS[@]}"; do
    (cd "${REPO_ROOT}" && bazel run "${target}")
  done
fi

sorter_image="${EVEN_ODD_PREFIX}-operator-even_odd_sync_sorter_operator_image:${IMAGE_TAG}"
verifier_image="${EVEN_ODD_PREFIX}-operator-even_odd_sync_verifier_operator_image:${IMAGE_TAG}"
entrypoint_image="${SCATTER_GATHER_PREFIX}-entrypoint_operator_image:${IMAGE_TAG}"
lcm_image="${SCATTER_GATHER_PREFIX}-lcm_calculator_operator_image:${IMAGE_TAG}"
gcd_image="${SCATTER_GATHER_PREFIX}-gcd_calculator_operator_image:${IMAGE_TAG}"
product_image="${SCATTER_GATHER_PREFIX}-product_calculator_operator_image:${IMAGE_TAG}"

if [[ "${PROVIDER}" == "gke" ]]; then
  sorter_image="$(_resolveCanonicalImageRef "${sorter_image}")"
  verifier_image="$(_resolveCanonicalImageRef "${verifier_image}")"
  entrypoint_image="$(_resolveCanonicalImageRef "${entrypoint_image}")"
  lcm_image="$(_resolveCanonicalImageRef "${lcm_image}")"
  gcd_image="$(_resolveCanonicalImageRef "${gcd_image}")"
  product_image="$(_resolveCanonicalImageRef "${product_image}")"
fi

cd "${REPO_ROOT}"
exec bazel run //lumecode/test_apps/opnet_reliability_test:launch_test_bin -- \
  "--cluster-api-url=${CLUSTER_API_URL}" \
  "--kubectl-context=${KUBECTL_CONTEXT}" \
  "--namespace=${NAMESPACE}" \
  "--provider=${PROVIDER}" \
  "--sorter-image=${sorter_image}" \
  "--verifier-image=${verifier_image}" \
  "--entrypoint-image=${entrypoint_image}" \
  "--lcm-image=${lcm_image}" \
  "--gcd-image=${gcd_image}" \
  "--product-image=${product_image}" \
  "${RELIABILITY_ARGS[@]}"
