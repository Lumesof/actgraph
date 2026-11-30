#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"

MIN_GCLOUD_TOKEN_TTL_SECS=900
GAR_PREFIX="us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumecode-lumeflow-runtime-v1"
SMOKE_TEST_PUBLISH_TARGETS=(
  "//lumecode/actgraph/runtime/v1/operator:even_odd_sync_sorter_operator_publish"
  "//lumecode/actgraph/runtime/v1/operator:even_odd_sync_verifier_operator_publish"
)
SMOKE_TEST_BINARY_TARGET="//lumecode/test_apps/smoke_test/even_odd:launch_test_bin"

BUILD=false
UNIQUE_APP_ID=false
ENABLE_DEBUG=false
CLUSTER_API_URL=""
CLUSTER_ID=""
APP_ID=""
SORTER_IMAGE=""
VERIFIER_IMAGE=""
IMAGE_TAG="$(whoami)-latest"

function _requireGcloudCredentialWithMinTtl() {
  local min_ttl_secs="$1"
  if [[ -z "${min_ttl_secs}" ]]; then
    min_ttl_secs=0
  fi

  if ! command -v gcloud >/dev/null 2>&1; then
    echo "ERROR: gcloud is not installed or not in PATH." >&2
    return 1
  fi

  if ! gcloud auth application-default print-access-token >/dev/null 2>&1; then
    echo "ERROR: no usable Application Default Credentials." >&2
    echo "Run: gcloud auth application-default login" >&2
    return 1
  fi
}

function _buildAndPublishSmokeImagesIfRequested() {
  local should_build="$1"
  if [[ "${should_build}" != "true" ]]; then
    return 0
  fi

  echo "==> Building and publishing smoke operator images via Bazel..."
  (
    cd "${REPO_ROOT}"
    for target in "${SMOKE_TEST_PUBLISH_TARGETS[@]}"; do
      _requireGcloudCredentialWithMinTtl "${MIN_GCLOUD_TOKEN_TTL_SECS}"
      echo "    bazel run ${target}"
      bazel run "${target}"
    done
  )
}

function _resolveDefaultSorterImage() {
  echo "${GAR_PREFIX}-operator-even_odd_sync_sorter_operator_image:${IMAGE_TAG}"
}

function _resolveDefaultVerifierImage() {
  echo "${GAR_PREFIX}-operator-even_odd_sync_verifier_operator_image:${IMAGE_TAG}"
}

function _resolveCanonicalImageRef() {
  local image_ref="$1"
  if [[ "${image_ref}" == *"@sha256:"* ]]; then
    echo "${image_ref}"
    return 0
  fi

  local image_repo="${image_ref%:*}"
  local image_tag="${image_ref##*:}"
  if [[ "${image_repo}" == "${image_ref}" || -z "${image_tag}" ]]; then
    echo "ERROR: image ref must include a tag or canonical digest: ${image_ref}" >&2
    return 1
  fi

  local registry_host="${image_repo%%/*}"
  local registry_path="${image_repo#*/}"
  local access_token
  access_token="$(gcloud auth application-default print-access-token)"

  local manifest_headers
  manifest_headers="$(
    curl -fsSI \
      -H "Authorization: Bearer ${access_token}" \
      -H 'Accept: application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json' \
      "https://${registry_host}/v2/${registry_path}/manifests/${image_tag}"
  )"
  local digest
  digest="$(
    tr -d '\r' <<<"${manifest_headers}" |
      awk 'tolower($1)=="docker-content-digest:" {print $2}'
  )"
  if [[ -z "${digest}" ]]; then
    echo "ERROR: failed to resolve canonical digest for ${image_ref}" >&2
    return 1
  fi
  echo "${image_repo}@${digest}"
}

function _usage() {
  cat <<EOF
Usage:
  ./lumecode/test_apps/smoke_test/even_odd/launch_test.sh \\
    --cluster-api-url=<url> \\
    [--enable-debug] \\
    [--cluster-id=<uuid>] \\
    [--app-id=<string>] \\
    [--unique-app-id] \\
    [--sorter-image=<image-ref>] \\
    [--verifier-image=<image-ref>] \\
    [--image-tag=<tag>] \\
    [--build]

--cluster-api-url is the cluster's cluster API. For a local or self-hosted
cluster, port-forward its gateway and pass the forwarded URL:

  kubectl -n <namespace> port-forward svc/cluster-api 8080:80
  --cluster-api-url=http://127.0.0.1:8080
EOF
}

function _refuseRetiredFlag() {
  local flag="$1"
  echo "ERROR: ${flag} no longer selects a cluster: the smoke test reaches a cluster only through its cluster API and dials no Flow Server, Config Query or NodePort target. Pass --cluster-api-url instead." >&2
  echo "       For a local or self-hosted cluster: kubectl -n <namespace> port-forward svc/cluster-api 8080:80, then --cluster-api-url=http://127.0.0.1:8080." >&2
  exit 1
}

for arg in "$@"; do
  case "$arg" in
    --cluster-api-url=*) CLUSTER_API_URL="${arg#*=}" ;;
    --public-host=*|--flow-server=*|--config-service=*|--tls|--no-tls|--tls-ca-cert-path=*)
      _refuseRetiredFlag "${arg%%=*}"
      ;;
    --enable-debug) ENABLE_DEBUG=true ;;
    --cluster-id=*) CLUSTER_ID="${arg#*=}" ;;
    --app-id=*) APP_ID="${arg#*=}" ;;
    --unique-app-id) UNIQUE_APP_ID=true ;;
    --sorter-image=*) SORTER_IMAGE="${arg#*=}" ;;
    --verifier-image=*) VERIFIER_IMAGE="${arg#*=}" ;;
    --image-tag=*) IMAGE_TAG="${arg#*=}" ;;
    --build) BUILD=true ;;
    -h|--help)
      _usage
      exit 0
      ;;
    *)
      echo "Unknown flag: $arg" >&2
      _usage
      exit 1
      ;;
  esac
done

if [[ "${UNIQUE_APP_ID}" == "true" ]]; then
  app_id_suffix="$(date +%s)"
  if [[ -n "${APP_ID}" ]]; then
    APP_ID="${APP_ID}-${app_id_suffix}"
  else
    APP_ID="smoke-test-even-odd-${app_id_suffix}"
  fi
  echo "==> Using unique app id: ${APP_ID}"
fi

if [[ -z "${CLUSTER_API_URL}" ]]; then
  echo "ERROR: --cluster-api-url is required." >&2
  _usage >&2
  exit 1
fi
# There is no default cluster: the UUID `lumectl clusters list` shows is how a
# `fake` cluster's fixed capability token is found.
if [[ -z "${CLUSTER_ID}" ]]; then
  echo "ERROR: --cluster-id is required (the UUID \`lumectl clusters list\` shows)." >&2
  _usage >&2
  exit 1
fi

if [[ -z "${SORTER_IMAGE}" ]]; then
  SORTER_IMAGE="$(_resolveDefaultSorterImage)"
fi
if [[ -z "${VERIFIER_IMAGE}" ]]; then
  VERIFIER_IMAGE="$(_resolveDefaultVerifierImage)"
fi

echo "==> Publishing smoke DAG operators..."
_buildAndPublishSmokeImagesIfRequested "${BUILD}"

SORTER_IMAGE="$(_resolveCanonicalImageRef "${SORTER_IMAGE}")"
VERIFIER_IMAGE="$(_resolveCanonicalImageRef "${VERIFIER_IMAGE}")"

echo "==> Running smoke test..."
LAUNCH_CMD=(
  bazel run "${SMOKE_TEST_BINARY_TARGET}" --
  "--cluster-api-url=${CLUSTER_API_URL}"
  "--sorter-image=${SORTER_IMAGE}"
  "--verifier-image=${VERIFIER_IMAGE}"
)
if [[ "${ENABLE_DEBUG}" == "true" ]]; then
  LAUNCH_CMD+=("--enable-debug")
fi
LAUNCH_CMD+=("--cluster-id=${CLUSTER_ID}")
if [[ -n "${APP_ID}" ]]; then
  LAUNCH_CMD+=("--app-id=${APP_ID}")
fi

(
  cd "${REPO_ROOT}"
  "${LAUNCH_CMD[@]}"
)
