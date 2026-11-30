#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

MIN_GCLOUD_TOKEN_TTL_SECS=900
GAR_PREFIX="us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumecode-apps-promise_smoketest"
SMOKE_TEST_PUBLISH_TARGETS=(
  "//lumecode/test_apps/promise_smoketest:entrypoint_operator_publish"
  "//lumecode/test_apps/promise_smoketest:chunk_worker_operator_publish"
  "//lumecode/test_apps/promise_smoketest:collector_operator_publish"
)
SMOKE_TEST_BINARY_TARGET="//lumecode/test_apps/promise_smoketest:launch_test_bin"

BUILD=false
UNIQUE_APP_ID=false
CLUSTER_API_URL=""
CLUSTER_ID=""
APP_ID=""
OWNER=""
MAX_CONCURRENCY=""
DOCUMENT_COUNT=""
SLOW_TASK_MS=""
ENTRYPOINT_IMAGE=""
CHUNK_WORKER_IMAGE=""
COLLECTOR_IMAGE=""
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

function _resolveDefaultEntrypointImage() {
  echo "${GAR_PREFIX}-entrypoint_operator_image:${IMAGE_TAG}"
}

function _resolveDefaultChunkWorkerImage() {
  echo "${GAR_PREFIX}-chunk_worker_operator_image:${IMAGE_TAG}"
}

function _resolveDefaultCollectorImage() {
  echo "${GAR_PREFIX}-collector_operator_image:${IMAGE_TAG}"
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
  ./lumecode/test_apps/promise_smoketest/launch_test.sh \\
    --cluster-api-url=<url> \\
    [--cluster-id=<uuid>] \\
    [--app-id=<string>] \\
    [--owner=<string>] \\
    [--unique-app-id] \\
    [--document-count=<int>] \\
    [--max-concurrency=<int>] \\
    [--slow-task-ms=<int>] \\
    [--entrypoint-image=<image-ref>] \\
    [--chunk-worker-image=<image-ref>] \\
    [--collector-image=<image-ref>] \\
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
    --enable-debug)
      echo "ERROR: --enable-debug is no longer supported: the cluster API has no option to keep a failed job's resources." >&2
      exit 1
      ;;
    --cluster-id=*) CLUSTER_ID="${arg#*=}" ;;
    --app-id=*) APP_ID="${arg#*=}" ;;
    --owner=*) OWNER="${arg#*=}" ;;
    --unique-app-id) UNIQUE_APP_ID=true ;;
    --document-count=*) DOCUMENT_COUNT="${arg#*=}" ;;
    --max-concurrency=*) MAX_CONCURRENCY="${arg#*=}" ;;
    --slow-task-ms=*) SLOW_TASK_MS="${arg#*=}" ;;
    --entrypoint-image=*) ENTRYPOINT_IMAGE="${arg#*=}" ;;
    --chunk-worker-image=*) CHUNK_WORKER_IMAGE="${arg#*=}" ;;
    --collector-image=*) COLLECTOR_IMAGE="${arg#*=}" ;;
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
    APP_ID="smoke-test-promise-${app_id_suffix}"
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
if [[ -z "${ENTRYPOINT_IMAGE}" ]]; then
  ENTRYPOINT_IMAGE="$(_resolveDefaultEntrypointImage)"
fi
if [[ -z "${CHUNK_WORKER_IMAGE}" ]]; then
  CHUNK_WORKER_IMAGE="$(_resolveDefaultChunkWorkerImage)"
fi
if [[ -z "${COLLECTOR_IMAGE}" ]]; then
  COLLECTOR_IMAGE="$(_resolveDefaultCollectorImage)"
fi
if [[ -z "${APP_ID}" ]]; then
  APP_ID="smoke-test-promise"
fi
if [[ -z "${OWNER}" ]]; then
  OWNER="smoke-test@example.com"
fi
if [[ -z "${DOCUMENT_COUNT}" ]]; then
  DOCUMENT_COUNT=20
fi
if [[ -z "${MAX_CONCURRENCY}" ]]; then
  MAX_CONCURRENCY=4
fi
if [[ -z "${SLOW_TASK_MS}" ]]; then
  # Past the substrate's default ack window of 60 s.
  SLOW_TASK_MS=75000
fi

echo "==> Publishing smoke DAG operators..."
_buildAndPublishSmokeImagesIfRequested "${BUILD}"

ENTRYPOINT_IMAGE="$(_resolveCanonicalImageRef "${ENTRYPOINT_IMAGE}")"
CHUNK_WORKER_IMAGE="$(_resolveCanonicalImageRef "${CHUNK_WORKER_IMAGE}")"
COLLECTOR_IMAGE="$(_resolveCanonicalImageRef "${COLLECTOR_IMAGE}")"

echo "==> Running smoke test..."
LAUNCH_CMD=(
  bazel run "${SMOKE_TEST_BINARY_TARGET}" --
  "--cluster-api-url=${CLUSTER_API_URL}"
  "--cluster-id=${CLUSTER_ID}"
  "--owner=${OWNER}"
  "--app-id=${APP_ID}"
  "--document-count=${DOCUMENT_COUNT}"
  "--max-concurrency=${MAX_CONCURRENCY}"
  "--slow-task-ms=${SLOW_TASK_MS}"
  "--entrypoint-image=${ENTRYPOINT_IMAGE}"
  "--chunk-worker-image=${CHUNK_WORKER_IMAGE}"
  "--collector-image=${COLLECTOR_IMAGE}"
)

(
  cd "${REPO_ROOT}"
  "${LAUNCH_CMD[@]}"
)
