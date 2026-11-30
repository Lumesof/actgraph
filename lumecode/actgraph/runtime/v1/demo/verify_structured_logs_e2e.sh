#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../../.." && pwd)"

SMOKE_TEST_BIN="${LUMEFLOW_SMOKE_TEST_BIN:-${REPO_ROOT}/lumecode/actgraph/runtime/v1/demo/smoke_test.sh}"
KUBECTL_BIN="${LUMEFLOW_KUBECTL_BIN:-kubectl}"
# The smoke app reaches the cluster only through its cluster API, over a
# port-forward to the gateway started after the deploy and stopped on exit.
# shellcheck source=cluster_api_port_forward.sh
source "${SCRIPT_DIR}/cluster_api_port_forward.sh"

KUBE_CONTEXT="minikube"
NAMESPACE="actgraph"
OPERATOR_NAMESPACE=""
PUBLIC_HOST=""
IMAGE_TAG="$(whoami)-latest"
# The app id `smoke_test/even_odd/launch_test.sh --unique-app-id` generates.
# A flag rather than a constant because a caller who passed their own --app-id
# to the smoke run has to be able to say so. The previous version of this check
# hardcoded `local-demo-`, which the smoke script stopped producing, so on a
# live run it would have failed loudly on an app id that was perfectly correct.
APP_ID_PREFIX="smoke-test-even-odd-"
BUILD=false
RUN_CREATE=true
RUN_DEPLOY=true
# The cluster's UUID, which the smoke run finds the cluster's fixed capability
# token by. Read from `lumectl clusters list` when not given.
CLUSTER_ID=""
RUN_SMOKE=true
OUTPUT_DIR=""

function _usage() {
  cat <<EOF
Usage:
  ./lumecode/actgraph/runtime/v1/demo/verify_structured_logs_e2e.sh \\
    [--context=<kubectl-context>] \\
    [--namespace=<namespace>] \\
    [--operator-namespace=<namespace>] \\
    [--public-host=<host-or-ip>] \\
    [--image-tag=<tag>] \\
    [--app-id-prefix=<prefix>] \\
    [--output-dir=<dir>] \\
    [--cluster-id=<uuid>] \\
    [--build] \\
    [--skip-create] \\
    [--skip-deploy] \\
    [--skip-smoke]

--skip-create skips the \`lumectl clusters create\` that provisions minikube and
deploys onto it; the cluster recorded under the --context name is then
redeployed, unless --skip-deploy skips that too. --cluster-id names the
cluster's UUID for the smoke run; without it the UUID \`lumectl clusters list\`
shows for the --context name is used.

Runs the local structured-logging verification flow and asserts that each Pod
emits one-line JSON on its own stdout/stderr carrying the expected structured
attributes.

There are no in-cluster OTEL collectors any more: GKE Cloud Logging ingests Pod
stdout directly, so Pod stdout is what this verifies. Every assertion below runs
against parsed JSON records rather than a scraped 'LogRecord #' debug dump.

Two record shapes are checked:

  * Python processes -- flow-server, executor-control, opnet-server,
    config-query-server and the operator container itself -- emit
    JsonLogFormatter records: top-level 'timestamp', 'severity', 'logger',
    'message', every bound structured attribute promoted to its own key, plus
    'service.name' and 'service.instance.id'.
  * The C++ opnet sidecar and the braft substrate emit JsonStderrLogSink
    records: 'timestamp', 'severity', 'message', 'file', 'line', 'service.name'
    and 'service.instance.id'.

Two consequences of reading Pod stdout instead of a collector are worth knowing
before this fails on you:

  * The Pods being asserted on must still exist. A collector retained records
    exported by Pods that were already gone; kubelet does not. Run this directly
    after the smoke test, before tearing the app or the cluster down.
  * The operator container's 'service.name' is derived by Operator.runMain from
    the operator *class*, as 'lumeflow-operator.<ClassName>', and not from the
    DAG operator name. The launch path injects nothing for it; the DAG name
    reaches Cloud Logging as the Pod's 'lumeflow-operator-name' label instead.
    'lumesof.app_id' and 'lumesof.operator_name' are bound by
    flow-server, and are asserted here against the flow-server stream where they
    live rather than against the operator's.
EOF
}

function _requireCommand() {
  local binary="$1"
  if ! command -v "${binary}" >/dev/null 2>&1; then
    echo "ERROR: ${binary} is required on PATH" >&2
    exit 1
  fi
}

function _kubectl() {
  local namespace="$1"
  shift
  kubectl --context="${KUBE_CONTEXT}" -n "${namespace}" "$@"
}

function _podNames() {
  local namespace="$1"
  local selector="$2"
  _kubectl "${namespace}" get pods -l "${selector}" \
    -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'
}

# Concatenates one container's output across every Pod matching a selector.
#
# Failing when the selector matches nothing is the point. The previous version
# of this check read Deployments that no longer exist, and the failure mode that
# has to stay loud is a source that is simply not there.
function _collectRawLines() {
  local namespace="$1"
  local selector="$2"
  local container="$3"
  local raw_path="$4"
  local description="$5"

  : >"${raw_path}"
  local pods
  pods="$(_podNames "${namespace}" "${selector}")"
  if [[ -z "${pods//[[:space:]]/}" ]]; then
    echo "ERROR: no Pods match ${selector} in namespace ${namespace} (${description})" >&2
    exit 1
  fi
  local pod
  while read -r pod; do
    [[ -n "${pod}" ]] || continue
    _kubectl "${namespace}" logs "${pod}" -c "${container}" >>"${raw_path}"
  done <<<"${pods}"

  if [[ ! -s "${raw_path}" ]]; then
    echo "ERROR: ${description} produced no output at all" >&2
    echo "       raw output: ${raw_path}" >&2
    exit 1
  fi
}

# Collects a container's output and keeps the lines that parse as JSON objects.
function _collectJsonLines() {
  local namespace="$1"
  local selector="$2"
  local container="$3"
  local out_path="$4"
  local description="$5"

  local raw_path="${out_path%.jsonl}.raw.log"
  _collectRawLines "${namespace}" "${selector}" "${container}" "${raw_path}" "${description}"

  # 'fromjson?' drops the lines that are not JSON instead of aborting, so a
  # stray pre-logging-setup line from a third-party library or from glog cannot
  # hide the records that matter. The counts are reported either way.
  jq -R -c 'fromjson? | select(type == "object")' <"${raw_path}" >"${out_path}"

  local raw_lines json_lines
  raw_lines="$(wc -l <"${raw_path}" | tr -d '[:space:]')"
  json_lines="$(wc -l <"${out_path}" | tr -d '[:space:]')"
  if [[ "${json_lines}" -eq 0 ]]; then
    echo "ERROR: ${description} emitted no JSON log lines (${raw_lines} raw lines)" >&2
    echo "       raw output: ${raw_path}" >&2
    exit 1
  fi
  echo "    Collected ${description}: ${json_lines}/${raw_lines} lines parsed as JSON"
}

# `type == "string"` alone is not enough for the fields that carry identity: a
# service emitting `"service.name":""` on every record would satisfy it while
# telling a log backend nothing. The type test still has to come first, because
# jq reads `null != ""` as true and an absent key would otherwise pass.
#
# `message` is the deliberate exception. An empty message is a poor log line but
# a legitimate one -- `logger.info("")` produces it -- and failing the whole run
# on it would be a false alarm about something this check does not police.
function _commonFieldsPredicate() {
  local predicate='(.timestamp | type) == "string" and .timestamp != ""'
  predicate="${predicate} and (.severity | type) == \"string\" and .severity != \"\""
  predicate="${predicate} and (.message | type) == \"string\""
  local field
  for field in "$@"; do
    predicate="${predicate} and (.[\"${field}\"] | type) == \"string\""
    predicate="${predicate} and .[\"${field}\"] != \"\""
  done
  echo "${predicate}"
}

function _commonFieldsDescription() {
  local description="timestamp, severity, message"
  local field
  for field in "$@"; do
    description="${description}, ${field}"
  done
  echo "${description}"
}

# Asserts the common envelope on *every* collected record, not merely on one.
# A single well-formed record only proves the formatter can run; a log backend
# ingests the whole stream, so the whole stream is what gets checked.
function _requireCommonFields() {
  local file_path="$1"
  local description="$2"
  shift 2
  local malformed
  malformed="$(jq -s -c "[.[] | select($(_commonFieldsPredicate "$@") | not)] | .[0:3]" "${file_path}")"
  if [[ "${malformed}" != "[]" ]]; then
    echo "ERROR: ${description} records are missing required common fields" >&2
    echo "       first offending records: ${malformed}" >&2
    exit 1
  fi
  echo "    Verified every ${description} record carries $(_commonFieldsDescription "$@")"
}

# Asserts that at least one collected record satisfies a jq predicate. Trailing
# arguments are passed to jq ahead of the filter, so a caller binds a value with
# --arg rather than splicing it into the filter text.
function _requireRecord() {
  local file_path="$1"
  local filter="$2"
  local description="$3"
  shift 3
  if ! jq -s -e "$@" "any(.[]; ${filter})" "${file_path}" >/dev/null; then
    echo "ERROR: missing ${description} in ${file_path}" >&2
    echo "       no record satisfies: ${filter}" >&2
    exit 1
  fi
  echo "    Verified ${description}"
}

for arg in "$@"; do
  case "$arg" in
    --context=*) KUBE_CONTEXT="${arg#*=}" ;;
    --namespace=*) NAMESPACE="${arg#*=}" ;;
    --operator-namespace=*) OPERATOR_NAMESPACE="${arg#*=}" ;;
    --public-host=*) PUBLIC_HOST="${arg#*=}" ;;
    --image-tag=*) IMAGE_TAG="${arg#*=}" ;;
    --app-id-prefix=*) APP_ID_PREFIX="${arg#*=}" ;;
    --output-dir=*) OUTPUT_DIR="${arg#*=}" ;;
    --cluster-id=*) CLUSTER_ID="${arg#*=}" ;;
    --build) BUILD=true ;;
    --skip-create) RUN_CREATE=false ;;
    --skip-deploy) RUN_DEPLOY=false ;;
    --skip-smoke) RUN_SMOKE=false ;;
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

_requireCommand kubectl
_requireCommand jq

if [[ -z "${OPERATOR_NAMESPACE}" ]]; then
  # The same name buildOperatorNamespace derives in
  # //lumecode/actgraph/cluster:kubernetes_executor_provisioning. The flag
  # exists so a caller never has to depend on this default agreeing with it.
  OPERATOR_NAMESPACE="${NAMESPACE}-operators"
fi

if [[ -z "${OUTPUT_DIR}" ]]; then
  OUTPUT_DIR="/tmp/lumeflow-structured-logs-e2e-$(date +%Y%m%d-%H%M%S)"
fi
mkdir -p "${OUTPUT_DIR}"

echo "==> Structured logging E2E output directory: ${OUTPUT_DIR}"
echo "==> Context=${KUBE_CONTEXT} namespace=${NAMESPACE} operator-namespace=${OPERATOR_NAMESPACE}"

function _runLumectl() {
  if [[ -n "${LUMEFLOW_LUMECTL_BIN:-}" ]]; then
    "${LUMEFLOW_LUMECTL_BIN}" "$@"
  else
    (cd "${REPO_ROOT}" && bazel run //lumecode/actgraph/lumectl:lumectl -- "$@")
  fi
}

deploy_overrides=("--image-tag=${IMAGE_TAG}" --clean)
if [[ "${BUILD}" == "true" ]]; then
  deploy_overrides+=(--build)
fi

if [[ "${RUN_CREATE}" == "true" ]]; then
  # One `create` provisions minikube, deploys onto it and records the cluster
  # under the --context name.
  echo "==> Creating the local cluster and deploying onto it..."
  CREATE_CMD=(
    ./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh create
    "--context=${KUBE_CONTEXT}"
    "--namespace=${NAMESPACE}"
    --oci-registry-type=none
    "${deploy_overrides[@]}"
  )
  if [[ -n "${PUBLIC_HOST}" ]]; then
    echo "==> Using public host: ${PUBLIC_HOST}"
    CREATE_CMD+=("--public-host=${PUBLIC_HOST}")
  fi
  (
    cd "${REPO_ROOT}"
    "${CREATE_CMD[@]}"
  )
elif [[ "${RUN_DEPLOY}" == "true" ]]; then
  # The recorded cluster, from its record, with this run's image and --clean.
  echo "==> Redeploying the local cluster ${KUBE_CONTEXT}..."
  (
    cd "${REPO_ROOT}"
    LOCAL_CLUSTER_NAME="${KUBE_CONTEXT}" \
      ./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh redeploy "${deploy_overrides[@]}"
  )
fi

if [[ "${RUN_SMOKE}" == "true" && -z "${CLUSTER_ID}" ]]; then
  CLUSTER_ID="$(
    _runLumectl --output json clusters list \
      | tail -n1 \
      | jq -r --arg name "${KUBE_CONTEXT}" \
        '.data.clusters[] | select(.name == $name and .provider == "local") | .clusterUuid'
  )"
  if [[ -z "${CLUSTER_ID}" ]]; then
    echo "ERROR: lumectl clusters list shows no local cluster named ${KUBE_CONTEXT}; pass --cluster-id." >&2
    exit 1
  fi
fi

if [[ "${RUN_SMOKE}" == "true" ]]; then
  trap '_stopClusterApiPortForward' EXIT
  _startClusterApiPortForward "${NAMESPACE}" "--context=${KUBE_CONTEXT}"
  echo "==> Running smoke test..."
  SMOKE_CMD=(
    "${SMOKE_TEST_BIN}"
    "--cluster-api-url=${CLUSTER_API_URL}"
    "--cluster-id=${CLUSTER_ID}"
    --unique-app-id
    "--image-tag=${IMAGE_TAG}"
  )
  if [[ "${BUILD}" == "true" ]]; then
    SMOKE_CMD+=(--build)
  fi
  (
    cd "${REPO_ROOT}"
    "${SMOKE_CMD[@]}"
  )
fi

FLOW_SERVER_LOG="${OUTPUT_DIR}/flow-server.jsonl"
EXECUTOR_CONTROL_LOG="${OUTPUT_DIR}/executor-control.jsonl"
OPNET_SERVER_LOG="${OUTPUT_DIR}/opnet-server.jsonl"
CONFIG_QUERY_SERVER_LOG="${OUTPUT_DIR}/config-query-server.jsonl"
OPNET_SUBSTRATE_LOG="${OUTPUT_DIR}/opnet-substrate.jsonl"
OPERATOR_SIDECAR_LOG="${OUTPUT_DIR}/opnet-sidecar.jsonl"
OPERATOR_LOG="${OUTPUT_DIR}/operator.jsonl"

echo "==> Collecting Pod stdout..."
_collectJsonLines "${NAMESPACE}" "app=flow-server" "flow-server" \
  "${FLOW_SERVER_LOG}" "flow-server Pod stdout"
_collectJsonLines "${NAMESPACE}" "app=executor-control" "executor-control" \
  "${EXECUTOR_CONTROL_LOG}" "executor-control Pod stdout"
_collectJsonLines "${NAMESPACE}" "app=opnet-server" "opnet-server" \
  "${OPNET_SERVER_LOG}" "opnet-server Pod stdout"
_collectJsonLines "${NAMESPACE}" "app=config-query-server" "config-query-server" \
  "${CONFIG_QUERY_SERVER_LOG}" "config-query-server Pod stdout"
_collectJsonLines "${NAMESPACE}" "opnet-substrate-cluster=opnet-substrate" "opnet-substrate" \
  "${OPNET_SUBSTRATE_LOG}" "braft substrate Pod stderr"
_collectJsonLines "${OPERATOR_NAMESPACE}" "app=lumeflow-operator" "opnet-sidecar" \
  "${OPERATOR_SIDECAR_LOG}" "opnet sidecar Pod stderr"
_collectJsonLines "${OPERATOR_NAMESPACE}" "app=lumeflow-operator" "operator" \
  "${OPERATOR_LOG}" "operator Pod stdout"

echo "==> Verifying flow-server structured attributes..."
_requireCommonFields "${FLOW_SERVER_LOG}" "flow-server" logger "service.name" "service.instance.id"
_requireRecord "${FLOW_SERVER_LOG}" \
  '.event == "lumeflow.flow.submit_job.completed"' "flow submit event"
_requireRecord "${FLOW_SERVER_LOG}" \
  '.["rpc.method"] == "SubmitJob"' "SubmitJob rpc.method"
_requireRecord "${FLOW_SERVER_LOG}" \
  '(.["lumesof.cluster_id"] // "") != ""' "cluster_id attribute"
_requireRecord "${FLOW_SERVER_LOG}" \
  '(.["lumesof.job_id"] // "") != ""' "job_id attribute"
_requireRecord "${FLOW_SERVER_LOG}" \
  '(.["lumesof.app_id"] // "") | startswith($prefix)' "app_id attribute" \
  --arg prefix "${APP_ID_PREFIX}"
_requireRecord "${FLOW_SERVER_LOG}" \
  '(.["lumesof.operator_name"] // "") != ""' "operator_name attribute"

echo "==> Verifying executor-control structured attributes..."
_requireCommonFields "${EXECUTOR_CONTROL_LOG}" "executor-control" logger "service.name" "service.instance.id"
_requireRecord "${EXECUTOR_CONTROL_LOG}" \
  '.event == "lumeflow.executor.launch.completed"' "executor launch event"
_requireRecord "${EXECUTOR_CONTROL_LOG}" \
  '(.["lumesof.executor_id"] // "") != ""' "executor_id attribute"

echo "==> Verifying the remaining Python service envelopes..."
_requireCommonFields "${OPNET_SERVER_LOG}" "opnet-server" logger "service.name" "service.instance.id"
_requireCommonFields "${CONFIG_QUERY_SERVER_LOG}" "config-query-server" logger "service.name" "service.instance.id"

echo "==> Verifying operator container structured attributes..."
# The workload half of the cluster, and the records a user reads first. Asserted
# with the same common-field predicate as the platform services, because the
# point of configuring the operator's logging in runMain is that one query shape
# reaches every Python process.
#
# The selector matches every operator Pod of the app, and their streams are
# concatenated. An operator that constructs itself and drives
# async_runUntilStopped directly -- the smoke test's verifier does -- keeps
# whatever logging its own main() configured and contributes no JSON here; the
# assertions below hold as long as the operators that do call runMain emit it.
_requireCommonFields "${OPERATOR_LOG}" "operator" logger "service.name" "service.instance.id"
_requireRecord "${OPERATOR_LOG}" \
  '(.["service.name"] // "") | startswith("lumeflow-operator.")' \
  "operator service.name derived from the operator class"

echo "==> Verifying C++ JSON stderr envelopes..."
_requireCommonFields "${OPERATOR_SIDECAR_LOG}" "opnet sidecar" file "service.name" "service.instance.id"
_requireRecord "${OPERATOR_SIDECAR_LOG}" \
  '(.line | type) == "number"' "opnet sidecar source line"
_requireCommonFields "${OPNET_SUBSTRATE_LOG}" "braft substrate" file "service.name" "service.instance.id"
_requireRecord "${OPNET_SUBSTRATE_LOG}" \
  '(.line | type) == "number"' "braft substrate source line"

echo "==> Structured logging E2E verification passed."
echo "    Collected records are under ${OUTPUT_DIR}"
