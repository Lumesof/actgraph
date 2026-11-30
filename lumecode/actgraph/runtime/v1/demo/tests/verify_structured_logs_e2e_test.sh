#!/usr/bin/env bash
# Exercises the assertion half of verify_structured_logs_e2e.sh against a fake
# kubectl, with no cluster.
#
# The script it covers spent a release reading Deployments that no longer
# existed and nothing noticed, because nothing built or ran it. This test runs
# its collection and assertion stages end to end -- once on a fixture that
# should pass, then once per failure it is supposed to catch, each time
# asserting the specific message. A check that only ever sees a passing fixture
# proves the script exits zero, not that it can fail.
set -euo pipefail

SCRIPT_PATH="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/actgraph/runtime/v1/demo/verify_structured_logs_e2e.sh"
WORK_DIR="$(mktemp -d)"
FIXTURE_DIR="${WORK_DIR}/fixtures"
BIN_DIR="${WORK_DIR}/bin"
mkdir -p "${FIXTURE_DIR}" "${BIN_DIR}"

NAMESPACE="lumeflow-local"
OPERATOR_NAMESPACE="lumeflow-local-operators"
APP_ID="smoke-test-even-odd-1756512000"

# The fake stores Pod lists as the JSON `kubectl get pods` really returns and
# renders them through the one jsonpath the script asks for. It refuses any
# other `-o` form, `-o json` included.
#
# Answering `get` with pre-formatted names regardless of `-o` is what let the
# script's jsonpath expression go completely unverified: switching it to
# `-o json` kept the test green while a live run would have tried to
# `kubectl logs '{'`. Pinning the expression here is the only place that
# mismatch can be caught without a cluster.
cat >"${BIN_DIR}/kubectl" <<'FAKE_KUBECTL'
#!/usr/bin/env bash
set -euo pipefail
namespace=""
mode=""
selector=""
pod=""
container=""
output=""
# `port-forward svc/cluster-api :80` -- the smoke run's way to the gateway.
# Recorded, said as kubectl says it, and up until the script stops it.
for arg in "$@"; do
  if [[ "${arg}" == "port-forward" ]]; then
    printf '%s\n' "$@" >"${VERIFY_PORT_FORWARD_ARGS_FILE:-/dev/null}"
    echo "Forwarding from 127.0.0.1:18080 -> 8080"
    echo "$$" >"${VERIFY_PORT_FORWARD_PID_FILE:-/dev/null}"
    exec sleep 300
  fi
done
while [[ $# -gt 0 ]]; do
  case "$1" in
    -n) namespace="$2"; shift ;;
    -l) selector="$2"; shift ;;
    -c) container="$2"; shift ;;
    -o) output="$2"; shift ;;
    get) mode="get" ;;
    logs) mode="logs"; pod="$2"; shift ;;
    *) ;;
  esac
  shift
done
_key() { printf '%s' "$1" | tr -c 'A-Za-z0-9' '_'; }
if [[ "${mode}" == "get" ]]; then
  expected_output='jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'
  if [[ "${output}" != "${expected_output}" ]]; then
    echo "fake kubectl: unsupported output form -o ${output}" >&2
    echo "              this fake answers only: -o ${expected_output}" >&2
    exit 1
  fi
  fixture="${VERIFY_FIXTURE_DIR}/pods__$(_key "${namespace}")__$(_key "${selector}")"
  [[ -f "${fixture}" ]] || { echo "fake kubectl: no fixture ${fixture}" >&2; exit 1; }
  # What `{range .items[*]}{.metadata.name}{"\n"}{end}` evaluates to: each
  # item's name, one per line, nothing at all for an empty item list.
  jq -r '.items[] | .metadata.name' "${fixture}"
  exit 0
fi
if [[ -n "${output}" ]]; then
  echo "fake kubectl: logs takes no -o form, got ${output}" >&2
  exit 1
fi
fixture="${VERIFY_FIXTURE_DIR}/logs__$(_key "${pod}")__$(_key "${container}")"
[[ -f "${fixture}" ]] || { echo "fake kubectl: no fixture ${fixture}" >&2; exit 1; }
cat "${fixture}"
FAKE_KUBECTL
chmod +x "${BIN_DIR}/kubectl"

function _key() {
  printf '%s' "$1" | tr -c 'A-Za-z0-9' '_'
}

function _writePods() {
  local namespace="$1"
  local selector="$2"
  shift 2
  # Stored in the shape the API server returns, so the fake renders the
  # script's jsonpath rather than being handed its answer.
  printf '%s\n' "$@" \
    | jq -R -s -c 'split("\n") | map(select(. != "")) | {items: map({metadata: {name: .}})}' \
    >"${FIXTURE_DIR}/pods__$(_key "${namespace}")__$(_key "${selector}")"
}

function _logPath() {
  echo "${FIXTURE_DIR}/logs__$(_key "$1")__$(_key "$2")"
}

# Rebuilt from scratch before every case so a mutation in one case cannot leak
# into the next. The operator namespace is a parameter so the same fixture set
# can be laid down under the name the script derives and under a name only an
# explicit --operator-namespace can reach.
function _writeFixtures() {
  local operatorNamespace="${1:-${OPERATOR_NAMESPACE}}"
  rm -f "${FIXTURE_DIR}"/*
  _writePods "${NAMESPACE}" "app=flow-server" "flow-server-0"
  _writePods "${NAMESPACE}" "app=executor-control" "executor-control-0"
  _writePods "${NAMESPACE}" "app=opnet-server" "opnet-server-0"
  _writePods "${NAMESPACE}" "app=config-query-server" "config-query-server-0"
  _writePods "${NAMESPACE}" "opnet-substrate-cluster=opnet-substrate" \
    "opnet-substrate-replica0-0"
  _writePods "${operatorNamespace}" "app=lumeflow-operator" "even-odd-sorter-0"

  # A deliberate non-JSON first line: real Pod output carries pre-configuration
  # noise, and the script has to tolerate it without losing the records after.
  cat >"$(_logPath flow-server-0 flow-server)" <<EOF
Starting flow server, logging not configured yet
{"timestamp":"2026-08-30T00:00:01.000000Z","severity":"INFO","logger":"lumecode.actgraph.runtime.v1.flow_server.flow_server","message":"SubmitJob received","event":"lumeflow.flow.submit_job.received","rpc.method":"SubmitJob","lumesof.cluster_id":"11111111-1111-1111-1111-111111111111","lumesof.app_id":"${APP_ID}","service.name":"flow-server","service.instance.id":"flow-server:7"}
{"timestamp":"2026-08-30T00:00:02.000000Z","severity":"INFO","logger":"lumecode.actgraph.runtime.v1.flow_server.flow_server","message":"SubmitJob completed","event":"lumeflow.flow.submit_job.completed","rpc.method":"SubmitJob","lumesof.cluster_id":"11111111-1111-1111-1111-111111111111","lumesof.job_id":"22222222-2222-2222-2222-222222222222","lumesof.app_id":"${APP_ID}","service.name":"flow-server","service.instance.id":"flow-server:7"}
{"timestamp":"2026-08-30T00:00:03.000000Z","severity":"INFO","logger":"lumecode.actgraph.runtime.v1.flow_server.flow_server","message":"Launching operator workload","lumesof.executor_id":"33333333-3333-3333-3333-333333333333","lumesof.operator_name":"even-odd-sorter","service.name":"flow-server","service.instance.id":"flow-server:7"}
EOF

  cat >"$(_logPath executor-control-0 executor-control)" <<EOF
{"timestamp":"2026-08-30T00:00:04.000000Z","severity":"INFO","logger":"lumecode.actgraph.runtime.v1.executor.executor_control_service","message":"ExecutorControlService Launch done status=RUNNING","event":"lumeflow.executor.launch.completed","rpc.method":"Launch","lumesof.executor_id":"33333333-3333-3333-3333-333333333333","service.name":"executor-control","service.instance.id":"executor-control:9"}
EOF

  cat >"$(_logPath opnet-server-0 opnet-server)" <<EOF
{"timestamp":"2026-08-30T00:00:05.000000Z","severity":"INFO","logger":"lumecode.actgraph.runtime.v1.opnet.opnet_controller","message":"OpNet controller ready","service.name":"opnet-server","service.instance.id":"opnet-server:11"}
EOF

  cat >"$(_logPath config-query-server-0 config-query-server)" <<EOF
{"timestamp":"2026-08-30T00:00:06.000000Z","severity":"INFO","logger":"lumecode.actgraph.runtime.v1.config_query_server.config_query_server","message":"Config query server ready","service.name":"config-query-server","service.instance.id":"config-query-server:13"}
EOF

  # JsonStderrLogSink shape, interleaved with the raw glog output brpc and
  # braft write straight to stderr.
  cat >"$(_logPath opnet-substrate-replica0-0 opnet-substrate)" <<EOF
I20260830 00:00:07.000000 1 raft_node.cpp:100] node become leader
{"timestamp":"2026-08-30T00:00:07.000000+00:00","severity":"INFO","message":"Braft substrate ready","file":"opnet_substrate_main.cc","line":319,"service.name":"opnet-substrate","service.instance.id":"opnet-substrate:1"}
EOF

  cat >"$(_logPath even-odd-sorter-0 opnet-sidecar)" <<EOF
{"timestamp":"2026-08-30T00:00:08.000000+00:00","severity":"INFO","message":"Sidecar publish stream established","file":"braft_opnet_sidecar_main.cc","line":204,"service.name":"braft-opnet-sidecar.even-odd-sorter","service.instance.id":"braft-opnet-sidecar:1"}
EOF

  # JsonLogFormatter shape, with the identity Operator.runMain derives: the
  # service name is built from the operator *class*, not the DAG operator name,
  # and the instance id carries the Pod's hostname. The first line is the
  # pre-configuration noise a real Python process writes before runMain runs.
  cat >"$(_logPath even-odd-sorter-0 operator)" <<EOF
Resolving sidecar socket, logging not configured yet
{"timestamp":"2026-08-30T00:00:09.000000Z","severity":"INFO","logger":"lumecode.actgraph.runtime.v1.operator.operator","message":"Operator publish stream established","service.name":"lumeflow-operator.EvenOddSyncSorterOperator","service.instance.id":"lumeflow-operator.EvenOddSyncSorterOperator:even-odd-sorter-0:1"}
EOF
}

# Deliberately passes no --operator-namespace. The script's own
# `${NAMESPACE}-operators` default is the one constant in it restated from
# `OPERATOR_NAMESPACE_SUFFIX`, and every case here running with the flag set
# would leave that default the only untested line in the file.
function _runScript() {
  PATH="${BIN_DIR}:${PATH}" \
  VERIFY_FIXTURE_DIR="${FIXTURE_DIR}" \
  "${SCRIPT_PATH}" \
    --context=fake \
    "--namespace=${NAMESPACE}" \
    --app-id-prefix=smoke-test-even-odd- \
    "--output-dir=${WORK_DIR}/out" \
    --skip-create \
    --skip-deploy \
    --skip-smoke \
    "$@"
}

function _expectPass() {
  local description="$1"
  shift
  local log="${WORK_DIR}/pass.log"
  rm -rf "${WORK_DIR}/out"
  if ! _runScript "$@" >"${log}" 2>&1; then
    echo "FAIL: script rejected ${description}" >&2
    cat "${log}" >&2
    exit 1
  fi
  grep -F -- 'Structured logging E2E verification passed.' "${log}" >/dev/null
  echo "  ok: ${description} passes"
}

# Applies one mutation, then requires the script to fail *and* to say why. The
# message is asserted because an exit code alone would also be satisfied by the
# script failing for an unrelated reason.
function _expectFailure() {
  local description="$1"
  local expected="$2"
  local mutate="$3"
  local log="${WORK_DIR}/fail.log"

  _writeFixtures
  eval "${mutate}"
  rm -rf "${WORK_DIR}/out"
  if _runScript "${@:4}" >"${log}" 2>&1; then
    echo "FAIL: script accepted a fixture with ${description}" >&2
    cat "${log}" >&2
    exit 1
  fi
  if ! grep -F -- "${expected}" "${log}" >/dev/null; then
    echo "FAIL: ${description} did not report '${expected}'" >&2
    cat "${log}" >&2
    exit 1
  fi
  echo "  ok: ${description} fails with '${expected}'"
}

echo "==> verify_structured_logs_e2e.sh assertion coverage"
_writeFixtures
_expectPass "a well-formed fixture under the derived operator namespace"

# The flag has to work too, or the escape hatch for a cluster whose operator
# namespace is not `<control>-operators` is the untested path instead.
_writeFixtures "renamed-operators"
_expectPass "a well-formed fixture under an explicit operator namespace" \
  --operator-namespace=renamed-operators

_expectFailure "a flow-server stream with no operator_name" \
  "missing operator_name attribute" \
  'grep -v lumesof.operator_name "$(_logPath flow-server-0 flow-server)" >"${WORK_DIR}/tmp" \
     && mv "${WORK_DIR}/tmp" "$(_logPath flow-server-0 flow-server)"'

_expectFailure "a flow-server stream whose app_id is from another run" \
  "missing app_id attribute" \
  'sed -i "s/smoke-test-even-odd-/local-demo-/g" "$(_logPath flow-server-0 flow-server)"'

_expectFailure "a flow-server record with no service.name" \
  "flow-server records are missing required common fields" \
  'sed -i "s/\"service.name\":\"flow-server\",//" "$(_logPath flow-server-0 flow-server)"'

# An empty identity value, not a missing key. A service named "" is a service
# a log backend cannot attribute, and it satisfies a type check.
_expectFailure "a flow-server record whose service.name is empty" \
  "flow-server records are missing required common fields" \
  'sed -i "s/\"service.name\":\"flow-server\"/\"service.name\":\"\"/" "$(_logPath flow-server-0 flow-server)"'

_expectFailure "a braft substrate record whose service.instance.id is empty" \
  "braft substrate records are missing required common fields" \
  'sed -i "s/\"service.instance.id\":\"opnet-substrate:1\"/\"service.instance.id\":\"\"/" \
     "$(_logPath opnet-substrate-replica0-0 opnet-substrate)"'

_expectFailure "an executor-control stream with no launch event" \
  "missing executor launch event" \
  'sed -i "s/lumeflow.executor.launch.completed/lumeflow.executor.launch.begin/" \
     "$(_logPath executor-control-0 executor-control)"'

_expectFailure "a sidecar stream that is not JSON" \
  "emitted no JSON log lines" \
  'echo "plain sidecar line" >"$(_logPath even-odd-sorter-0 opnet-sidecar)"'

_expectFailure "a braft substrate record with no source file" \
  "braft substrate records are missing required common fields" \
  'sed -i "s/\"file\":\"opnet_substrate_main.cc\",//" \
     "$(_logPath opnet-substrate-replica0-0 opnet-substrate)"'

_expectFailure "an operator namespace with no operator Pods" \
  "no Pods match app=lumeflow-operator in namespace ${OPERATOR_NAMESPACE}" \
  '_writePods "${OPERATOR_NAMESPACE}" "app=lumeflow-operator"'

_expectFailure "an operator container that produced nothing" \
  "operator Pod stdout produced no output at all" \
  ': >"$(_logPath even-odd-sorter-0 operator)"'

_expectFailure "an operator container that writes only plain text" \
  "emitted no JSON log lines" \
  'echo "2026-08-30 00:00:09,000 INFO operator Operator publish stream established" \
     >"$(_logPath even-odd-sorter-0 operator)"'

_expectFailure "an operator record with no service.instance.id" \
  "operator records are missing required common fields" \
  'sed -i "s/,\"service.instance.id\":\"[^\"]*\"//" \
     "$(_logPath even-odd-sorter-0 operator)"'

# The identity has to be the one runMain derives, not merely present: a record
# carrying the sidecar's service name would satisfy every common-field check
# above while proving nothing about the operator process.
_expectFailure "an operator record whose service.name is not an operator name" \
  "missing operator service.name derived from the operator class" \
  'sed -i "s/lumeflow-operator.EvenOddSyncSorterOperator/braft-opnet-sidecar.even-odd-sorter/g" \
     "$(_logPath even-odd-sorter-0 operator)"'

# The smoke stage: it reaches the cluster only through its cluster API, over a
# port-forward started after the deploy, and hands the smoke run that URL --
# never --public-host, which the smoke launcher refuses. The forward is stopped
# when the script exits.
cat >"${BIN_DIR}/smoke_test.sh" <<'FAKE_SMOKE'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${VERIFY_SMOKE_ARGS_FILE}"
echo "SMOKE TEST PASSED (100/100 assertions passed)"
FAKE_SMOKE
chmod +x "${BIN_DIR}/smoke_test.sh"
smoke_args="${WORK_DIR}/smoke_args.txt"
port_forward_args="${WORK_DIR}/port_forward_args.txt"
port_forward_pid="${WORK_DIR}/port_forward_pid.txt"
_writeFixtures
rm -rf "${WORK_DIR}/out"
if ! PATH="${BIN_DIR}:${PATH}" \
  VERIFY_FIXTURE_DIR="${FIXTURE_DIR}" \
  LUMEFLOW_KUBECTL_BIN="${BIN_DIR}/kubectl" \
  LUMEFLOW_SMOKE_TEST_BIN="${BIN_DIR}/smoke_test.sh" \
  VERIFY_SMOKE_ARGS_FILE="${smoke_args}" \
  VERIFY_PORT_FORWARD_ARGS_FILE="${port_forward_args}" \
  VERIFY_PORT_FORWARD_PID_FILE="${port_forward_pid}" \
  "${SCRIPT_PATH}" \
    --context=fake \
    "--namespace=${NAMESPACE}" \
    --app-id-prefix=smoke-test-even-odd- \
    "--output-dir=${WORK_DIR}/out" \
    --image-tag=test-tag \
    --cluster-id=5a0c1000-0000-4000-8000-0000000000dd \
    --skip-create \
    --skip-deploy \
    >"${WORK_DIR}/smoke.log" 2>&1; then
  echo "FAIL: the run with the smoke stage failed" >&2
  cat "${WORK_DIR}/smoke.log" >&2
  exit 1
fi
grep -Fx -- '--cluster-api-url=http://127.0.0.1:18080' "${smoke_args}" >/dev/null \
  || { echo "FAIL: the smoke run was not given the forwarded cluster API URL" >&2; cat "${smoke_args}" >&2; exit 1; }
if grep -F -- '--public-host' "${smoke_args}" >/dev/null; then
  echo "FAIL: the smoke run was given --public-host" >&2
  cat "${smoke_args}" >&2
  exit 1
fi
grep -Fx -- '--unique-app-id' "${smoke_args}" >/dev/null
grep -Fx -- '--image-tag=test-tag' "${smoke_args}" >/dev/null
# The smoke launcher has no default cluster: it is given the cluster's UUID.
grep -Fx -- '--cluster-id=5a0c1000-0000-4000-8000-0000000000dd' "${smoke_args}" >/dev/null
for expected in --context=fake -n "${NAMESPACE}" port-forward svc/cluster-api :80; do
  grep -Fx -- "${expected}" "${port_forward_args}" >/dev/null \
    || { echo "FAIL: the port-forward lacks ${expected}" >&2; cat "${port_forward_args}" >&2; exit 1; }
done
if kill -0 "$(cat "${port_forward_pid}")" 2>/dev/null; then
  echo "FAIL: the port-forward outlived the script" >&2
  kill "$(cat "${port_forward_pid}")" 2>/dev/null || true
  exit 1
fi
grep -F -- 'Structured logging E2E verification passed.' "${WORK_DIR}/smoke.log" >/dev/null
echo "  ok: the smoke stage runs over the forwarded cluster API and stops the forward"

echo "==> verify_structured_logs_e2e.sh assertion coverage passed"
