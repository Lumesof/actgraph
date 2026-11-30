#!/usr/bin/env bash
set -euo pipefail

wrapper_path="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/actgraph/runtime/v1/demo/manage_gke_cluster.sh"
# The wrapper has no default project; every case below runs against this one.
export PROJECT_ID=test-project
tmpdir="$(mktemp -d)"
args_file="${tmpdir}/args.txt"
fake_cli="${tmpdir}/fake_lumectl.sh"
fake_bin="${tmpdir}/bin"
mkdir -p "${fake_bin}"

# The flags lumectl retired since shapes size the cluster (CLUSTER_SHAPES_DESIGN.md
# section 9). The fake CLI below validates nothing, so without this check a
# wrapper could pin an invocation the real CLI would reject.
function _assertNoRetiredGkeFlags() {
  local recorded_args="$1"
  if grep -Eq -- '^--(executor-operator-|opnet-quorum|flow-db-ha-profile|opnet-zone-spread-policy|topology-requested-zones|topology-resolved-zones|machine-type|node-count)' "${recorded_args}"; then
    echo "FAIL: a retired sizing flag is forwarded; the shape sets every size" >&2
    cat "${recorded_args}" >&2
    exit 1
  fi
}

cat >"${fake_cli}" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$@" > "${LUMEFLOW_WRAPPER_ARGS_FILE}"
EOF
chmod +x "${fake_cli}"

cat >"${fake_bin}/gcloud" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == "auth" && "${2:-}" == "print-access-token" ]]; then
  printf '%s\n' "${FAKE_GCLOUD_TOKEN:-token-123}"
  exit "${FAKE_GCLOUD_EXIT_CODE:-0}"
fi
exit 2
EOF
chmod +x "${fake_bin}/gcloud"

PROJECT_ID=test-project \
ZONE=us-central1-b \
REGION=us-central1 \
CLUSTER_NAME=test-gke \
MACHINE_TYPE=e2-standard-8 \
NODE_COUNT=3 \
NAMESPACE=lumeflow-demo \
NETWORK_NAME=default \
TOPOLOGY_REGION=us-central1 \
OPNET_ZONE_SPREAD_POLICY=strict \
USER=test-user \
PATH="${fake_bin}:${PATH}" \
LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  create

grep -Fx -- 'clusters' "${args_file}" >/dev/null
grep -Fx -- 'create' "${args_file}" >/dev/null
# `create` names the cluster as its argument, right after the command.
if [[ "$(sed -n 3p "${args_file}")" != "test-gke" ]]; then
  echo "FAIL: create does not name test-gke as its argument" >&2
  cat "${args_file}" >&2
  exit 1
fi
if grep -F -- '--cluster-name' "${args_file}" >/dev/null; then
  echo "FAIL: create no longer takes --cluster-name" >&2
  exit 1
fi
grep -Fx -- '--provider=gke' "${args_file}" >/dev/null
grep -Fx -- '--project-id=test-project' "${args_file}" >/dev/null
grep -Fx -- '--zone=us-central1-b' "${args_file}" >/dev/null
grep -Fx -- '--topology-region=us-central1' "${args_file}" >/dev/null
grep -Fx -- '--network-name=default' "${args_file}" >/dev/null
grep -Fx -- '--subnetwork-name=test-user-k8s-subnet' "${args_file}" >/dev/null
grep -Fx -- '--gcloud-access-token=token-123' "${args_file}" >/dev/null
# A shape sizes a GKE cluster and lumectl has none of these flags, so the
# wrapper must forward none of them even when the old MACHINE_TYPE, NODE_COUNT
# and OPNET_ZONE_SPREAD_POLICY variables are still exported, as they are above.
_assertNoRetiredGkeFlags "${args_file}"
# Kubernetes is the only executor, so the wrapper forwards no executor
# selection flag.
if grep -F -- '--executor-type' "${args_file}" >/dev/null; then
  echo "FAIL: --executor-type no longer exists and must not be forwarded" >&2
  exit 1
fi

PROJECT_ID=test-project \
CLUSTER_NAME=test-gke \
NETWORK_NAME=default \
USER=test-user \
PATH="${fake_bin}:${PATH}" \
LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  create

if grep -F -- '--executor-type' "${args_file}" >/dev/null; then
  echo "FAIL: --executor-type no longer exists and must not be forwarded" >&2
  exit 1
fi
# An unset option must not become an empty flag value: lumectl would read
# `--executor-runtime-class=` as an explicit override of the provider default.
if grep -F -- '--executor-runtime-class' "${args_file}" >/dev/null; then
  echo "an unset EXECUTOR_RUNTIME_CLASS must not be forwarded" >&2
  exit 1
fi
# No SHAPE: lumectl's own default, test, applies.
if grep -F -- '--shape' "${args_file}" >/dev/null; then
  echo "an unset SHAPE must not be forwarded" >&2
  exit 1
fi

SHAPE=standard \
EXECUTOR_OPERATOR_NODE_POOL=lumeflow-operators \
EXECUTOR_OPERATOR_POD_RANGE_NAME=test-gke-operator-pods \
EXECUTOR_SIDECAR_IMAGE=registry.example/sidecar@sha256:abc \
EXECUTOR_RUNTIME_CLASS=gvisor \
EXECUTOR_OPERATOR_CPU_REQUEST=250m \
EXECUTOR_SIDECAR_CPU_REQUEST=500m \
EXECUTOR_SIDECAR_MEMORY_REQUEST=1Gi \
EXECUTOR_SIDECAR_CPU_LIMIT=2 \
EXECUTOR_SIDECAR_MEMORY_LIMIT=4Gi \
PROJECT_ID=test-project \
CLUSTER_NAME=test-gke \
NETWORK_NAME=default \
USER=test-user \
PATH="${fake_bin}:${PATH}" \
LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  create

grep -Fx -- '--shape=standard' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-image=registry.example/sidecar@sha256:abc' "${args_file}" >/dev/null
grep -Fx -- '--executor-runtime-class=gvisor' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-cpu-request=500m' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-memory-request=1Gi' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-cpu-limit=2' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-memory-limit=4Gi' "${args_file}" >/dev/null
_assertNoRetiredGkeFlags "${args_file}"

missing_bin="${tmpdir}/missing-bin"
mkdir -p "${missing_bin}"
for command in bash dirname sed tr whoami; do
  ln -s "/usr/bin/${command}" "${missing_bin}/${command}"
done
if PATH="${missing_bin}" USER=test-user "${wrapper_path}" create >"${tmpdir}/missing.out" 2>&1; then
  exit 1
fi
grep -F -- "gcloud auth login" "${tmpdir}/missing.out" >/dev/null

if PATH="${fake_bin}:${PATH}" FAKE_GCLOUD_EXIT_CODE=1 "${wrapper_path}" create >"${tmpdir}/failed.out" 2>&1; then
  exit 1
fi
grep -F -- "gcloud auth login" "${tmpdir}/failed.out" >/dev/null

if PATH="${fake_bin}:${PATH}" FAKE_GCLOUD_TOKEN=' ' "${wrapper_path}" create >"${tmpdir}/empty.out" 2>&1; then
  exit 1
fi
grep -F -- "gcloud auth login" "${tmpdir}/empty.out" >/dev/null

# --- print-launch-command names the cluster with --cluster-name, which it prints as create's argument ---
CLUSTER_NAME=test-gke \
PATH="${fake_bin}:${PATH}" \
LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  print-launch-command
grep -Fx -- 'print-launch-command' "${args_file}" >/dev/null
grep -Fx -- '--cluster-name=test-gke' "${args_file}" >/dev/null

# --- redeploy and delete name the recorded cluster and pass only the token ---
for action in redeploy delete; do
  CLUSTER_NAME=test-gke \
  PATH="${fake_bin}:${PATH}" \
  LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
  LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
  "${wrapper_path}" \
    "${action}" \
    --yolo-confirm=gke:test-gke

  expected="$(printf '%s\n' clusters "${action}" test-gke --provider=gke --gcloud-access-token=token-123 --yolo-confirm=gke:test-gke)"
  if [[ "$(cat "${args_file}")" != "${expected}" ]]; then
    echo "unexpected ${action} argv:" >&2
    cat "${args_file}" >&2
    exit 1
  fi
done

# --- up is gone: create provisions and deploys -------------------------------
: >"${args_file}"
if PATH="${fake_bin}:${PATH}" LUMEFLOW_LUMECTL_BIN="${fake_cli}" LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" "${wrapper_path}" up >/dev/null 2>&1; then
  echo "FAIL: up was accepted" >&2
  exit 1
fi
if [[ -s "${args_file}" ]]; then
  echo "FAIL: up reached lumectl" >&2
  exit 1
fi
