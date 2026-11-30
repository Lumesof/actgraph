#!/usr/bin/env bash
set -euo pipefail

wrapper_path="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh"
tmpdir="$(mktemp -d)"
args_file="${tmpdir}/args.txt"
fake_cli="${tmpdir}/fake_lumectl.sh"

# The invariant this wrapper has to hold: every size comes from the cluster's
# shape, so it forwards no retired sizing flag (CLUSTER_SHAPES_DESIGN.md
# section 9). The fake CLI below validates nothing, so without this check a
# wrapper could pin an invocation the real CLI would reject.
function _assertNoRetiredSizingArgs() {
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

LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  create

grep -Fx -- 'clusters' "${args_file}" >/dev/null
grep -Fx -- 'create' "${args_file}" >/dev/null
grep -Fx -- '--provider=local' "${args_file}" >/dev/null
# The shape sizes the cluster, and there is no executor selection flag to forward.
_assertNoRetiredSizingArgs "${args_file}"
if grep -F -- '--executor-type' "${args_file}" >/dev/null; then
  echo "FAIL: --executor-type no longer exists and must not be forwarded" >&2
  exit 1
fi

LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  print-launch-command

grep -Fx -- 'clusters' "${args_file}" >/dev/null
grep -Fx -- 'print-launch-command' "${args_file}" >/dev/null
grep -Fx -- '--provider=local' "${args_file}" >/dev/null
_assertNoRetiredSizingArgs "${args_file}"

# --- Unset kubernetes executor options forward nothing -----------------------
# An empty variable must not become an empty flag value: lumectl would treat
# `--executor-runtime-class=` as an explicit override of the provider default.
if grep -F -- '--executor-sidecar-image' "${args_file}" >/dev/null; then
  echo "FAIL: an unset EXECUTOR_SIDECAR_IMAGE must not be forwarded" >&2
  exit 1
fi
if grep -F -- '--executor-runtime-class' "${args_file}" >/dev/null; then
  echo "FAIL: an unset EXECUTOR_RUNTIME_CLASS must not be forwarded" >&2
  exit 1
fi
# Verbosity is off by default. An empty flag value would reach the renderer as an
# explicit setting and, worse, render `-v=` into the sidecar argv.
if grep -F -- '--executor-sidecar-vlog-level' "${args_file}" >/dev/null; then
  echo "FAIL: an unset EXECUTOR_SIDECAR_VLOG_LEVEL must not be forwarded" >&2
  exit 1
fi

# --- Set kubernetes executor options are forwarded ---------------------------
EXECUTOR_SIDECAR_IMAGE=registry.example/sidecar@sha256:abc \
EXECUTOR_RUNTIME_CLASS=gvisor \
EXECUTOR_OPERATOR_CPU_REQUEST=250m \
EXECUTOR_SIDECAR_CPU_REQUEST=500m \
EXECUTOR_SIDECAR_MEMORY_REQUEST=1Gi \
EXECUTOR_SIDECAR_CPU_LIMIT=2 \
EXECUTOR_SIDECAR_MEMORY_LIMIT=4Gi \
EXECUTOR_SIDECAR_VLOG_LEVEL=2 \
LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  create

grep -Fx -- '--executor-sidecar-image=registry.example/sidecar@sha256:abc' "${args_file}" >/dev/null
grep -Fx -- '--executor-runtime-class=gvisor' "${args_file}" >/dev/null
# A stale EXECUTOR_OPERATOR_CPU_REQUEST in the environment is not forwarded:
# the flag is retired.
grep -Fx -- '--executor-sidecar-cpu-request=500m' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-memory-request=1Gi' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-cpu-limit=2' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-memory-limit=4Gi' "${args_file}" >/dev/null
grep -Fx -- '--executor-sidecar-vlog-level=2' "${args_file}" >/dev/null
_assertNoRetiredSizingArgs "${args_file}"

# --- Caller arguments are forwarded verbatim after the wrapper's own ---------
# The wrapper does not validate: it forwards whatever the caller passed and
# lets lumectl's argparse accept or refuse it.
LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  create \
  --image-tag=test-tag

grep -Fx -- '--image-tag=test-tag' "${args_file}" >/dev/null
_assertNoRetiredSizingArgs "${args_file}"

# --- redeploy and delete name the recorded cluster and nothing else ----------
# They take no provisioning or executor flags: the record holds them.
for action in redeploy delete; do
  LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
  LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
  "${wrapper_path}" \
    "${action}" \
    --yolo-confirm=local:minikube

  expected="$(printf '%s\n' clusters "${action}" minikube --provider=local --yolo-confirm=local:minikube)"
  if [[ "$(cat "${args_file}")" != "${expected}" ]]; then
    echo "unexpected ${action} argv:" >&2
    cat "${args_file}" >&2
    exit 1
  fi
done

# --- up is gone: create provisions and deploys -------------------------------
: >"${args_file}"
if LUMEFLOW_LUMECTL_BIN="${fake_cli}" LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" "${wrapper_path}" up >/dev/null 2>&1; then
  echo "FAIL: up was accepted" >&2
  exit 1
fi
if [[ -s "${args_file}" ]]; then
  echo "FAIL: up reached lumectl" >&2
  exit 1
fi
