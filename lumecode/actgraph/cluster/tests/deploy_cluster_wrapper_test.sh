#!/usr/bin/env bash
set -euo pipefail

wrapper_path="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/actgraph/runtime/v1/demo/deploy_cluster.sh"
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

# A fully specified deploy: every caller argument is forwarded verbatim.
LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  --context=minikube \
  --public-host=127.0.0.1 \
  --profile=local \
  --namespace=lumeflow-local \
  --build \
  --clean \
  --image-tag=test-tag

grep -Fx -- 'clusters' "${args_file}" >/dev/null
grep -Fx -- 'create' "${args_file}" >/dev/null
grep -Fx -- '--context=minikube' "${args_file}" >/dev/null
grep -Fx -- '--public-host=127.0.0.1' "${args_file}" >/dev/null
grep -Fx -- '--provider=local' "${args_file}" >/dev/null
grep -Fx -- '--namespace=lumeflow-local' "${args_file}" >/dev/null
grep -Fx -- '--build' "${args_file}" >/dev/null
grep -Fx -- '--clean' "${args_file}" >/dev/null
grep -Fx -- '--image-tag=test-tag' "${args_file}" >/dev/null
# Kubernetes is the only executor, and lumectl has no flag to select one.
if grep -F -- '--executor-type' "${args_file}" >/dev/null; then
  echo "FAIL: --executor-type no longer exists and must not be forwarded" >&2
  exit 1
fi
_assertNoRetiredSizingArgs "${args_file}"

# --- A minimal deploy adds nothing of its own ---------------------------------
LUMEFLOW_LUMECTL_BIN="${fake_cli}" \
LUMEFLOW_WRAPPER_ARGS_FILE="${args_file}" \
"${wrapper_path}" \
  --context=minikube \
  --public-host=127.0.0.1 \
  --profile=local \
  --namespace=lumeflow-local

grep -Fx -- '--provider=local' "${args_file}" >/dev/null
_assertNoRetiredSizingArgs "${args_file}"
if [[ "$(wc -l < "${args_file}")" != "6" ]]; then
  echo "FAIL: expected only clusters, create and the four caller arguments" >&2
  cat "${args_file}" >&2
  exit 1
fi
