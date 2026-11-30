#!/usr/bin/env bash
set -euo pipefail

script_path="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/actgraph/runtime/v1/demo/validate_local_cluster_flow.sh"
tmpdir="$(mktemp -d)"
lumectl_args="${tmpdir}/lumectl_args.txt"
lumectl_delete_args="${tmpdir}/lumectl_delete_args.txt"
export LUMEFLOW_LUMECTL_DELETE_ARGS_FILE="${lumectl_delete_args}"
smoke_args="${tmpdir}/smoke_args.txt"

kubectl_args="${tmpdir}/kubectl_args.txt"

lumectl_create_args="${tmpdir}/lumectl_create_args.txt"
export LUMEFLOW_LUMECTL_CREATE_ARGS_FILE="${lumectl_create_args}"

# minikube is called by the cleanup's fallback, and for `status` when a cluster
# is recorded already, so a fake that records its argv and exits as told is all
# it needs to be. `status` is answered on its own: non-zero means the profile
# is not running.
minikube_fake="${tmpdir}/minikube.sh"
minikube_args="${tmpdir}/minikube_args.txt"
cat >"${minikube_fake}" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == "status" ]]; then
  printf '%s\n' "$@" >>"${LUMEFLOW_MINIKUBE_STATUS_ARGS_FILE:-/dev/null}"
  exit "${LUMEFLOW_FAKE_MINIKUBE_STATUS:-0}"
fi
printf '%s\n' "$@" >>"${LUMEFLOW_MINIKUBE_ARGS_FILE}"
exit "${LUMEFLOW_FAKE_MINIKUBE_EXIT:-0}"
EOF
chmod +x "${minikube_fake}"
export LUMEFLOW_MINIKUBE_BIN="${minikube_fake}"
export LUMEFLOW_MINIKUBE_ARGS_FILE="${minikube_args}"
: >"${minikube_args}"

lumectl_fake="${tmpdir}/lumectl.sh"
smoke_fake="${tmpdir}/smoke_test.sh"
kubectl_fake="${tmpdir}/kubectl.sh"

# kubectl stands in for the port-forward to the gateway: it records its argv,
# says where it forwards as kubectl does, and stays up until it is stopped.
cat >"${kubectl_fake}" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$@" >>"${LUMEFLOW_KUBECTL_ARGS_FILE}"
echo "$$" >"${LUMEFLOW_KUBECTL_PID_FILE}"
echo "Forwarding from 127.0.0.1:18080 -> 8080"
exec sleep 300
EOF
chmod +x "${kubectl_fake}"
export LUMEFLOW_KUBECTL_BIN="${kubectl_fake}"
export LUMEFLOW_KUBECTL_ARGS_FILE="${kubectl_args}"
export LUMEFLOW_KUBECTL_PID_FILE="${tmpdir}/kubectl.pid"

cat >"${lumectl_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${LUMEFLOW_LUMECTL_ARGS_FILE}"
# `clusters list` shows the one cluster `create` recorded, by the name its
# --context gave it and in the namespace its --namespace gave it (`actgraph`,
# the profile default, without one), under a fixed UUID; before a create it
# shows none.
if [[ "$*" == "--output json clusters list" ]]; then
  if [[ -s "${LUMEFLOW_LUMECTL_CREATE_ARGS_FILE}" ]]; then
    name="$(sed -n 's/^--context=//p' "${LUMEFLOW_LUMECTL_CREATE_ARGS_FILE}")"
    namespace="$(sed -n 's/^--namespace=//p' "${LUMEFLOW_LUMECTL_CREATE_ARGS_FILE}")"
    printf '{"data": {"clusters": [{"name": "%s", "provider": "local", "clusterUuid": "5a0c1000-0000-4000-8000-0000000000bb", "namespace": "%s"}]}}\n' "${name}" "${namespace:-actgraph}"
  else
    printf '{"data": {"clusters": []}}\n'
  fi
  exit 0
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "create" ]]; then
  printf '%s\n' "$@" >"${LUMEFLOW_LUMECTL_CREATE_ARGS_FILE}"
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "delete" ]]; then
  printf '%s\n' "$@" >"${LUMEFLOW_LUMECTL_DELETE_ARGS_FILE}"
  exit "${LUMEFLOW_FAKE_DELETE_EXIT:-0}"
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "print-launch-command" ]]; then
  cat <<OUT
[clusters print-launch-command] ==> Local cluster is ready.

Kubectl context: minikube
Namespace: actgraph
Public host: 192.168.49.2
Executor type: kubernetes
OUT
fi
EOF
chmod +x "${lumectl_fake}"

cat >"${smoke_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${LUMEFLOW_SMOKE_ARGS_FILE}"
EOF
chmod +x "${smoke_fake}"

# A --build run: the flag reaches both lumectl and the smoke test.
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_SMOKE_TEST_BIN="${smoke_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_SMOKE_ARGS_FILE="${smoke_args}" \
"${script_path}" \
  --build

grep -Fx -- 'clusters' "${lumectl_args}" >/dev/null
grep -Fx -- 'create' "${lumectl_args}" >/dev/null
# One create provisions and deploys: no deploy, up or print-launch-command.
if grep -E -- '^(deploy|up|print-launch-command)$' "${lumectl_args}" >/dev/null; then
  echo "FAIL: expected one create and nothing else before the smoke app" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
# The cleanup deletes the cluster by the name the deploy recorded it under,
# with the confirmation passed, since no terminal is attached.
expected_delete_args="$(printf '%s\n' clusters delete minikube --provider=local --yolo-confirm=local:minikube)"
if [[ "$(cat "${lumectl_delete_args}")" != "${expected_delete_args}" ]]; then
  echo "unexpected clusters delete argv:" >&2
  cat "${lumectl_delete_args}" >&2
  exit 1
fi
grep -Fx -- '--provider=local' "${lumectl_args}" >/dev/null
# create is given the context, so it records the cluster under the same name
# the cleanup uses.
grep -Fx -- '--context=minikube' "${lumectl_create_args}" >/dev/null
# The record was there, so minikube is never called directly.
if [[ -s "${minikube_args}" ]]; then
  echo "FAIL: did not expect a direct minikube call when the delete succeeded" >&2
  cat "${minikube_args}" >&2
  exit 1
fi

grep -Fx -- '--context=minikube' "${lumectl_args}" >/dev/null
grep -Fx -- '--namespace=actgraph' "${lumectl_args}" >/dev/null
grep -Fx -- '--oci-registry-type=gcr' "${lumectl_args}" >/dev/null
grep -Fx -- '--organization-id=22222222-2222-2222-2222-222222222222' "${lumectl_create_args}" >/dev/null
grep -Fx -- '--build' "${lumectl_args}" >/dev/null
grep -Fx -- '--clean' "${lumectl_args}" >/dev/null

# The smoke app is pointed at the gateway through the port-forward, and at
# nothing else: no node host, no Flow Server or Config Query target.
grep -Fx -- '--cluster-api-url=http://127.0.0.1:18080' "${smoke_args}" >/dev/null
# The UUID create recorded, read back from `clusters list`.
grep -Fx -- '--cluster-id=5a0c1000-0000-4000-8000-0000000000bb' "${smoke_args}" >/dev/null
grep -Fx -- '--build' "${smoke_args}" >/dev/null
if grep -E -- '^--(public-host|flow-server|config-service)=' "${smoke_args}" >/dev/null; then
  echo "FAIL: the smoke app must be given the cluster API URL and no direct target" >&2
  exit 1
fi
grep -Fx -- 'port-forward' "${kubectl_args}" >/dev/null
grep -Fx -- 'svc/cluster-api' "${kubectl_args}" >/dev/null
grep -Fx -- ':80' "${kubectl_args}" >/dev/null
grep -Fx -- 'actgraph' "${kubectl_args}" >/dev/null
grep -Fx -- '--context=minikube' "${kubectl_args}" >/dev/null
# The port-forward is stopped with the run: nothing is left forwarding.
if kill -0 "$(cat "${LUMEFLOW_KUBECTL_PID_FILE}")" 2>/dev/null; then
  echo "FAIL: the port-forward outlived the run" >&2
  exit 1
fi

# Kubernetes is the only executor, and lumectl has no flag to select one.
if grep -F -- '--executor-type' "${lumectl_args}" >/dev/null; then
  echo "FAIL: --executor-type no longer exists and must not be forwarded" >&2
  exit 1
fi

# --- A bare invocation carries the operator resource settings ----------------
# A bare invocation has to carry the required operator resource settings.
: >"${lumectl_args}"
: >"${lumectl_create_args}"
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_SMOKE_TEST_BIN="${smoke_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_SMOKE_ARGS_FILE="${smoke_args}" \
"${script_path}"

# The flag no longer exists; the wrapper must not forward it.
if grep -F -- '--executor-type' "${lumectl_args}" >/dev/null; then
  echo "FAIL: --executor-type no longer exists and must not be forwarded" >&2
  exit 1
fi
# The operator resources come from the cluster's shape; the retired flags must
# not be forwarded (lumectl no longer has them).
if grep -F -- '--executor-operator-' "${lumectl_args}" >/dev/null; then
  echo "FAIL: the retired --executor-operator-* flags must not be forwarded" >&2
  exit 1
fi

# --- The removed --executor-type flag is refused before lumectl runs ---------
: >"${lumectl_args}"
set +e
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_SMOKE_TEST_BIN="${smoke_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_SMOKE_ARGS_FILE="${smoke_args}" \
"${script_path}" \
  --executor-type=kubernetes \
  >"${tmpdir}/executor_type.out" 2>&1
status=$?
set -e
if [[ "${status}" -eq 0 ]]; then
  echo "FAIL: --executor-type=kubernetes was accepted instead of refused" >&2
  exit 1
fi
if ! grep -F -- 'Unknown flag: --executor-type=kubernetes' "${tmpdir}/executor_type.out" >/dev/null; then
  echo "FAIL: expected 'Unknown flag: --executor-type=kubernetes' in the output" >&2
  exit 1
fi
if [[ -s "${lumectl_args}" ]]; then
  echo "FAIL: --executor-type=kubernetes reached lumectl instead of being refused" >&2
  exit 1
fi

# Runs the script with the fakes and the extra arguments given; sets
# `run_status` and leaves the output in ${tmpdir}/run.out. The fakes' exit
# codes come from the exported LUMEFLOW_FAKE_* variables: an assignment in
# front of a function call does not reach the processes it starts.
function _runValidate() {
  : >"${lumectl_args}"
  : >"${lumectl_create_args}"
  : >"${lumectl_delete_args}"
  : >"${minikube_args}"
  set +e
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_SMOKE_TEST_BIN="${smoke_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  LUMEFLOW_SMOKE_ARGS_FILE="${smoke_args}" \
  "${script_path}" "$@" >"${tmpdir}/run.out" 2>&1
  run_status=$?
  set -e
}

# --- --context names the cluster create makes, records and the cleanup deletes
_runValidate --context=foo
if [[ "${run_status}" -ne 0 ]]; then
  echo "FAIL: the --context=foo run exited ${run_status}" >&2
  cat "${tmpdir}/run.out" >&2
  exit 1
fi
grep -Fx -- '--context=foo' "${lumectl_create_args}" >/dev/null
if grep -Fx -- '--context=minikube' "${lumectl_create_args}" >/dev/null; then
  echo "FAIL: create must make the profile --context names, not minikube" >&2
  exit 1
fi
expected_delete_args="$(printf '%s\n' clusters delete foo --provider=local --yolo-confirm=local:foo)"
if [[ "$(cat "${lumectl_delete_args}")" != "${expected_delete_args}" ]]; then
  echo "FAIL: unexpected clusters delete argv for --context=foo:" >&2
  cat "${lumectl_delete_args}" >&2
  exit 1
fi

# --- delete exits 11: the cleanup deletes the profile it started -------------
# Only the profile (no --purge), and the message names the exit rather than
# one of its causes.
export LUMEFLOW_FAKE_DELETE_EXIT=11
_runValidate --context=foo
if [[ "${run_status}" -ne 0 ]]; then
  echo "FAIL: a passing run whose profile the fallback deleted exited ${run_status}" >&2
  cat "${tmpdir}/run.out" >&2
  exit 1
fi
grep -F -- '==> clusters delete exited 11; deleting the minikube profile foo directly...' "${tmpdir}/run.out" >/dev/null
expected_minikube_args="$(printf '%s\n' --profile=foo delete)"
if [[ "$(cat "${minikube_args}")" != "${expected_minikube_args}" ]]; then
  echo "FAIL: expected the cleanup to delete the minikube profile foo, got:" >&2
  cat "${minikube_args}" >&2
  exit 1
fi

# The fallback's own failure fails the run.
export LUMEFLOW_FAKE_MINIKUBE_EXIT=3
_runValidate
unset LUMEFLOW_FAKE_MINIKUBE_EXIT
if [[ "${run_status}" -ne 3 ]]; then
  echo "FAIL: expected exit 3 when the fallback minikube delete fails, got ${run_status}" >&2
  cat "${tmpdir}/run.out" >&2
  exit 1
fi
expected_minikube_args="$(printf '%s\n' --profile=minikube delete)"
if [[ "$(cat "${minikube_args}")" != "${expected_minikube_args}" ]]; then
  echo "FAIL: expected the cleanup to delete the minikube profile minikube, got:" >&2
  cat "${minikube_args}" >&2
  exit 1
fi

# --- A failed delete after a passing flow fails the run with its status -------
export LUMEFLOW_FAKE_DELETE_EXIT=12
_runValidate
unset LUMEFLOW_FAKE_DELETE_EXIT
if [[ "${run_status}" -ne 12 ]]; then
  echo "FAIL: expected exit 12 from a failed delete after a passing flow, got ${run_status}" >&2
  cat "${tmpdir}/run.out" >&2
  exit 1
fi
if [[ -s "${minikube_args}" ]]; then
  echo "FAIL: only a missing record (exit 11) falls back to minikube" >&2
  cat "${minikube_args}" >&2
  exit 1
fi

# Runs the script with a local cluster recorded under minikube before it
# starts (the fake lists one while its create-args file is non-empty).
function _runValidateRecorded() {
  : >"${lumectl_args}"
  : >"${lumectl_delete_args}"
  : >"${minikube_args}"
  printf '%s\n' clusters create --context=minikube "--namespace=${recorded_namespace:-actgraph}" >"${lumectl_create_args}"
  set +e
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_SMOKE_TEST_BIN="${smoke_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  LUMEFLOW_SMOKE_ARGS_FILE="${smoke_args}" \
  "${script_path}" "$@" >"${tmpdir}/run.out" 2>&1
  run_status=$?
  set -e
}

# --- A recorded cluster whose minikube profile is running is redeployed -------
_runValidateRecorded --keep-cluster
if [[ "${run_status}" -ne 0 ]]; then
  echo "FAIL: the recorded-cluster run exited ${run_status}" >&2
  cat "${tmpdir}/run.out" >&2
  exit 1
fi
grep -Fx -- 'redeploy' "${lumectl_args}" >/dev/null
if grep -Fx -- 'create' "${lumectl_args}" >/dev/null || grep -Fx -- 'delete' "${lumectl_args}" >/dev/null; then
  echo "FAIL: a recorded cluster on a running profile is redeployed, not deleted or created" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi

# --- A recorded cluster in another namespace is refused, and kept -----------
# A cluster recorded before the control namespace became `actgraph`: a redeploy
# would replay its namespace while the port-forward looks in `actgraph`, so the
# run stops before any redeploy, names the namespace and the teardown, and its
# cleanup does not delete a cluster this run did not deploy.
recorded_namespace=lumeflow-local
: >"${smoke_args}"
_runValidateRecorded
unset recorded_namespace
if [[ "${run_status}" -eq 0 ]]; then
  echo "FAIL: a recorded cluster in lumeflow-local was redeployed instead of refused" >&2
  cat "${tmpdir}/run.out" >&2
  exit 1
fi
grep -F -- 'ERROR: existing cluster minikube is in namespace lumeflow-local; tear it down first (lumectl clusters delete minikube --provider=local)' "${tmpdir}/run.out" >/dev/null
for refused in redeploy create delete; do
  if grep -Fx -- "${refused}" "${lumectl_args}" >/dev/null; then
    echo "FAIL: did not expect ${refused} for a recorded cluster in another namespace" >&2
    cat "${lumectl_args}" >&2
    exit 1
  fi
done
if [[ -s "${smoke_args}" ]]; then
  echo "FAIL: did not expect the smoke app to run against a refused cluster" >&2
  exit 1
fi

# --- A recorded cluster whose minikube profile is gone is created again -------
# A redeploy provisions nothing and would wait on a kube API that is not there,
# so the record goes through `clusters delete` and the cluster is created.
minikube_status_args="${tmpdir}/minikube_status_args.txt"
: >"${minikube_status_args}"
export LUMEFLOW_MINIKUBE_STATUS_ARGS_FILE="${minikube_status_args}"
export LUMEFLOW_FAKE_MINIKUBE_STATUS=7
_runValidateRecorded --keep-cluster
unset LUMEFLOW_FAKE_MINIKUBE_STATUS
if [[ "${run_status}" -ne 0 ]]; then
  echo "FAIL: the run over a gone profile exited ${run_status}" >&2
  cat "${tmpdir}/run.out" >&2
  exit 1
fi
if [[ "$(cat "${minikube_status_args}")" != "$(printf '%s\n' status --profile=minikube)" ]]; then
  echo "FAIL: expected the recorded cluster's profile checked with minikube status --profile=minikube, got:" >&2
  cat "${minikube_status_args}" >&2
  exit 1
fi
expected_delete_args="$(printf '%s\n' clusters delete minikube --provider=local --yolo-confirm=local:minikube)"
if [[ "$(cat "${lumectl_delete_args}")" != "${expected_delete_args}" ]]; then
  echo "FAIL: unexpected clusters delete argv for a gone profile:" >&2
  cat "${lumectl_delete_args}" >&2
  exit 1
fi
if grep -Fx -- 'redeploy' "${lumectl_args}" >/dev/null; then
  echo "FAIL: did not expect a redeploy of a cluster whose profile is gone" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
delete_line="$(grep -n -Fx -- 'delete' "${lumectl_args}" | head -n1 | cut -d: -f1)"
create_line="$(grep -n -Fx -- 'create' "${lumectl_args}" | head -n1 | cut -d: -f1)"
if [[ -z "${delete_line}" || -z "${create_line}" || "${delete_line}" -ge "${create_line}" ]]; then
  echo "FAIL: expected the record deleted before the create" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
grep -Fx -- '--cluster-id=5a0c1000-0000-4000-8000-0000000000bb' "${smoke_args}" >/dev/null
