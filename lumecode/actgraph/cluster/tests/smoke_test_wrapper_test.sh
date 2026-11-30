#!/usr/bin/env bash
set -euo pipefail

script_path="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/actgraph/runtime/v1/demo/smoke_test.sh"
tmpdir="$(mktemp -d)"
args_file="${tmpdir}/bazel_args.txt"
digest_state_file="${tmpdir}/digest_state.txt"
fake_bin_dir="${tmpdir}/bin"
mkdir -p "${fake_bin_dir}"
printf 'before\n' >"${digest_state_file}"

cat >"${fake_bin_dir}/gcloud" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "auth" && "${2:-}" == "application-default" && "${3:-}" == "print-access-token" ]]; then
  echo "fake-token"
  exit 0
fi
echo "unexpected gcloud args: $*" >&2
exit 1
EOF
chmod +x "${fake_bin_dir}/gcloud"

cat >"${fake_bin_dir}/curl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
digest_state="$(cat "${LUMEFLOW_DIGEST_STATE_FILE}")"
cat <<OUT
HTTP/2 200
docker-content-digest: sha256:${digest_state}
OUT
EOF
chmod +x "${fake_bin_dir}/curl"

cat >"${fake_bin_dir}/bazel" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${LUMEFLOW_BAZEL_ARGS_FILE}"
printf '%s\n' '---' >>"${LUMEFLOW_BAZEL_ARGS_FILE}"
if [[ "${1:-}" == "run" && "${2:-}" == "//lumecode/actgraph/runtime/v1/operator:even_odd_sync_sorter_operator_publish" ]]; then
  printf 'after\n' >"${LUMEFLOW_DIGEST_STATE_FILE}"
fi
EOF
chmod +x "${fake_bin_dir}/bazel"

PATH="${fake_bin_dir}:${PATH}" \
LUMEFLOW_BAZEL_ARGS_FILE="${args_file}" \
LUMEFLOW_DIGEST_STATE_FILE="${digest_state_file}" \
"${script_path}" \
  --cluster-api-url=http://127.0.0.1:18080 \
  --cluster-id=5a0c1000-0000-4000-8000-0000000000ee \
  --image-tag=test-tag \
  --build

grep -Fx -- '//lumecode/actgraph/runtime/v1/operator:even_odd_sync_sorter_operator_publish' "${args_file}" >/dev/null
grep -Fx -- '//lumecode/actgraph/runtime/v1/operator:even_odd_sync_verifier_operator_publish' "${args_file}" >/dev/null
grep -Fx -- '//lumecode/test_apps/smoke_test/even_odd:launch_test_bin' "${args_file}" >/dev/null
grep -Fx -- '--cluster-api-url=http://127.0.0.1:18080' "${args_file}" >/dev/null
# There is no default cluster: the launcher is given the cluster's UUID.
grep -Fx -- '--cluster-id=5a0c1000-0000-4000-8000-0000000000ee' "${args_file}" >/dev/null
# The launcher is given the cluster API and no direct target.
if grep -E -- '^--(public-host|flow-server|config-service)=' "${args_file}" >/dev/null; then
  echo "did not expect a direct-target flag in the launcher argv" >&2
  exit 1
fi
grep -Fx -- '--sorter-image=us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumecode-lumeflow-runtime-v1-operator-even_odd_sync_sorter_operator_image@sha256:after' "${args_file}" >/dev/null
grep -Fx -- '--verifier-image=us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry/lumecode-lumeflow-runtime-v1-operator-even_odd_sync_verifier_operator_image@sha256:after' "${args_file}" >/dev/null

# --- A job names no node pool: --node-pool is refused ------------------------
# Cluster shapes design §9. The launcher has no such flag, so the wrapper
# refuses it as an unknown flag before anything runs.
if grep -F -- '--node-pool=' "${args_file}" >/dev/null; then
  echo "did not expect --node-pool in the launcher argv" >&2
  exit 1
fi

: >"${args_file}"
node_pool_output="${tmpdir}/node_pool_output.txt"
if PATH="${fake_bin_dir}:${PATH}" \
  LUMEFLOW_BAZEL_ARGS_FILE="${args_file}" \
  LUMEFLOW_DIGEST_STATE_FILE="${digest_state_file}" \
  "${script_path}" \
  --cluster-api-url=http://127.0.0.1:18080 \
  --cluster-id=5a0c1000-0000-4000-8000-0000000000ee \
  --image-tag=test-tag \
  --node-pool=team-a >"${node_pool_output}" 2>&1; then
  echo "expected --node-pool to be refused" >&2
  exit 1
fi
grep -F -- 'Unknown flag: --node-pool=team-a' "${node_pool_output}" >/dev/null
if [[ -s "${args_file}" ]]; then
  echo "a refused launch must not run bazel" >&2
  exit 1
fi

# --- A retired direct-target flag is refused before anything runs ------------
: >"${args_file}"
refused_output="${tmpdir}/refused_output.txt"
if PATH="${fake_bin_dir}:${PATH}" \
  LUMEFLOW_BAZEL_ARGS_FILE="${args_file}" \
  LUMEFLOW_DIGEST_STATE_FILE="${digest_state_file}" \
  "${script_path}" \
    --public-host=127.0.0.1 \
    --image-tag=test-tag >"${refused_output}" 2>&1; then
  echo "expected --public-host to be refused" >&2
  exit 1
fi
grep -F -- '--public-host no longer selects a cluster' "${refused_output}" >/dev/null
grep -F -- 'port-forward svc/cluster-api 8080:80' "${refused_output}" >/dev/null
if [[ -s "${args_file}" ]]; then
  echo "a refused launch must not run bazel" >&2
  exit 1
fi
