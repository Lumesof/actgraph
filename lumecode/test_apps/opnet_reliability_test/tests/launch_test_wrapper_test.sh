#!/usr/bin/env bash
set -euo pipefail

script_path="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/test_apps/opnet_reliability_test/launch_test.sh"
test_dir="$(mktemp -d)"
bazel_args="${test_dir}/bazel_args.txt"

cat >"${test_dir}/bazel" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${RELIABILITY_BAZEL_ARGS_FILE}"
EOF
chmod +x "${test_dir}/bazel"

PATH="${test_dir}:${PATH}" \
RELIABILITY_BAZEL_ARGS_FILE="${bazel_args}" \
"${script_path}" \
  --cluster-api-url=http://127.0.0.1:18080 \
  --kubectl-context=minikube \
  --namespace=lumeflow-local \
  --provider=local \
  --duration-seconds=12 \
  --scatter-gather-jobs=0

grep -Fx -- 'run' "${bazel_args}" >/dev/null
grep -Fx -- '//lumecode/test_apps/opnet_reliability_test:launch_test_bin' "${bazel_args}" >/dev/null
grep -Fx -- '--cluster-api-url=http://127.0.0.1:18080' "${bazel_args}" >/dev/null
grep -Fx -- '--kubectl-context=minikube' "${bazel_args}" >/dev/null
grep -Fx -- '--namespace=lumeflow-local' "${bazel_args}" >/dev/null
grep -Fx -- '--provider=local' "${bazel_args}" >/dev/null
grep -Fx -- '--duration-seconds=12' "${bazel_args}" >/dev/null
grep -Fx -- '--scatter-gather-jobs=0' "${bazel_args}" >/dev/null
grep -F -- '--sorter-image=' "${bazel_args}" >/dev/null
grep -F -- '--product-image=' "${bazel_args}" >/dev/null


# --- A retired direct-target flag is refused, naming --cluster-api-url ---------
output_file="${test_dir}/retired_output.txt"
if PATH="${test_dir}:${PATH}" \
  RELIABILITY_BAZEL_ARGS_FILE="${test_dir}/retired_bazel_args.txt" \
  "${script_path}" \
    --flow-server=tcp://127.0.0.1:30070 \
    --kubectl-context=minikube \
    --namespace=lumeflow-local \
    --provider=local >"${output_file}" 2>&1; then
  echo "expected --flow-server to be refused" >&2
  exit 1
fi
grep -F -- '--flow-server no longer selects a cluster' "${output_file}" >/dev/null
grep -F -- '--cluster-api-url' "${output_file}" >/dev/null
if [[ -e "${test_dir}/retired_bazel_args.txt" ]]; then
  echo "a refused launch must not run bazel" >&2
  exit 1
fi
