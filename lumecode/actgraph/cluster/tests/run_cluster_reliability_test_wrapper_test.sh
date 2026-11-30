#!/usr/bin/env bash
set -euo pipefail

script_path="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/actgraph/runtime/v1/demo/run_cluster_smoke_tests.sh"
test_dir="$(mktemp -d)"
lumectl_args="${test_dir}/lumectl_args.txt"
reliability_args="${test_dir}/reliability_args.txt"
port_forward_args="${test_dir}/port_forward_args.txt"

lumectl_fake="${test_dir}/lumectl.sh"
reliability_fake="${test_dir}/reliability.sh"
kubectl_fake="${test_dir}/kubectl.sh"

# kubectl stands in for the port-forward to the gateway: the reliability
# workloads reach the cluster only through its cluster API.
cat >"${kubectl_fake}" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$@" '---' >>"${RELIABILITY_PORT_FORWARD_ARGS_FILE}"
echo "Forwarding from 127.0.0.1:18080 -> 8080"
exec sleep 300
EOF
chmod +x "${kubectl_fake}"
export LUMEFLOW_KUBECTL_BIN="${kubectl_fake}"
export RELIABILITY_PORT_FORWARD_ARGS_FILE="${port_forward_args}"
export RELIABILITY_CLUSTERS_FILE="${test_dir}/clusters.txt"

docker_fake="${test_dir}/docker.sh"
docker_args="${test_dir}/docker_args.txt"

# A run on minikube reads the Docker bridge gateway before it creates the
# profile. Every run gets this fake, so no test calls the real docker.
cat >"${docker_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${RELIABILITY_DOCKER_ARGS_FILE}"
if [[ "${1:-}" == "network" && "${2:-}" == "inspect" ]]; then
  echo "10.20.30.1"
  exit 0
fi
exit 1
EOF
chmod +x "${docker_fake}"
export LUMEFLOW_DOCKER_BIN="${docker_fake}"
export RELIABILITY_DOCKER_ARGS_FILE="${docker_args}"
: >"${docker_args}"

cat >"${lumectl_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${RELIABILITY_LUMECTL_ARGS_FILE}"
# `create` records the cluster under a fixed UUID and `clusters list` shows it,
# the way the script finds the UUID the reliability runner takes.
if [[ "$*" == "--output json clusters list" ]]; then
  if [[ -s "${RELIABILITY_CLUSTERS_FILE}" ]]; then
    read -r name provider <"${RELIABILITY_CLUSTERS_FILE}"
    printf '{"data": {"clusters": [{"name": "%s", "provider": "%s", "clusterUuid": "5a0c1000-0000-4000-8000-0000000000aa"}]}}\n' "${name}" "${provider}"
  else
    printf '{"data": {"clusters": []}}\n'
  fi
  exit 0
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "create" ]]; then
  # The name is create's argument, which the script gives right after the command.
  name="minikube"
  if [[ -n "${3:-}" && "${3}" != -* ]]; then
    name="$3"
  fi
  provider=""
  for arg in "$@"; do
    case "${arg}" in
      --provider=*) provider="${arg#*=}" ;;
    esac
  done
  printf '%s %s\n' "${name}" "${provider}" >"${RELIABILITY_CLUSTERS_FILE}"
  exit 0
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "print-launch-command" && "${3:-}" == "--provider=gke" ]]; then
  cat <<OUT
Kubectl context: gke_test-project_us-central1-f_test-user
Node external IP (PUBLIC_HOST): 34.10.20.30
OUT
elif [[ "${1:-}" == "clusters" && "${2:-}" == "print-launch-command" ]]; then
  cat <<OUT
Kubectl context: minikube
Public host: 192.168.49.2
Executor type: kubernetes
OUT
fi
EOF
chmod +x "${lumectl_fake}"

cat >"${reliability_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${RELIABILITY_RUNNER_ARGS_FILE}"
EOF
chmod +x "${reliability_fake}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
RELIABILITY_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_OPNET_RELIABILITY_TEST_BIN="${reliability_fake}" \
RELIABILITY_RUNNER_ARGS_FILE="${reliability_args}" \
"${script_path}" \
  reliability_test \
  --provider=local \
  --fast-config \
  -- \
  --duration-seconds=12 \
  --even-odd-jobs=2

grep -Fx -- 'create' "${lumectl_args}" >/dev/null
# The profile a reliability run creates trusts the registry on this machine
# too, because a later smoke run reuses it.
grep -Fx -- '--insecure-registry=10.20.30.1:5000' "${lumectl_args}" >/dev/null
grep -Fx -- 'inspect' "${docker_args}" >/dev/null
grep -Fx -- '--build' "${reliability_args}" >/dev/null
# The UUID `create` recorded, read back from `clusters list`.
grep -Fx -- '--cluster-id=5a0c1000-0000-4000-8000-0000000000aa' "${reliability_args}" >/dev/null
grep -Fx -- '--cluster-api-url=http://127.0.0.1:18080' "${reliability_args}" >/dev/null
grep -Fx -- '--kubectl-context=minikube' "${reliability_args}" >/dev/null
grep -Fx -- '--namespace=actgraph' "${reliability_args}" >/dev/null
grep -Fx -- '--provider=local' "${reliability_args}" >/dev/null
grep -Fx -- '--duration-seconds=12' "${reliability_args}" >/dev/null
grep -Fx -- '--even-odd-jobs=2' "${reliability_args}" >/dev/null
if grep -E -- '^--(flow-server|config-service|tls-ca-cert-path)=' "${reliability_args}" >/dev/null; then
  echo "did not expect a direct-target flag for the local reliability test" >&2
  exit 1
fi
grep -Fx -- 'svc/cluster-api' "${port_forward_args}" >/dev/null
grep -Fx -- 'actgraph' "${port_forward_args}" >/dev/null

: >"${lumectl_args}"
: >"${docker_args}"
: >"${reliability_args}"
: >"${port_forward_args}"
: >"${RELIABILITY_CLUSTERS_FILE}"

USER=test-user \
GCLOUD_ACCESS_TOKEN=token-123 \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
RELIABILITY_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_OPNET_RELIABILITY_TEST_BIN="${reliability_fake}" \
RELIABILITY_RUNNER_ARGS_FILE="${reliability_args}" \
"${script_path}" \
  reliability_test \
  --provider=gke \
  --fast-config \
  -- \
  --duration-seconds=12

grep -Fx -- '--cluster-api-url=http://127.0.0.1:18080' "${reliability_args}" >/dev/null
grep -Fx -- '--kubectl-context=gke_test-project_us-central1-f_test-user' "${reliability_args}" >/dev/null
grep -Fx -- '--namespace=actgraph' "${reliability_args}" >/dev/null
grep -Fx -- '--provider=gke' "${reliability_args}" >/dev/null
if grep -E -- '^--(flow-server|config-service|tls-ca-cert-path)=' "${reliability_args}" >/dev/null; then
  echo "did not expect a direct-target flag for the gke reliability test" >&2
  exit 1
fi
grep -Fx -- '--context=gke_test-project_us-central1-f_test-user' "${port_forward_args}" >/dev/null
grep -Fx -- '--token=token-123' "${port_forward_args}" >/dev/null
grep -Fx -- 'actgraph' "${port_forward_args}" >/dev/null
# gke creates no minikube profile, so it reads no gateway.
if grep -F -- '--insecure-registry' "${lumectl_args}" >/dev/null || [[ -s "${docker_args}" ]]; then
  echo "did not expect a gateway lookup or --insecure-registry on gke" >&2
  exit 1
fi
