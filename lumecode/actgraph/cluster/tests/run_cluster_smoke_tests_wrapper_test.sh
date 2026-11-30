#!/usr/bin/env bash
set -euo pipefail

script_path="${TEST_SRCDIR}/${TEST_WORKSPACE}/lumecode/actgraph/runtime/v1/demo/run_cluster_smoke_tests.sh"
# The smoke apps reach the cluster only through its cluster API, over the
# port-forward the script starts; the fake kubectl says it forwards here.
cluster_api_url="http://127.0.0.1:18080"
tmpdir="$(mktemp -d)"
lumectl_args="${tmpdir}/lumectl_args.txt"
even_odd_args="${tmpdir}/even_odd_args.txt"
scatter_gather_args="${tmpdir}/scatter_gather_args.txt"
promise_args="${tmpdir}/promise_args.txt"
langgraph_args="${tmpdir}/langgraph_args.txt"
sdk_build_args="${tmpdir}/sdk_build_args.txt"
kubectl_args="${tmpdir}/kubectl_args.txt"
output_file="${tmpdir}/output.txt"

lumectl_fake="${tmpdir}/lumectl.sh"
even_odd_fake="${tmpdir}/even_odd.sh"
scatter_gather_fake="${tmpdir}/scatter_gather.sh"
promise_fake="${tmpdir}/promise.sh"
langgraph_fake="${tmpdir}/langgraph.sh"
sdk_build_fake="${tmpdir}/sdk_build.sh"
kubectl_fake="${tmpdir}/kubectl.sh"
minikube_fake="${tmpdir}/minikube.sh"
minikube_args="${tmpdir}/minikube_args.txt"
reliability_fake="${tmpdir}/reliability.sh"
reliability_args="${tmpdir}/reliability_args.txt"
port_forward_args="${tmpdir}/port_forward_args.txt"
docker_fake="${tmpdir}/docker.sh"
docker_args="${tmpdir}/docker_args.txt"
curl_fake="${tmpdir}/curl.sh"
curl_args="${tmpdir}/curl_args.txt"

# Prints each call in an args file (calls end with `---`) that has every given
# argument as a whole line.
function _callsWith() {
  local file="$1"
  shift
  awk -v wanted="$(printf '%s\n' "$@")" '
    BEGIN { n = split(wanted, need, "\n") }
    $0 == "---" {
      ok = 1
      for (i = 1; i <= n; i++) if (need[i] != "" && index(call, "\n" need[i] "\n") == 0) ok = 0
      if (ok) printf "%s---\n", substr(call, 2)
      call = "\n"
      next
    }
    { call = call $0 "\n" }
    BEGIN { call = "\n" }
  ' "${file}"
}

# The fake keeps the clusters `create` recorded in a file, one `<name>
# <provider> <uuid> [<namespace>]` line each, and answers `clusters list` from
# it: the UUID is fixed per provider, so a test can name the one the launchers
# must be given, and the namespace is create's --namespace.
cat >"${lumectl_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${LUMEFLOW_LUMECTL_ARGS_FILE}"
printf '%s\n' '---' >>"${LUMEFLOW_LUMECTL_ARGS_FILE}"
clusters_file="${LUMEFLOW_FAKE_CLUSTERS_FILE}"
touch "${clusters_file}"
if [[ "$*" == "--output json clusters list" ]]; then
  entries=()
  while read -r name provider uuid namespace; do
    [[ -z "${name}" ]] && continue
    entries+=("{\"name\": \"${name}\", \"provider\": \"${provider}\", \"clusterUuid\": \"${uuid}\", \"namespace\": \"${namespace:-}\"}")
  done <"${clusters_file}"
  joined="$(IFS=,; echo "${entries[*]:-}")"
  printf '{"command": "clusters list", "data": {"clusters": [%s]}, "message": "", "success": true}\n' "${joined}"
  exit 0
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "create" ]]; then
  provider=""
  # The name is create's argument, which the script gives right after the command.
  name=""
  if [[ -n "${3:-}" && "${3}" != -* ]]; then
    name="$3"
  fi
  context=""
  namespace=""
  for arg in "$@"; do
    case "${arg}" in
      --provider=*) provider="${arg#*=}" ;;
      --context=*) context="${arg#*=}" ;;
      --namespace=*) namespace="${arg#*=}" ;;
    esac
  done
  case "${provider}" in
    local) uuid="5a0c1000-0000-4000-8000-000000000001" ;;
    kubeconfig) uuid="5a0c1000-0000-4000-8000-000000000002" ;;
    gke) uuid="5a0c1000-0000-4000-8000-000000000003" ;;
  esac
  printf '%s %s %s %s\n' "${name:-${context:-minikube}}" "${provider}" "${uuid}" "${namespace}" >>"${clusters_file}"
  exit 0
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "delete" ]]; then
  # `delete` removes the record its argument names, as the real one does.
  name="${3:-}"
  provider=""
  for arg in "$@"; do
    case "${arg}" in
      --provider=*) provider="${arg#*=}" ;;
    esac
  done
  awk -v name="${name}" -v provider="${provider}" '!($1 == name && $2 == provider)' \
    "${clusters_file}" >"${clusters_file}.next"
  mv "${clusters_file}.next" "${clusters_file}"
  exit 0
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "print-launch-command" && "${3:-}" == "--provider=local" ]]; then
  cat <<OUT
[clusters print-launch-command] ==> Local cluster is ready.

Kubectl context: minikube
Namespace: actgraph
Public host: 192.168.49.2
Executor type: kubernetes
OUT
  exit 0
fi
if [[ "${1:-}" == "clusters" && "${2:-}" == "print-launch-command" && "${3:-}" == "--provider=gke" ]]; then
  cat <<OUT
[clusters print-launch-command] ==> Cluster created successfully.

Kubectl context: gke_test-project_us-central1-f_test-user
Node external IP (PUBLIC_HOST): 34.10.20.30
OUT
  exit 0
fi
EOF
chmod +x "${lumectl_fake}"

# Asserts the exact argv of the one `clusters delete` call the script made,
# against the arguments given one per line. `delete` takes the cluster by its
# recorded name and the confirmation as a flag, since no terminal is attached;
# anything else is refused by the real parser, which this fake never runs.
function _assertClusterDeleteArgv() {
  local actual
  actual="$(awk '
    $0 == "---" { if (block ~ /^clusters\ndelete\n/) printf "%s", block; block = ""; next }
    { block = block $0 "\n" }
  ' "${lumectl_args}")"
  local expected
  expected="$(printf '%s\n' clusters delete "$@")"
  if [[ "${actual}" != "${expected}" ]]; then
    echo "unexpected clusters delete argv" >&2
    echo "expected:" >&2
    echo "${expected}" >&2
    echo "actual:" >&2
    echo "${actual}" >&2
    exit 1
  fi
}

# The UUIDs the fake records each provider's cluster under.
local_cluster_id="5a0c1000-0000-4000-8000-000000000001"
kubeconfig_cluster_id="5a0c1000-0000-4000-8000-000000000002"
gke_cluster_id="5a0c1000-0000-4000-8000-000000000003"
clusters_file="${tmpdir}/clusters.txt"
export LUMEFLOW_FAKE_CLUSTERS_FILE="${clusters_file}"

# The one lumectl call whose argv has `<subcommand>` and `--provider=<p>`, one
# argument per line.
function _lumectlCall() {
  local subcommand="$1"
  local provider="$2"
  awk -v sub_line="${subcommand}" -v provider_line="--provider=${provider}" '
    $0 == "---" { if (has_sub && has_provider) printf "%s", block; block = ""; has_sub = 0; has_provider = 0; next }
    $0 == sub_line { has_sub = 1 }
    $0 == provider_line { has_provider = 1 }
    { block = block $0 "\n" }
  ' "${lumectl_args}"
}

# One `create` provisions and deploys: it is `clusters create`, nothing names a
# UUID (create generates it), and no `deploy`, `up` or `redeploy` follows.
function _assertCreatedOnce() {
  local provider="$1"
  local create_call
  create_call="$(_lumectlCall create "${provider}")"
  if [[ "$(head -n2 <<<"${create_call}")" != "$(printf '%s\n' clusters create)" ]]; then
    echo "expected one ${provider} clusters create, got:" >&2
    cat "${lumectl_args}" >&2
    exit 1
  fi
  if grep -E -- '^(--cluster-id(=.*)?|deploy|up|redeploy)$' "${lumectl_args}" >/dev/null; then
    echo "did not expect --cluster-id, deploy, up or redeploy beside the ${provider} create:" >&2
    cat "${lumectl_args}" >&2
    exit 1
  fi
}

# Every smoke launcher reads the cluster's fixed token by this UUID.
function _assertLaunchersUse() {
  local cluster_id="$1"
  shift
  local args_file
  for args_file in "$@"; do
    if ! grep -Fx -- "--cluster-id=${cluster_id}" "${args_file}" >/dev/null; then
      echo "expected --cluster-id=${cluster_id} in ${args_file}:" >&2
      cat "${args_file}" >&2
      exit 1
    fi
  done
}

cat >"${even_odd_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${LUMEFLOW_EVEN_ODD_ARGS_FILE}"
echo "SMOKE TEST PASSED (100/100 assertions passed)"
EOF
chmod +x "${even_odd_fake}"

cat >"${scatter_gather_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${LUMEFLOW_SCATTER_GATHER_ARGS_FILE}"
echo "SMOKE TEST PASSED (100/100 assertions passed)"
if [[ "${LUMEFLOW_SCATTER_GATHER_EXIT_CODE:-0}" != "0" ]]; then
  exit "${LUMEFLOW_SCATTER_GATHER_EXIT_CODE}"
fi
EOF
chmod +x "${scatter_gather_fake}"

cat >"${promise_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${LUMEFLOW_PROMISE_ARGS_FILE}"
echo "SMOKE TEST PASSED (21/21 assertions passed)"
if [[ "${LUMEFLOW_PROMISE_EXIT_CODE:-0}" != "0" ]]; then
  exit "${LUMEFLOW_PROMISE_EXIT_CODE}"
fi
EOF
chmod +x "${promise_fake}"

cat >"${langgraph_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${LUMEFLOW_LANGGRAPH_ARGS_FILE}"
echo "SMOKE TEST PASSED (5/5 assertions passed)"
if [[ "${LUMEFLOW_LANGGRAPH_EXIT_CODE:-0}" != "0" ]]; then
  exit "${LUMEFLOW_LANGGRAPH_EXIT_CODE}"
fi
EOF
chmod +x "${langgraph_fake}"

cat >"${sdk_build_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${LUMEFLOW_SDK_BUILD_ARGS_FILE}"
echo "SDK BUILD SMOKE TEST PASSED (100/100 assertions passed)"
if [[ "${LUMEFLOW_SDK_BUILD_EXIT_CODE:-0}" != "0" ]]; then
  exit "${LUMEFLOW_SDK_BUILD_EXIT_CODE}"
fi
EOF
chmod +x "${sdk_build_fake}"

cat >"${docker_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${LUMEFLOW_DOCKER_ARGS_FILE}"
printf '%s\n' '---' >>"${LUMEFLOW_DOCKER_ARGS_FILE}"
if [[ "${1:-}" == "network" && "${2:-}" == "inspect" ]]; then
  # The gateway of the bridge network, which the nodes reach this machine at.
  printf '%s\n' "${LUMEFLOW_FAKE_DOCKER_GATEWAY-172.17.0.1}"
  exit 0
fi
if [[ "${1:-}" == "ps" ]]; then
  # The id of a running container with the registry's name, if any.
  printf '%s' "${LUMEFLOW_FAKE_DOCKER_RUNNING-}"
  exit 0
fi
if [[ "${1:-}" == "run" ]]; then
  if [[ -n "${LUMEFLOW_FAKE_DOCKER_RUN_ERROR-}" ]]; then
    echo "${LUMEFLOW_FAKE_DOCKER_RUN_ERROR}" >&2
    exit 125
  fi
  echo "0123456789abcdef"
  exit 0
fi
if [[ "${1:-}" == "rm" ]]; then
  exit 0
fi
exit 1
EOF
chmod +x "${docker_fake}"

cat >"${kubectl_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
# `port-forward svc/cluster-api :80` -- the way to the gateway. Recorded in its
# own file, so the checks on the other kubectl calls are unchanged; it says
# where it forwards as kubectl does and stays up until the script stops it.
for arg in "$@"; do
  if [[ "${arg}" == "port-forward" ]]; then
    printf '%s\n' "$@" '---' >>"${LUMEFLOW_PORT_FORWARD_ARGS_FILE:-/dev/null}"
    # `exec` keeps this PID, so the test can check the port-forward was stopped.
    echo "$$" >>"${LUMEFLOW_PORT_FORWARD_PIDS_FILE:-/dev/null}"
    echo "Forwarding from 127.0.0.1:18080 -> 8080"
    exec sleep 300
  fi
done
printf '%s\n' "$@" >>"${LUMEFLOW_KUBECTL_ARGS_FILE}"
printf '%s\n' '---' >>"${LUMEFLOW_KUBECTL_ARGS_FILE}"
is_get=false
for arg in "$@"; do
  [[ "${arg}" == "get" ]] && is_get=true
done
# `get namespaces -l <identity label>` and `get persistentvolumes` -- what the
# minikube wipe reads before a clean deploy.
if [[ "${is_get}" == "true" ]]; then
  for arg in "$@"; do
    if [[ "${arg}" == "namespaces" ]]; then
      printf '%s\n' "${LUMEFLOW_FAKE_IDENTITY_NAMESPACES-actgraph-id-aaaa
actgraph-scratch-id-x
lumeflow-kubeconfig-id-cccc
other-deploy-id-bbbb}"
      exit 0
    fi
    if [[ "${arg}" == "persistentvolumes" ]]; then
      printf '%s\n' "${LUMEFLOW_FAKE_VOLUMES-pvc-ours Released actgraph
pvc-kubeconfig Released lumeflow-kubeconfig
pvc-theirs Released other-deploy
pvc-bound Bound actgraph}"
      exit 0
    fi
  done
fi
for arg in "$@"; do
  if [[ "${arg}" == "get" ]]; then
    cat <<NAMES
flow-server
executor-control
flow-db
opnet-server
opnet-substrate-replica0
opnet-substrate-replica1
opnet-substrate-replica2
NAMES
    exit 0
  fi
done
EOF
chmod +x "${kubectl_fake}"

cat >"${minikube_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${LUMEFLOW_MINIKUBE_ARGS_FILE:-/dev/null}"
printf '%s\n' '---' >>"${LUMEFLOW_MINIKUBE_ARGS_FILE:-/dev/null}"
if [[ "${1:-}" == "ssh" ]]; then
  exit 0
fi
if [[ "${1:-}" == "node" && "${2:-}" == "list" ]]; then
  # Three nodes, as the local provider creates them.
  printf '%s\t%s\n' minikube 192.168.49.2 minikube-m02 192.168.49.3 minikube-m03 192.168.49.4
  exit 0
fi
if [[ "${1:-}" == "ip" ]]; then
  printf '%s\n' "${LUMEFLOW_FAKE_MINIKUBE_IP-192.168.49.2}"
  exit 0
fi
if [[ "${1:-}" == "status" ]]; then
  # Non-zero means no cluster is running: a kubeconfig run on the minikube
  # context starts the profile, and a recorded local cluster is created again.
  exit "${LUMEFLOW_FAKE_MINIKUBE_STATUS-0}"
fi
if [[ "${1:-}" == "profile" && "${2:-}" == "list" ]]; then
  # The shape `minikube profile list -o json` prints. By default the profile
  # trusts the host registry, as one this script created would.
  default_profiles='{"invalid": [], "valid": [{"Name": "minikube", "Status": "OK", "Config": {"Name": "minikube", "InsecureRegistry": ["172.17.0.1:5000"], "Nodes": [{}, {}, {}]}}]}'
  printf '%s\n' "${LUMEFLOW_FAKE_MINIKUBE_PROFILES-${default_profiles}}"
  exit 0
fi
# `start`, `addons enable` and `delete`: recorded above, nothing started or
# deleted.
if [[ "${1:-}" == "start" || "${1:-}" == "addons" || "${1:-}" == "delete" ]]; then
  exit 0
fi
exit 1
EOF
chmod +x "${minikube_fake}"

cat >"${curl_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${LUMEFLOW_CURL_ARGS_FILE}"
printf '%s\n' '---' >>"${LUMEFLOW_CURL_ARGS_FILE}"
exit "${LUMEFLOW_FAKE_CURL_EXIT-0}"
EOF
chmod +x "${curl_fake}"

# Every run gets the fake kubectl and minikube, because a local run with no fast
# mode wipes the minikube deployment data through both before it deploys. A
# test that reads the kubectl calls still names its own args file.
export LUMEFLOW_KUBECTL_BIN="${kubectl_fake}"
export LUMEFLOW_KUBECTL_ARGS_FILE="${tmpdir}/kubectl_unread_args.txt"
export LUMEFLOW_PORT_FORWARD_ARGS_FILE="${port_forward_args}"
export LUMEFLOW_MINIKUBE_BIN="${minikube_fake}"
export LUMEFLOW_MINIKUBE_ARGS_FILE="${minikube_args}"
# Every smoke run also reaches the Promise launcher, so it is always the fake.
export LUMEFLOW_PROMISE_SMOKE_TEST_BIN="${promise_fake}"
export LUMEFLOW_PROMISE_ARGS_FILE="${promise_args}"
# The same for the LangGraph launcher.
export LUMEFLOW_LANGGRAPH_SMOKE_TEST_BIN="${langgraph_fake}"
export LUMEFLOW_LANGGRAPH_ARGS_FILE="${langgraph_args}"
# The SDK build launcher runs on local and kubeconfig, so it is always the fake.
export LUMEFLOW_SDK_BUILD_SMOKE_TEST_BIN="${sdk_build_fake}"
export LUMEFLOW_SDK_BUILD_ARGS_FILE="${sdk_build_args}"
# The sdk-build step starts its registry through docker, so every run gets the
# fake: no test may start a real container.
export LUMEFLOW_DOCKER_BIN="${docker_fake}"
export LUMEFLOW_DOCKER_ARGS_FILE="${docker_args}"
# The same for the readiness probe of the registry.
export LUMEFLOW_CURL_BIN="${curl_fake}"
export LUMEFLOW_CURL_ARGS_FILE="${curl_args}"
: >"${minikube_args}"
: >"${docker_args}"
: >"${curl_args}"
# The PID of each port-forward the runs start.
port_forward_pids="${tmpdir}/port_forward_pids.txt"
export LUMEFLOW_PORT_FORWARD_PIDS_FILE="${port_forward_pids}"
: >"${port_forward_pids}"

# The retired-NodePort check connects to the cluster's public host; this fake
# answers in its place, recording each probe. Closed unless a port is named in
# LUMEFLOW_FAKE_OPEN_PORTS.
tcp_probe_fake="${tmpdir}/tcp_probe.sh"
tcp_probe_args="${tmpdir}/tcp_probe_args.txt"
cat >"${tcp_probe_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s %s\n' "$1" "$2" >>"${LUMEFLOW_TCP_PROBE_ARGS_FILE}"
for open_port in ${LUMEFLOW_FAKE_OPEN_PORTS:-}; do
  [[ "${open_port}" == "$2" ]] && exit 0
done
exit 1
EOF
chmod +x "${tcp_probe_fake}"
export LUMEFLOW_TCP_PROBE_BIN="${tcp_probe_fake}"
export LUMEFLOW_TCP_PROBE_ARGS_FILE="${tcp_probe_args}"
: >"${tcp_probe_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1

grep -Fx -- 'clusters' "${lumectl_args}" >/dev/null
grep -Fx -- 'create' "${lumectl_args}" >/dev/null
grep -Fx -- 'print-launch-command' "${lumectl_args}" >/dev/null
grep -Fx -- '--provider=local' "${lumectl_args}" >/dev/null
_assertCreatedOnce local
# The create states the default workload identity and its organization, as the
# smoke deploy always has.
grep -Fx -- '--organization-id=22222222-2222-2222-2222-222222222222' <<<"$(_lumectlCall create local)" >/dev/null
_assertLaunchersUse "${local_cluster_id}" "${even_odd_args}" "${scatter_gather_args}" "${sdk_build_args}"
# The clean deploy wipes the hostPath data on every node of the profile, not
# only the primary: the flow database can run on any of them.
for node in minikube minikube-m02 minikube-m03; do
  grep -Fx -- "--node=${node}" "${minikube_args}" >/dev/null
done
# Every retired NodePort is probed on the public host after the deploy, and the
# run goes on to the smoke apps only because none answers.
for port in 30052 30062 30063 30064 30065 30066 30070 30074; do
  grep -Fx -- "192.168.49.2 ${port}" "${tcp_probe_args}" >/dev/null
done
check_line="$(grep -n -F -- 'Checking that the retired NodePorts are closed on 192.168.49.2' "${output_file}" | head -n1 | cut -d: -f1)"
deploy_line="$(grep -n -F -- '==> Deploying Lumeflow' "${output_file}" | head -n1 | cut -d: -f1)"
if [[ -z "${check_line}" || -z "${deploy_line}" || "${check_line}" -le "${deploy_line}" ]]; then
  echo "expected the retired-NodePort check after the deploy" >&2
  cat "${output_file}" >&2
  exit 1
fi

# The local create names the namespace; the context and the public host are
# the provider's to resolve.
grep -Fx -- '--namespace=actgraph' "${lumectl_args}" >/dev/null
# Kubernetes is the only executor on every provider, so the local provider
# forwards no executor selection flag -- lumectl has none.
if grep -F -- '--executor-type' "${lumectl_args}" >/dev/null; then
  echo "FAIL: --executor-type no longer exists and must not be forwarded" >&2
  exit 1
fi
# The operator resources come from the cluster's shape: no retired flag is forwarded.
if grep -E -- '^--(executor-operator-|opnet-zone-spread-policy)' "${lumectl_args}" >/dev/null; then
  echo "FAIL: a retired sizing flag reached lumectl" >&2
  exit 1
fi
grep -Fx -- '--oci-registry-type=gcr' "${lumectl_args}" >/dev/null
grep -Fx -- '--build' "${lumectl_args}" >/dev/null
grep -Fx -- '--clean' "${lumectl_args}" >/dev/null

# Both smoke apps are given the port-forwarded cluster API and no direct
# target: no node host, Flow Server or Config Query target, and no TLS flags.
for args_file in "${even_odd_args}" "${scatter_gather_args}" "${promise_args}" "${langgraph_args}"; do
  grep -Fx -- "--cluster-api-url=${cluster_api_url}" "${args_file}" >/dev/null
  grep -Fx -- '--build' "${args_file}" >/dev/null
  if grep -E -- '^--(public-host|flow-server|config-service|tls-ca-cert-path)=|^--tls$' "${args_file}" >/dev/null; then
    echo "did not expect a direct-target flag for a local smoke test" >&2
    cat "${args_file}" >&2
    exit 1
  fi
done
# The port-forward goes to the gateway's Service in the deployed namespace.
grep -Fx -- 'port-forward' "${port_forward_args}" >/dev/null
grep -Fx -- 'svc/cluster-api' "${port_forward_args}" >/dev/null
grep -Fx -- ':80' "${port_forward_args}" >/dev/null
grep -Fx -- 'actgraph' "${port_forward_args}" >/dev/null
grep -Fx -- '--context=minikube' "${port_forward_args}" >/dev/null
grep -F -- "Cluster API: ${cluster_api_url}" "${output_file}" >/dev/null
# The SDK build smoke test gets the cluster API, pushes to the registry
# container on this machine, and the minikube nodes pull from the host. It
# builds its own images, so it gets no --build.
grep -Fx -- "--cluster-api-url=${cluster_api_url}" "${sdk_build_args}" >/dev/null
grep -Fx -- '--push-url=http://localhost:5000/operators' "${sdk_build_args}" >/dev/null
grep -Fx -- '--pull-url=172.17.0.1:5000/operators' "${sdk_build_args}" >/dev/null
if grep -Fx -- '--build' "${sdk_build_args}" >/dev/null; then
  echo "did not expect --build for the sdk-build smoke test" >&2
  exit 1
fi
if grep -E -- '^--(public-host|flow-server|config-service|tls-ca-cert-path)=|^--tls$' "${sdk_build_args}" >/dev/null; then
  echo "did not expect a direct-target flag for the sdk-build smoke test" >&2
  cat "${sdk_build_args}" >&2
  exit 1
fi
grep -F -- 'Cluster smoke tests passed: even-odd=PASS sdk-build=PASS scatter-gather=PASS promise=PASS langgraph=PASS' "${output_file}" >/dev/null
# The profile is created trusting the plain-HTTP registry, or its nodes could
# not pull the images the sdk-build test pushes.
if [[ -z "$(_callsWith "${lumectl_args}" create --provider=local --insecure-registry=172.17.0.1:5000)" ]]; then
  echo "expected the local create to pass --insecure-registry=172.17.0.1:5000" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
# The registry container is started with the pinned image and the fixed name
# and port, before the sdk-build test, and removed at exit.
docker_run_call="$(_callsWith "${docker_args}" run)"
expected_docker_run_call="$(printf '%s\n' run -d --rm --name lumesof-smoke-registry -p 5000:5000 distribution/distribution:3.0.0 ---)"
if [[ "${docker_run_call}" != "${expected_docker_run_call}" ]]; then
  echo "unexpected docker run call:" >&2
  cat "${docker_args}" >&2
  exit 1
fi
expected_docker_rm_call="$(printf '%s\n' rm -f lumesof-smoke-registry ---)"
if [[ "$(_callsWith "${docker_args}" rm)" != "${expected_docker_rm_call}" ]]; then
  echo "expected the registry container to be removed at exit" >&2
  cat "${docker_args}" >&2
  exit 1
fi
# The registry's EXIT trap replaces the one that stopped the cluster API
# port-forward, so it must stop the port-forward too.
[[ -s "${port_forward_pids}" ]]
while read -r pid; do
  if kill -0 "${pid}" 2>/dev/null; then
    echo "the cluster API port-forward (pid ${pid}) was left running at exit" >&2
    exit 1
  fi
done <"${port_forward_pids}"
start_line="$(grep -n -F -- '==> Starting the registry container lumesof-smoke-registry' "${output_file}" | head -n1 | cut -d: -f1)"
sdk_line="$(grep -n -F -- 'SDK BUILD SMOKE TEST PASSED' "${output_file}" | head -n1 | cut -d: -f1)"
remove_line="$(grep -n -F -- '==> Removing the registry container lumesof-smoke-registry' "${output_file}" | head -n1 | cut -d: -f1)"
if [[ -z "${start_line}" || -z "${sdk_line}" || -z "${remove_line}" || "${start_line}" -ge "${sdk_line}" || "${sdk_line}" -ge "${remove_line}" ]]; then
  echo "expected the registry start, then the sdk-build test, then the removal" >&2
  cat "${output_file}" >&2
  exit 1
fi
# The gateway is read from the bridge network.
expected_inspect_call="$(printf '%s\n' network inspect bridge -f '{{(index .IPAM.Config 0).Gateway}}' ---)"
if [[ "$(_callsWith "${docker_args}" network)" != "${expected_inspect_call}" ]]; then
  echo "expected one docker network inspect of the bridge gateway" >&2
  cat "${docker_args}" >&2
  exit 1
fi
# The registry API is probed before the launcher runs, and the profile's
# insecure registries are read.
grep -Fx -- 'http://localhost:5000/v2/' "${curl_args}" >/dev/null
if [[ -z "$(_callsWith "${minikube_args}" profile list -o json)" ]]; then
  echo "expected minikube profile list -o json to be read" >&2
  cat "${minikube_args}" >&2
  exit 1
fi

# --- A profile created without the setting fails sdk-build before docker ----
# The setting is fixed when the profile is created, so the nodes of an older
# profile would refuse every plain-HTTP pull.
for profiles in \
  '{"invalid": [], "valid": [{"Name": "minikube", "Config": {"Name": "minikube", "InsecureRegistry": null}}]}' \
  '{"invalid": [], "valid": [{"Name": "minikube", "Config": {"Name": "minikube", "InsecureRegistry": ["10.0.0.0/8"]}}, {"Name": "other", "Config": {"InsecureRegistry": ["172.17.0.1:5000"]}}]}'; do
  : >"${docker_args}"
  : >"${sdk_build_args}"
  set +e
  USER=test-user \
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
  LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
  LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
  LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
  LUMEFLOW_FAKE_MINIKUBE_PROFILES="${profiles}" \
  "${script_path}" \
    --provider=local \
    >"${output_file}" 2>&1
  status=$?
  set -e
  [[ "${status}" -eq 1 ]]
  grep -F -- "ERROR: minikube profile minikube was not created with --insecure-registry=172.17.0.1:5000" "${output_file}" >/dev/null
  grep -F -- "run 'minikube delete --profile=minikube'" "${output_file}" >/dev/null
  grep -F -- 'Cluster smoke tests failed: even-odd=PASS sdk-build=FAIL scatter-gather=PASS promise=PASS langgraph=PASS' "${output_file}" >/dev/null
  if [[ -s "${sdk_build_args}" ]] || grep -Fx -e ps -e run "${docker_args}" >/dev/null; then
    echo "did not expect docker or the sdk-build launcher for a profile without the setting" >&2
    cat "${docker_args}" >&2
    exit 1
  fi
done

# --- A missing tool or an unreadable profile fails sdk-build ---------------
# Each has its own message, and none tells the user to delete the profile.
minikube_fail_fake="${tmpdir}/minikube_fail.sh"
cat >"${minikube_fail_fake}" <<'EOF'
#!/usr/bin/env bash
# Answers like the main fake, except that `profile list` fails.
if [[ "${1:-}" == "profile" ]]; then
  echo "minikube: something went wrong" >&2
  exit 1
fi
exec "${LUMEFLOW_REAL_FAKE_MINIKUBE}" "$@"
EOF
chmod +x "${minikube_fail_fake}"
for failure in python3 curl profile-list profile-json profile-absent; do
  : >"${docker_args}"
  : >"${sdk_build_args}"
  case_env=()
  case "${failure}" in
    python3)
      case_env=("LUMEFLOW_PYTHON3_BIN=${tmpdir}/no-such-python3")
      expected="ERROR: ${tmpdir}/no-such-python3 is required by the sdk-build step and was not found."
      ;;
    curl)
      case_env=("LUMEFLOW_CURL_BIN=${tmpdir}/no-such-curl")
      expected="ERROR: ${tmpdir}/no-such-curl is required by the sdk-build step and was not found."
      ;;
    profile-list)
      case_env=("LUMEFLOW_MINIKUBE_BIN=${minikube_fail_fake}" "LUMEFLOW_REAL_FAKE_MINIKUBE=${minikube_fake}")
      expected="ERROR: minikube profile list -o json failed, so the insecure registries of minikube profile minikube could not be read."
      ;;
    profile-json)
      case_env=("LUMEFLOW_FAKE_MINIKUBE_PROFILES=not json")
      expected="ERROR: could not read the insecure registries of minikube profile minikube"
      ;;
    profile-absent)
      case_env=('LUMEFLOW_FAKE_MINIKUBE_PROFILES={"invalid": [], "valid": [{"Name": "other", "Config": {"InsecureRegistry": []}}]}')
      expected="ERROR: could not read the insecure registries of minikube profile minikube"
      ;;
  esac
  set +e
  env \
    USER=test-user \
    LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
    LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
    LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
    LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
    LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
    LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
    "${case_env[@]}" \
    "${script_path}" \
    --provider=local \
    >"${output_file}" 2>&1
  status=$?
  set -e
  if [[ "${status}" -ne 1 ]] || ! grep -F -- "${expected}" "${output_file}" >/dev/null; then
    echo "expected the ${failure} failure to exit 1 with: ${expected}" >&2
    cat "${output_file}" >&2
    exit 1
  fi
  grep -F -- 'sdk-build=FAIL' "${output_file}" >/dev/null
  if grep -F -- 'minikube delete' "${output_file}" >/dev/null; then
    echo "did not expect a delete instruction for the ${failure} failure" >&2
    cat "${output_file}" >&2
    exit 1
  fi
  if [[ -s "${sdk_build_args}" ]] || grep -Fx -e ps -e run "${docker_args}" >/dev/null; then
    echo "did not expect docker or the sdk-build launcher for the ${failure} failure" >&2
    cat "${docker_args}" >&2
    exit 1
  fi
done

# --- A registry that never answers fails sdk-build and is still removed ------
: >"${docker_args}"
: >"${sdk_build_args}"
: >"${curl_args}"
set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_FAKE_CURL_EXIT=7 \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
status=$?
set -e
[[ "${status}" -eq 1 ]]
grep -F -- 'ERROR: the registry container lumesof-smoke-registry did not answer at http://localhost:5000/v2/' "${output_file}" >/dev/null
grep -F -- 'sdk-build=FAIL' "${output_file}" >/dev/null
if [[ -s "${sdk_build_args}" ]]; then
  echo "did not expect the sdk-build launcher before the registry answered" >&2
  exit 1
fi
if [[ "$(grep -c -Fx -- 'http://localhost:5000/v2/' "${curl_args}")" -ne 10 ]]; then
  echo "expected ten readiness probes" >&2
  cat "${curl_args}" >&2
  exit 1
fi
if [[ -z "$(_callsWith "${docker_args}" rm -f lumesof-smoke-registry)" ]]; then
  echo "expected the registry container to be removed after the readiness failure" >&2
  cat "${docker_args}" >&2
  exit 1
fi

: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
: >"${port_forward_args}"
: >"${sdk_build_args}"
: >"${docker_args}"

USER=test-user \
GCLOUD_ACCESS_TOKEN=token-123 \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
"${script_path}" \
  --provider=gke \
  >"${output_file}" 2>&1

grep -Fx -- '--provider=gke' "${lumectl_args}" >/dev/null
grep -Fx -- '--gcloud-access-token=token-123' "${lumectl_args}" >/dev/null
_assertCreatedOnce gke
_assertLaunchersUse "${gke_cluster_id}" "${even_odd_args}" "${scatter_gather_args}"
# The gke create names its cluster as its argument; print-launch-command, which
# takes no such argument, as --cluster-name.
if [[ "$(_lumectlCall create gke | sed -n 3p)" != "test-user" ]]; then
  echo "FAIL: the gke create does not name test-user as its argument" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
if _lumectlCall create gke | grep -F -- '--cluster-name' >/dev/null; then
  echo "FAIL: create no longer takes --cluster-name" >&2
  exit 1
fi
grep -Fx -- '--cluster-name=test-user' <<<"$(_lumectlCall print-launch-command gke)" >/dev/null
grep -Fx -- '--subnetwork-name=test-user-k8s-subnet' "${lumectl_args}" >/dev/null
# Flow Server binds to no Google service account: no flag names one.
if grep -E -- '^--flow-server-' "${lumectl_args}" >/dev/null; then
  echo "FAIL: a retired Flow Server flag reached lumectl" >&2
  exit 1
fi
# gke runs the same kubernetes executor as local.
if grep -F -- '--executor-type' "${lumectl_args}" >/dev/null; then
  echo "FAIL: --executor-type no longer exists and must not be forwarded" >&2
  exit 1
fi
# The operator resources come from the cluster's shape: no retired flag is forwarded.
if grep -E -- '^--(executor-operator-|opnet-zone-spread-policy)' "${lumectl_args}" >/dev/null; then
  echo "FAIL: a retired sizing flag reached lumectl" >&2
  exit 1
fi
# The gke create names the namespace; the context and the public host are the
# provider's to resolve.
grep -Fx -- '--namespace=actgraph' "${lumectl_args}" >/dev/null
# The default workload identity and its organization are stated on every deploy:
# the orchestrator refuses to render a Security Controller without the identity,
# and `lumectl` never derives one in `fake` mode. The first GKE run of the
# Security Controller stack stopped at exactly that validation.
grep -Fx -- '--organization-id=22222222-2222-2222-2222-222222222222' "${lumectl_args}" >/dev/null
grep -Fx -- '--cluster-default-workload-identity=service:default-wp@22222222-2222-2222-2222-222222222222-workloads.lumesof.dev' "${lumectl_args}" >/dev/null

# gke the same way as local: the gateway through a port-forward, with the
# cluster's kubectl context and the run's Google token, and no Flow Server or
# Config Query public target (print-launch-command is asked once, before the
# deploy, for the context and host only).
for args_file in "${even_odd_args}" "${scatter_gather_args}" "${promise_args}" "${langgraph_args}"; do
  grep -Fx -- "--cluster-api-url=${cluster_api_url}" "${args_file}" >/dev/null
  if grep -E -- '^--(public-host|flow-server|config-service|tls-ca-cert-path)=|^--tls$' "${args_file}" >/dev/null; then
    echo "did not expect a direct-target flag for a gke smoke test" >&2
    cat "${args_file}" >&2
    exit 1
  fi
done
grep -Fx -- 'svc/cluster-api' "${port_forward_args}" >/dev/null
grep -Fx -- 'actgraph' "${port_forward_args}" >/dev/null
grep -Fx -- '--context=gke_test-project_us-central1-f_test-user' "${port_forward_args}" >/dev/null
grep -Fx -- '--token=token-123' "${port_forward_args}" >/dev/null
print_launch_count="$(grep -c -Fx -- 'print-launch-command' "${lumectl_args}")"
if [[ "${print_launch_count}" -ne 1 ]]; then
  echo "expected one print-launch-command on gke, got ${print_launch_count}" >&2
  exit 1
fi
# gke nodes cannot reach the registry on this machine, so the SDK build smoke
# test is not run there and no container is started.
if [[ -s "${sdk_build_args}" ]] || grep -F -- 'sdk-build=' "${output_file}" >/dev/null; then
  echo "did not expect the sdk-build smoke test on gke" >&2
  exit 1
fi
if [[ -s "${docker_args}" ]]; then
  echo "did not expect docker on gke" >&2
  cat "${docker_args}" >&2
  exit 1
fi
if grep -F -- '--insecure-registry' "${lumectl_args}" >/dev/null; then
  echo "did not expect --insecure-registry on gke" >&2
  exit 1
fi

set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_SDK_BUILD_EXIT_CODE=9 \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
status=$?
set -e

[[ "${status}" -eq 1 ]]
grep -F -- 'Cluster smoke tests failed: even-odd=PASS sdk-build=FAIL scatter-gather=PASS promise=PASS langgraph=PASS' "${output_file}" >/dev/null
# A failed run removes the container it started too.
if [[ -z "$(_callsWith "${docker_args}" rm -f lumesof-smoke-registry)" ]]; then
  echo "expected the registry container to be removed after a failed run" >&2
  cat "${docker_args}" >&2
  exit 1
fi

# --- A running registry container is reused and left running ----------------
: >"${docker_args}"
: >"${sdk_build_args}"
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_FAKE_DOCKER_RUNNING=abcdef012345 \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
grep -F -- 'Reusing the running registry container lumesof-smoke-registry' "${output_file}" >/dev/null
grep -Fx -- '--push-url=http://localhost:5000/operators' "${sdk_build_args}" >/dev/null
for verb in run rm; do
  if [[ -n "$(_callsWith "${docker_args}" "${verb}")" ]]; then
    echo "did not expect docker ${verb} when the container already runs" >&2
    cat "${docker_args}" >&2
    exit 1
  fi
done
grep -F -- 'sdk-build=PASS' "${output_file}" >/dev/null

# --- A taken port fails the sdk-build step with a clear message --------------
: >"${docker_args}"
: >"${sdk_build_args}"
set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_FAKE_DOCKER_RUN_ERROR='docker: Error response from daemon: driver failed programming external connectivity: Bind for 0.0.0.0:5000 failed: port is already allocated.' \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
status=$?
set -e
[[ "${status}" -eq 1 ]]
grep -F -- 'ERROR: port 5000 is taken, so the registry container lumesof-smoke-registry could not start.' "${output_file}" >/dev/null
grep -F -- 'Cluster smoke tests failed: even-odd=PASS sdk-build=FAIL scatter-gather=PASS promise=PASS langgraph=PASS' "${output_file}" >/dev/null
if [[ -s "${sdk_build_args}" ]]; then
  echo "did not expect the sdk-build test to run without its registry" >&2
  exit 1
fi
if [[ -n "$(_callsWith "${docker_args}" rm)" ]]; then
  echo "did not expect a removal of a container this run did not start" >&2
  cat "${docker_args}" >&2
  exit 1
fi

# --- Without docker the sdk-build step fails with a clear message ------------
: >"${sdk_build_args}"
set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_DOCKER_BIN="${tmpdir}/no-such-docker" \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
status=$?
set -e
[[ "${status}" -eq 1 ]]
grep -F -- "ERROR: ${tmpdir}/no-such-docker is required by the sdk-build step and was not found." "${output_file}" >/dev/null
grep -F -- 'sdk-build=FAIL' "${output_file}" >/dev/null
if [[ -s "${sdk_build_args}" ]]; then
  echo "did not expect the sdk-build test to run without docker" >&2
  exit 1
fi

# --- The gateway docker reports is the one used ------------------------------
# A gateway other than the usual 172.17.0.1 reaches the create's flag, the pull
# URL and the profile check, so the address is read, not assumed. The profile
# lists only that address, so the check passes only if it looks for it. No
# cluster is recorded, so the run creates one.
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${sdk_build_args}"
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_FAKE_DOCKER_GATEWAY='10.20.30.1' \
LUMEFLOW_FAKE_MINIKUBE_PROFILES='{"invalid": [], "valid": [{"Name": "minikube", "Config": {"Name": "minikube", "InsecureRegistry": ["10.20.30.1:5000"]}}]}' \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1 || {
  echo "expected the run with gateway 10.20.30.1 to pass" >&2
  cat "${output_file}" >&2
  exit 1
}
if [[ -z "$(_callsWith "${lumectl_args}" create --provider=local --insecure-registry=10.20.30.1:5000)" ]]; then
  echo "expected the local create to pass the gateway docker reported" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
grep -Fx -- '--pull-url=10.20.30.1:5000/operators' "${sdk_build_args}" >/dev/null
grep -F -- 'Cluster smoke tests passed: even-odd=PASS sdk-build=PASS' "${output_file}" >/dev/null
if grep -F -- '172.17.0.1' "${lumectl_args}" "${sdk_build_args}" "${output_file}" >/dev/null; then
  echo "did not expect the usual gateway when docker reported another" >&2
  exit 1
fi

# --- An unreadable bridge gateway fails sdk-build ----------------------------
# Without the gateway there is no pull address and no --insecure-registry, so
# the profile is created without the flag and the step fails with the reason.
: >"${lumectl_args}"
: >"${docker_args}"
: >"${sdk_build_args}"
set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_FAKE_DOCKER_GATEWAY='' \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
status=$?
set -e
[[ "${status}" -eq 1 ]]
grep -F -- 'WARNING: could not read the Docker bridge gateway; the minikube profile is created without --insecure-registry, so an sdk-build step on it fails until the profile is recreated.' "${output_file}" >/dev/null
grep -F -- 'ERROR: could not read the gateway of the Docker bridge network' "${output_file}" >/dev/null
grep -F -- 'Cluster smoke tests failed: even-odd=PASS sdk-build=FAIL scatter-gather=PASS promise=PASS langgraph=PASS' "${output_file}" >/dev/null
if grep -F -- '--insecure-registry' "${lumectl_args}" >/dev/null; then
  echo "did not expect --insecure-registry without a gateway" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
if [[ -s "${sdk_build_args}" || -n "$(_callsWith "${docker_args}" run)" ]]; then
  echo "did not expect the registry or the sdk-build launcher without a gateway" >&2
  cat "${docker_args}" >&2
  exit 1
fi

set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_SCATTER_GATHER_EXIT_CODE=9 \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
status=$?
set -e

[[ "${status}" -eq 1 ]]
grep -F -- 'Cluster smoke tests failed: even-odd=PASS sdk-build=PASS scatter-gather=FAIL promise=PASS' "${output_file}" >/dev/null

set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_PROMISE_EXIT_CODE=9 \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
status=$?
set -e

[[ "${status}" -eq 1 ]]
grep -F -- 'Cluster smoke tests failed: even-odd=PASS sdk-build=PASS scatter-gather=PASS promise=FAIL langgraph=PASS' "${output_file}" >/dev/null

set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_LANGGRAPH_EXIT_CODE=9 \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1
status=$?
set -e

[[ "${status}" -eq 1 ]]
grep -F -- 'Cluster smoke tests failed: even-odd=PASS sdk-build=PASS scatter-gather=PASS promise=PASS langgraph=FAIL' "${output_file}" >/dev/null

: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
: >"${kubectl_args}"

USER=test-user \
GCLOUD_ACCESS_TOKEN=token-123 \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_KUBECTL_BIN="${kubectl_fake}" \
LUMEFLOW_KUBECTL_ARGS_FILE="${kubectl_args}" \
"${script_path}" \
  --provider=gke \
  --fast-code \
  >"${output_file}" 2>&1

grep -Fx -- 'create' "${lumectl_args}" >/dev/null
grep -Fx -- '--build' "${lumectl_args}" >/dev/null
if grep -Fx -- '--clean' "${lumectl_args}" >/dev/null; then
  echo "did not expect --clean for --fast-code deploy" >&2
  exit 1
fi
grep -Fx -- 'rollout' "${kubectl_args}" >/dev/null
grep -Fx -- '--context=gke_test-project_us-central1-f_test-user' "${kubectl_args}" >/dev/null
grep -Fx -- '--token=token-123' "${kubectl_args}" >/dev/null
grep -Fx -- 'restart' "${kubectl_args}" >/dev/null
grep -Fx -- 'deployment/flow-server' "${kubectl_args}" >/dev/null
grep -Fx -- 'deployment/executor-control' "${kubectl_args}" >/dev/null
grep -Fx -- 'deployment/opnet-server' "${kubectl_args}" >/dev/null
if grep -Fx -- 'deployment/flow-db' "${kubectl_args}" >/dev/null; then
  echo "did not expect flow-db to be restarted in --fast-code" >&2
  exit 1
fi
for excluded in deployment/opnet-substrate-replica0 deployment/opnet-substrate-replica1 deployment/opnet-substrate-replica2; do
  if grep -Fx -- "${excluded}" "${kubectl_args}" >/dev/null; then
    echo "did not expect ${excluded} to be restarted in --fast-code (braft quorum)" >&2
    exit 1
  fi
done
grep -Fx -- '--namespace=actgraph' "${lumectl_args}" >/dev/null

: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
: >"${kubectl_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_KUBECTL_BIN="${kubectl_fake}" \
LUMEFLOW_KUBECTL_ARGS_FILE="${kubectl_args}" \
"${script_path}" \
  --provider=local \
  --fast-config \
  >"${output_file}" 2>&1

grep -Fx -- 'create' "${lumectl_args}" >/dev/null
if grep -Fx -- '--build' "${lumectl_args}" >/dev/null; then
  echo "did not expect --build for --fast-config deploy" >&2
  exit 1
fi
# No build and no image tag select release mode at its stable default
# (RELEASE_DESIGN.md §6).
if grep -E -- '^--image-tag($|=)' "${lumectl_args}" >/dev/null; then
  echo "did not expect --image-tag for --fast-config deploy" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
if grep -Fx -- '--clean' "${lumectl_args}" >/dev/null; then
  echo "did not expect --clean for --fast-config deploy" >&2
  exit 1
fi
if [[ -s "${kubectl_args}" ]]; then
  echo "did not expect kubectl rollout for --fast-config deploy" >&2
  cat "${kubectl_args}" >&2
  exit 1
fi

set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
"${script_path}" \
  --provider=gke \
  --fast-code \
  --fast-config \
  >"${output_file}" 2>&1
status=$?
set -e
[[ "${status}" -ne 0 ]]
grep -F -- 'mutually exclusive' "${output_file}" >/dev/null

: >"${lumectl_args}"
: >"${clusters_file}"

USER=test-user \
GCLOUD_ACCESS_TOKEN=token-123 \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
"${script_path}" \
  teardown \
  --provider=gke \
  >"${output_file}" 2>&1

_assertClusterDeleteArgv \
  test-user \
  --provider=gke \
  --yolo-confirm=gke:test-user \
  --gcloud-access-token=token-123
grep -F -- 'Cluster teardown completed.' "${output_file}" >/dev/null

# --- local teardown deletes the cluster recorded under the default context ---
: >"${lumectl_args}"
: >"${clusters_file}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
"${script_path}" \
  teardown \
  --provider=local \
  >"${output_file}" 2>&1

_assertClusterDeleteArgv \
  minikube \
  --provider=local \
  --yolo-confirm=local:minikube
grep -F -- 'Cluster teardown completed.' "${output_file}" >/dev/null

# --- The kubernetes executor is forwarded with its required settings ---------
# Operator CPU and memory requests and limits are required cluster settings with
# no implicit default, so materialization rejects an opt-in that omits them. The
# load-bearing assertion is that this script supplies them on both providers:
# without them a provisioned GKE operator pool would be billed and then fail at
# deploy.
for provider in local gke; do
  : >"${lumectl_args}"
  : >"${clusters_file}"
  : >"${even_odd_args}"
  : >"${scatter_gather_args}"
  USER=test-user \
  GCLOUD_ACCESS_TOKEN=token-123 \
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
  LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
  LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
  LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
  "${script_path}" \
    "--provider=${provider}" \
    >"${output_file}" 2>&1

  if grep -F -- '--executor-operator-' "${lumectl_args}" >/dev/null; then
    echo "FAIL: the retired --executor-operator-* flags reached lumectl (${provider})" >&2
    exit 1
  fi
done

# --- The removed --executor-type flag is refused before lumectl runs ---------
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
set +e
USER=test-user \
GCLOUD_ACCESS_TOKEN=token-123 \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
"${script_path}" \
  --provider=gke \
  --executor-type=kubernetes \
  >"${output_file}" 2>&1
status=$?
set -e
if [[ "${status}" -eq 0 ]]; then
  echo "FAIL: --executor-type=kubernetes was accepted instead of refused" >&2
  exit 1
fi
if ! grep -F -- 'Unknown flag: --executor-type=kubernetes' "${output_file}" >/dev/null; then
  echo "FAIL: expected 'Unknown flag: --executor-type=kubernetes' in the output" >&2
  exit 1
fi
if [[ -s "${lumectl_args}" ]]; then
  echo "FAIL: --executor-type=kubernetes reached lumectl instead of being refused" >&2
  exit 1
fi

# --- --node-pool and --pool-node-names are retired ---------------------------
# Named operator pools are gone (cluster shapes design section 9), so the flags
# that created one for the even-odd run are unknown, and refused before lumectl.
for retired in --node-pool=team-a --pool-node-names=worker-7; do
  : >"${lumectl_args}"
  set +e
  USER=test-user \
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  "${script_path}" \
    --provider=local \
    "${retired}" \
    >"${output_file}" 2>&1
  status=$?
  set -e
  [[ "${status}" -ne 0 ]]
  grep -F -- "Unknown flag: ${retired}" "${output_file}" >/dev/null
  if [[ -s "${lumectl_args}" ]]; then
    echo "FAIL: ${retired} reached lumectl instead of being refused" >&2
    exit 1
  fi
done

# --- No provider is given the retired pool flag ------------------------------
# Every provider places operators by the operator class, not a pool; lumectl
# has no `--executor-operator-node-pool` any more.
for provider in gke local; do
  : >"${lumectl_args}"
  : >"${clusters_file}"

  USER=test-user \
  GCLOUD_ACCESS_TOKEN=token-123 \
  GKE_OPERATOR_NODE_POOL=custom-operators \
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
  LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
  LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
  LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
  "${script_path}" \
    "--provider=${provider}" \
    >"${output_file}" 2>&1

  if grep -F -- '--executor-operator-node-pool' "${lumectl_args}" >/dev/null; then
    echo "did not expect --executor-operator-node-pool on the ${provider} provider" >&2
    exit 1
  fi
done

# --- No pool is named to the job and none is created ------------------------
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1

if grep -F -- '--node-pool=' "${even_odd_args}" >/dev/null; then
  echo "did not expect --node-pool in the even-odd argv" >&2
  exit 1
fi
if grep -Fx -- 'node-pools' "${lumectl_args}" >/dev/null; then
  echo "did not expect a node pool to be created" >&2
  exit 1
fi

# --- A cluster this machine has recorded is redeployed, never created -------
# A second `create` of a recorded (name, provider) is refused, so the script
# looks the cluster up in `clusters list` first; the redeploy takes the record's
# inputs and only this run's image and clean overrides, and the launchers get
# the recorded UUID.
: >"${lumectl_args}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
recorded_local_id="5a0c1000-0000-4000-8000-0000000000ff"
printf '%s\n' "minikube local ${recorded_local_id} actgraph" >"${clusters_file}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1

redeploy_call="$(_lumectlCall redeploy local)"
expected_redeploy="$(printf '%s\n' clusters redeploy minikube --provider=local --build --clean)"
if [[ "${redeploy_call}" != "${expected_redeploy}" ]]; then
  echo "unexpected redeploy argv" >&2
  echo "expected:" >&2
  echo "${expected_redeploy}" >&2
  echo "actual:" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
if grep -Fx -- 'create' "${lumectl_args}" >/dev/null; then
  echo "did not expect a create for a recorded cluster" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
_assertLaunchersUse "${recorded_local_id}" "${even_odd_args}" "${scatter_gather_args}"
grep -F -- 'Cluster smoke tests passed: even-odd=PASS sdk-build=PASS scatter-gather=PASS promise=PASS langgraph=PASS' "${output_file}" >/dev/null

# --- A recorded cluster in another namespace is refused, never redeployed ----
# A cluster recorded before the control namespace became `actgraph`: the
# redeploy would replay `lumeflow-local` while the wipe, the port-forward and
# the launchers use `actgraph`, so the run stops before the redeploy and names
# the namespace and the teardown.
: >"${lumectl_args}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
printf '%s\n' "minikube local ${recorded_local_id} lumeflow-local" >"${clusters_file}"

if USER=test-user \
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
  LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
  LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
  LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
  "${script_path}" \
    --provider=local \
    >"${output_file}" 2>&1; then
  echo "expected a recorded cluster in lumeflow-local to be refused" >&2
  cat "${output_file}" >&2
  exit 1
fi
grep -F -- 'ERROR: existing cluster minikube is in namespace lumeflow-local; tear it down first (./lumecode/actgraph/runtime/v1/demo/run_cluster_smoke_tests.sh teardown --provider=local)' "${output_file}" >/dev/null
for refused in redeploy create delete; do
  if grep -Fx -- "${refused}" "${lumectl_args}" >/dev/null; then
    echo "did not expect ${refused} for a recorded cluster in another namespace" >&2
    cat "${lumectl_args}" >&2
    exit 1
  fi
done
if [[ -s "${even_odd_args}" || -s "${scatter_gather_args}" ]]; then
  echo "did not expect a smoke launcher to run against a refused cluster" >&2
  exit 1
fi

# --- kubeconfig: the preflight, the deploy, and the same job checks ----------
# The provider creates no cluster, so `create` is the read-only preflight and
# the context and public host come in on the command line, not from
# print-launch-command.
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
: >"${kubectl_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_MINIKUBE_BIN="${minikube_fake}" \
"${script_path}" \
  --provider=kubeconfig \
  >"${output_file}" 2>&1

grep -Fx -- 'create' "${lumectl_args}" >/dev/null
grep -Fx -- '--provider=kubeconfig' "${lumectl_args}" >/dev/null
_assertCreatedOnce kubeconfig
_assertLaunchersUse "${kubeconfig_cluster_id}" "${even_odd_args}" "${scatter_gather_args}"
# The context defaults to minikube and the public host comes from `minikube ip`.
grep -Fx -- '--context=minikube' "${lumectl_args}" >/dev/null
grep -Fx -- '--public-host=192.168.49.2' "${lumectl_args}" >/dev/null
grep -Fx -- '--namespace=lumeflow-kubeconfig' "${lumectl_args}" >/dev/null
# The images come from the registry the local run pulls from, and minikube's
# default StorageClass cannot run the substrate volume's fsGroup pass.
grep -Fx -- '--oci-registry-type=gcr' "${lumectl_args}" >/dev/null
grep -Fx -- '--ephemeral-substrate' "${lumectl_args}" >/dev/null
# The kubeconfig deploy states the organization and the default service
# identity, like the local deploy, and leaves the identity authority at its
# default (`fake`). The fake lumectl ends each call with `---`, so this reads
# the one call that is the kubeconfig deploy.
kubeconfig_deploy_args="$(
  awk '
    $0 == "---" { if (call ~ /\ncreate\n/ && call ~ /\n--provider=kubeconfig\n/) printf "%s", call; call = "\n"; next }
    { call = call $0 "\n" }
    BEGIN { call = "\n" }
  ' "${lumectl_args}"
)"
if [[ -z "${kubeconfig_deploy_args}" ]]; then
  echo "expected a kubeconfig create call" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
grep -Fx -- '--organization-id=22222222-2222-2222-2222-222222222222' <<<"${kubeconfig_deploy_args}" >/dev/null
grep -Fx -- '--cluster-default-workload-identity=service:default-wp@22222222-2222-2222-2222-222222222222-workloads.lumesof.dev' <<<"${kubeconfig_deploy_args}" >/dev/null
if grep -F -- '--service-identity-authority' "${lumectl_args}" >/dev/null; then
  echo "did not expect --service-identity-authority on any lumectl call" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
# A running cluster is not recreated.
if grep -Fx -- '--provider=local' "${lumectl_args}" >/dev/null; then
  echo "did not expect a local create when the cluster is already running" >&2
  exit 1
fi
# print-launch-command is not run: nothing about this cluster is this script's
# to resolve.
if grep -Fx -- 'print-launch-command' "${lumectl_args}" >/dev/null; then
  echo "did not expect print-launch-command on the kubeconfig provider" >&2
  exit 1
fi
# No retired operator resource flag is forwarded here either.
if grep -F -- '--executor-operator-' "${lumectl_args}" >/dev/null; then
  echo "FAIL: the retired --executor-operator-* flags reached lumectl (kubeconfig)" >&2
  exit 1
fi
# The same job checks the local provider runs, through the cluster API.
grep -Fx -- "--cluster-api-url=${cluster_api_url}" "${even_odd_args}" >/dev/null
grep -Fx -- "--cluster-api-url=${cluster_api_url}" "${scatter_gather_args}" >/dev/null
if grep -E -- '^--(public-host|flow-server|config-service)=|^--tls$' "${even_odd_args}" >/dev/null; then
  echo "did not expect a direct-target flag for the kubeconfig even-odd smoke test" >&2
  exit 1
fi
# The minikube context reaches the same host registry the local run uses.
grep -Fx -- "--cluster-api-url=${cluster_api_url}" "${sdk_build_args}" >/dev/null
grep -Fx -- '--push-url=http://localhost:5000/operators' "${sdk_build_args}" >/dev/null
grep -Fx -- '--pull-url=172.17.0.1:5000/operators' "${sdk_build_args}" >/dev/null
grep -F -- 'Cluster smoke tests passed: even-odd=PASS sdk-build=PASS scatter-gather=PASS promise=PASS' "${output_file}" >/dev/null
# lumectl refuses --insecure-registry off local, and no profile was created.
if grep -F -- '--insecure-registry' "${lumectl_args}" >/dev/null; then
  echo "did not expect --insecure-registry on a kubeconfig call" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi

# --- kubeconfig: an explicit context and public host are forwarded -----------
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
"${script_path}" \
  --provider=kubeconfig \
  --context=prod-cluster \
  --public-host=10.0.0.5 \
  >"${output_file}" 2>&1

grep -Fx -- '--context=prod-cluster' "${lumectl_args}" >/dev/null
grep -Fx -- '--public-host=10.0.0.5' "${lumectl_args}" >/dev/null

# --- kubeconfig: a context that is not minikube needs a public host ----------
# Nothing in this script can work out the address of a cluster it did not
# create, and guessing one would point the smoke clients at the wrong place.
: >"${lumectl_args}"
: >"${clusters_file}"
set +e
USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
"${script_path}" \
  --provider=kubeconfig \
  --context=prod-cluster \
  >"${output_file}" 2>&1
status=$?
set -e
[[ "${status}" -ne 0 ]]
grep -F -- '--public-host is required with --provider=kubeconfig' "${output_file}" >/dev/null
if [[ -s "${lumectl_args}" ]]; then
  echo "FAIL: the run reached lumectl instead of being refused" >&2
  exit 1
fi

# --- --context and --public-host belong to the kubeconfig provider alone -----
for flag in --context=minikube --public-host=192.168.49.2; do
  : >"${lumectl_args}"
  : >"${clusters_file}"
  set +e
  USER=test-user \
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  "${script_path}" \
    --provider=local \
    "${flag}" \
    >"${output_file}" 2>&1
  status=$?
  set -e
  [[ "${status}" -ne 0 ]]
  grep -F -- 'requires --provider=kubeconfig' "${output_file}" >/dev/null
done

# --- kubeconfig teardown deletes the namespaces and the profile it started ---
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${minikube_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_MINIKUBE_BIN="${minikube_fake}" \
"${script_path}" \
  teardown \
  --provider=kubeconfig \
  >"${output_file}" 2>&1

# Named by its context, as `create` recorded it; the namespaces come from the
# record, not from a flag.
_assertClusterDeleteArgv \
  minikube \
  --provider=kubeconfig \
  --yolo-confirm=kubeconfig:minikube
grep -F -- 'Cluster teardown completed.' "${output_file}" >/dev/null
# On the minikube context the profile the run started goes too, after the
# namespaces, and without --purge (which would take every other profile).
if [[ "$(awk '$0 == "---" { if (call != "") print call; call = ""; next } { call = call (call == "" ? "" : " ") $0 }' "${minikube_args}" | grep -E '^delete ')" != "delete --profile=minikube" ]]; then
  echo "expected exactly one minikube delete --profile=minikube on kubeconfig teardown" >&2
  cat "${minikube_args}" >&2
  exit 1
fi
grep -F -- 'Deleting minikube profile minikube...' "${output_file}" >/dev/null

# --- kubeconfig teardown keeps the profile a recorded local cluster runs on --
# The local provider's cluster lives on the same minikube profile. While its
# record is there, the kubeconfig teardown removes only its own deployment.
: >"${lumectl_args}"
: >"${minikube_args}"
printf '%s\n' \
  "minikube local ${local_cluster_id}" \
  "minikube kubeconfig ${kubeconfig_cluster_id}" \
  >"${clusters_file}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_MINIKUBE_BIN="${minikube_fake}" \
"${script_path}" \
  teardown \
  --provider=kubeconfig \
  >"${output_file}" 2>&1

_assertClusterDeleteArgv \
  minikube \
  --provider=kubeconfig \
  --yolo-confirm=kubeconfig:minikube
grep -F -- 'Cluster teardown completed.' "${output_file}" >/dev/null
if grep -Fx -- 'delete' "${minikube_args}" >/dev/null; then
  echo "did not expect minikube delete while a local record names the profile" >&2
  cat "${minikube_args}" >&2
  exit 1
fi
grep -F -- 'Keeping minikube profile minikube' "${output_file}" >/dev/null
# Only the kubeconfig record went; the local one is untouched.
if [[ "$(cat "${clusters_file}")" != "minikube local ${local_cluster_id}" ]]; then
  echo "expected only the local record to remain after the kubeconfig teardown" >&2
  cat "${clusters_file}" >&2
  exit 1
fi
: >"${clusters_file}"

# --- kubeconfig teardown on another context never touches minikube ----------
: >"${lumectl_args}"
: >"${minikube_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_MINIKUBE_BIN="${minikube_fake}" \
"${script_path}" \
  teardown \
  --provider=kubeconfig \
  --context=prod-cluster \
  >"${output_file}" 2>&1

_assertClusterDeleteArgv \
  prod-cluster \
  --provider=kubeconfig \
  --yolo-confirm=kubeconfig:prod-cluster
if [[ -s "${minikube_args}" ]]; then
  echo "did not expect minikube on a kubeconfig teardown of another context" >&2
  cat "${minikube_args}" >&2
  exit 1
fi

# --- kubeconfig on minikube with no cluster starts the profile itself -------
# The provider creates nothing, writes nothing to nodes, and the preflight
# refuses a cluster without a control node and an operator node. The run starts
# the minikube profile with the local provider's start arguments, never through
# `clusters create --provider=local` (which would put a second ActGraph
# deployment on the cluster), and labels and taints the nodes as a cluster's
# administrator would (CLUSTER_SHAPES_DESIGN.md section 8): the first the
# control node, the others operator nodes.
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
: >"${minikube_args}"
: >"${kubectl_args}"

USER=test-user \
LUMEFLOW_KUBECTL_ARGS_FILE="${kubectl_args}" \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_MINIKUBE_BIN="${minikube_fake}" \
LUMEFLOW_MINIKUBE_ARGS_FILE="${minikube_args}" \
LUMEFLOW_FAKE_MINIKUBE_STATUS=7 \
"${script_path}" \
  --provider=kubeconfig \
  >"${output_file}" 2>&1

minikube_calls="$(awk '$0 == "---" { if (call != "") print call; call = ""; next } { call = call (call == "" ? "" : " ") $0 }' "${minikube_args}")"
expected_start="start --profile=minikube --install-addons=false --network=bridge --nodes=3 --cni=calico --kubernetes-version=v1.29.0 --memory=9g --cpus=3 --insecure-registry=172.17.0.1:5000"
if [[ "$(grep -E '^start ' <<<"${minikube_calls}")" != "${expected_start}" ]]; then
  echo "expected exactly: ${expected_start}" >&2
  echo "${minikube_calls}" >&2
  exit 1
fi
for addon in default-storageclass storage-provisioner metrics-server; do
  grep -Fx -- "addons enable ${addon} --profile=minikube" <<<"${minikube_calls}" >/dev/null
done
grep -F -- 'starting minikube profile minikube' "${output_file}" >/dev/null
if grep -Fx -- '--provider=local' "${lumectl_args}" >/dev/null; then
  echo "did not expect a local create: it would deploy a second ActGraph onto the kubeconfig cluster" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
kubectl_calls="$(awk '$0 == "---" { if (call != "") print call; call = ""; next } { call = call (call == "" ? "" : " ") $0 }' "${kubectl_args}")"
for expected_call in \
  "--context=minikube label node minikube lumesof.dev/control-pool=true --overwrite" \
  "--context=minikube label node minikube-m02 lumesof.dev/workload=operator --overwrite" \
  "--context=minikube taint node minikube-m02 lumesof.dev/workload=operator:NoSchedule --overwrite" \
  "--context=minikube label node minikube-m03 lumesof.dev/workload=operator --overwrite" \
  "--context=minikube taint node minikube-m03 lumesof.dev/workload=operator:NoSchedule --overwrite"; do
  if ! grep -Fx -- "${expected_call}" <<<"${kubectl_calls}" >/dev/null; then
    echo "expected the kubectl call: ${expected_call}" >&2
    echo "${kubectl_calls}" >&2
    exit 1
  fi
done
if [[ "$(grep -cE ' (label|taint) node ' <<<"${kubectl_calls}")" != "5" ]]; then
  echo "expected exactly five node writes" >&2
  echo "${kubectl_calls}" >&2
  exit 1
fi
if grep -F -- '--node-names' "${lumectl_args}" >/dev/null; then
  echo "--node-names is retired" >&2
  exit 1
fi
_assertCreatedOnce kubeconfig
_assertLaunchersUse "${kubeconfig_cluster_id}" "${even_odd_args}" "${scatter_gather_args}" "${sdk_build_args}"
# The minikube profile this run starts trusts the host registry; no kubeconfig
# call takes the flag.
if [[ -z "$(_callsWith "${minikube_args}" start --profile=minikube --insecure-registry=172.17.0.1:5000)" ]]; then
  echo "expected the kubeconfig run's minikube start to pass --insecure-registry=172.17.0.1:5000" >&2
  cat "${minikube_args}" >&2
  exit 1
fi
if [[ -n "$(_callsWith "${lumectl_args}" --insecure-registry=172.17.0.1:5000)" ]]; then
  echo "did not expect --insecure-registry on a kubeconfig call" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
grep -F -- 'Cluster smoke tests passed: even-odd=PASS sdk-build=PASS scatter-gather=PASS promise=PASS' "${output_file}" >/dev/null

# --- kubeconfig on a running minikube profile starts nothing and labels nothing
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${minikube_args}"
: >"${kubectl_args}"

USER=test-user \
LUMEFLOW_KUBECTL_ARGS_FILE="${kubectl_args}" \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_MINIKUBE_BIN="${minikube_fake}" \
LUMEFLOW_MINIKUBE_ARGS_FILE="${minikube_args}" \
"${script_path}" \
  --provider=kubeconfig \
  >"${output_file}" 2>&1

if grep -Fx -- 'start' "${minikube_args}" >/dev/null || grep -E '^(label|taint)$' "${kubectl_args}" >/dev/null; then
  echo "did not expect a minikube start or a node write on a running profile" >&2
  cat "${minikube_args}" "${kubectl_args}" >&2
  exit 1
fi

# --- a recorded local cluster whose minikube profile is gone is created again -
# A redeploy provisions nothing, so a record that outlived its profile (a
# reboot, `minikube stop`, `minikube delete`) would wait on a kube API that is
# not there on every run. The record is deleted through `clusters delete` and
# the cluster created; the launchers get the new UUID.
: >"${lumectl_args}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
printf '%s\n' "minikube local 5a0c1000-0000-4000-8000-0000000000ff" >"${clusters_file}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_FAKE_MINIKUBE_STATUS=7 \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1

_assertClusterDeleteArgv \
  minikube \
  --provider=local \
  --yolo-confirm=local:minikube
if grep -Fx -- 'redeploy' "${lumectl_args}" >/dev/null; then
  echo "did not expect a redeploy of a cluster whose minikube profile is gone" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
delete_line="$(grep -n -Fx -- 'delete' "${lumectl_args}" | head -n1 | cut -d: -f1)"
create_line="$(grep -n -Fx -- 'create' "${lumectl_args}" | head -n1 | cut -d: -f1)"
if [[ -z "${create_line}" || "${delete_line}" -ge "${create_line}" ]]; then
  echo "expected the record deleted before the create" >&2
  cat "${lumectl_args}" >&2
  exit 1
fi
_assertLaunchersUse "${local_cluster_id}" "${even_odd_args}" "${scatter_gather_args}"

# --- a non-minikube context is never created and never probed ----------------
# This script may only create the cluster it knows how to create. Its nodes
# cannot reach the registry on this machine, so the sdk-build
# test is skipped, and the skip does not fail the run.
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${even_odd_args}"
: >"${scatter_gather_args}"
: >"${minikube_args}"
: >"${sdk_build_args}"
: >"${docker_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_MINIKUBE_BIN="${minikube_fake}" \
LUMEFLOW_MINIKUBE_ARGS_FILE="${minikube_args}" \
LUMEFLOW_FAKE_MINIKUBE_STATUS=7 \
"${script_path}" \
  --provider=kubeconfig \
  --context=prod-cluster \
  --public-host=10.0.0.5 \
  >"${output_file}" 2>&1

if [[ -s "${minikube_args}" ]]; then
  echo "did not expect minikube to be consulted for a non-minikube context" >&2
  cat "${minikube_args}" >&2
  exit 1
fi
if grep -Fx -- '--provider=local' "${lumectl_args}" >/dev/null; then
  echo "did not expect a local create for a cluster this script did not make" >&2
  exit 1
fi
grep -Fx -- '--context=prod-cluster' "${lumectl_args}" >/dev/null
grep -Fx -- '--public-host=10.0.0.5' "${lumectl_args}" >/dev/null
grep -F -- 'Skipping sdk-build smoke test: context prod-cluster is not minikube' "${output_file}" >/dev/null
grep -F -- 'Cluster smoke tests passed: even-odd=PASS sdk-build=SKIP scatter-gather=PASS promise=PASS langgraph=PASS' "${output_file}" >/dev/null
if [[ -s "${sdk_build_args}" || -s "${docker_args}" ]]; then
  echo "did not expect the sdk-build test or docker on a non-minikube context" >&2
  cat "${docker_args}" >&2
  exit 1
fi

# --- reliability_test forwards the provider the binary now accepts -----------
# The binary reads --provider only to decide whether kubectl needs a Google
# token and how many graph copies to require, and kubeconfig answers both the
# way local does. Before it took the provider, this run built and deployed for
# tens of minutes and then died in the binary's argparse.
cat >"${reliability_fake}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"${LUMEFLOW_RELIABILITY_ARGS_FILE}"
EOF
chmod +x "${reliability_fake}"

: >"${lumectl_args}"
: >"${clusters_file}"
: >"${reliability_args}"
: >"${minikube_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_OPNET_RELIABILITY_TEST_BIN="${reliability_fake}" \
LUMEFLOW_RELIABILITY_ARGS_FILE="${reliability_args}" \
LUMEFLOW_MINIKUBE_BIN="${minikube_fake}" \
LUMEFLOW_MINIKUBE_ARGS_FILE="${minikube_args}" \
"${script_path}" \
  reliability_test \
  --provider=kubeconfig \
  >"${output_file}" 2>&1

grep -Fx -- '--provider=kubeconfig' "${reliability_args}" >/dev/null
grep -Fx -- '--kubectl-context=minikube' "${reliability_args}" >/dev/null
_assertLaunchersUse "${kubeconfig_cluster_id}" "${reliability_args}"
grep -Fx -- '--namespace=lumeflow-kubeconfig' "${reliability_args}" >/dev/null
grep -Fx -- "--cluster-api-url=${cluster_api_url}" "${reliability_args}" >/dev/null
if grep -E -- '^--(flow-server|config-service|tls-ca-cert-path)=' "${reliability_args}" >/dev/null; then
  echo "did not expect a direct-target flag on the kubeconfig reliability run" >&2
  exit 1
fi

# --- `minikube ip` asks for the profile the run is using ---------------------
# Without the profile it answers for whichever cluster happens to be the active
# one, and the smoke clients would be pointed at another cluster's address.
grep -Fx -- 'ip' "${minikube_args}" >/dev/null
minikube_profile_args="$(grep -c -Fx -- '--profile=minikube' "${minikube_args}")"
if [[ "${minikube_profile_args}" -lt 2 ]]; then
  echo "expected both minikube status and minikube ip to name the profile" >&2
  cat "${minikube_args}" >&2
  exit 1
fi

# --- A clean local run wipes the minikube deployment data first --------------
# Minikube's hostPath provisioner gives a new claim the old claim's directory,
# so without this a clean redeploy reads the old flow database.
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${kubectl_args}"
: >"${minikube_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_KUBECTL_ARGS_FILE="${kubectl_args}" \
"${script_path}" \
  --provider=local \
  >"${output_file}" 2>&1

grep -Fx -- '--clean' "${lumectl_args}" >/dev/null
grep -Fx -- 'ssh' "${minikube_args}" >/dev/null
grep -Fx -- '--profile=minikube' "${minikube_args}" >/dev/null
grep -Fx -- '/tmp/hostpath-provisioner/actgraph' "${minikube_args}" >/dev/null
# The wipe happens before the deploy. The three fakes record into separate
# files, so the order is read from the script's own output.
wipe_line="$(grep -n -F -- '==> Wiping the actgraph namespaces' "${output_file}" | head -n1 | cut -d: -f1)"
deploy_line="$(grep -n -F -- '==> Deploying Lumeflow' "${output_file}" | head -n1 | cut -d: -f1)"
if [[ -z "${wipe_line}" || -z "${deploy_line}" || "${wipe_line}" -ge "${deploy_line}" ]]; then
  echo "expected the minikube wipe before the deploy" >&2
  cat "${output_file}" >&2
  exit 1
fi
# The two namespaces and this deployment's identity namespace are deleted;
# another deployment's identity namespace is not.
grep -Fx -- 'delete' "${kubectl_args}" >/dev/null
grep -Fx -- 'actgraph' "${kubectl_args}" >/dev/null
grep -Fx -- 'actgraph-operators' "${kubectl_args}" >/dev/null
grep -Fx -- 'actgraph-id-aaaa' "${kubectl_args}" >/dev/null
grep -Fx -- 'lumesof.dev/identity-namespace=true' "${kubectl_args}" >/dev/null
# Only the Released volume whose claim was in this namespace is deleted.
grep -Fx -- 'pvc-ours' "${kubectl_args}" >/dev/null
for kept in other-deploy-id-bbbb actgraph-scratch-id-x pvc-theirs pvc-bound; do
  if grep -Fx -- "${kept}" "${kubectl_args}" >/dev/null; then
    echo "did not expect ${kept} to be deleted" >&2
    cat "${kubectl_args}" >&2
    exit 1
  fi
done

# --- A clean kubeconfig run on minikube wipes the same way -------------------
: >"${lumectl_args}"
: >"${clusters_file}"
: >"${kubectl_args}"
: >"${minikube_args}"

USER=test-user \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
LUMEFLOW_KUBECTL_ARGS_FILE="${kubectl_args}" \
"${script_path}" \
  --provider=kubeconfig \
  >"${output_file}" 2>&1

grep -Fx -- '--clean' "${lumectl_args}" >/dev/null
grep -Fx -- 'ssh' "${minikube_args}" >/dev/null
grep -Fx -- '/tmp/hostpath-provisioner/lumeflow-kubeconfig' "${minikube_args}" >/dev/null
grep -Fx -- 'lumeflow-kubeconfig' "${kubectl_args}" >/dev/null
grep -Fx -- 'lumeflow-kubeconfig-operators' "${kubectl_args}" >/dev/null
grep -Fx -- 'lumeflow-kubeconfig-id-cccc' "${kubectl_args}" >/dev/null
grep -Fx -- 'pvc-kubeconfig' "${kubectl_args}" >/dev/null
for kept in actgraph-id-aaaa other-deploy-id-bbbb pvc-ours pvc-theirs; do
  if grep -Fx -- "${kept}" "${kubectl_args}" >/dev/null; then
    echo "did not expect ${kept} to be deleted by the kubeconfig wipe" >&2
    cat "${kubectl_args}" >&2
    exit 1
  fi
done
# The wipe names the minikube profile the context names.
ssh_profile="$(awk 'prev == "ssh" {print; exit} {prev = $0}' "${minikube_args}")"
if [[ "${ssh_profile}" != "--profile=minikube" ]]; then
  echo "expected the minikube wipe to name --profile=minikube, got ${ssh_profile}" >&2
  cat "${minikube_args}" >&2
  exit 1
fi

# --- No wipe without --clean, never on gke, never off minikube ----------------
for case_args in \
  "--provider=local --fast-code" \
  "--provider=local --fast-config" \
  "--provider=gke" \
  "--provider=gke --fast-code" \
  "--provider=kubeconfig --fast-code" \
  "--provider=kubeconfig --fast-config" \
  "--provider=kubeconfig --context=prod-cluster --public-host=10.0.0.5"; do
  : >"${lumectl_args}"
  : >"${clusters_file}"
  : >"${minikube_args}"
  # shellcheck disable=SC2086
  USER=test-user \
  GCLOUD_ACCESS_TOKEN=token-123 \
  LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
  LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
  LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
  LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
  LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
  LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
  "${script_path}" \
    ${case_args} \
    >"${output_file}" 2>&1
  if grep -Fx -- 'ssh' "${minikube_args}" >/dev/null; then
    echo "did not expect the minikube wipe for: ${case_args}" >&2
    cat "${minikube_args}" >&2
    exit 1
  fi
done

# --- A retired NodePort that still answers fails the run before any smoke app --
: >"${even_odd_args}"
set +e
USER=test-user \
LUMEFLOW_FAKE_OPEN_PORTS="30070" \
LUMEFLOW_LUMECTL_BIN="${lumectl_fake}" \
LUMEFLOW_LUMECTL_ARGS_FILE="${lumectl_args}" \
LUMEFLOW_EVEN_ODD_SMOKE_TEST_BIN="${even_odd_fake}" \
LUMEFLOW_SCATTER_GATHER_SMOKE_TEST_BIN="${scatter_gather_fake}" \
LUMEFLOW_EVEN_ODD_ARGS_FILE="${even_odd_args}" \
LUMEFLOW_SCATTER_GATHER_ARGS_FILE="${scatter_gather_args}" \
"${script_path}" \
  --provider=local \
  --fast-config \
  >"${output_file}" 2>&1
open_status=$?
set -e
if [[ "${open_status}" -eq 0 ]]; then
  echo "expected the run to fail while a retired NodePort answers" >&2
  cat "${output_file}" >&2
  exit 1
fi
grep -F -- 'still answers on retired NodePorts 30070' "${output_file}" >/dev/null
if [[ -s "${even_odd_args}" ]]; then
  echo "did not expect a smoke app to run while a retired NodePort answers" >&2
  exit 1
fi
