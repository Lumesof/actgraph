#!/usr/bin/env bash
# Sourced, not run: reach a deployed cluster's cluster API through a
# port-forward to its gateway (managed cluster API boundary design §14).
#
# The smoke apps, the demo and the reliability test reach a cluster only
# through its cluster API, the `cluster-api` Service on port 80. A local or
# self-hosted cluster exposes no address for it to a developer machine, so the
# scripts that drive those apps forward it, exactly as a user does by hand:
#
#   kubectl -n <namespace> port-forward svc/cluster-api 8080:80
#   --cluster-api-url=http://127.0.0.1:8080
#
# Here the local port is left to kubectl (`:80`), so two runs on one machine do
# not collide; the port it picked is read from its "Forwarding from" line.
#
# Needs KUBECTL_BIN. Sets CLUSTER_API_URL and CLUSTER_API_PORT_FORWARD_PID.

CLUSTER_API_SERVICE="svc/cluster-api"
CLUSTER_API_SERVICE_PORT=80
CLUSTER_API_PORT_FORWARD_TIMEOUT_SECONDS="${LUMEFLOW_CLUSTER_API_PORT_FORWARD_TIMEOUT_SECONDS:-60}"
CLUSTER_API_URL=""
CLUSTER_API_PORT_FORWARD_PID=""
CLUSTER_API_PORT_FORWARD_LOG=""

# _startClusterApiPortForward <namespace> [kubectl auth args...]
function _startClusterApiPortForward() {
  local namespace="$1"
  shift
  CLUSTER_API_PORT_FORWARD_LOG="$(mktemp)"
  echo "==> Port-forwarding the cluster API: kubectl -n ${namespace} port-forward ${CLUSTER_API_SERVICE} :${CLUSTER_API_SERVICE_PORT}"
  # stdin, stdout and stderr all detached from the caller: a background child
  # holding the caller's stdout open would keep any command substitution
  # around this script waiting for it.
  "${KUBECTL_BIN}" "$@" -n "${namespace}" port-forward "${CLUSTER_API_SERVICE}" \
    ":${CLUSTER_API_SERVICE_PORT}" </dev/null >"${CLUSTER_API_PORT_FORWARD_LOG}" 2>&1 &
  CLUSTER_API_PORT_FORWARD_PID=$!

  local deadline=$((SECONDS + CLUSTER_API_PORT_FORWARD_TIMEOUT_SECONDS))
  local port=""
  while true; do
    port="$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9][0-9]*\) -> .*/\1/p' "${CLUSTER_API_PORT_FORWARD_LOG}" | head -n1)"
    if [[ -n "${port}" ]]; then
      break
    fi
    if ! kill -0 "${CLUSTER_API_PORT_FORWARD_PID}" 2>/dev/null; then
      echo "ERROR: the port-forward to ${CLUSTER_API_SERVICE} in ${namespace} exited before forwarding:" >&2
      cat "${CLUSTER_API_PORT_FORWARD_LOG}" >&2
      CLUSTER_API_PORT_FORWARD_PID=""
      return 1
    fi
    if ((SECONDS >= deadline)); then
      echo "ERROR: the port-forward to ${CLUSTER_API_SERVICE} in ${namespace} was not forwarding after ${CLUSTER_API_PORT_FORWARD_TIMEOUT_SECONDS}s:" >&2
      cat "${CLUSTER_API_PORT_FORWARD_LOG}" >&2
      _stopClusterApiPortForward
      return 1
    fi
    sleep 0.2
  done
  CLUSTER_API_URL="http://127.0.0.1:${port}"
  echo "==> Cluster API: ${CLUSTER_API_URL} (the cluster-api Service in ${namespace}, port-forwarded)"
}

function _stopClusterApiPortForward() {
  if [[ -n "${CLUSTER_API_PORT_FORWARD_PID}" ]] && kill -0 "${CLUSTER_API_PORT_FORWARD_PID}" 2>/dev/null; then
    kill "${CLUSTER_API_PORT_FORWARD_PID}" 2>/dev/null || true
    wait "${CLUSTER_API_PORT_FORWARD_PID}" 2>/dev/null || true
  fi
  CLUSTER_API_PORT_FORWARD_PID=""
  if [[ -n "${CLUSTER_API_PORT_FORWARD_LOG}" ]]; then
    rm -f "${CLUSTER_API_PORT_FORWARD_LOG}"
    CLUSTER_API_PORT_FORWARD_LOG=""
  fi
}
