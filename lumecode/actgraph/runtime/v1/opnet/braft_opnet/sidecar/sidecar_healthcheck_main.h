#pragma once

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Binary entrypoint for the Kubernetes exec-probe healthcheck client.
 *
 * Lifecycle role:
 * - Runs as a short-lived process invoked by a Kubernetes startup, readiness,
 *   or liveness exec probe. It dials the sidecar's operator UDS, issues one
 *   unary gRPC health Check for the requested probe intent, and exits.
 * - Exists as a separate binary rather than a shell invocation so the sidecar
 *   image needs no shell and the probe has no dependency on the image's
 *   userland.
 *
 * Exit status:
 * - 0 when the requested probe reports SERVING.
 * - Non-zero for NOT_SERVING, an RPC failure, or invalid flags. Kubernetes
 *   distinguishes only zero from non-zero.
 *
 * Thread safety:
 * - Process entrypoint API. Intended for single-threaded startup invocation.
 */
class SidecarHealthcheckMain final {
 public:
  /**
   * Dial the configured target, issue one health Check, and return the process
   * exit status.
   *
   * @throws SidecarError when flags are missing or invalid, or when the
   *     channel cannot be created.
   */
  static int run();
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
