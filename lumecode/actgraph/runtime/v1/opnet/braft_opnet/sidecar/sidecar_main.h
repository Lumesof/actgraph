#pragma once

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Binary entrypoint wrapper for the braft OpNet sidecar runtime.
 *
 * Thread safety:
 * - Process entrypoint API. Intended for single-threaded startup invocation.
 */
class SidecarMain final {
 public:
  /**
   * Parse runtime config, initialize logging wiring, and run the sidecar.
   */
  static int run(int argc, char** argv);
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
