#pragma once

#include <sys/types.h>

#include <string>

#include "absl/status/status.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Permission mode applied to the operator-facing socket.
 *
 * Intentionally fixed at owner/group read/write with no world access. The
 * operator container reaches the socket through the shared fsGroup of the Pod
 * it is co-scheduled in, so world access buys nothing and widens a socket that
 * lives on a volume shared with another container.
 */
constexpr mode_t kOperatorSocketMode = 0660;

/**
 * Returns the permission mode the operator-facing socket must be created with.
 *
 * @return kOperatorSocketMode.
 */
mode_t operatorSocketMode();

/**
 * Removes a stale operator-facing socket before bind, refusing to delete
 * anything that is not a socket.
 *
 * A stale socket file is expected after a sidecar container restart, because
 * the shared volume outlives the container while the listening socket does
 * not, and bind fails while the path is still occupied. The path is a fixed,
 * shared, configured location rather than a fresh private temporary
 * directory, so "something unexpected is at this path" is a real possibility
 * and must fail startup instead of being deleted silently.
 *
 * @param unixSocketPath absolute filesystem path of the operator socket.
 * @return OkStatus when the path is absent after the call; InvalidArgument
 *     when the path is empty; FailedPrecondition when the path exists and is
 *     not a socket; Internal when stat() or removal fails.
 */
absl::Status removeStaleOperatorSocketStrict(const std::string& unixSocketPath);

/**
 * Removes the operator-facing socket this process created, ignoring every
 * error.
 *
 * Used only on the shutdown path, where the socket is known to be one this
 * process bound and a failure to remove has no recovery beyond logging.
 *
 * @param unixSocketPath absolute filesystem path of the operator socket; an
 *     empty path is ignored.
 */
void removeStaleOperatorSocketBestEffort(const std::string& unixSocketPath);

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
