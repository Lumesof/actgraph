#pragma once

#include <string>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Supported normalized link-ref categories for sidecar binding metadata.
 */
enum class LinkRefKind {
  /** Link ref is a queue UUID (direct UUID or normalized braft URI). */
  kQueue = 0,
  /** Link ref is a scatterer/gatherer handle in <job_id>/<handle_id> form. */
  kScatterGatherHandle = 1,
  /** Link ref is a gatherer-subport ref in <job>/<gatherer>/<subport> form. */
  kGathererSubport = 2,
};

/**
 * Parsed and normalized sidecar link reference.
 */
struct NormalizedLinkRef {
  std::string normalizedLinkRef;
  LinkRefKind kind = LinkRefKind::kQueue;
};

/**
 * Normalize a sidecar link reference into a typed normalized representation.
 *
 * Accepted inputs:
 * - Raw queue UUID: "<queue_uuid>"
 * - Braft queue URI: "braft://<group_id>/<queue_uuid>"
 * - Scatterer/gatherer handle: "<job_id>/<scatterer_or_gatherer_id>"
 * - Gatherer subport ref: "<job_id>/<gatherer_id>/<subport_name>"
 */
absl::StatusOr<NormalizedLinkRef> normalizeLinkRef(absl::string_view linkRef);

/**
 * Normalize a sidecar link reference to the UUID queue id expected by
 * substrate node-control APIs.
 *
 * Accepted inputs:
 * - Raw UUID: "<queue_uuid>"
 * - Braft URI: "braft://<group_id>/<queue_uuid>"
 */
absl::StatusOr<std::string> normalizeLinkRefToQueueId(
    absl::string_view linkRef);

/**
 * Normalize a sidecar bridge-egress target for producer-handle caching.
 *
 * Accepted inputs:
 * - Raw UUID: "<queue_uuid>"
 * - Braft URI: "braft://<group_id>/<queue_uuid>"
 * - Gatherer subport ref: "<job_id>/<gatherer_id>/<subport_name>"
 *
 * Returns:
 * - Queue targets normalized to the queue UUID
 * - Gatherer-subport targets preserved in normalized gatherer-subport form
 */
absl::StatusOr<std::string> normalizeLinkRefForBridgeProducer(
    absl::string_view linkRef);

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
