#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/link_ref_util.h"

#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

constexpr absl::string_view kBraftLinkRefPrefix = "braft://";
constexpr int kGathererSubportSlashCount = 2;
constexpr int kScatterGatherHandleSlashCount = 1;

int slashCount(const absl::string_view value) {
  int count = 0;
  for (const char c : value) {
    if (c == '/') {
      ++count;
    }
  }
  return count;
}

}  // namespace

absl::StatusOr<NormalizedLinkRef> normalizeLinkRef(
    const absl::string_view linkRef) {
  const absl::Status uuidStatus =
      state_machine::validateUuidField("link_ref", linkRef);
  if (uuidStatus.ok()) {
    return NormalizedLinkRef{
        .normalizedLinkRef = std::string(linkRef),
        .kind = LinkRefKind::kQueue,
    };
  }

  if (linkRef.starts_with(kBraftLinkRefPrefix)) {
    const size_t queueSeparator = linkRef.rfind('/');
    if (queueSeparator == absl::string_view::npos ||
        queueSeparator + 1 >= linkRef.size() ||
        queueSeparator <= kBraftLinkRefPrefix.size()) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "link_ref must be UUID, braft://<group>/<queue_uuid>, "
              "<job>/<handle>, or <job>/<gatherer>/<subport>: ",
              linkRef));
    }

    const absl::string_view queueId = linkRef.substr(queueSeparator + 1);
    const absl::Status queueIdStatus =
        state_machine::validateUuidField("link_ref", queueId);
    if (!queueIdStatus.ok()) {
      return queueIdStatus;
    }
    return NormalizedLinkRef{
        .normalizedLinkRef = std::string(queueId),
        .kind = LinkRefKind::kQueue,
    };
  }

  const int totalSlashes = slashCount(linkRef);
  if (totalSlashes == kScatterGatherHandleSlashCount) {
    const size_t slashPos = linkRef.find('/');
    if (slashPos == 0 || slashPos == linkRef.size() - 1) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "scatter/gather handle must have format <job>/<handle>: ",
              linkRef));
    }
    return NormalizedLinkRef{
        .normalizedLinkRef = std::string(linkRef),
        .kind = LinkRefKind::kScatterGatherHandle,
    };
  }

  if (totalSlashes == kGathererSubportSlashCount) {
    const size_t firstSlash = linkRef.find('/');
    const size_t lastSlash = linkRef.rfind('/');
    if (firstSlash == 0 || lastSlash == linkRef.size() - 1 ||
        firstSlash + 1 == lastSlash) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "gatherer_subport_ref must have format "
              "<job>/<gatherer>/<subport>: ",
              linkRef));
    }
    return NormalizedLinkRef{
        .normalizedLinkRef = std::string(linkRef),
        .kind = LinkRefKind::kGathererSubport,
    };
  }

  return absl::InvalidArgumentError(
      absl::StrCat(
          "link_ref must be UUID, braft://<group>/<queue_uuid>, "
          "<job>/<handle>, or <job>/<gatherer>/<subport>: ",
          linkRef));
}

absl::StatusOr<std::string> normalizeLinkRefToQueueId(
    const absl::string_view linkRef) {
  const absl::StatusOr<NormalizedLinkRef> normalizedLinkRef =
      normalizeLinkRef(linkRef);
  if (!normalizedLinkRef.ok()) {
    return normalizedLinkRef.status();
  }
  if (normalizedLinkRef->kind != LinkRefKind::kQueue) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "link_ref must normalize to queue UUID for this API: ",
            linkRef));
  }
  return normalizedLinkRef->normalizedLinkRef;
}

absl::StatusOr<std::string> normalizeLinkRefForBridgeProducer(
    const absl::string_view linkRef) {
  const absl::StatusOr<NormalizedLinkRef> normalizedLinkRef =
      normalizeLinkRef(linkRef);
  if (!normalizedLinkRef.ok()) {
    return normalizedLinkRef.status();
  }
  if (normalizedLinkRef->kind != LinkRefKind::kQueue &&
      normalizedLinkRef->kind != LinkRefKind::kGathererSubport) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "bridge producer link_ref must normalize to queue UUID or "
            "gatherer subport: ",
            linkRef));
  }
  return normalizedLinkRef->normalizedLinkRef;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
