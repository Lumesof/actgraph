#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/link_ref_util.h"

#include <string>

#include "absl/status/status.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

constexpr char kQueueUuid[] = "11111111-1111-4111-8111-111111111111";
constexpr char kBraftQueueRef[] =
    "braft://opnet-substrate-test/11111111-1111-4111-8111-111111111111";
constexpr char kScattererHandle[] = "job-alpha/scatterer-main";
constexpr char kGathererHandle[] = "job-alpha/gatherer-main";
constexpr char kGathererSubportRef[] = "job-alpha/gatherer-main/subport-a";

TEST(LinkRefUtilTest, normalizeLinkRefAcceptsQueueUuid) {
  const absl::StatusOr<NormalizedLinkRef> normalized =
      normalizeLinkRef(kQueueUuid);
  ASSERT_TRUE(normalized.ok()) << normalized.status();
  EXPECT_EQ(normalized->kind, LinkRefKind::kQueue);
  EXPECT_EQ(normalized->normalizedLinkRef, kQueueUuid);
}

TEST(LinkRefUtilTest, normalizeLinkRefAcceptsBraftQueueRef) {
  const absl::StatusOr<NormalizedLinkRef> normalized =
      normalizeLinkRef(kBraftQueueRef);
  ASSERT_TRUE(normalized.ok()) << normalized.status();
  EXPECT_EQ(normalized->kind, LinkRefKind::kQueue);
  EXPECT_EQ(normalized->normalizedLinkRef, kQueueUuid);
}

TEST(LinkRefUtilTest, normalizeLinkRefAcceptsScatterGatherHandles) {
  const absl::StatusOr<NormalizedLinkRef> scatterer =
      normalizeLinkRef(kScattererHandle);
  ASSERT_TRUE(scatterer.ok()) << scatterer.status();
  EXPECT_EQ(scatterer->kind, LinkRefKind::kScatterGatherHandle);
  EXPECT_EQ(scatterer->normalizedLinkRef, kScattererHandle);

  const absl::StatusOr<NormalizedLinkRef> gatherer =
      normalizeLinkRef(kGathererHandle);
  ASSERT_TRUE(gatherer.ok()) << gatherer.status();
  EXPECT_EQ(gatherer->kind, LinkRefKind::kScatterGatherHandle);
  EXPECT_EQ(gatherer->normalizedLinkRef, kGathererHandle);
}

TEST(LinkRefUtilTest, normalizeLinkRefAcceptsGathererSubportRef) {
  const absl::StatusOr<NormalizedLinkRef> normalized =
      normalizeLinkRef(kGathererSubportRef);
  ASSERT_TRUE(normalized.ok()) << normalized.status();
  EXPECT_EQ(normalized->kind, LinkRefKind::kGathererSubport);
  EXPECT_EQ(normalized->normalizedLinkRef, kGathererSubportRef);
}

TEST(LinkRefUtilTest, normalizeLinkRefRejectsMalformedRefs) {
  const absl::StatusOr<NormalizedLinkRef> malformed =
      normalizeLinkRef("job-alpha//subport");
  ASSERT_FALSE(malformed.ok());
  EXPECT_EQ(malformed.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(LinkRefUtilTest, normalizeLinkRefToQueueIdRejectsScatterGatherRefs) {
  const absl::StatusOr<std::string> scattererQueueId =
      normalizeLinkRefToQueueId(kScattererHandle);
  ASSERT_FALSE(scattererQueueId.ok());
  EXPECT_EQ(scattererQueueId.status().code(), absl::StatusCode::kInvalidArgument);

  const absl::StatusOr<std::string> gathererSubportQueueId =
      normalizeLinkRefToQueueId(kGathererSubportRef);
  ASSERT_FALSE(gathererSubportQueueId.ok());
  EXPECT_EQ(
      gathererSubportQueueId.status().code(),
      absl::StatusCode::kInvalidArgument);
}

TEST(LinkRefUtilTest, normalizeLinkRefForBridgeProducerAcceptsQueueRefs) {
  const absl::StatusOr<std::string> queueUuid =
      normalizeLinkRefForBridgeProducer(kQueueUuid);
  ASSERT_TRUE(queueUuid.ok()) << queueUuid.status();
  EXPECT_EQ(*queueUuid, kQueueUuid);

  const absl::StatusOr<std::string> braftQueueRef =
      normalizeLinkRefForBridgeProducer(kBraftQueueRef);
  ASSERT_TRUE(braftQueueRef.ok()) << braftQueueRef.status();
  EXPECT_EQ(*braftQueueRef, kQueueUuid);
}

TEST(LinkRefUtilTest, normalizeLinkRefForBridgeProducerAcceptsGathererSubportRef) {
  const absl::StatusOr<std::string> gathererSubport =
      normalizeLinkRefForBridgeProducer(kGathererSubportRef);
  ASSERT_TRUE(gathererSubport.ok()) << gathererSubport.status();
  EXPECT_EQ(*gathererSubport, kGathererSubportRef);
}

TEST(LinkRefUtilTest, normalizeLinkRefForBridgeProducerRejectsScatterGatherHandles) {
  const absl::StatusOr<std::string> scatterer =
      normalizeLinkRefForBridgeProducer(kScattererHandle);
  ASSERT_FALSE(scatterer.ok());
  EXPECT_EQ(scatterer.status().code(), absl::StatusCode::kInvalidArgument);

  const absl::StatusOr<std::string> gatherer =
      normalizeLinkRefForBridgeProducer(kGathererHandle);
  ASSERT_FALSE(gatherer.ok());
  EXPECT_EQ(gatherer.status().code(), absl::StatusCode::kInvalidArgument);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
