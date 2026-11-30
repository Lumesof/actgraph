#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_node_control_client.h"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

constexpr char kNodeId[] = "11111111-1111-4111-8111-111111111111";
constexpr char kJobId[] = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
constexpr char kLinkRef[] = "22222222-2222-4222-8222-222222222222";
constexpr char kBraftLinkRef[] =
    "braft://opnet-substrate-test/22222222-2222-4222-8222-222222222222";
constexpr char kScattererId[] = "55555555-5555-4555-8555-555555555555";
constexpr char kGathererId[] = "66666666-6666-4666-8666-666666666666";
constexpr char kScattererLinkRef[] =
    "job-alpha/55555555-5555-4555-8555-555555555555";
constexpr char kGathererLinkRef[] =
    "job-alpha/66666666-6666-4666-8666-666666666666";

class FakeNodeControlApi final : public ISubstrateNodeControlApi {
 public:
  absl::StatusOr<std::string> addProducer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName) override {
    producerCalls.push_back(nodeId + "|" + jobId + "|" + linkRef + "|" + portName);
    if (producerTransientFailuresRemaining > 0) {
      --producerTransientFailuresRemaining;
      return producerTransientFailureStatus;
    }
    if (!producerStatus.ok()) {
      return producerStatus;
    }
    return producerHandle;
  }

  absl::StatusOr<std::string> addConsumer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      const int32_t maxConcurrency) override {
    consumerCalls.push_back(
        nodeId + "|" + jobId + "|" + linkRef + "|" + portName + "|" +
        std::to_string(maxConcurrency));
    if (consumerTransientFailuresRemaining > 0) {
      --consumerTransientFailuresRemaining;
      return consumerTransientFailureStatus;
    }
    if (!consumerStatus.ok()) {
      return consumerStatus;
    }
    return consumerHandle;
  }

  absl::StatusOr<std::string> addScatterer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& scattererLinkRef,
      const std::string& portName) override {
    scattererCalls.push_back(nodeId + "|" + jobId + "|" + scattererLinkRef + "|" + portName);
    if (scattererTransientFailuresRemaining > 0) {
      --scattererTransientFailuresRemaining;
      return scattererTransientFailureStatus;
    }
    if (!scattererStatus.ok()) {
      return scattererStatus;
    }
    return scattererHandle;
  }

  absl::StatusOr<std::string> addGatherer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& gathererLinkRef,
      const std::string& portName,
      const int32_t maxConcurrency) override {
    gathererCalls.push_back(
        nodeId + "|" + jobId + "|" + gathererLinkRef + "|" + portName + "|" +
        std::to_string(maxConcurrency));
    if (gathererTransientFailuresRemaining > 0) {
      --gathererTransientFailuresRemaining;
      return gathererTransientFailureStatus;
    }
    if (!gathererStatus.ok()) {
      return gathererStatus;
    }
    return gathererConsumerHandle;
  }

  absl::Status deleteConnection(const std::string& connectionId) override {
    deleteCalls.push_back(connectionId);
    return deleteStatus;
  }

  absl::StatusOr<std::string> attachKv(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& kvName) override {
    static_cast<void>(nodeId);
    static_cast<void>(jobId);
    static_cast<void>(kvName);
    return absl::UnimplementedError("not used by this test");
  }

  absl::Status producerStatus = absl::OkStatus();
  absl::Status consumerStatus = absl::OkStatus();
  absl::Status scattererStatus = absl::OkStatus();
  absl::Status gathererStatus = absl::OkStatus();
  absl::Status deleteStatus = absl::OkStatus();

  std::string producerHandle = "33333333-3333-4333-8333-333333333333";
  std::string consumerHandle = "44444444-4444-4444-8444-444444444444";
  std::string scattererHandle = "job-alpha/scatterer-runtime";
  std::string gathererHandle = "job-alpha/gatherer-runtime";
  std::string gathererConsumerHandle = "77777777-7777-4777-8777-777777777777";

  int producerTransientFailuresRemaining = 0;
  int consumerTransientFailuresRemaining = 0;
  int scattererTransientFailuresRemaining = 0;
  int gathererTransientFailuresRemaining = 0;
  absl::Status producerTransientFailureStatus =
      absl::UnavailableError("transient producer unavailable");
  absl::Status consumerTransientFailureStatus =
      absl::UnavailableError("transient consumer unavailable");
  absl::Status scattererTransientFailureStatus =
      absl::UnavailableError("transient scatterer unavailable");
  absl::Status gathererTransientFailureStatus =
      absl::UnavailableError("transient gatherer unavailable");

  std::vector<std::string> producerCalls;
  std::vector<std::string> consumerCalls;
  std::vector<std::string> scattererCalls;
  std::vector<std::string> gathererCalls;
  std::vector<std::string> deleteCalls;
};

TEST(OpNetNodeControlClientTest, addProducerIsIdempotentForSameTuple) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> first =
      client.addProducer(kNodeId, kJobId, kLinkRef, "output");
  ASSERT_TRUE(first.ok()) << first.status();
  const absl::StatusOr<std::string> second =
      client.addProducer(kNodeId, kJobId, kLinkRef, "output");
  ASSERT_TRUE(second.ok()) << second.status();

  EXPECT_EQ(*first, *second);
  ASSERT_EQ(fakeRaw->producerCalls.size(), 1);
}

TEST(OpNetNodeControlClientTest, addScattererIsIdempotentForSameTuple) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> first =
      client.addScatterer(kNodeId, kJobId, kScattererLinkRef, "scatter-port");
  ASSERT_TRUE(first.ok()) << first.status();
  const absl::StatusOr<std::string> second =
      client.addScatterer(kNodeId, kJobId, kScattererLinkRef, "scatter-port");
  ASSERT_TRUE(second.ok()) << second.status();

  EXPECT_EQ(*first, *second);
  ASSERT_EQ(fakeRaw->scattererCalls.size(), 1);
  EXPECT_EQ(
      fakeRaw->scattererCalls[0],
      std::string(kNodeId) + "|" + kJobId + "|" + kScattererId + "|scatter-port");
}

TEST(OpNetNodeControlClientTest, addConsumerIsIdempotentWithMaxConcurrencyInTuple) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> first =
      client.addConsumer(kNodeId, kJobId, kLinkRef, "input", 2);
  ASSERT_TRUE(first.ok()) << first.status();
  const absl::StatusOr<std::string> second =
      client.addConsumer(kNodeId, kJobId, kLinkRef, "input", 2);
  ASSERT_TRUE(second.ok()) << second.status();

  EXPECT_EQ(*first, *second);
  ASSERT_EQ(fakeRaw->consumerCalls.size(), 1);

  const absl::StatusOr<std::string> differentConcurrency =
      client.addConsumer(kNodeId, kJobId, kLinkRef, "input", 3);
  ASSERT_TRUE(differentConcurrency.ok()) << differentConcurrency.status();
  ASSERT_EQ(fakeRaw->consumerCalls.size(), 2);
}

TEST(OpNetNodeControlClientTest, addGathererIsIdempotentWithMaxConcurrencyInTuple) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> first =
      client.addGatherer(kNodeId, kJobId, kGathererLinkRef, "gather-port", 2);
  ASSERT_TRUE(first.ok()) << first.status();
  const absl::StatusOr<std::string> second =
      client.addGatherer(kNodeId, kJobId, kGathererLinkRef, "gather-port", 2);
  ASSERT_TRUE(second.ok()) << second.status();

  EXPECT_EQ(*first, *second);
  ASSERT_EQ(fakeRaw->gathererCalls.size(), 1);
  EXPECT_EQ(
      fakeRaw->gathererCalls[0],
      std::string(kNodeId) + "|" + kJobId + "|" + kGathererId + "|gather-port|2");

  const absl::StatusOr<std::string> differentConcurrency =
      client.addGatherer(kNodeId, kJobId, kGathererLinkRef, "gather-port", 3);
  ASSERT_TRUE(differentConcurrency.ok()) << differentConcurrency.status();
  ASSERT_EQ(fakeRaw->gathererCalls.size(), 2);
}

TEST(OpNetNodeControlClientTest, addProducerRetriesTransientUnavailableStatus) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  fake->producerTransientFailuresRemaining = 2;
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> result =
      client.addProducer(kNodeId, kJobId, kLinkRef, "output");
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(fakeRaw->producerCalls.size(), 3);
}

TEST(OpNetNodeControlClientTest, addGathererRetriesTransientUnavailableStatus) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  fake->gathererTransientFailuresRemaining = 2;
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> result =
      client.addGatherer(kNodeId, kJobId, kGathererLinkRef, "gather-port", 1);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(fakeRaw->gathererCalls.size(), 3);
}

TEST(OpNetNodeControlClientTest, addScattererDoesNotRetryNonTransientStatus) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  fake->scattererStatus = absl::InvalidArgumentError("invalid scatterer");
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> result =
      client.addScatterer(kNodeId, kJobId, kScattererLinkRef, "scatter-port");
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(fakeRaw->scattererCalls.size(), 1);
}

TEST(OpNetNodeControlClientTest, deleteConnectionTreatsNotFoundAsSuccessAndClearsCache) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> handle =
      client.addProducer(kNodeId, kJobId, kLinkRef, "output");
  ASSERT_TRUE(handle.ok()) << handle.status();
  ASSERT_EQ(fakeRaw->producerCalls.size(), 1);

  fakeRaw->deleteStatus = absl::NotFoundError("missing");
  const absl::Status deleteStatus = client.deleteConnection(*handle);
  EXPECT_TRUE(deleteStatus.ok()) << deleteStatus;

  const absl::StatusOr<std::string> rebound =
      client.addProducer(kNodeId, kJobId, kLinkRef, "output");
  ASSERT_TRUE(rebound.ok()) << rebound.status();
  ASSERT_EQ(fakeRaw->producerCalls.size(), 2);
}

TEST(OpNetNodeControlClientTest, deriveBridgeProducerHandleIsDeterministicUuid) {
  const std::string first = OpNetNodeControlClient::deriveBridgeProducerHandle(
      kNodeId,
      kLinkRef,
      "bridge-producer");
  const std::string second = OpNetNodeControlClient::deriveBridgeProducerHandle(
      kNodeId,
      kLinkRef,
      "bridge-producer");

  EXPECT_EQ(first, second);
  EXPECT_TRUE(state_machine::validateUuidField("connection_id", first).ok());
}

TEST(OpNetNodeControlClientTest, addProducerNormalizesBraftLinkRefToQueueId) {
  auto fake = std::make_unique<FakeNodeControlApi>();
  FakeNodeControlApi* fakeRaw = fake.get();
  OpNetNodeControlClient client(std::move(fake));

  const absl::StatusOr<std::string> first =
      client.addProducer(kNodeId, kJobId, kBraftLinkRef, "output");
  ASSERT_TRUE(first.ok()) << first.status();

  // Equivalent UUID and braft link refs should hit the same idempotent tuple.
  const absl::StatusOr<std::string> second =
      client.addProducer(kNodeId, kJobId, kLinkRef, "output");
  ASSERT_TRUE(second.ok()) << second.status();

  ASSERT_EQ(fakeRaw->producerCalls.size(), 1);
  EXPECT_EQ(
      fakeRaw->producerCalls[0],
      std::string(kNodeId) + "|" + kJobId + "|" + kLinkRef + "|output");
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
