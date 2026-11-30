#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/bridge_producer_handle_cache.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/port_binding_registry.h"

#include <atomic>
#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

constexpr char kLinkRefA[] = "11111111-1111-4111-8111-111111111111";
constexpr char kLinkRefB[] = "22222222-2222-4222-8222-222222222222";
constexpr char kLinkRefC[] = "33333333-3333-4333-8333-333333333333";
constexpr char kScattererHandleA[] = "job-alpha/scatterer-main";
constexpr char kScattererHandleB[] = "job-alpha/scatterer-secondary";
constexpr char kGathererHandleA[] = "job-alpha/gatherer-main";
constexpr char kGathererSubportRefA[] = "job-alpha/gatherer-main/subport-a";
constexpr char kScattererLinkRefUuid[] = "44444444-4444-4444-8444-444444444444";
constexpr char kGathererLinkRefUuid[] = "55555555-5555-4555-8555-555555555555";

constexpr char kHandleA[] = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
constexpr char kHandleB[] = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
constexpr char kHandleC[] = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
constexpr char kHandleD[] = "dddddddd-dddd-4ddd-8ddd-dddddddddddd";

TEST(PortBindingRegistryTest, storesBindingsAndLooksUpHandlesByPort) {
  PortBindingRegistry registry;
  std::vector<PortBinding> bindings;
  bindings.push_back(
      PortBinding{
          .portName = "ingress",
          .linkRef = kLinkRefA,
          .bindingType = PortBindingType::kIngress,
      });
  bindings.push_back(
      PortBinding{
          .portName = "egress",
          .linkRef = kLinkRefB,
          .bindingType = PortBindingType::kEgress,
      });

  ASSERT_TRUE(registry.setPortBindings(std::move(bindings)).ok());
  ASSERT_TRUE(registry.setProducerHandle("egress", kHandleA).ok());
  ASSERT_TRUE(registry.setConsumerHandle("ingress", kHandleB).ok());

  const absl::StatusOr<std::string> producer = registry.getProducerHandle("egress");
  ASSERT_TRUE(producer.ok()) << producer.status();
  EXPECT_EQ(*producer, kHandleA);

  const absl::StatusOr<std::string> consumer = registry.getConsumerHandle("ingress");
  ASSERT_TRUE(consumer.ok()) << consumer.status();
  EXPECT_EQ(*consumer, kHandleB);

  const absl::Status wrongType = registry.setProducerHandle("ingress", kHandleC);
  EXPECT_EQ(wrongType.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(PortBindingRegistryTest, acceptsScatterGatherAndGathererSubportBindingRefs) {
  PortBindingRegistry registry;
  std::vector<PortBinding> bindings;
  bindings.push_back(
      PortBinding{
          .portName = "scattererPort",
          .linkRef = kScattererHandleA,
          .bindingType = PortBindingType::kScatter,
          .subportNames = {"left", "right"},
      });
  bindings.push_back(
      PortBinding{
          .portName = "gathererPort",
          .linkRef = kGathererHandleA,
          .bindingType = PortBindingType::kGather,
          .subportNames = {"left", "right"},
      });
  bindings.push_back(
      PortBinding{
          .portName = "egressToGathererSubport",
          .linkRef = kGathererSubportRefA,
          .bindingType = PortBindingType::kEgress,
      });

  ASSERT_TRUE(registry.setPortBindings(std::move(bindings)).ok());
  const absl::StatusOr<PortBinding> scattererBinding =
      registry.getPortBinding("scattererPort");
  ASSERT_TRUE(scattererBinding.ok()) << scattererBinding.status();
  EXPECT_EQ(scattererBinding->linkRef, kScattererHandleA);
  EXPECT_EQ(scattererBinding->subportNames.size(), 2);
}

TEST(PortBindingRegistryTest, acceptsUuidLinkRefsForScatterAndGatherBindings) {
  PortBindingRegistry registry;
  std::vector<PortBinding> bindings;
  bindings.push_back(
      PortBinding{
          .portName = "scattererPortUuid",
          .linkRef = kScattererLinkRefUuid,
          .bindingType = PortBindingType::kScatter,
          .subportNames = {"left", "right"},
      });
  bindings.push_back(
      PortBinding{
          .portName = "gathererPortUuid",
          .linkRef = kGathererLinkRefUuid,
          .bindingType = PortBindingType::kGather,
          .subportNames = {"left", "right"},
      });

  ASSERT_TRUE(registry.setPortBindings(std::move(bindings)).ok());
}

TEST(PortBindingRegistryTest, storesScattererAndGathererHandlesByPort) {
  PortBindingRegistry registry;
  std::vector<PortBinding> bindings;
  bindings.push_back(
      PortBinding{
          .portName = "scattererPort",
          .linkRef = kScattererHandleA,
          .bindingType = PortBindingType::kScatter,
          .subportNames = {"left", "right"},
      });
  bindings.push_back(
      PortBinding{
          .portName = "gathererPort",
          .linkRef = kGathererHandleA,
          .bindingType = PortBindingType::kGather,
          .subportNames = {"left", "right"},
      });
  ASSERT_TRUE(registry.setPortBindings(std::move(bindings)).ok());

  ASSERT_TRUE(registry.setScattererHandle("scattererPort", kHandleA).ok());
  ASSERT_TRUE(registry.setGathererHandle("gathererPort", kHandleB).ok());

  const absl::StatusOr<std::string> scattererHandle =
      registry.getScattererHandle("scattererPort");
  ASSERT_TRUE(scattererHandle.ok()) << scattererHandle.status();
  EXPECT_EQ(*scattererHandle, kHandleA);

  const absl::StatusOr<std::string> gathererHandle =
      registry.getGathererHandle("gathererPort");
  ASSERT_TRUE(gathererHandle.ok()) << gathererHandle.status();
  EXPECT_EQ(*gathererHandle, kHandleB);
}

TEST(PortBindingRegistryTest, rejectsScatterGatherBindingsWithoutSubportMetadata) {
  PortBindingRegistry registry;
  std::vector<PortBinding> bindings;
  bindings.push_back(
      PortBinding{
          .portName = "scattererPort",
          .linkRef = kScattererHandleA,
          .bindingType = PortBindingType::kScatter,
      });

  const absl::Status status = registry.setPortBindings(std::move(bindings));
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
}

TEST(PortBindingRegistryTest, rejectsSubportMetadataOnLegacyBindingKinds) {
  PortBindingRegistry registry;
  std::vector<PortBinding> bindings;
  bindings.push_back(
      PortBinding{
          .portName = "legacyEgress",
          .linkRef = kLinkRefA,
          .bindingType = PortBindingType::kEgress,
          .subportNames = {"left"},
      });

  const absl::Status status = registry.setPortBindings(std::move(bindings));
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
}

TEST(PortBindingRegistryTest, rejectsDuplicateScatterGatherSubportMetadata) {
  PortBindingRegistry registry;
  std::vector<PortBinding> bindings;
  bindings.push_back(
      PortBinding{
          .portName = "scattererPort",
          .linkRef = kScattererHandleA,
          .bindingType = PortBindingType::kScatter,
          .subportNames = {"dup", "dup"},
      });

  const absl::Status status = registry.setPortBindings(std::move(bindings));
  EXPECT_EQ(status.code(), absl::StatusCode::kAlreadyExists);
}

TEST(PortBindingRegistryTest, rejectsScatterGatherSubportMetadataCollisionsByLinkRef) {
  PortBindingRegistry registry;
  std::vector<PortBinding> bindings;
  bindings.push_back(
      PortBinding{
          .portName = "scattererPortA",
          .linkRef = kScattererHandleB,
          .bindingType = PortBindingType::kScatter,
          .subportNames = {"left", "right"},
      });
  bindings.push_back(
      PortBinding{
          .portName = "scattererPortB",
          .linkRef = kScattererHandleB,
          .bindingType = PortBindingType::kScatter,
          .subportNames = {"left", "middle"},
      });

  const absl::Status status = registry.setPortBindings(std::move(bindings));
  EXPECT_EQ(status.code(), absl::StatusCode::kAlreadyExists);
}

TEST(BridgeProducerHandleCacheTest, deduplicatesConcurrentMissesByLinkRef) {
  std::atomic<int> createCalls = 0;
  std::promise<void> createStartedPromise;
  std::future<void> createStartedFuture = createStartedPromise.get_future();
  std::promise<void> releaseCreatePromise;
  std::shared_future<void> releaseCreateFuture = releaseCreatePromise.get_future().share();

  BridgeProducerHandleCache cache(
      4,
      [&createCalls, &createStartedPromise, &releaseCreateFuture](
          const std::string& linkRef) -> absl::StatusOr<std::string> {
        EXPECT_EQ(linkRef, kLinkRefA);
        const int currentCall = createCalls.fetch_add(1) + 1;
        if (currentCall == 1) {
          createStartedPromise.set_value();
        }
        releaseCreateFuture.wait();
        return std::string(kHandleA);
      });

  absl::StatusOr<std::string> first = absl::UnknownError("unset first result");
  absl::StatusOr<std::string> second = absl::UnknownError("unset second result");

  std::thread firstThread([&cache, &first]() { first = cache.getOrCreate(kLinkRefA); });
  ASSERT_EQ(
      createStartedFuture.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  std::thread secondThread(
      [&cache, &second]() { second = cache.getOrCreate(kLinkRefA); });

  releaseCreatePromise.set_value();
  firstThread.join();
  secondThread.join();

  ASSERT_TRUE(first.ok()) << first.status();
  ASSERT_TRUE(second.ok()) << second.status();
  EXPECT_EQ(*first, kHandleA);
  EXPECT_EQ(*second, kHandleA);
  EXPECT_EQ(createCalls.load(), 1);
}

TEST(BridgeProducerHandleCacheTest, evictsLeastRecentlyUsedEntryWhenAtCapacity) {
  std::atomic<int> createCalls = 0;
  const std::vector<std::string> handles = {kHandleA, kHandleB, kHandleC, kHandleD};

  BridgeProducerHandleCache cache(
      2,
      [&createCalls, &handles](
          const std::string& linkRef) -> absl::StatusOr<std::string> {
        static_cast<void>(linkRef);
        const int callIndex = createCalls.fetch_add(1);
        return handles.at(static_cast<size_t>(callIndex));
      });

  const absl::StatusOr<std::string> handleA1 = cache.getOrCreate(kLinkRefA);
  ASSERT_TRUE(handleA1.ok()) << handleA1.status();
  EXPECT_EQ(*handleA1, kHandleA);

  const absl::StatusOr<std::string> handleB1 = cache.getOrCreate(kLinkRefB);
  ASSERT_TRUE(handleB1.ok()) << handleB1.status();
  EXPECT_EQ(*handleB1, kHandleB);

  const absl::StatusOr<std::string> handleA2 = cache.getOrCreate(kLinkRefA);
  ASSERT_TRUE(handleA2.ok()) << handleA2.status();
  EXPECT_EQ(*handleA2, kHandleA);
  EXPECT_EQ(createCalls.load(), 2);

  const absl::StatusOr<std::string> handleC1 = cache.getOrCreate(kLinkRefC);
  ASSERT_TRUE(handleC1.ok()) << handleC1.status();
  EXPECT_EQ(*handleC1, kHandleC);
  EXPECT_EQ(cache.size(), 2);

  const absl::StatusOr<std::string> handleB2 = cache.getOrCreate(kLinkRefB);
  ASSERT_TRUE(handleB2.ok()) << handleB2.status();
  EXPECT_EQ(*handleB2, kHandleD);
  EXPECT_EQ(createCalls.load(), 4);
}

TEST(BridgeProducerHandleCacheTest, acceptsGathererSubportRefsAsCacheKeys) {
  std::atomic<int> createCalls = 0;

  BridgeProducerHandleCache cache(
      4,
      [&createCalls](
          const std::string& linkRef) -> absl::StatusOr<std::string> {
        ++createCalls;
        EXPECT_EQ(linkRef, kGathererSubportRefA);
        return std::string(kHandleA);
      });

  const absl::StatusOr<std::string> handle1 =
      cache.getOrCreate(kGathererSubportRefA);
  ASSERT_TRUE(handle1.ok()) << handle1.status();
  EXPECT_EQ(*handle1, kHandleA);

  const absl::StatusOr<std::string> handle2 =
      cache.getOrCreate(kGathererSubportRefA);
  ASSERT_TRUE(handle2.ok()) << handle2.status();
  EXPECT_EQ(*handle2, kHandleA);
  EXPECT_EQ(createCalls.load(), 1);
}

TEST(BridgeProducerHandleCacheTest, rejectsScatterGatherHandleRefs) {
  BridgeProducerHandleCache cache(
      4,
      [](const std::string& linkRef) -> absl::StatusOr<std::string> {
        static_cast<void>(linkRef);
        return std::string(kHandleA);
      });

  const absl::StatusOr<std::string> scattererHandle =
      cache.getOrCreate(kScattererHandleA);
  ASSERT_FALSE(scattererHandle.ok());
  EXPECT_EQ(scattererHandle.status().code(), absl::StatusCode::kInvalidArgument);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
