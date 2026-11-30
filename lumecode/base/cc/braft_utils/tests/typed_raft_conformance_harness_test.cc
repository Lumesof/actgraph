#include "lumecode/base/cc/braft_utils/typed_raft_conformance_harness.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <random>
#include <string>
#include <typeinfo>
#include <vector>

#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/toy_state_machines.h"

namespace lumesof::braft_utils {
namespace {

int findFreePort() {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  EXPECT_GE(fd, 0);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;

  const int bindResult = bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
  EXPECT_EQ(bindResult, 0);

  sockaddr_in bound{};
  socklen_t boundLen = sizeof(bound);
  const int nameResult =
      getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &boundLen);
  EXPECT_EQ(nameResult, 0);

  const int port = ntohs(bound.sin_port);
  close(fd);
  return port;
}

std::array<int, 3> findThreePorts() {
  return {findFreePort(), findFreePort(), findFreePort()};
}

std::string createTempDir() {
  char pathTemplate[] = "/tmp/typed_raft_conformance_harness_test_XXXXXX";
  char* dir = mkdtemp(pathTemplate);
  EXPECT_NE(dir, nullptr);
  return std::string(dir);
}

template <typename TStateMachine>
std::vector<typename TStateMachine::Action> buildBaselineTransitions();

template <>
std::vector<XorToyStateMachine::Action>
buildBaselineTransitions<XorToyStateMachine>() {
  return {true, false, true, true, false, true};
}

template <>
std::vector<Mod7AdditionToyStateMachine::Action>
buildBaselineTransitions<Mod7AdditionToyStateMachine>() {
  return {1, 3, 2, 6, 4, 5};
}

template <typename TStateMachine>
typename TStateMachine::Action randomAction(std::mt19937& rng);

template <>
XorToyStateMachine::Action randomAction<XorToyStateMachine>(std::mt19937& rng) {
  std::uniform_int_distribution<int> distribution(0, 1);
  return distribution(rng) == 1;
}

template <>
Mod7AdditionToyStateMachine::Action
randomAction<Mod7AdditionToyStateMachine>(std::mt19937& rng) {
  std::uniform_int_distribution<int> distribution(0, 6);
  return distribution(rng);
}

template <typename TStateMachine>
std::string encodeStateDigestSource(const typename TStateMachine::State& state);

template <>
std::string encodeStateDigestSource<XorToyStateMachine>(
    const XorToyStateMachine::State& state) {
  return state ? "1" : "0";
}

template <>
std::string encodeStateDigestSource<Mod7AdditionToyStateMachine>(
    const Mod7AdditionToyStateMachine::State& state) {
  return std::to_string(state);
}

template <typename TStateMachine>
absl::StatusOr<typename TStateMachine::State> decodeStateFixtureBytes(
    const std::string& bytes);

template <>
absl::StatusOr<XorToyStateMachine::State> decodeStateFixtureBytes<XorToyStateMachine>(
    const std::string& bytes) {
  if (bytes == "0") {
    return false;
  }
  if (bytes == "1") {
    return true;
  }
  return absl::InvalidArgumentError("xor state bytes must be '0' or '1'");
}

template <>
absl::StatusOr<Mod7AdditionToyStateMachine::State>
decodeStateFixtureBytes<Mod7AdditionToyStateMachine>(const std::string& bytes) {
  if (bytes.size() != 1 || bytes[0] < '0' || bytes[0] > '6') {
    return absl::InvalidArgumentError(
        "mod7 state bytes must be one char in ['0','6']");
  }
  return static_cast<int>(bytes[0] - '0');
}

template <typename TStateMachine>
std::vector<typename TStateMachine::Action> buildRandomTransitions(
    const uint32_t seed,
    const size_t length) {
  std::mt19937 rng(seed);
  std::vector<typename TStateMachine::Action> transitions;
  transitions.reserve(length);
  for (size_t i = 0; i < length; ++i) {
    transitions.push_back(randomAction<TStateMachine>(rng));
  }
  return transitions;
}

template <typename TStateMachine>
typename TStateMachine::State reduceTransitions(
    const typename TStateMachine::State initialState,
    const std::vector<typename TStateMachine::Action>& transitions) {
  typename TStateMachine::State state = initialState;
  for (const auto action : transitions) {
    state = TStateMachine::applyTransition(state, action);
  }
  return state;
}

template <typename TStateMachine>
TypedRaftFixture<
    TStateMachine,
    typename TStateMachine::State,
    typename TStateMachine::Action>
buildFixture(
    const typename TStateMachine::State initialState,
    const std::vector<typename TStateMachine::Action>& transitions) {
  using State = typename TStateMachine::State;
  using Action = typename TStateMachine::Action;
  return TypedRaftFixture<TStateMachine, State, Action>{
      .initialState = initialState,
      .transitions = transitions,
      .encodeAction = [](const Action& action) {
        return TStateMachine::encodeAction(action);
      },
      .transitionReducer = [](const State& state, const Action& action) {
        return TStateMachine::applyTransition(state, action);
      },
      .stateMachineFactory = [](const State& state) {
        return std::make_unique<TStateMachine>(state);
      },
      .readState = [](const TStateMachine& stateMachine) {
        return stateMachine.stateValue();
      },
      .encodeState = [](const State& state) {
        return encodeStateDigestSource<TStateMachine>(state);
      },
  };
}

template <typename TStateMachine>
TypedRaftHarnessConfig buildHarnessConfig(const std::string& dataRoot) {
  return TypedRaftHarnessConfig{
      .groupId = std::string("typed_raft_test_") + typeid(TStateMachine).name() +
                 "_" + std::to_string(
                           std::chrono::steady_clock::now()
                               .time_since_epoch()
                               .count()),
      .ports = findThreePorts(),
      .dataRoot = dataRoot,
      .electionTimeoutMs = 1000,
      .snapshotIntervalS = 600,
      .leaderWaitTimeoutMs = 10000,
      .quorumWaitTimeoutMs = 10000,
      .convergenceWaitTimeoutMs = 20000,
  };
}

template <typename TStateMachine>
class TypedRaftConformanceHarnessTypedTest : public ::testing::Test {};

using ToyStateMachineTypes =
    ::testing::Types<XorToyStateMachine, Mod7AdditionToyStateMachine>;
TYPED_TEST_SUITE(TypedRaftConformanceHarnessTypedTest, ToyStateMachineTypes);

TYPED_TEST(
    TypedRaftConformanceHarnessTypedTest,
    test_committedTraceConvergesAcrossReplicas) {
  using StateMachine = TypeParam;
  using State = typename StateMachine::State;
  using Action = typename StateMachine::Action;

  const State initialState = State{};
  const std::vector<Action> transitions =
      buildBaselineTransitions<StateMachine>();
  const auto fixture = buildFixture<StateMachine>(initialState, transitions);

  const std::string tempDir = createTempDir();
  const auto config = buildHarnessConfig<StateMachine>(tempDir);

  TypedRaftConformanceHarness<StateMachine, State, Action> harness;
  const auto result = harness.run(config, fixture);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_GE(result->replicasAtExpectedForQuorum, 2);
  EXPECT_EQ(result->observedFinalStates.size(), 3);
  EXPECT_EQ(result->observedFinalStateDigests.size(), 3);
  EXPECT_EQ(result->expectedFinalStateDigest.size(), 64);
  for (const State observed : result->observedFinalStates) {
    EXPECT_EQ(observed, result->expectedFinalState);
  }
  for (const std::string& observedDigest : result->observedFinalStateDigests) {
    EXPECT_EQ(observedDigest, result->expectedFinalStateDigest);
  }

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TYPED_TEST(
    TypedRaftConformanceHarnessTypedTest,
    test_snapshotFixturePlusTailMatchesFullReplay) {
  using StateMachine = TypeParam;
  using State = typename StateMachine::State;
  using Action = typename StateMachine::Action;

  const State initialState = State{};
  const std::vector<Action> fullTransitions =
      buildBaselineTransitions<StateMachine>();
  ASSERT_GE(fullTransitions.size(), 4);

  const size_t snapshotIndex = fullTransitions.size() / 2;
  const std::vector<Action> prefixTransitions(
      fullTransitions.begin(),
      fullTransitions.begin() + snapshotIndex);
  const std::vector<Action> tailTransitions(
      fullTransitions.begin() + snapshotIndex,
      fullTransitions.end());

  const State snapshotState =
      reduceTransitions<StateMachine>(initialState, prefixTransitions);
  const State fullReplayState =
      reduceTransitions<StateMachine>(initialState, fullTransitions);

  const auto fixture = buildFixture<StateMachine>(snapshotState, tailTransitions);

  const std::string tempDir = createTempDir();
  const auto config = buildHarnessConfig<StateMachine>(tempDir);

  TypedRaftConformanceHarness<StateMachine, State, Action> harness;
  const auto result = harness.run(config, fixture);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->expectedFinalState, fullReplayState);
  EXPECT_EQ(result->observedFinalStateDigests.size(), 3);
  for (const State observed : result->observedFinalStates) {
    EXPECT_EQ(observed, fullReplayState);
  }
  for (const std::string& observedDigest : result->observedFinalStateDigests) {
    EXPECT_EQ(observedDigest, result->expectedFinalStateDigest);
  }

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TYPED_TEST(
    TypedRaftConformanceHarnessTypedTest,
    test_externalSnapshotAndTransitionFixtureMatchesFullReplay) {
  using StateMachine = TypeParam;
  using State = typename StateMachine::State;
  using Action = typename StateMachine::Action;

  const State initialState = State{};
  const std::vector<Action> fullTransitions =
      buildBaselineTransitions<StateMachine>();
  ASSERT_GE(fullTransitions.size(), 4);

  const size_t snapshotIndex = fullTransitions.size() / 2;
  const std::vector<Action> prefixTransitions(
      fullTransitions.begin(),
      fullTransitions.begin() + snapshotIndex);
  const std::vector<Action> tailTransitions(
      fullTransitions.begin() + snapshotIndex,
      fullTransitions.end());

  const State snapshotState =
      reduceTransitions<StateMachine>(initialState, prefixTransitions);
  const State fullReplayState =
      reduceTransitions<StateMachine>(initialState, fullTransitions);

  auto fixture = buildFixture<StateMachine>(initialState, {});
  fixture.externalSnapshotStateBytes =
      encodeStateDigestSource<StateMachine>(snapshotState);
  fixture.decodeSnapshotState = [](const std::string& bytes) {
    return decodeStateFixtureBytes<StateMachine>(bytes);
  };
  fixture.decodeExternalAction = [](const std::string& bytes) {
    return StateMachine::decodeAction(bytes);
  };
  for (const Action action : tailTransitions) {
    fixture.externalEncodedTransitionStream.push_back(
        StateMachine::encodeAction(action));
  }

  const std::string tempDir = createTempDir();
  const auto config = buildHarnessConfig<StateMachine>(tempDir);

  TypedRaftConformanceHarness<StateMachine, State, Action> harness;
  const auto result = harness.run(config, fixture);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->expectedFinalState, fullReplayState);
  for (const State observed : result->observedFinalStates) {
    EXPECT_EQ(observed, fullReplayState);
  }
  for (const std::string& observedDigest : result->observedFinalStateDigests) {
    EXPECT_EQ(observedDigest, result->expectedFinalStateDigest);
  }

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TYPED_TEST(
    TypedRaftConformanceHarnessTypedTest,
    test_randomizedTraceRemainsDeterministicForFixedSeed) {
  using StateMachine = TypeParam;
  using State = typename StateMachine::State;
  using Action = typename StateMachine::Action;

  const State initialState = State{};
  const uint32_t seed = 1337;
  const size_t traceLength = 32;
  const std::vector<Action> transitionsA =
      buildRandomTransitions<StateMachine>(seed, traceLength);
  const std::vector<Action> transitionsB =
      buildRandomTransitions<StateMachine>(seed, traceLength);
  EXPECT_EQ(transitionsA, transitionsB);

  const auto fixtureA = buildFixture<StateMachine>(initialState, transitionsA);
  const auto fixtureB = buildFixture<StateMachine>(initialState, transitionsB);

  const std::string tempDirA = createTempDir();
  const auto configA = buildHarnessConfig<StateMachine>(tempDirA);
  const std::string tempDirB = createTempDir();

  TypedRaftConformanceHarness<StateMachine, State, Action> harness;
  const auto resultA = harness.run(configA, fixtureA);
  const auto configB = buildHarnessConfig<StateMachine>(tempDirB);
  const auto resultB = harness.run(configB, fixtureB);

  ASSERT_TRUE(resultA.ok()) << resultA.status();
  ASSERT_TRUE(resultB.ok()) << resultB.status();
  EXPECT_EQ(resultA->expectedFinalState, resultB->expectedFinalState);
  EXPECT_EQ(resultA->observedFinalStates, resultB->observedFinalStates);
  EXPECT_EQ(resultA->expectedFinalStateDigest, resultB->expectedFinalStateDigest);
  EXPECT_EQ(resultA->observedFinalStateDigests, resultB->observedFinalStateDigests);

  static_cast<void>(std::filesystem::remove_all(tempDirA));
  static_cast<void>(std::filesystem::remove_all(tempDirB));
}

}  // namespace
}  // namespace lumesof::braft_utils
