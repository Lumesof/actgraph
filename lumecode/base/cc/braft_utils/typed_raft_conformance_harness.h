#pragma once

#include <array>
#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include <braft/raft.h>

#include "lumecode/base/cc/braft_utils/determinism_digest.h"
#include "lumecode/base/cc/braft_utils/raft_cluster_harness.h"

namespace lumesof::braft_utils {

/**
 * Input fixture for TypedRaftConformanceHarness.
 *
 * Lifecycle: value object provided by typed tests per run.
 *
 * Thread safety: immutable after construction by test code.
 */
template <typename TStateMachine, typename TState, typename TAction>
struct TypedRaftFixture {
  TState initialState;
  std::vector<TAction> transitions;
  std::function<std::string(const TAction&)> encodeAction;
  // Optional pre-encoded transition stream for external fixture inputs.
  std::vector<std::string> externalEncodedTransitionStream;
  // Optional pre-encoded snapshot state for external fixture inputs.
  std::string externalSnapshotStateBytes;
  std::function<absl::StatusOr<TState>(const std::string&)>
      decodeSnapshotState;
  std::function<absl::StatusOr<TAction>(const std::string&)>
      decodeExternalAction;
  std::function<TState(const TState&, const TAction&)> transitionReducer;
  std::function<std::unique_ptr<TStateMachine>(const TState&)>
      stateMachineFactory;
  std::function<TState(const TStateMachine&)> readState;
  // Encodes TState into canonical bytes for digest computation.
  std::function<std::string(const TState&)> encodeState;
};

/**
 * Runtime cluster parameters for TypedRaftConformanceHarness.
 *
 * Lifecycle: value object provided per run.
 *
 * Thread safety: immutable after construction by test code.
 */
struct TypedRaftHarnessConfig {
  std::string groupId;
  std::array<int, 3> ports;
  std::string dataRoot;
  int electionTimeoutMs = 300;
  int snapshotIntervalS = 600;
  int leaderWaitTimeoutMs = 10000;
  int quorumWaitTimeoutMs = 10000;
  int convergenceWaitTimeoutMs = 10000;
};

/**
 * Result payload produced by TypedRaftConformanceHarness.
 *
 * Lifecycle: value object produced per run.
 *
 * Thread safety: immutable after construction by the harness.
 */
template <typename TState>
struct TypedRaftConformanceResult {
  TState expectedFinalState;
  std::vector<TState> observedFinalStates;
  // SHA-256 digest (hex) of expectedFinalState.
  std::string expectedFinalStateDigest;
  // SHA-256 digest (hex) for each observed replica final state.
  std::vector<std::string> observedFinalStateDigests;
  int replicasAtExpectedForQuorum = 0;
};

/**
 * Generic typed harness that validates a provided state-machine type under a
 * local 3-node braft cluster with 2/3 quorum semantics.
 *
 * Lifecycle: stateless helper; callers may reuse one instance across tests.
 *
 * Thread safety: thread-safe because no mutable state is retained.
 */
template <typename TStateMachine, typename TState, typename TAction>
class TypedRaftConformanceHarness final {
 public:
  /**
   * Executes the provided fixture on a 3-node cluster and validates:
   * 1) writes commit with quorum (>=2 replicas at expected state)
   * 2) replicas converge to identical final state
   */
  absl::StatusOr<TypedRaftConformanceResult<TState>> run(
      const TypedRaftHarnessConfig& config,
      const TypedRaftFixture<TStateMachine, TState, TAction>& fixture) const {
    absl::Status validationStatus = _validateInputs(config, fixture);
    if (!validationStatus.ok()) {
      return validationStatus;
    }

    std::filesystem::create_directories(config.dataRoot);

    TState runInitialState = fixture.initialState;
    std::vector<TAction> runTransitions;
    std::vector<std::string> encodedTransitions;
    const bool hasExternalFixtureData =
        !fixture.externalSnapshotStateBytes.empty() ||
        !fixture.externalEncodedTransitionStream.empty();
    if (hasExternalFixtureData) {
      if (!fixture.externalSnapshotStateBytes.empty()) {
        absl::StatusOr<TState> decodedInitialState =
            fixture.decodeSnapshotState(fixture.externalSnapshotStateBytes);
        if (!decodedInitialState.ok()) {
          return decodedInitialState.status();
        }
        runInitialState = *decodedInitialState;
      }
      runTransitions.reserve(fixture.externalEncodedTransitionStream.size());
      encodedTransitions.reserve(fixture.externalEncodedTransitionStream.size());
      for (const std::string& encodedAction :
           fixture.externalEncodedTransitionStream) {
        absl::StatusOr<TAction> decodedAction =
            fixture.decodeExternalAction(encodedAction);
        if (!decodedAction.ok()) {
          return decodedAction.status();
        }
        runTransitions.push_back(*decodedAction);
        encodedTransitions.push_back(encodedAction);
      }
    } else {
      runTransitions = fixture.transitions;
      encodedTransitions.reserve(runTransitions.size());
      for (const TAction& action : runTransitions) {
        encodedTransitions.push_back(fixture.encodeAction(action));
      }
    }

    RaftClusterHarness cluster(
        RaftClusterHarnessConfig{
            .groupId = config.groupId,
            .ports = {config.ports[0], config.ports[1], config.ports[2]},
            .dataRoot = config.dataRoot,
            .electionTimeoutMs = config.electionTimeoutMs,
            .snapshotIntervalS = config.snapshotIntervalS,
        },
        [&fixture, runInitialState]() -> std::unique_ptr<braft::StateMachine> {
          return fixture.stateMachineFactory(runInitialState);
        });

    absl::Cleanup stopCluster = [&cluster]() { static_cast<void>(cluster.stop()); };

    absl::Status startStatus = cluster.start();
    if (!startStatus.ok()) {
      return startStatus;
    }

    absl::StatusOr<int> leaderIndex =
        cluster.waitForStableLeader(config.leaderWaitTimeoutMs);
    if (!leaderIndex.ok()) {
      return leaderIndex.status();
    }

    TState expectedState = runInitialState;
    for (size_t i = 0; i < runTransitions.size(); ++i) {
      const TAction& action = runTransitions[i];
      expectedState = fixture.transitionReducer(expectedState, action);
      absl::Status replicateStatus = cluster.replicateOnLeader(encodedTransitions[i]);
      if (!replicateStatus.ok()) {
        return replicateStatus;
      }
    }
    const absl::StatusOr<std::string> expectedStateDigest =
        computeDeterminismDigest(fixture.encodeState(expectedState));
    if (!expectedStateDigest.ok()) {
      return expectedStateDigest.status();
    }

    const auto quorumDeadline = std::chrono::steady_clock::now() +
                                std::chrono::milliseconds(
                                    config.quorumWaitTimeoutMs);
    int quorumCount = 0;
    while (std::chrono::steady_clock::now() < quorumDeadline) {
      quorumCount = _countReplicasAtExpected(cluster, fixture, expectedState);
      if (quorumCount >= 2) {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    if (quorumCount < 2) {
      return absl::DeadlineExceededError(
          "expected state did not reach quorum (2/3)");
    }

    const auto convergenceDeadline = std::chrono::steady_clock::now() +
                                     std::chrono::milliseconds(
                                         config.convergenceWaitTimeoutMs);
    while (std::chrono::steady_clock::now() < convergenceDeadline) {
      const int convergedCount =
          _countReplicasAtExpected(cluster, fixture, expectedState);
      if (convergedCount == 3) {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    std::vector<TState> observedStates;
    observedStates.reserve(3);
    std::vector<std::string> observedDigests;
    observedDigests.reserve(3);
    for (int i = 0; i < 3; ++i) {
      const auto* typedStateMachine =
          dynamic_cast<const TStateMachine*>(cluster.stateMachineAt(i));
      if (typedStateMachine == nullptr) {
        return absl::InternalError(
            absl::StrFormat("stateMachineAt(%d) had unexpected type", i));
      }
      const TState observedState = fixture.readState(*typedStateMachine);
      observedStates.push_back(observedState);
      absl::StatusOr<std::string> observedDigest =
          computeDeterminismDigest(fixture.encodeState(observedState));
      if (!observedDigest.ok()) {
        return observedDigest.status();
      }
      observedDigests.push_back(*observedDigest);
    }

    for (int i = 0; i < 3; ++i) {
      if (!(observedStates[i] == expectedState)) {
        return absl::FailedPreconditionError(
            absl::StrFormat("replica %d did not converge to expected state", i));
      }
      if (observedDigests[i] != *expectedStateDigest) {
        return absl::FailedPreconditionError(
            absl::StrFormat("replica %d digest did not match expected state digest", i));
      }
    }

    return TypedRaftConformanceResult<TState>{
        .expectedFinalState = expectedState,
        .observedFinalStates = observedStates,
        .expectedFinalStateDigest = *expectedStateDigest,
        .observedFinalStateDigests = observedDigests,
        .replicasAtExpectedForQuorum = quorumCount,
    };
  }

 private:
  absl::Status _validateInputs(
      const TypedRaftHarnessConfig& config,
      const TypedRaftFixture<TStateMachine, TState, TAction>& fixture) const {
    if (config.groupId.empty()) {
      return absl::InvalidArgumentError("groupId must not be empty");
    }
    if (config.dataRoot.empty()) {
      return absl::InvalidArgumentError("dataRoot must not be empty");
    }
    if (config.ports[0] <= 0 || config.ports[1] <= 0 || config.ports[2] <= 0) {
      return absl::InvalidArgumentError("ports must all be > 0");
    }
    if (!fixture.encodeAction) {
      return absl::InvalidArgumentError("encodeAction must be provided");
    }
    const bool hasExternalFixtureData =
        !fixture.externalSnapshotStateBytes.empty() ||
        !fixture.externalEncodedTransitionStream.empty();
    if (hasExternalFixtureData) {
      if (!fixture.decodeExternalAction) {
        return absl::InvalidArgumentError("decodeExternalAction must be provided");
      }
      if (!fixture.externalSnapshotStateBytes.empty() &&
          !fixture.decodeSnapshotState) {
        return absl::InvalidArgumentError(
            "decodeSnapshotState must be provided when externalSnapshotStateBytes is set");
      }
    }
    if (!fixture.transitionReducer) {
      return absl::InvalidArgumentError("transitionReducer must be provided");
    }
    if (!fixture.stateMachineFactory) {
      return absl::InvalidArgumentError("stateMachineFactory must be provided");
    }
    if (!fixture.readState) {
      return absl::InvalidArgumentError("readState must be provided");
    }
    if (!fixture.encodeState) {
      return absl::InvalidArgumentError("encodeState must be provided");
    }
    return absl::OkStatus();
  }

  int _countReplicasAtExpected(
      const RaftClusterHarness& cluster,
      const TypedRaftFixture<TStateMachine, TState, TAction>& fixture,
      const TState& expectedState) const {
    int count = 0;
    for (int i = 0; i < 3; ++i) {
      const auto* typedStateMachine =
          dynamic_cast<const TStateMachine*>(cluster.stateMachineAt(i));
      if (typedStateMachine == nullptr) {
        continue;
      }
      if (fixture.readState(*typedStateMachine) == expectedState) {
        ++count;
      }
    }
    return count;
  }
};

}  // namespace lumesof::braft_utils
