#pragma once

#include <atomic>
#include <cstdint>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <braft/raft.h>
#include <brpc/closure_guard.h>

namespace lumesof::braft_utils {

/**
 * Toy braft state machine with 1-bit XOR state transitions.
 *
 * Lifecycle: created per-replica in conformance tests.
 *
 * Thread safety: state is stored atomically and can be read concurrently from
 * test threads while braft apply callbacks execute.
 */
class XorToyStateMachine final : public braft::StateMachine {
 public:
  using State = bool;
  using Action = bool;

  explicit XorToyStateMachine(const State initialState)
      : state_(initialState ? 1 : 0) {}

  void on_apply(braft::Iterator& iter) override {
    for (; iter.valid(); iter.next()) {
      brpc::ClosureGuard doneGuard(iter.done());
      absl::StatusOr<Action> action = decodeAction(iter.data().to_string());
      if (!action.ok()) {
        continue;
      }
      state_.store(applyTransition(stateValue(), *action) ? 1 : 0);
    }
  }

  void on_snapshot_save(braft::SnapshotWriter*, braft::Closure* done) override {
    done->Run();
  }

  int on_snapshot_load(braft::SnapshotReader*) override {
    return 0;
  }

  static std::string encodeAction(const Action action) {
    return action ? "1" : "0";
  }

  static absl::StatusOr<Action> decodeAction(const absl::string_view bytes) {
    if (bytes == "0") {
      return false;
    }
    if (bytes == "1") {
      return true;
    }
    return absl::InvalidArgumentError("xor action bytes must be '0' or '1'");
  }

  static State applyTransition(const State current, const Action action) {
    return current ^ action;
  }

  State stateValue() const {
    return state_.load() != 0;
  }

 private:
  std::atomic<int> state_ = 0;
};

/**
 * Toy braft state machine with MOD7 addition transitions.
 *
 * Lifecycle: created per-replica in conformance tests.
 *
 * Thread safety: state is stored atomically and can be read concurrently from
 * test threads while braft apply callbacks execute.
 */
class Mod7AdditionToyStateMachine final : public braft::StateMachine {
 public:
  using State = int;
  using Action = int;

  explicit Mod7AdditionToyStateMachine(const State initialState)
      : state_(_normalize(initialState)) {}

  void on_apply(braft::Iterator& iter) override {
    for (; iter.valid(); iter.next()) {
      brpc::ClosureGuard doneGuard(iter.done());
      absl::StatusOr<Action> action = decodeAction(iter.data().to_string());
      if (!action.ok()) {
        continue;
      }
      state_.store(applyTransition(stateValue(), *action));
    }
  }

  void on_snapshot_save(braft::SnapshotWriter*, braft::Closure* done) override {
    done->Run();
  }

  int on_snapshot_load(braft::SnapshotReader*) override {
    return 0;
  }

  static std::string encodeAction(const Action action) {
    const int normalized = _normalize(action);
    return std::to_string(normalized);
  }

  static absl::StatusOr<Action> decodeAction(const absl::string_view bytes) {
    if (bytes.empty()) {
      return absl::InvalidArgumentError("mod7 action bytes must not be empty");
    }
    const char c = bytes[0];
    if (bytes.size() != 1 || c < '0' || c > '6') {
      return absl::InvalidArgumentError(
          "mod7 action bytes must be one char in ['0','6']");
    }
    return static_cast<int>(c - '0');
  }

  static State applyTransition(const State current, const Action action) {
    return _normalize(current + action);
  }

  State stateValue() const {
    return state_.load();
  }

 private:
  static int _normalize(const int value) {
    int normalized = value % 7;
    if (normalized < 0) {
      normalized += 7;
    }
    return normalized;
  }

  std::atomic<int> state_ = 0;
};

}  // namespace lumesof::braft_utils
