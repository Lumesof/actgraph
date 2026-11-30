#pragma once

#include <gflags/gflags.h>

// braft defines it in its own namespace (braft/lease.cpp) and no braft
// header declares it.
namespace braft {
DECLARE_bool(raft_enable_leader_lease);
}  // namespace braft

namespace lumesof::braft_utils {

/**
 * The least time, in ms, a held follower's campaign must lead the latest
 * campaign of a caught-up one by (BRAFT_UTILS_DESIGN.md §6.2).
 */
inline constexpr int kCampaignHoldMarginMs = 1000;

/**
 * braft's NodeOptions::max_clock_drift_ms default, which BraftNode leaves in
 * place. A constant, not a NodeOptions read, so that this library links no
 * braft code into a flags-only binary; braft_node_test checks it against
 * braft.
 */
int braftDefaultMaxClockDriftMs();

/**
 * braft's --raft_max_election_delay_ms, read by name through gflags so this
 * library references no braft symbol (taking braft/node.cpp's flag variable
 * would link all of braft's node, and brpc's protos with it). braft's
 * default, 1000, when the flag is not linked in.
 */
int braftMaxElectionDelayMs();

/**
 * The smallest campaign hold timeout that still makes a held follower
 * campaign after a caught-up one, with kCampaignHoldMarginMs to spare, from
 * braft's own timers (BRAFT_UTILS_DESIGN.md §6.2):
 *
 * - braft's election timer is free running: heartbeats renew only the
 *   follower lease, and each period is drawn uniformly from
 *   [T, T + min(T, --raft_max_election_delay_ms)] (`random_timeout`,
 *   braft/node.cpp). A follower campaigns at the first fire after its lease
 *   expires, `T + drift` after the last heartbeat (FollowerLease::expired).
 * - A caught-up follower (T = electionTimeoutMs, drift = maxClockDriftMs)
 *   campaigns at the latest
 *   `L = electionTimeoutMs + maxClockDriftMs + electionTimeoutMs +
 *   min(electionTimeoutMs, --raft_max_election_delay_ms)`.
 * - A held one (T = hold, drift 0) campaigns at the earliest `S = hold`,
 *   when a fire lands exactly on its lease's expiry.
 *
 * So the hold must be at least `L + kCampaignHoldMarginMs`. With braft's
 * defaults (1000 ms timeout, 1000 ms drift, 1000 ms delay) that is 5000 ms.
 * Reads --raft_max_election_delay_ms at the call (braftMaxElectionDelayMs).
 * BraftNode::start() and the substrate's flag check call it once, at start,
 * against the value in effect then; a later change through brpc's /flags is
 * not rechecked. At the default 1000 ms election timeout that cannot matter:
 * min(E, J) is capped at E, so raising J does not raise the bound.
 */
int minimumCampaignHoldTimeoutMs(int electionTimeoutMs, int maxClockDriftMs);

}  // namespace lumesof::braft_utils
