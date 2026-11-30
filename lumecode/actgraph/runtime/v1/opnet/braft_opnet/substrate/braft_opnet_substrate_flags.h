#pragma once

#include "absl/status/status.h"
#include <gflags/gflags.h>

// Declares braft's --raft_enable_leader_lease, which validateCampaignHoldFlags
// reads, and the hold timeout bound it applies.
#include "lumecode/base/cc/braft_utils/campaign_hold_bounds.h"

DECLARE_bool(braft_opnet_substrate_enable_garbage_collect);
DECLARE_int32(braft_opnet_substrate_garbage_collect_interval_millis);
DECLARE_int32(braft_opnet_substrate_call_deadlock_grace_period_millis);
DECLARE_int32(braft_opnet_substrate_call_deadlock_check_interval_millis);
DECLARE_int32(braft_opnet_substrate_dequeue_long_poll_timeout_millis);
DECLARE_int32(braft_opnet_substrate_max_waiters_global);
DECLARE_int32(braft_opnet_substrate_max_waiters_per_queue);
DECLARE_int32(braft_opnet_substrate_max_waiters_per_stream);
DECLARE_int32(braft_opnet_substrate_waiter_shard_count);
DECLARE_int32(braft_opnet_substrate_waiter_timeout_scan_batch_size);
DECLARE_int32(braft_opnet_substrate_connection_queue_cache_capacity);
DECLARE_int32(braft_opnet_substrate_request_worker_threads);
DECLARE_bool(braft_opnet_substrate_enable_enqueue_then_dequeue_merge);
DECLARE_bool(braft_opnet_substrate_enable_scatter_then_dequeue_merge);
DECLARE_bool(braft_opnet_substrate_enable_enqueue_try_gather_merge);
DECLARE_bool(braft_opnet_substrate_fail_on_merge_miss);
DECLARE_bool(braft_opnet_substrate_enable_wake_diagnostics);
DECLARE_bool(braft_opnet_substrate_enable_wake_diag_snapshot_reads);
DECLARE_int32(braft_opnet_substrate_wake_diag_sample_rate);
DECLARE_int32(braft_opnet_substrate_scatter_max_subport_messages);
DECLARE_int32(braft_opnet_substrate_scatter_max_payload_bytes);
DECLARE_int32(braft_opnet_substrate_scatter_max_total_payload_bytes);
DECLARE_int32(braft_opnet_substrate_gather_max_delivery_payload_bytes);

DECLARE_string(braft_opnet_substrate_raft_group_id);
DECLARE_string(braft_opnet_substrate_raft_peer_id);
DECLARE_string(braft_opnet_substrate_raft_listen_address);
DECLARE_string(braft_opnet_substrate_raft_initial_conf);
DECLARE_string(braft_opnet_substrate_raft_log_uri);
DECLARE_string(braft_opnet_substrate_raft_meta_uri);
DECLARE_string(braft_opnet_substrate_raft_snapshot_uri);
DECLARE_string(braft_opnet_substrate_claim_name);
DECLARE_int32(braft_opnet_substrate_raft_election_timeout_ms);
DECLARE_int32(braft_opnet_substrate_raft_snapshot_interval_s);
DECLARE_int32(braft_opnet_substrate_snapshot_entry_interval);
DECLARE_int32(braft_opnet_substrate_snapshot_min_spacing_s);
DECLARE_int32(braft_opnet_substrate_campaign_hold_apply_lag_entries);
DECLARE_int32(braft_opnet_substrate_campaign_hold_election_timeout_ms);
DECLARE_int32(braft_opnet_substrate_testonly_apply_delay_micros);
DECLARE_bool(braft_opnet_substrate_raft_disable_cli);
DECLARE_int32(braft_opnet_substrate_raft_max_readiness_apply_lag_entries);
DECLARE_int32(braft_opnet_substrate_raft_max_write_apply_lag_entries);
DECLARE_int32(braft_opnet_substrate_raft_max_local_read_apply_lag_entries);
DECLARE_int32(
    braft_opnet_substrate_raft_max_linearizable_read_apply_lag_entries);

DECLARE_string(braft_opnet_substrate_manager_listen_address);
DECLARE_string(braft_opnet_substrate_node_listen_address);

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * Checks the entry-count snapshot trigger flags: both must be >= 0
 * (`--braft_opnet_substrate_snapshot_entry_interval` 0 disables the trigger).
 * InvalidArgument naming the first bad flag otherwise.
 */
absl::Status validateSnapshotTriggerFlags();

/**
 * Checks the campaign hold flags (substrate design §7.2, §10 item 9):
 * `--braft_opnet_substrate_campaign_hold_apply_lag_entries` must be >= 0 (0
 * disables the hold); with the hold enabled,
 * `--braft_opnet_substrate_campaign_hold_election_timeout_ms` must be at least
 * lumesof::braft_utils::minimumCampaignHoldTimeoutMs of
 * `--braft_opnet_substrate_raft_election_timeout_ms` and braft's default clock
 * drift, and braft's
 * `--raft_enable_leader_lease` must be off, since with the lease on a held
 * replica withholds its vote. InvalidArgument naming the first bad flag
 * otherwise.
 */
absl::Status validateCampaignHoldFlags();

/**
 * Checks the test-only `--braft_opnet_substrate_testonly_apply_delay_micros`:
 * >= 0. InvalidArgument otherwise.
 */
absl::Status validateTestonlyApplyDelayFlag();

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
