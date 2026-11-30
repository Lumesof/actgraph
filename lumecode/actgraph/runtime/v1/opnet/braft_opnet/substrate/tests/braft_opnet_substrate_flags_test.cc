// The substrate's flag defaults that the deployment relies on: Cluster
// Manager and the test drivers start the substrate without these flags.

#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

// Substrate design §14.2: a snapshot every five minutes bounds the log a
// restarted replica replays and a late replica fetches after the leader's
// snapshot.
TEST(BraftOpnetSubstrateFlagsTest, test_raftSnapshotIntervalDefaultsToFiveMinutes) {
  EXPECT_EQ(FLAGS_braft_opnet_substrate_raft_snapshot_interval_s, 300);
}

// Substrate design §10 item 8: the entry-count snapshot trigger is on by
// default, every 50,000 entries at most once a minute.
TEST(BraftOpnetSubstrateFlagsTest, test_snapshotEntryTriggerDefaults) {
  EXPECT_EQ(FLAGS_braft_opnet_substrate_snapshot_entry_interval, 50000);
  EXPECT_EQ(FLAGS_braft_opnet_substrate_snapshot_min_spacing_s, 60);
  EXPECT_TRUE(validateSnapshotTriggerFlags().ok());
}

TEST(BraftOpnetSubstrateFlagsTest, test_snapshotEntryTriggerFlagsRefuseNegatives) {
  gflags::FlagSaver saver;
  FLAGS_braft_opnet_substrate_snapshot_entry_interval = 0;
  FLAGS_braft_opnet_substrate_snapshot_min_spacing_s = 0;
  EXPECT_TRUE(validateSnapshotTriggerFlags().ok());

  FLAGS_braft_opnet_substrate_snapshot_entry_interval = -1;
  absl::Status status = validateSnapshotTriggerFlags();
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_NE(
      status.message().find("braft_opnet_substrate_snapshot_entry_interval"),
      absl::string_view::npos)
      << status;

  FLAGS_braft_opnet_substrate_snapshot_entry_interval = 50000;
  FLAGS_braft_opnet_substrate_snapshot_min_spacing_s = -1;
  status = validateSnapshotTriggerFlags();
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_NE(
      status.message().find("braft_opnet_substrate_snapshot_min_spacing_s"),
      absl::string_view::npos)
      << status;
}

// Substrate design §10 item 9: the campaign hold is on by default, held
// replicas waiting 5 s; the test-only apply delay is off.
TEST(BraftOpnetSubstrateFlagsTest, test_campaignHoldDefaults) {
  EXPECT_EQ(FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries, 10000);
  EXPECT_EQ(FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms, 5000);
  EXPECT_EQ(FLAGS_braft_opnet_substrate_testonly_apply_delay_micros, 0);
  EXPECT_TRUE(validateCampaignHoldFlags().ok());
  EXPECT_TRUE(validateTestonlyApplyDelayFlag().ok());
}

void expectRefusedNaming(const absl::Status& status, absl::string_view flag) {
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_NE(status.message().find(flag), absl::string_view::npos) << status;
}

TEST(BraftOpnetSubstrateFlagsTest, test_campaignHoldFlagsRefuseBadValues) {
  gflags::FlagSaver saver;
  FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries = -1;
  expectRefusedNaming(
      validateCampaignHoldFlags(),
      "braft_opnet_substrate_campaign_hold_apply_lag_entries");

  FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries = 10000;
  FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms = -1;
  expectRefusedNaming(
      validateCampaignHoldFlags(),
      "braft_opnet_substrate_campaign_hold_election_timeout_ms");

  // With the hold on, its timeout must be at least the braft-derived minimum
  // (braft_utils campaign_hold_bounds.h): 5000 ms for a 1000 ms election
  // timeout, 9000 ms for 3000 ms.
  FLAGS_braft_opnet_substrate_raft_election_timeout_ms = 1000;
  FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms = 5000;
  EXPECT_TRUE(validateCampaignHoldFlags().ok());
  for (const int belowMinimum : {4999, 1500, 1000}) {
    FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms = belowMinimum;
    expectRefusedNaming(
        validateCampaignHoldFlags(),
        "braft_opnet_substrate_campaign_hold_election_timeout_ms");
  }
  FLAGS_braft_opnet_substrate_raft_election_timeout_ms = 3000;
  FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms = 5000;
  expectRefusedNaming(
      validateCampaignHoldFlags(),
      "braft_opnet_substrate_campaign_hold_election_timeout_ms");
  FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms = 9000;
  EXPECT_TRUE(validateCampaignHoldFlags().ok());
  FLAGS_braft_opnet_substrate_raft_election_timeout_ms = 1000;

  // With it off, the timeout is not compared.
  FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries = 0;
  FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms = 500;
  EXPECT_TRUE(validateCampaignHoldFlags().ok());

  FLAGS_braft_opnet_substrate_testonly_apply_delay_micros = -1;
  expectRefusedNaming(
      validateTestonlyApplyDelayFlag(),
      "braft_opnet_substrate_testonly_apply_delay_micros");
  FLAGS_braft_opnet_substrate_testonly_apply_delay_micros = 1000;
  EXPECT_TRUE(validateTestonlyApplyDelayFlag().ok());
}

// Substrate design §7.2: with braft's leader lease on a held replica would
// withhold its vote, so the hold and the lease are refused together; the
// lease alone, with the hold off, is accepted.
TEST(BraftOpnetSubstrateFlagsTest, test_campaignHoldRefusesBraftLeaderLease) {
  gflags::FlagSaver saver;
  braft::FLAGS_raft_enable_leader_lease = true;
  expectRefusedNaming(validateCampaignHoldFlags(), "raft_enable_leader_lease");

  FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries = 0;
  EXPECT_TRUE(validateCampaignHoldFlags().ok());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
