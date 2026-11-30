#pragma once

#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

// Multi-queue design §12 item 6 and substrate design §8: the text of every
// refusal by the mutation fence, at apply (the state machine) or at
// submission (the substrate leader). The code `MUTATION_FENCED` travels as
// this prefix, because the result envelopes carry only the gRPC-style code
// UNAVAILABLE. Clients test for the prefix and do not retry before the
// resume. Header-only so the substrate clients can use it without linking
// the state machine.
inline constexpr absl::string_view kMutationFencedPrefix = "MUTATION_FENCED:";
inline constexpr absl::string_view kMutationFencedMessage =
    "MUTATION_FENCED: fenced, retry after resume";

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
