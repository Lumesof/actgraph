#ifndef THIRD_PARTY_FOLLY_ASYNC_TEST_HELPERS_H_
#define THIRD_PARTY_FOLLY_ASYNC_TEST_HELPERS_H_

#include <folly/portability/GTest.h>

// Folly's coro gtest helpers use this gtest internal macro when present.
// Newer gtest releases removed it, so define a compatible fallback.
#ifndef GTEST_ATTRIBUTE_UNUSED_
#define GTEST_ATTRIBUTE_UNUSED_ [[maybe_unused]]
#endif

#include <folly/coro/GtestHelpers.h>

#endif  // THIRD_PARTY_FOLLY_ASYNC_TEST_HELPERS_H_
