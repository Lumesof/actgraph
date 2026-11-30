#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <openssl/crypto.h>

#include "absl/log/absl_log.h"
#include "gtest/gtest.h"
#include "lumecode/base/cc/crypto/crypto.h"
#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/openssl/core/open_ssl_provider.h"
#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_resumable_hash_scheme.h"

// Known answers below come from outside this library: digests from Python's
// hashlib.sha256, chaining values from LORe's pure-Python SHA-256 engine
// (lumecode/lumesof/lore/v1/sha_state_helper/sha256_state_engine.py), and
// state payloads hand-encoded from those values, so a wrong mapping in the
// OpenSSL implementation cannot also produce the expected values.

namespace lumesof::crypto::openssl {
namespace {

std::uint8_t hexNibble(char c) {
  if (c >= '0' && c <= '9') {
    return static_cast<std::uint8_t>(c - '0');
  }
  c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return static_cast<std::uint8_t>(10 + (c - 'a'));
}

std::vector<std::uint8_t> fromHex(std::string_view hex) {
  std::vector<std::uint8_t> out;
  out.reserve(hex.size() / 2);
  for (std::size_t i = 0; i + 1 < hex.size(); i += 2) {
    out.push_back(static_cast<std::uint8_t>(
        (hexNibble(hex[i]) << 4) | hexNibble(hex[i + 1])));
  }
  return out;
}

std::string toHex(const std::vector<std::uint8_t>& bytes) {
  static constexpr std::string_view kHex = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() * 2);
  for (const std::uint8_t b : bytes) {
    out.push_back(kHex[(b >> 4) & 0xF]);
    out.push_back(kHex[b & 0xF]);
  }
  return out;
}

ByteSpan span(const std::vector<std::uint8_t>& bytes) {
  return ByteSpan(bytes.data(), bytes.size());
}

/** Deterministic test message: byte i is (7i + 3) mod 256. */
std::vector<std::uint8_t> patternMessage(std::size_t length) {
  std::vector<std::uint8_t> out(length);
  for (std::size_t i = 0; i < length; ++i) {
    out[i] = static_cast<std::uint8_t>((i * 7 + 3) & 0xFF);
  }
  return out;
}

struct KnownAnswer {
  std::string name;
  std::vector<std::uint8_t> message;
  std::string digestHex;
};

std::vector<KnownAnswer> knownAnswers() {
  return {
      {"empty", {},
       "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
      {"abc", {'a', 'b', 'c'},
       "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
      {"pattern55", patternMessage(55),
       "e7313d333c272e639f790978283f9eb392e843d0f29b7016828bb1daa4aac70b"},
      {"pattern56", patternMessage(56),
       "4324d65f3c103567f5589c710bc08f8523f929a9272e3af36fc968e52abc6c27"},
      {"pattern57", patternMessage(57),
       "35df609437dcfea3279283ab79fd554e2bf78f8f7ae2de532d8ee300b09e8f73"},
      {"pattern63", patternMessage(63),
       "81c80242132f230c3bd41b3e63bbcff16107339549214a99614ff26664625055"},
      {"pattern64", patternMessage(64),
       "39e3d7b6b5d075d37d053ad89b24b41bef4f3c29760c84447cab3f3be1882241"},
      {"pattern65", patternMessage(65),
       "aacca6ff74fdbb296d165a45cecfa04e5127bc008770fbbdd48006f2d2fae95e"},
      {"pattern1000", patternMessage(1000),
       "1e9bc38cbf860b9ec31918b065f9b52476c549a782e0e7990bed8ce3868d2371"},
  };
}

// ResumableHashState of SHA-256 after absorbing "abc": the design's worked v2
// example (LORE_RESUMABLE_HASH_ENGINE_DESIGN.md section 6) without its
// 20-byte `lore-sha256-state-v2` header.
constexpr std::string_view kAbcStateHex =
    "08011229"
    "0a20"
    "6a09e667bb67ae853c6ef372a54ff53a510e527f9b05688c1f83d9ab5be0cd19"
    "1003"
    "1a03616263";

// State after patternMessage(67): one compressed block, three pending bytes.
constexpr std::string_view kPattern67StateHex =
    "08011229"
    "0a20"
    "efd29b436f63eaf244f598951fbb7c8f2a517b27d2015d2951958d1b5d12bf47"
    "1043"
    "1a03c3cad1";
constexpr std::string_view kPattern67DigestHex =
    "06e3cd2ed0fa6071c44dc044441f1d16e92b7505ce10787230dc895fcc6622b2";

// State after patternMessage(128): two blocks, nothing pending, so proto3
// omits pending_block_bytes; total_input_bytes = 128 is a two-byte varint.
constexpr std::string_view kPattern128StateHex =
    "08011225"
    "0a20"
    "cb64ceb6c5b7d358dbdd0cdac862363bde54a32b5af7981117e603240711038f"
    "108001";

// Hand protobuf encoding, independent of the generated code under test.
void appendVarint(std::uint64_t value, std::vector<std::uint8_t>* out) {
  while (value >= 0x80) {
    out->push_back(static_cast<std::uint8_t>((value & 0x7F) | 0x80));
    value >>= 7;
  }
  out->push_back(static_cast<std::uint8_t>(value));
}

void appendBytesField(
    std::uint8_t tag,
    const std::vector<std::uint8_t>& bytes,
    std::vector<std::uint8_t>* out) {
  out->push_back(tag);
  appendVarint(bytes.size(), out);
  out->insert(out->end(), bytes.begin(), bytes.end());
}

struct RawState {
  std::uint64_t hashScheme = 1;
  bool hasMerkleDamgard = true;
  std::vector<std::uint8_t> chainingValue = fromHex(
      "6a09e667bb67ae853c6ef372a54ff53a510e527f9b05688c1f83d9ab5be0cd19");
  std::uint64_t totalInputBytes = 3;
  std::vector<std::uint8_t> pendingBlockBytes = {'a', 'b', 'c'};
};

std::vector<std::uint8_t> encodeRawState(const RawState& raw) {
  std::vector<std::uint8_t> out;
  if (raw.hashScheme != 0) {
    out.push_back(0x08);
    appendVarint(raw.hashScheme, &out);
  }
  if (raw.hasMerkleDamgard) {
    std::vector<std::uint8_t> inner;
    appendBytesField(0x0a, raw.chainingValue, &inner);
    if (raw.totalInputBytes != 0) {
      inner.push_back(0x10);
      appendVarint(raw.totalInputBytes, &inner);
    }
    if (!raw.pendingBlockBytes.empty()) {
      appendBytesField(0x1a, raw.pendingBlockBytes, &inner);
    }
    appendBytesField(0x12, inner, &out);
  }
  return out;
}

void expectParseError(
    const IResumableHashScheme& scheme,
    const std::vector<std::uint8_t>& serialized,
    std::string_view label) {
  try {
    static_cast<void>(scheme.resumeHasher(span(serialized)));
    ADD_FAILURE() << label << ": resumeHasher accepted an invalid state";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kParseError)
        << label << ": " << ex.what();
    ABSL_LOG(INFO) << label << " rejected as expected: " << ex.what();
  }
}

/** Odd chunk sizes, cycled, so boundaries land everywhere in a block. */
constexpr std::array<std::size_t, 7> kChunkSizes = {1, 7, 13, 31, 63, 64, 65};

TEST(OpenSslResumableHashTest, test_knownAnswersOneShot) {
  const OpenSslResumableHashScheme scheme;
  for (const KnownAnswer& vector : knownAnswers()) {
    std::unique_ptr<IResumableHasher> hasher = scheme.createHasher();
    hasher->update(span(vector.message));
    EXPECT_EQ(toHex(hasher->finalBytes()), vector.digestHex) << vector.name;
  }
}

TEST(OpenSslResumableHashTest, test_knownAnswersChunkedAcrossSerializedResume) {
  // Runs through the public facade, as a caller outside the library would:
  // every chunk is followed by export, serialize, and resume into a fresh
  // hasher from the bytes alone.
  const std::shared_ptr<IResumableHashScheme> scheme =
      Crypto::resumableHashScheme("SHA-256");
  for (const KnownAnswer& vector : knownAnswers()) {
    std::unique_ptr<IResumableHasher> hasher = Crypto::sha256ResumableHasher();
    std::size_t offset = 0;
    std::size_t chunkIndex = 0;
    std::size_t resumes = 0;
    while (offset < vector.message.size()) {
      const std::size_t take = std::min(
          kChunkSizes[chunkIndex % kChunkSizes.size()],
          vector.message.size() - offset);
      hasher->update(ByteSpan(vector.message.data() + offset, take));
      offset += take;
      ++chunkIndex;
      const std::vector<std::uint8_t> serialized =
          hasher->exportState()->serializeBytes();
      hasher = scheme->resumeHasher(span(serialized));
      ++resumes;
    }
    EXPECT_EQ(toHex(hasher->finalBytes()), vector.digestHex)
        << vector.name << " after " << resumes << " resumes";
  }
}

TEST(OpenSslResumableHashTest, test_finalLeavesHasherUsable) {
  const OpenSslResumableHashScheme scheme;
  const std::vector<std::uint8_t> message = patternMessage(1000);
  std::unique_ptr<IResumableHasher> hasher = scheme.createHasher();
  hasher->update(ByteSpan(message.data(), 3));
  const std::vector<std::uint8_t> stateBefore =
      hasher->exportState()->serializeBytes();
  const std::vector<std::uint8_t> firstDigest = hasher->finalBytes();
  EXPECT_EQ(hasher->finalBytes(), firstDigest);
  EXPECT_EQ(hasher->exportState()->serializeBytes(), stateBefore);
  hasher->update(ByteSpan(message.data() + 3, message.size() - 3));
  EXPECT_EQ(
      toHex(hasher->finalBytes()),
      "1e9bc38cbf860b9ec31918b065f9b52476c549a782e0e7990bed8ce3868d2371");
}

TEST(OpenSslResumableHashTest, test_finalRejectsShortBuffer) {
  const OpenSslResumableHashScheme scheme;
  std::unique_ptr<IResumableHasher> hasher = scheme.createHasher();
  std::vector<std::uint8_t> out(31);
  try {
    hasher->final(MutableByteSpan(out.data(), out.size()), nullptr);
    FAIL() << "final accepted a 31-byte buffer";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kBufferTooSmall);
    EXPECT_EQ(ex.error().requiredOutputSize, std::size_t{32});
  }
}

TEST(OpenSslResumableHashTest, test_abcStateSerializesToDesignWorkedExample) {
  const OpenSslResumableHashScheme scheme;
  std::unique_ptr<IResumableHasher> hasher = scheme.createHasher();
  const std::vector<std::uint8_t> abc = {'a', 'b', 'c'};
  hasher->update(span(abc));
  const std::unique_ptr<IResumableHashState> state = hasher->exportState();

  EXPECT_EQ(toHex(state->serializeBytes()), kAbcStateHex);

  // The span form writes the same bytes and sizes the buffer per the
  // library's error model.
  std::vector<std::uint8_t> exact(kAbcStateHex.size() / 2);
  std::size_t written = 0;
  state->serialize(MutableByteSpan(exact.data(), exact.size()), &written);
  EXPECT_EQ(written, exact.size());
  EXPECT_EQ(toHex(exact), kAbcStateHex);

  std::vector<std::uint8_t> shortBuffer(exact.size() - 1);
  try {
    state->serialize(
        MutableByteSpan(shortBuffer.data(), shortBuffer.size()), &written);
    FAIL() << "serialize accepted a short buffer";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kBufferTooSmall);
    EXPECT_EQ(ex.error().requiredOutputSize, exact.size());
  }
}

TEST(OpenSslResumableHashTest, test_sha256CtxLayoutAgainstKnownStates) {
  // A context resumed from a known state exports the same state and
  // finalizes to the known digest; a context advanced over known input
  // exports the known state. Fails if SHA256_CTX's layout or its use of
  // h, Nl, Nh, data or num changes.
  const OpenSslResumableHashScheme scheme;

  const std::vector<std::uint8_t> known67 = fromHex(kPattern67StateHex);
  std::unique_ptr<IResumableHasher> resumed =
      scheme.resumeHasher(span(known67));
  EXPECT_EQ(toHex(resumed->exportState()->serializeBytes()),
            kPattern67StateHex);
  EXPECT_EQ(toHex(resumed->finalBytes()), kPattern67DigestHex);

  std::unique_ptr<IResumableHasher> advanced = scheme.createHasher();
  advanced->update(span(patternMessage(67)));
  EXPECT_EQ(toHex(advanced->exportState()->serializeBytes()),
            kPattern67StateHex);

  std::unique_ptr<IResumableHasher> advanced128 = scheme.createHasher();
  advanced128->update(span(patternMessage(128)));
  EXPECT_EQ(toHex(advanced128->exportState()->serializeBytes()),
            kPattern128StateHex);

  // Resume at a block boundary, then continue to a known digest.
  const std::vector<std::uint8_t> known128 = fromHex(kPattern128StateHex);
  std::unique_ptr<IResumableHasher> resumed128 =
      scheme.resumeHasher(span(known128));
  const std::vector<std::uint8_t> full = patternMessage(1000);
  resumed128->update(ByteSpan(full.data() + 128, full.size() - 128));
  EXPECT_EQ(
      toHex(resumed128->finalBytes()),
      "1e9bc38cbf860b9ec31918b065f9b52476c549a782e0e7990bed8ce3868d2371");

  // The worked example resumes and finalizes to SHA-256("abc").
  const std::vector<std::uint8_t> abcState = fromHex(kAbcStateHex);
  EXPECT_EQ(
      toHex(scheme.resumeHasher(span(abcState))->finalBytes()),
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

TEST(OpenSslResumableHashTest, test_bitCountHighWordAgainstKnownState) {
  // total_input_bytes = 2^32 + 3 puts a nonzero value (8) in SHA256_CTX.Nh,
  // which no vector above reaches. The digest is SHA-256 finalization of
  // the initial chaining value over "abc" with a 64-bit length field of
  // (2^32 + 3) * 8 bits, computed by an independent pure-Python SHA-256.
  const OpenSslResumableHashScheme scheme;
  RawState raw;
  raw.totalInputBytes = (std::uint64_t{1} << 32) + 3;
  ASSERT_EQ(raw.totalInputBytes, std::uint64_t{4294967299});
  const std::vector<std::uint8_t> serialized = encodeRawState(raw);
  std::unique_ptr<IResumableHasher> resumed =
      scheme.resumeHasher(span(serialized));
  EXPECT_EQ(toHex(resumed->exportState()->serializeBytes()),
            toHex(serialized));
  EXPECT_EQ(
      toHex(resumed->finalBytes()),
      "8267cd2abfacc0728163d6fb04593e11257a935c59b44d4f657145c3eaef6ff1");
}

TEST(OpenSslResumableHashTest, test_updateRejectsInputPastMessageLimit) {
  // Resumed 61 bytes short of 2^61: 61 more bytes would reach the limit and
  // is rejected without changing the state; 60 bytes is the largest
  // accepted update and the hasher still finalizes.
  const OpenSslResumableHashScheme scheme;
  RawState raw;
  raw.totalInputBytes = (std::uint64_t{1} << 61) - 61;
  const std::vector<std::uint8_t> serialized = encodeRawState(raw);
  std::unique_ptr<IResumableHasher> hasher =
      scheme.resumeHasher(span(serialized));

  const std::vector<std::uint8_t> tooMuch = patternMessage(61);
  try {
    hasher->update(span(tooMuch));
    FAIL() << "update accepted input reaching the 2^61-byte limit";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kInvalidArgument);
  }
  EXPECT_EQ(toHex(hasher->exportState()->serializeBytes()),
            toHex(serialized));

  const std::vector<std::uint8_t> justFits = patternMessage(60);
  hasher->update(span(justFits));
  EXPECT_EQ(hasher->finalBytes().size(), std::size_t{32});
}

TEST(OpenSslResumableHashTest, test_handEncodedBaselineIsAccepted) {
  // Guards the rejection cases below: the unmodified RawState must resume,
  // so each case fails only for the field it changes.
  const OpenSslResumableHashScheme scheme;
  const std::vector<std::uint8_t> baseline = encodeRawState(RawState{});
  EXPECT_EQ(toHex(baseline), kAbcStateHex);
  EXPECT_EQ(
      toHex(scheme.resumeHasher(span(baseline))->finalBytes()),
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

TEST(OpenSslResumableHashTest, test_rejectsUnparseablePayload) {
  const OpenSslResumableHashScheme scheme;
  // Field 1 as a length-delimited wire type with a length past the end.
  expectParseError(scheme, {0x0a, 0x7f, 0x01}, "unparseable");
}

TEST(OpenSslResumableHashTest, test_rejectsUnspecifiedHashScheme) {
  const OpenSslResumableHashScheme scheme;
  RawState raw;
  raw.hashScheme = 0;
  expectParseError(scheme, encodeRawState(raw), "hash_scheme unspecified");
}

TEST(OpenSslResumableHashTest, test_rejectsUnknownHashScheme) {
  const OpenSslResumableHashScheme scheme;
  RawState raw;
  raw.hashScheme = 2;
  expectParseError(scheme, encodeRawState(raw), "hash_scheme unknown");
}

TEST(OpenSslResumableHashTest, test_rejectsUnsetMerkleDamgard) {
  const OpenSslResumableHashScheme scheme;
  RawState raw;
  raw.hasMerkleDamgard = false;
  expectParseError(scheme, encodeRawState(raw), "merkle_damgard unset");
}

TEST(OpenSslResumableHashTest, test_rejectsChainingValueNot32Bytes) {
  const OpenSslResumableHashScheme scheme;
  RawState shortRaw;
  shortRaw.chainingValue.pop_back();
  expectParseError(scheme, encodeRawState(shortRaw), "chaining_value 31");
  RawState longRaw;
  longRaw.chainingValue.push_back(0);
  expectParseError(scheme, encodeRawState(longRaw), "chaining_value 33");
}

TEST(OpenSslResumableHashTest, test_rejectsPendingOfBlockSizeOrLonger) {
  const OpenSslResumableHashScheme scheme;
  RawState raw;
  raw.pendingBlockBytes = patternMessage(64);
  raw.totalInputBytes = 64;
  expectParseError(scheme, encodeRawState(raw), "pending 64 bytes");
}

TEST(OpenSslResumableHashTest, test_rejectsTotalInconsistentWithPending) {
  const OpenSslResumableHashScheme scheme;
  RawState raw;
  raw.totalInputBytes = 4;
  expectParseError(scheme, encodeRawState(raw), "total 4 with 3 pending");
  RawState emptyPending;
  emptyPending.pendingBlockBytes.clear();
  emptyPending.totalInputBytes = 3;
  expectParseError(
      scheme, encodeRawState(emptyPending), "total 3 with 0 pending");
}

TEST(OpenSslResumableHashTest, test_rejectsTotalBeyondSha256MessageLimit) {
  const OpenSslResumableHashScheme scheme;
  RawState raw;
  raw.totalInputBytes = (std::uint64_t{1} << 61) + 3;
  expectParseError(scheme, encodeRawState(raw), "total over 2^61 bytes");
}

TEST(OpenSslResumableHashTest, test_rejectsEmptyTruncatedAndGarbageBytes) {
  const OpenSslResumableHashScheme scheme;
  expectParseError(scheme, {}, "empty");
  std::vector<std::uint8_t> truncated = fromHex(kAbcStateHex);
  truncated.pop_back();
  expectParseError(scheme, truncated, "truncated");
  expectParseError(
      scheme,
      {'l', 'o', 'r', 'e', '-', 's', 'h', 'a', '2', '5', '6'},
      "garbage");
  expectParseError(scheme, {0xff, 0xff, 0xff, 0xff}, "garbage bytes");
}

TEST(OpenSslResumableHashTest, test_providerRegistersSha256Only) {
  const OpenSslProvider provider;
  const std::shared_ptr<IResumableHashScheme> sha256 =
      provider.getResumableHashScheme("SHA-256");
  EXPECT_EQ(sha256->schemeName(), "SHA-256");
  EXPECT_EQ(sha256->digestSize(), std::size_t{32});
  EXPECT_EQ(sha256->blockSize(), std::size_t{64});
  try {
    static_cast<void>(provider.getResumableHashScheme("SHA-512"));
    FAIL() << "SHA-512 resumable hashing is not implemented";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kUnsupportedScheme);
  }
}

// Masked/unmasked split: this file runs under two targets, one with SHA-NI
// masked off via OPENSSL_ia32cap (LUMESOF_EXPECT_SHA_NI_MASKED) and one
// unmasked. Coverage of the SHA-NI-present code path depends on the host
// CPU: the unmasked target exercises SHA-NI only on a host that has it, and
// it logs the CPU settings and skips its mask assertion rather than
// asserting SHA-NI is present.
TEST(OpenSslResumableHashTest, test_shaNiMaskMatchesTarget) {
  const char* const cpuSettings = OPENSSL_info(OPENSSL_INFO_CPU_SETTINGS);
  ABSL_LOG(INFO) << "OpenSSL CPU settings: "
                 << (cpuSettings == nullptr ? "(none)" : cpuSettings);
#ifdef LUMESOF_EXPECT_SHA_NI_MASKED
  ASSERT_NE(std::getenv("OPENSSL_ia32cap"), nullptr)
      << "masked target must set OPENSSL_ia32cap";
#if defined(__x86_64__)
  ASSERT_NE(cpuSettings, nullptr);
  const std::string_view settings(cpuSettings);
  constexpr std::string_view kPrefix = "OPENSSL_ia32cap=";
  // SHA-NI feature bit: CPUID leaf 7, EBX bit 29, reported in the second
  // capability word.
  constexpr std::uint64_t kShaNiCapabilityBit = std::uint64_t{1} << 29;
  const std::size_t start = settings.find(kPrefix);
  ASSERT_NE(start, std::string_view::npos) << settings;
  const std::size_t colon = settings.find(':', start);
  ASSERT_NE(colon, std::string_view::npos) << settings;
  const std::uint64_t extendedCapabilities =
      std::strtoull(std::string(settings.substr(colon + 1)).c_str(), nullptr,
                    16);
  EXPECT_EQ(extendedCapabilities & kShaNiCapabilityBit, 0U)
      << "SHA-NI is still enabled: " << settings;
#endif
#else
  GTEST_SKIP() << "unmasked target; the masked target asserts the mask";
#endif
}

}  // namespace
}  // namespace lumesof::crypto::openssl
