#include "lumecode/base/cc/logging/absl_logging_config.h"

#include "absl/base/log_severity.h"
#include "absl/log/absl_log.h"
#include "absl/strings/str_cat.h"
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <string>

#include <gmock/gmock.h>

#include "lumecode/base/cc/logging/otlp_log_collector.h"
#include <gtest/gtest.h>

namespace lumesof::logging {
namespace {

TEST(ParseOtlpGrpcTargetTest, ParsesTcpEndpoint) {
  const absl::StatusOr<internal::OtlpGrpcTarget> target =
      internal::parseOtlpGrpcTarget("tcp://127.0.0.1:4317", "grpc");

  ASSERT_TRUE(target.ok()) << target.status();
  EXPECT_EQ(target->endpoint, "127.0.0.1:4317");
  EXPECT_FALSE(target->useTls);
}

TEST(ParseOtlpGrpcTargetTest, ParsesUnixEndpoint) {
  const std::string endpoint = "unix:///tmp/otel.sock";
  const absl::StatusOr<internal::OtlpGrpcTarget> target =
      internal::parseOtlpGrpcTarget(endpoint, "grpc");

  ASSERT_TRUE(target.ok()) << target.status();
  EXPECT_EQ(target->endpoint, endpoint);
  EXPECT_FALSE(target->useTls);
}

TEST(ParseOtlpGrpcTargetTest, RejectsUnixEndpointWithoutAbsolutePath) {
  const absl::StatusOr<internal::OtlpGrpcTarget> target =
      internal::parseOtlpGrpcTarget("unix://otel.sock", "grpc");

  EXPECT_FALSE(target.ok());
}

TEST(ParseOtlpGrpcTargetTest, ParsesGrpcEndpoint) {
  const absl::StatusOr<internal::OtlpGrpcTarget> target =
      internal::parseOtlpGrpcTarget("grpc://localhost:4317", "grpc");

  ASSERT_TRUE(target.ok()) << target.status();
  EXPECT_EQ(target->endpoint, "localhost:4317");
  EXPECT_FALSE(target->useTls);
}

TEST(ParseOtlpGrpcTargetTest, ParsesHttpsEndpointForGrpcProtocol) {
  const absl::StatusOr<internal::OtlpGrpcTarget> target =
      internal::parseOtlpGrpcTarget("https://collector.example:4317", "grpc");

  ASSERT_TRUE(target.ok()) << target.status();
  EXPECT_EQ(target->endpoint, "collector.example:4317");
  EXPECT_TRUE(target->useTls);
}

TEST(ParseOtlpGrpcTargetTest, RejectsHttpsEndpointForNonGrpcProtocol) {
  const absl::StatusOr<internal::OtlpGrpcTarget> target =
      internal::parseOtlpGrpcTarget(
          "https://collector.example:4317", "http/protobuf");

  EXPECT_FALSE(target.ok());
}

TEST(ConfigureAbslLoggingTest, OtlpSinkIncludesServiceResourceAttributes) {
  OtlpLogCollector collector;
  ASSERT_TRUE(collector.start().ok());

  AbslLoggingConfig config;
  config.serviceName = "braft-opnet-sidecar.operator-1";
  config.serviceInstanceId = "sidecar-instance-1";
  config.otelEndpoint = collector.endpoint();
  config.otelProtocol = "grpc";
  ASSERT_TRUE(configureAbslLogging(config).ok());

  ABSL_LOG(INFO) << "sidecar service resource attributes test";

  ASSERT_TRUE(
      collector.waitForLogBodyContains(
          "sidecar service resource attributes test", 5000));
  const std::vector<OtlpLogCollector::CapturedLog> capturedLogs =
      collector.drainCapturedLogs();
  ASSERT_FALSE(capturedLogs.empty());
  EXPECT_EQ(
      capturedLogs.back().serviceName, "braft-opnet-sidecar.operator-1");
  EXPECT_EQ(
      capturedLogs.back().serviceInstanceId, "sidecar-instance-1");

  ASSERT_TRUE(configureAbslLogging(AbslLoggingConfig{}).ok());
  ASSERT_TRUE(collector.stop().ok());
}

// Returns the single line of `captured` that contains `needle`, or an empty
// string when no line does. Each log record is one line of JSON, so this pins
// assertions to the record under test rather than to unrelated output.
std::string findLineContaining(
    const std::string& captured,
    const std::string& needle) {
  size_t lineStart = 0;
  while (lineStart <= captured.size()) {
    size_t lineEnd = captured.find('\n', lineStart);
    if (lineEnd == std::string::npos) {
      lineEnd = captured.size();
    }
    const std::string line = captured.substr(lineStart, lineEnd - lineStart);
    if (line.find(needle) != std::string::npos) {
      return line;
    }
    lineStart = lineEnd + 1;
  }
  return "";
}

// Counts non-overlapping occurrences of `needle` in `captured`.
int countOccurrences(const std::string& captured, const std::string& needle) {
  int occurrences = 0;
  size_t position = captured.find(needle);
  while (position != std::string::npos) {
    ++occurrences;
    position = captured.find(needle, position + needle.size());
  }
  return occurrences;
}

// Configures logging with no OTLP endpoint and no log file, which is the shape
// these binaries take once LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT is removed.
AbslLoggingConfig consoleOnlyConfig(absl::LogSeverityAtLeast minLogLevel) {
  AbslLoggingConfig config;
  config.serviceName = "braft-opnet-sidecar";
  config.serviceInstanceId = "braft-opnet-sidecar:node-7";
  config.minLogLevel = minLogLevel;
  return config;
}

TEST(ConfigureAbslLoggingTest, StderrJsonSinkEmitsInfoAndWarningWithoutOtlp) {
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());

  testing::internal::CaptureStderr();
  ABSL_LOG(INFO) << "console sink info marker";
  ABSL_LOG(WARNING) << "console sink warning marker";
  const std::string captured = testing::internal::GetCapturedStderr();

  const std::string infoLine =
      findLineContaining(captured, "console sink info marker");
  ASSERT_FALSE(infoLine.empty()) << "captured stderr: " << captured;
  EXPECT_NE(infoLine.find("\"severity\":\"INFO\""), std::string::npos)
      << infoLine;
  EXPECT_NE(
      infoLine.find("\"service.name\":\"braft-opnet-sidecar\""),
      std::string::npos)
      << infoLine;
  EXPECT_NE(
      infoLine.find("\"service.instance.id\":\"braft-opnet-sidecar:node-7\""),
      std::string::npos)
      << infoLine;
  EXPECT_NE(
      infoLine.find("\"file\":\"lumecode/base/cc/logging/tests/"),
      std::string::npos)
      << infoLine;
  EXPECT_NE(infoLine.find("\"line\":"), std::string::npos) << infoLine;

  const std::string warningLine =
      findLineContaining(captured, "console sink warning marker");
  ASSERT_FALSE(warningLine.empty()) << "captured stderr: " << captured;
  EXPECT_NE(warningLine.find("\"severity\":\"WARNING\""), std::string::npos)
      << warningLine;
}

TEST(ConfigureAbslLoggingTest, StderrJsonSinkDoesNotDoubleEmitErrorRecords) {
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());

  testing::internal::CaptureStderr();
  ABSL_LOG(ERROR) << "console sink single emission marker";
  const std::string captured = testing::internal::GetCapturedStderr();

  // Abseil's built-in stderr sink also passes ERROR records, so without
  // suppressing it this marker would appear twice: once as JSON and once as
  // Abseil's plain-text line.
  EXPECT_EQ(
      countOccurrences(captured, "console sink single emission marker"), 1)
      << "captured stderr: " << captured;
  EXPECT_EQ(countOccurrences(captured, "\"severity\":\"ERROR\""), 1)
      << "captured stderr: " << captured;
}

TEST(ConfigureAbslLoggingTest, StderrJsonSinkUsesCloudLoggingSeverityNames) {
  AbslLoggingConfig config = consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo);
  config.vlogLevel = 1;
  ASSERT_TRUE(configureAbslLogging(config).ok());

  testing::internal::CaptureStderr();
  ABSL_VLOG(1) << "console sink verbose marker";
  const std::string captured = testing::internal::GetCapturedStderr();

  // Abseil has no DEBUG severity; verbose records arrive as kInfo carrying a
  // verbosity level and must be reported to Cloud Logging as DEBUG.
  const std::string verboseLine =
      findLineContaining(captured, "console sink verbose marker");
  ASSERT_FALSE(verboseLine.empty()) << "captured stderr: " << captured;
  EXPECT_NE(verboseLine.find("\"severity\":\"DEBUG\""), std::string::npos)
      << verboseLine;
}

TEST(ConfigureAbslLoggingTest, MinLogLevelFromConfigGovernsStderrJsonSink) {
  ASSERT_TRUE(configureAbslLogging(
                  consoleOnlyConfig(absl::LogSeverityAtLeast::kWarning))
                  .ok());

  testing::internal::CaptureStderr();
  ABSL_LOG(INFO) << "console sink filtered info marker";
  ABSL_LOG(WARNING) << "console sink retained warning marker";
  const std::string captured = testing::internal::GetCapturedStderr();

  EXPECT_TRUE(
      findLineContaining(captured, "console sink filtered info marker").empty())
      << "captured stderr: " << captured;
  EXPECT_FALSE(
      findLineContaining(captured, "console sink retained warning marker")
          .empty())
      << "captured stderr: " << captured;
}

TEST(ConfigureAbslLoggingTest, StderrJsonSinkEscapesMessagesForJsonParsers) {
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());

  testing::internal::CaptureStderr();
  ABSL_LOG(INFO) << "escape marker \"quoted\" back\\slash tab\thigh\xc3\xa9";
  const std::string captured = testing::internal::GetCapturedStderr();

  const std::string escapedLine = findLineContaining(captured, "escape marker");
  ASSERT_FALSE(escapedLine.empty()) << "captured stderr: " << captured;
  EXPECT_NE(escapedLine.find("\\\"quoted\\\""), std::string::npos)
      << escapedLine;
  EXPECT_NE(escapedLine.find("back\\\\slash"), std::string::npos)
      << escapedLine;
  EXPECT_NE(escapedLine.find("tab\\t"), std::string::npos) << escapedLine;
  // Non-ASCII UTF-8 must pass through verbatim; absl::CEscape would have
  // rewritten it as octal escapes that JSON parsers reject.
  EXPECT_NE(escapedLine.find("high\xc3\xa9"), std::string::npos) << escapedLine;
}

// Logs from its own destructor so the process exercises what happens when a
// log statement runs during static destruction. Abseil's sink registry is
// never destroyed and keeps raw pointers, so a sink freed before this runs is a
// use-after-free that turns a clean exit into SIGSEGV.
class LogOnStaticDestruction {
 public:
  LogOnStaticDestruction() = default;

  ~LogOnStaticDestruction() {
    ABSL_LOG(INFO) << "console sink static destruction marker";
  }
};

// Namespace-scope so it is destroyed during exit() rather than when a test
// returns, which is the ordering that reaches a destroyed sink list.
const LogOnStaticDestruction gLogOnStaticDestruction;

TEST(ConfigureAbslLoggingTest, StderrJsonSinkOutlivesStaticDestruction) {
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());

  // exit() runs static destructors, so gLogOnStaticDestruction logs through a
  // sink installed long before. The child must exit 0, not die on SIGSEGV.
  EXPECT_EXIT(std::exit(0), testing::ExitedWithCode(0),
              "console sink static destruction marker");
}

TEST(ConfigureAbslLoggingTest, StderrJsonSinkEmitsFatalRecordsOnceEach) {
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());

  // Abseil dispatches a fatal record twice, once without a stacktrace and once
  // with it. The message must appear on the first dispatch only; repeating it
  // on the second would bill two Cloud Logging records for one CHECK failure.
  EXPECT_DEATH(
      ABSL_LOG(FATAL) << "console sink fatal marker",
      testing::AllOf(
          testing::HasSubstr("\"severity\":\"CRITICAL\""),
          testing::Truly([](const std::string& output) {
            return countOccurrences(output, "console sink fatal marker") == 1;
          })));
}

TEST(ConfigureAbslLoggingTest, StderrJsonSinkReplacesInvalidUtf8) {
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());

  testing::internal::CaptureStderr();
  // Three ways to be invalid, so every rejection path is exercised. First a
  // truncated two-byte lead, a byte that can never appear in UTF-8, and
  // continuation bytes with no lead -- all caught by byte classification.
  // Then an overlong encoding of NUL and a UTF-16 surrogate half: both are
  // structurally well-formed, so only the code point range check rejects them.
  ABSL_LOG(INFO) << "utf8 marker \xC3\xFF\xFE\x80\x80 "
                 << "overlong \xC0\x80 surrogate \xED\xA0\x80 end";
  const std::string captured = testing::internal::GetCapturedStderr();

  const std::string utf8Line = findLineContaining(captured, "utf8 marker");
  ASSERT_FALSE(utf8Line.empty()) << "captured stderr: " << captured;
  // Every invalid byte becomes U+FFFD; none of them survives verbatim.
  // 5 from classification, 2 from the overlong, 3 from the surrogate.
  EXPECT_EQ(countOccurrences(utf8Line, "\xEF\xBF\xBD"), 10) << utf8Line;
  EXPECT_EQ(utf8Line.find('\xFF'), std::string::npos) << utf8Line;
  EXPECT_EQ(utf8Line.find('\xFE'), std::string::npos) << utf8Line;
  EXPECT_NE(utf8Line.find("utf8 marker"), std::string::npos) << utf8Line;
  EXPECT_NE(utf8Line.find("overlong"), std::string::npos) << utf8Line;
  EXPECT_NE(utf8Line.find("surrogate"), std::string::npos) << utf8Line;
  EXPECT_NE(utf8Line.find(" end"), std::string::npos) << utf8Line;
}

TEST(ConfigureAbslLoggingTest, StderrJsonSinkKeepsValidUtf8Verbatim) {
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());

  testing::internal::CaptureStderr();
  // Two-, three-, and four-byte sequences: e-acute, CJK, and an emoji.
  ABSL_LOG(INFO) << "valid utf8 marker \xC3\xA9 \xE6\x97\xA5 \xF0\x9F\x9A\x80";
  const std::string captured = testing::internal::GetCapturedStderr();

  const std::string utf8Line =
      findLineContaining(captured, "valid utf8 marker");
  ASSERT_FALSE(utf8Line.empty()) << "captured stderr: " << captured;
  EXPECT_NE(
      utf8Line.find("valid utf8 marker \xC3\xA9 \xE6\x97\xA5 \xF0\x9F\x9A\x80"),
      std::string::npos)
      << utf8Line;
  EXPECT_EQ(utf8Line.find("\xEF\xBF\xBD"), std::string::npos) << utf8Line;
}

TEST(ConfigureAbslLoggingTest, JsonFileSinkMatchesStderrSinkEncoding) {
  const std::string logsFile =
      absl::StrCat(testing::TempDir(), "/json_file_sink_encoding.log");
  std::remove(logsFile.c_str());

  AbslLoggingConfig config = consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo);
  config.logsFile = logsFile;
  config.vlogLevel = 1;
  ASSERT_TRUE(configureAbslLogging(config).ok());

  ABSL_LOG(INFO) << "file sink marker \xC3\xA9 \xFF";
  ABSL_VLOG(1) << "file sink verbose marker";

  // Drop the file sink so its stream is closed before the file is read.
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());

  std::ifstream stream(logsFile);
  ASSERT_TRUE(stream.is_open()) << logsFile;
  const std::string contents(
      (std::istreambuf_iterator<char>(stream)),
      std::istreambuf_iterator<char>());
  stream.close();
  std::remove(logsFile.c_str());

  // Same escaper as the stderr sink: valid UTF-8 verbatim, invalid replaced,
  // and no octal escapes of the kind absl::CEscape produced.
  const std::string messageLine =
      findLineContaining(contents, "file sink marker");
  ASSERT_FALSE(messageLine.empty()) << "file contents: " << contents;
  EXPECT_NE(messageLine.find("file sink marker \xC3\xA9 \xEF\xBF\xBD"),
            std::string::npos)
      << messageLine;
  EXPECT_EQ(messageLine.find("\\303"), std::string::npos) << messageLine;

  // Same severity vocabulary as the stderr sink: a verbose record is DEBUG,
  // not the plain INFO that Abseil's own severity names would give.
  const std::string verboseLine =
      findLineContaining(contents, "file sink verbose marker");
  ASSERT_FALSE(verboseLine.empty()) << "file contents: " << contents;
  EXPECT_NE(verboseLine.find("\"severity\":\"DEBUG\""), std::string::npos)
      << verboseLine;
}

TEST(ConfigureAbslLoggingTest, VLogProbeStaysSilentWhenNotVerbose) {
  testing::internal::CaptureStderr();
  ASSERT_TRUE(
      configureAbslLogging(consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo))
          .ok());
  const std::string captured = testing::internal::GetCapturedStderr();

  // initLumesof configures logging twice per process, and sidecar_healthcheck
  // runs on every Kubernetes probe tick, so this probe must not bill a Cloud
  // Logging record unless a verbose level was actually asked for.
  EXPECT_TRUE(findLineContaining(captured, "absl logging configured").empty())
      << "captured stderr: " << captured;
  EXPECT_TRUE(findLineContaining(captured, "absl vlog probe").empty())
      << "captured stderr: " << captured;
}

TEST(ConfigureAbslLoggingTest, VLogProbeEmitsWhenVerbose) {
  AbslLoggingConfig config = consoleOnlyConfig(absl::LogSeverityAtLeast::kInfo);
  config.vlogLevel = 1;

  testing::internal::CaptureStderr();
  ASSERT_TRUE(configureAbslLogging(config).ok());
  const std::string captured = testing::internal::GetCapturedStderr();

  EXPECT_FALSE(findLineContaining(captured, "absl logging configured").empty())
      << "captured stderr: " << captured;
  EXPECT_FALSE(findLineContaining(captured, "absl vlog probe").empty())
      << "captured stderr: " << captured;
}

}  // namespace
}  // namespace lumesof::logging
