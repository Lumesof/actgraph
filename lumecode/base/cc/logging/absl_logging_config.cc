#include "lumecode/base/cc/logging/absl_logging_config.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

#include "absl/base/no_destructor.h"
#include "absl/log/absl_log.h"
#include "absl/log/globals.h"
#include "absl/log/initialize.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/strings/ascii.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/strip.h"
#include "absl/strings/string_view.h"
#include "absl/time/time.h"
#include <grpcpp/grpcpp.h>

#include "opentelemetry/proto/collector/logs/v1/logs_service.grpc.pb.h"

namespace lumesof::logging {
namespace {

std::string getenvOrEmpty(const char* key) {
  const char* value = std::getenv(key);
  if (value == nullptr) {
    return "";
  }
  return value;
}

std::string toLower(std::string value) {
  for (char& ch : value) {
    ch = static_cast<char>(
        std::tolower(static_cast<unsigned char>(ch)));
  }
  return value;
}

std::string resolveOtelProtocolFromEnv() {
  std::string protocol = getenvOrEmpty("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL");
  if (protocol.empty()) {
    protocol = getenvOrEmpty("OTEL_EXPORTER_OTLP_PROTOCOL");
  }
  if (protocol.empty()) {
    return "grpc";
  }
  return toLower(protocol);
}

std::string resolveOtelEndpointFromEnv() {
  return getenvOrEmpty("LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT");
}

std::string resolveServiceNameFromEnv(absl::string_view defaultServiceName) {
  std::string serviceName = getenvOrEmpty("LUMESOF_OTEL_SERVICE_NAME");
  if (serviceName.empty()) {
    serviceName = getenvOrEmpty("OTEL_SERVICE_NAME");
  }
  if (serviceName.empty()) {
    return std::string(defaultServiceName);
  }
  return serviceName;
}

std::string resolveServiceInstanceIdFromEnv(
    absl::string_view defaultServiceInstanceId) {
  std::string instanceId = getenvOrEmpty("LUMESOF_OTEL_SERVICE_INSTANCE_ID");
  if (instanceId.empty()) {
    instanceId = getenvOrEmpty("OTEL_SERVICE_INSTANCE_ID");
  }
  if (instanceId.empty()) {
    return std::string(defaultServiceInstanceId);
  }
  return instanceId;
}

void addStringAttribute(
    ::google::protobuf::RepeatedPtrField<
        ::opentelemetry::proto::common::v1::KeyValue>* attributes,
    absl::string_view key,
    absl::string_view value) {
  if (attributes == nullptr || value.empty()) {
    return;
  }
  auto* attribute = attributes->Add();
  attribute->mutable_key()->assign(key.data(), key.size());
  attribute->mutable_value()->set_string_value(
      std::string(value.data(), value.size()));
}

bool splitHttpAuthority(const std::string& endpoint,
                        std::string* authority,
                        bool* useTls) {
  constexpr char kHttpPrefix[] = "http://";
  constexpr char kHttpsPrefix[] = "https://";
  if (endpoint.rfind(kHttpPrefix, 0) == 0) {
    *useTls = false;
    *authority = endpoint.substr(sizeof(kHttpPrefix) - 1);
  } else if (endpoint.rfind(kHttpsPrefix, 0) == 0) {
    *useTls = true;
    *authority = endpoint.substr(sizeof(kHttpsPrefix) - 1);
  } else {
    return false;
  }

  const size_t slashPos = authority->find('/');
  if (slashPos != std::string::npos) {
    *authority = authority->substr(0, slashPos);
  }
  return !authority->empty();
}

absl::StatusOr<internal::OtlpGrpcTarget> parseOtlpGrpcTargetImpl(
    const std::string& endpoint,
    const std::string& protocol) {
  const std::string normalizedProtocol = toLower(protocol);
  if (endpoint.empty()) {
    return absl::InvalidArgumentError("OTLP endpoint must not be empty");
  }

  constexpr char kTcpPrefix[] = "tcp://";
  constexpr char kUnixPrefix[] = "unix://";
  constexpr char kGrpcPrefix[] = "grpc://";
  constexpr char kGrpcsPrefix[] = "grpcs://";

  if (endpoint.rfind(kTcpPrefix, 0) == 0) {
    internal::OtlpGrpcTarget target;
    target.useTls = false;
    target.endpoint = endpoint.substr(sizeof(kTcpPrefix) - 1);
    if (target.endpoint.empty()) {
      return absl::InvalidArgumentError("tcp:// endpoint must include host:port");
    }
    return target;
  }

  if (endpoint.rfind(kUnixPrefix, 0) == 0) {
    const std::string socketPath = endpoint.substr(sizeof(kUnixPrefix) - 1);
    if (socketPath.empty() || socketPath[0] != '/') {
      return absl::InvalidArgumentError(
          "unix:// endpoint must include an absolute socket path");
    }
    internal::OtlpGrpcTarget target;
    target.useTls = false;
    target.endpoint = endpoint;
    return target;
  }

  if (endpoint.rfind(kGrpcPrefix, 0) == 0) {
    internal::OtlpGrpcTarget target;
    target.useTls = false;
    target.endpoint = endpoint.substr(sizeof(kGrpcPrefix) - 1);
    if (target.endpoint.empty()) {
      return absl::InvalidArgumentError(
          "grpc:// endpoint must include host:port");
    }
    return target;
  }

  if (endpoint.rfind(kGrpcsPrefix, 0) == 0) {
    internal::OtlpGrpcTarget target;
    target.useTls = true;
    target.endpoint = endpoint.substr(sizeof(kGrpcsPrefix) - 1);
    if (target.endpoint.empty()) {
      return absl::InvalidArgumentError(
          "grpcs:// endpoint must include host:port");
    }
    return target;
  }

  std::string authority;
  bool tlsFromHttp = false;
  if (splitHttpAuthority(endpoint, &authority, &tlsFromHttp)) {
    if (normalizedProtocol != "grpc") {
      return absl::InvalidArgumentError(
          "http(s) OTLP endpoints require grpc protocol");
    }
    internal::OtlpGrpcTarget target;
    target.endpoint = authority;
    target.useTls = tlsFromHttp;
    return target;
  }

  if (normalizedProtocol != "grpc") {
    return absl::InvalidArgumentError(
        "non-grpc OTLP protocols require explicit endpoint scheme");
  }

  internal::OtlpGrpcTarget target;
  target.endpoint = endpoint;
  target.useTls = false;
  return target;
}

absl::LogSeverityAtLeast mapLogLevel(const std::string& level) {
  std::string upper = toLower(level);
  if (upper == "fatal" || upper == "critical") {
    return absl::LogSeverityAtLeast::kFatal;
  }
  if (upper == "error") {
    return absl::LogSeverityAtLeast::kError;
  }
  if (upper == "warning" || upper == "warn") {
    return absl::LogSeverityAtLeast::kWarning;
  }
  if (upper == "debug") {
    return absl::LogSeverityAtLeast::kInfo;
  }
  return absl::LogSeverityAtLeast::kInfo;
}

::opentelemetry::proto::logs::v1::SeverityNumber mapSeverity(
    absl::LogSeverity severity) {
  switch (severity) {
    case absl::LogSeverity::kInfo:
      return ::opentelemetry::proto::logs::v1::SEVERITY_NUMBER_INFO;
    case absl::LogSeverity::kWarning:
      return ::opentelemetry::proto::logs::v1::SEVERITY_NUMBER_WARN;
    case absl::LogSeverity::kError:
      return ::opentelemetry::proto::logs::v1::SEVERITY_NUMBER_ERROR;
    case absl::LogSeverity::kFatal:
      return ::opentelemetry::proto::logs::v1::SEVERITY_NUMBER_FATAL;
    default:
      return ::opentelemetry::proto::logs::v1::SEVERITY_NUMBER_UNSPECIFIED;
  }
}

const char* mapSeverityText(absl::LogSeverity severity) {
  switch (severity) {
    case absl::LogSeverity::kInfo:
      return "INFO";
    case absl::LogSeverity::kWarning:
      return "WARNING";
    case absl::LogSeverity::kError:
      return "ERROR";
    case absl::LogSeverity::kFatal:
      return "FATAL";
    default:
      return "UNKNOWN";
  }
}

// Maps an Abseil severity onto the severity strings Cloud Logging accepts
// (DEBUG, INFO, WARNING, ERROR, CRITICAL). Abseil has no DEBUG severity of its
// own: verbose records (`ABSL_VLOG` and therefore `LOG_DEBUG(n)`) arrive as
// `kInfo` carrying a verbosity level, so those are reported as DEBUG. Abseil's
// `kFatal` is reported as CRITICAL because Cloud Logging has no FATAL level.
const char* mapCloudLoggingSeverity(const absl::LogEntry& entry) {
  switch (entry.log_severity()) {
    case absl::LogSeverity::kInfo:
      return entry.verbosity() == absl::LogEntry::kNoVerbosityLevel ? "INFO"
                                                                   : "DEBUG";
    case absl::LogSeverity::kWarning:
      return "WARNING";
    case absl::LogSeverity::kError:
      return "ERROR";
    case absl::LogSeverity::kFatal:
      return "CRITICAL";
  }
  return "INFO";
}

// Returns the length in bytes of the well-formed UTF-8 sequence beginning at
// `value[index]`, or 0 when the bytes there do not form one. Overlong
// encodings, UTF-16 surrogate halves, and code points above U+10FFFF are all
// rejected, because a JSON reader that decodes strictly rejects them too.
size_t validUtf8SequenceLength(absl::string_view value, size_t index) {
  const unsigned char lead = static_cast<unsigned char>(value[index]);
  size_t length = 0;
  char32_t codePoint = 0;
  if (lead < 0x80) {
    return 1;
  } else if ((lead & 0xE0) == 0xC0) {
    length = 2;
    codePoint = lead & 0x1F;
  } else if ((lead & 0xF0) == 0xE0) {
    length = 3;
    codePoint = lead & 0x0F;
  } else if ((lead & 0xF8) == 0xF0) {
    length = 4;
    codePoint = lead & 0x07;
  } else {
    return 0;
  }

  if (index + length > value.size()) {
    return 0;
  }
  for (size_t offset = 1; offset < length; ++offset) {
    const unsigned char continuation =
        static_cast<unsigned char>(value[index + offset]);
    if ((continuation & 0xC0) != 0x80) {
      return 0;
    }
    codePoint = (codePoint << 6) | (continuation & 0x3F);
  }

  // Smallest code point each sequence length is allowed to encode; anything
  // lower is an overlong encoding of a shorter sequence.
  static constexpr char32_t kSmallestCodePointForLength[] = {
      0, 0, 0x80, 0x800, 0x10000};
  static constexpr char32_t kFirstSurrogate = 0xD800;
  static constexpr char32_t kLastSurrogate = 0xDFFF;
  static constexpr char32_t kLargestCodePoint = 0x10FFFF;
  if (codePoint < kSmallestCodePointForLength[length] ||
      codePoint > kLargestCodePoint ||
      (codePoint >= kFirstSurrogate && codePoint <= kLastSurrogate)) {
    return 0;
  }
  return length;
}

// Escapes `value` so it can be embedded in a JSON string literal. Bytes that
// JSON requires escaping are rewritten; bytes that form a well-formed UTF-8
// sequence pass through unchanged; any byte that does not is replaced with
// U+FFFD. `absl::CEscape` cannot be used here because it rewrites non-ASCII
// bytes as octal escapes such as "\303", which JSON parsers reject; Cloud
// Logging then silently downgrades the line to an unstructured text entry and
// the severity and service fields are lost.
std::string escapeJsonString(absl::string_view value) {
  static constexpr char kHexDigits[] = "0123456789abcdef";
  // U+FFFD REPLACEMENT CHARACTER, substituted for any byte that is not part of
  // a well-formed UTF-8 sequence. JSON is defined over Unicode text, so passing
  // such a byte through verbatim would leave the line syntactically valid but
  // undecodable, and a strict reader would reject the whole record.
  static constexpr char kReplacementCharacter[] = "\xEF\xBF\xBD";
  std::string escaped;
  escaped.reserve(value.size());
  for (size_t index = 0; index < value.size();) {
    const unsigned char byte = static_cast<unsigned char>(value[index]);
    if (byte < 0x80) {
      switch (byte) {
        case '"':
          escaped.append("\\\"");
          break;
        case '\\':
          escaped.append("\\\\");
          break;
        case '\b':
          escaped.append("\\b");
          break;
        case '\f':
          escaped.append("\\f");
          break;
        case '\n':
          escaped.append("\\n");
          break;
        case '\r':
          escaped.append("\\r");
          break;
        case '\t':
          escaped.append("\\t");
          break;
        default:
          if (byte < 0x20) {
            escaped.append("\\u00");
            escaped.push_back(kHexDigits[byte >> 4]);
            escaped.push_back(kHexDigits[byte & 0x0F]);
          } else {
            escaped.push_back(value[index]);
          }
          break;
      }
      ++index;
      continue;
    }

    const size_t sequenceLength = validUtf8SequenceLength(value, index);
    if (sequenceLength == 0) {
      escaped.append(kReplacementCharacter);
      ++index;
      continue;
    }
    escaped.append(value.data() + index, sequenceLength);
    index += sequenceLength;
  }
  return escaped;
}

// Writes every Abseil log record to the process stderr as one line of JSON, in
// the shape GKE Cloud Logging ingests directly: `severity` and `message` are
// promoted to structured fields, `file`/`line` preserve the `absl.file` and
// `absl.line` attributes the OTLP sink used to carry, and `service.name` and
// `service.instance.id` preserve the OTLP resource attributes. Carrying
// `service.instance.id` on the record matters: for the braft sidecar and
// substrate it is the OpNet node id, which cannot be recovered from GKE pod
// metadata, so nothing else in the pipeline can reconstruct it.
//
// This sink exists because Abseil's built-in stderr sink drops everything below
// `absl::StderrThreshold()`, which Abseil initializes to `kError`. With the
// in-cluster OTel collectors gone, that left INFO and WARNING with no
// destination at all. `configureAbslLogging` therefore installs this sink and
// pushes the built-in stderr sink out of range, so each record is emitted
// exactly once rather than once as JSON and once as Abseil's plain-text line.
//
// Records go to stderr because stdout may be a machine-readable data stream;
// writing log records there would corrupt output consumed by callers. GKE
// Cloud Logging collects stdout and stderr alike and applies the same
// structured-JSON parsing to either, so ingestion is unaffected. This also
// keeps logs on the stream Abseil's suppressed built-in sink already used.
//
// Thread safety: thread-safe. `Send` serializes on an internal mutex so
// concurrent loggers cannot interleave partial lines on the shared stream.
class JsonStderrLogSink final : public absl::LogSink {
 public:
  // Builds a sink that stamps every record with the given service identity.
  // Both values may be empty, in which case the corresponding JSON field is
  // still emitted as an empty string so the record shape stays stable.
  JsonStderrLogSink(std::string serviceName, std::string serviceInstanceId)
      : serviceName_(std::move(serviceName)),
        serviceInstanceId_(std::move(serviceInstanceId)) {}

  // From absl::LogSink interface.
  void Send(const absl::LogEntry& entry) override {
    const std::string timestamp = absl::FormatTime(
        "%Y-%m-%dT%H:%M:%E*S%Ez", entry.timestamp(), absl::UTCTimeZone());

    // Abseil dispatches a fatal record to every sink twice: once with the
    // message and no stacktrace, then again with the stacktrace (see
    // absl/log/log_entry.h). Mirror Abseil's own StderrLogSink and report
    // whichever of the two this dispatch carries, so a CHECK failure yields one
    // record for the message and one for the trace instead of two records that
    // both repeat the message. Emitting on the first dispatch rather than
    // waiting for the second is deliberate: Abseil logs the message first
    // precisely because collecting the stacktrace can hang.
    const absl::string_view message = entry.stacktrace().empty()
                                          ? entry.text_message()
                                          : entry.stacktrace();

    const std::string json = absl::StrCat(
        "{\"timestamp\":\"", timestamp,
        "\",\"severity\":\"", mapCloudLoggingSeverity(entry),
        "\",\"message\":\"", escapeJsonString(message),
        "\",\"file\":\"", escapeJsonString(entry.source_filename()),
        "\",\"line\":", entry.source_line(),
        ",\"service.name\":\"", escapeJsonString(serviceName_),
        "\",\"service.instance.id\":\"", escapeJsonString(serviceInstanceId_),
        "\"}\n");

    std::lock_guard<std::mutex> lock(mutex_);
    std::cerr << json;
    std::cerr.flush();
  }

 private:
  std::string serviceName_;
  std::string serviceInstanceId_;
  std::mutex mutex_;
};

void emitVLogProbe(const int vlogLevel) {
  // Only a verbose configuration asks for this. lumesof::initLumesof configures
  // logging twice, so an ungated probe puts four records that say nothing but
  // "logging configured" into every invocation of every C++ binary --
  // including sidecar_healthcheck, which Kubernetes execs on every liveness and
  // readiness tick. On volume-billed Cloud Logging that is a standing cost for
  // no signal.
  if (vlogLevel <= 0) {
    return;
  }
  ABSL_LOG(INFO) << "absl logging configured vlog_level=" << vlogLevel;
  switch (vlogLevel) {
    case 1:
      ABSL_VLOG(1) << "absl vlog probe emitted at level 1";
      return;
    case 2:
      ABSL_VLOG(2) << "absl vlog probe emitted at level 2";
      return;
    case 3:
      ABSL_VLOG(3) << "absl vlog probe emitted at level 3";
      return;
    case 4:
      ABSL_VLOG(4) << "absl vlog probe emitted at level 4";
      return;
    case 5:
      ABSL_VLOG(5) << "absl vlog probe emitted at level 5";
      return;
    case 6:
      ABSL_VLOG(6) << "absl vlog probe emitted at level 6";
      return;
    case 7:
      ABSL_VLOG(7) << "absl vlog probe emitted at level 7";
      return;
    case 8:
      ABSL_VLOG(8) << "absl vlog probe emitted at level 8";
      return;
    case 9:
      ABSL_VLOG(9) << "absl vlog probe emitted at level 9";
      return;
    case 10:
      ABSL_VLOG(10) << "absl vlog probe emitted at level 10";
      return;
    default:
      ABSL_LOG(INFO) << "absl vlog probe level " << vlogLevel
                     << " is outside explicit probe range [0,10]";
      return;
  }
}

int resolveVLogLevelFromLogLevel(const std::string& level) {
  std::string normalizedLevel = level;
  absl::StripAsciiWhitespace(&normalizedLevel);
  if (normalizedLevel.empty()) {
    return 0;
  }
  absl::AsciiStrToUpper(&normalizedLevel);
  if (normalizedLevel == "DEBUG") {
    return 1;
  }
  return 0;
}

class OtlpAbslLogSink final : public absl::LogSink {
 public:
  OtlpAbslLogSink(
      const internal::OtlpGrpcTarget& target,
      std::string serviceName,
      std::string serviceInstanceId)
      : serviceName_(std::move(serviceName)),
        serviceInstanceId_(std::move(serviceInstanceId)) {
    std::shared_ptr<grpc::ChannelCredentials> credentials =
        target.useTls
            ? grpc::SslCredentials(grpc::SslCredentialsOptions())
            : grpc::InsecureChannelCredentials();
    std::shared_ptr<grpc::Channel> channel = grpc::CreateChannel(
        target.endpoint, std::move(credentials));
    stub_ =
        ::opentelemetry::proto::collector::logs::v1::LogsService::NewStub(
            channel);
  }

  void Send(const absl::LogEntry& entry) override {
    if (stub_ == nullptr) {
      return;
    }

    ::opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest request;
    auto* resourceLogs = request.add_resource_logs();
    auto* resource = resourceLogs->mutable_resource();
    addStringAttribute(
        resource->mutable_attributes(), "service.name", serviceName_);
    addStringAttribute(
        resource->mutable_attributes(),
        "service.instance.id",
        serviceInstanceId_);
    auto* scopeLogs = resourceLogs->add_scope_logs();
    auto* logRecord = scopeLogs->add_log_records();

    const auto unixNanos = absl::ToUnixNanos(entry.timestamp());
    logRecord->set_time_unix_nano(static_cast<std::uint64_t>(unixNanos));
    logRecord->set_severity_number(mapSeverity(entry.log_severity()));
    logRecord->set_severity_text(mapSeverityText(entry.log_severity()));
    logRecord->mutable_body()->set_string_value(
        std::string(entry.text_message()));

    auto* fileAttribute = logRecord->add_attributes();
    fileAttribute->mutable_key()->assign("absl.file");
    fileAttribute->mutable_value()->set_string_value(
        std::string(entry.source_filename()));

    auto* lineAttribute = logRecord->add_attributes();
    lineAttribute->mutable_key()->assign("absl.line");
    lineAttribute->mutable_value()->set_int_value(entry.source_line());

    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() +
                         std::chrono::milliseconds(200));
    ::opentelemetry::proto::collector::logs::v1::ExportLogsServiceResponse response;

    std::lock_guard<std::mutex> lock(mutex_);
    static_cast<void>(stub_->Export(&context, request, &response));
  }

 private:
  std::string serviceName_;
  std::string serviceInstanceId_;
  std::mutex mutex_;
  std::unique_ptr<
      ::opentelemetry::proto::collector::logs::v1::LogsService::Stub>
      stub_;
};

class JsonFileLogSink final : public absl::LogSink {
 public:
  explicit JsonFileLogSink(std::string path)
      : path_(std::move(path)),
        stream_(path_, std::ios::app | std::ios::out) {}

  void Send(const absl::LogEntry& entry) override {
    if (!stream_.is_open()) {
      return;
    }

    const std::string timestamp = absl::FormatTime(
        "%Y-%m-%dT%H:%M:%E*S%Ez", entry.timestamp(), absl::UTCTimeZone());
    // Shares JsonStderrLogSink's escaper and severity vocabulary.
    // absl::CEscape, used here before, rewrites non-ASCII bytes as octal
    // escapes that JSON parsers reject, and mapSeverityText emits Abseil's
    // own severity names rather than the ones Cloud Logging accepts. Fatal
    // records still differ between the two sinks: Abseil dispatches them twice
    // and this sink reports the message both times, where JsonStderrLogSink
    // reports the message then the stacktrace. LUMESOF_LOGS_FILE has no
    // consumer today, so that is left alone rather than fixed here.
    const std::string message = escapeJsonString(entry.text_message());
    const std::string file = escapeJsonString(entry.source_filename());

    const std::string json = absl::StrCat(
        "{\"timestamp\":\"", timestamp,
        "\",\"severity\":\"", mapCloudLoggingSeverity(entry),
        "\",\"message\":\"", message,
        "\",\"file\":\"", file,
        "\",\"line\":", entry.source_line(),
        "}\n");

    std::lock_guard<std::mutex> lock(mutex_);
    stream_ << json;
    stream_.flush();
  }

 private:
  std::string path_;
  std::ofstream stream_;
  std::mutex mutex_;
};

std::once_flag gInitOnce;

// Abseil's global log sink registry is a never-destroyed static that keeps raw
// pointers to whatever was registered. Both the sink list and the mutex
// guarding it are therefore never-destroyed too: if these were ordinary
// namespace-scope objects, static destruction would free the sinks while the
// registry still pointed at them, and any log statement running later (from
// another translation unit's static destructor, for instance) would dereference
// freed memory and crash a process that was otherwise exiting cleanly. Matching
// the registry's own lifetime is what makes teardown safe; leaking the sinks at
// exit is deliberate.
absl::NoDestructor<std::mutex> gSinkMutex;
absl::NoDestructor<std::vector<std::unique_ptr<absl::LogSink>>> gSinks;

void installLogSinkUnlocked(std::unique_ptr<absl::LogSink> sink) {
  absl::LogSink* rawSink = sink.get();
  gSinks->emplace_back(std::move(sink));
  absl::AddLogSink(rawSink);
}

void replaceLogSinks(std::vector<std::unique_ptr<absl::LogSink>> sinks) {
  std::lock_guard<std::mutex> lock(*gSinkMutex);
  for (const std::unique_ptr<absl::LogSink>& sink : *gSinks) {
    absl::RemoveLogSink(sink.get());
  }
  gSinks->clear();
  gSinks->reserve(sinks.size());
  for (std::unique_ptr<absl::LogSink>& sink : sinks) {
    installLogSinkUnlocked(std::move(sink));
  }
}

}  // namespace

absl::StatusOr<internal::OtlpGrpcTarget> internal::parseOtlpGrpcTarget(
    const std::string& endpoint,
    const std::string& protocol) {
  return parseOtlpGrpcTargetImpl(endpoint, protocol);
}

AbslLoggingConfig abslLoggingConfigFromEnv(
    const absl::string_view defaultServiceName,
    const absl::string_view defaultServiceInstanceId) {
  AbslLoggingConfig config;
  config.serviceName = resolveServiceNameFromEnv(defaultServiceName);
  config.serviceInstanceId =
      resolveServiceInstanceIdFromEnv(defaultServiceInstanceId);
  config.logsFile = getenvOrEmpty("LUMESOF_LOGS_FILE");
  config.otelEndpoint = resolveOtelEndpointFromEnv();
  config.otelProtocol = resolveOtelProtocolFromEnv();

  const std::string level = getenvOrEmpty("LUMESOF_LOG_LEVEL");
  config.minLogLevel = mapLogLevel(level);
  config.vlogLevel = resolveVLogLevelFromLogLevel(level);
  return config;
}

absl::Status configureAbslLogging(const AbslLoggingConfig& config) {
  std::call_once(gInitOnce, []() { absl::InitializeLog(); });

  // `SetMinLogLevel` is the single effective threshold for every sink below: a
  // record under it never reaches any sink, so LUMESOF_LOG_LEVEL alone governs
  // what is emitted. Abseil's built-in stderr sink applies a *second*,
  // independent threshold that it initializes to `kError` and that nothing in
  // this repository sets, so it would both re-drop INFO and WARNING and
  // duplicate ERROR and FATAL as plain text next to the JSON below. Push it out
  // of range so JsonStderrLogSink is the only stderr writer and each record is
  // emitted exactly once. Records logged before this call still reach stderr at
  // Abseil's default threshold; only the configured steady state changes.
  absl::SetMinLogLevel(config.minLogLevel);
  absl::SetStderrThreshold(absl::LogSeverityAtLeast::kInfinity);
  static_cast<void>(absl::SetGlobalVLogLevel(std::max(config.vlogLevel, 0)));

  std::vector<std::unique_ptr<absl::LogSink>> sinks;
  sinks.emplace_back(std::make_unique<JsonStderrLogSink>(
      config.serviceName, config.serviceInstanceId));

  if (!config.logsFile.empty()) {
    std::ofstream fileProbe(config.logsFile, std::ios::app | std::ios::out);
    if (!fileProbe.is_open()) {
      ABSL_LOG(WARNING) << "failed to open LUMESOF_LOGS_FILE for append path="
                        << config.logsFile;
    } else {
      fileProbe.close();
      sinks.emplace_back(std::make_unique<JsonFileLogSink>(config.logsFile));
    }
  }

  if (!config.otelEndpoint.empty()) {
    const absl::StatusOr<internal::OtlpGrpcTarget> target =
        internal::parseOtlpGrpcTarget(config.otelEndpoint, config.otelProtocol);
    if (target.ok()) {
      sinks.emplace_back(std::make_unique<OtlpAbslLogSink>(
          *target,
          config.serviceName,
          config.serviceInstanceId));
    } else {
      ABSL_LOG(WARNING) << "failed to configure OTLP log sink endpoint="
                        << config.otelEndpoint
                        << " protocol=" << config.otelProtocol
                        << " status=" << target.status();
    }
  }
  replaceLogSinks(std::move(sinks));

  emitVLogProbe(std::max(config.vlogLevel, 0));

  return absl::OkStatus();
}

absl::Status configureAbslLoggingFromEnv(
    const absl::string_view defaultServiceName,
    const absl::string_view defaultServiceInstanceId) {
  AbslLoggingConfig config =
      abslLoggingConfigFromEnv(defaultServiceName, defaultServiceInstanceId);
  return configureAbslLogging(config);
}

}  // namespace lumesof::logging
