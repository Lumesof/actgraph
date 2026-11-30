"""Shared logging helpers for OTEL log export configuration."""

from __future__ import annotations

import argparse
from collections.abc import Mapping
from contextlib import contextmanager
import contextvars
from datetime import datetime, timezone
from enum import Enum
import json
import logging
import os
import sys
import threading
import traceback
from dataclasses import dataclass, field
from typing import Any
import uuid

from lumecode.base.python.net.target_parser import NetTarget

LOG = logging.getLogger(__name__)
OTEL_EXPORTER_OTLP_ENDPOINT_ENV = "OTEL_EXPORTER_OTLP_ENDPOINT"
OTEL_SERVICE_NAME_ENV = "OTEL_SERVICE_NAME"
OTEL_SERVICE_INSTANCE_ID_ENV = "OTEL_SERVICE_INSTANCE_ID"
LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT_ENV = "LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT"
LUMESOF_OTEL_SERVICE_NAME_ENV = "LUMESOF_OTEL_SERVICE_NAME"
LUMESOF_OTEL_SERVICE_INSTANCE_ID_ENV = "LUMESOF_OTEL_SERVICE_INSTANCE_ID"
LUMESOF_LOGS_FILE_ENV = "LUMESOF_LOGS_FILE"
DEFAULT_LUMESOF_LOGS_DIR = "/lumesof/pkg_data/logs"
LOG_LEVEL_ENV = "LUMESOF_LOG_LEVEL"
SIDECAR_LOG_LEVEL_ENV = "LUMESOF_LOG_LEVEL"

# Shared stderr format for services configured via configureServiceLogging.
SERVICE_LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"
EVENT = "event"
EVENT_OUTCOME = "event.outcome"
EXCEPTION = "exception"
RPC_METHOD = "rpc.method"
SERVICE_INSTANCE_ID = "service.instance.id"
SERVICE_NAME = "service.name"
TRACE_ID = "trace_id"
LUMESOF_APP_ID = "lumesof.app_id"
LUMESOF_BACKEND = "lumesof.backend"
LUMESOF_CLUSTER_ID = "lumesof.cluster_id"
LUMESOF_CONTROLLER_ID = "lumesof.controller_id"
LUMESOF_EXECUTOR_ID = "lumesof.executor_id"
LUMESOF_EXECUTOR_NAME = "lumesof.executor_name"
LUMESOF_EXECUTOR_TYPE = "lumesof.executor_type"
LUMESOF_JOB_ID = "lumesof.job_id"
LUMESOF_JOB_STATUS = "lumesof.job_status"
LUMESOF_LINK_REF = "lumesof.link_ref"
LUMESOF_MESSAGE_ID = "lumesof.message_id"
LUMESOF_NODE_ID = "lumesof.node_id"
LUMESOF_OPERATOR_ID = "lumesof.operator_id"
LUMESOF_OPERATOR_NAME = "lumesof.operator_name"
LUMESOF_OWNER = "lumesof.owner"
LUMESOF_PAYLOAD_TYPE = "lumesof.payload_type"
LUMESOF_PORT = "lumesof.port"
LUMESOF_STAGE = "lumesof.stage"
LUMESOF_STREAM_KIND = "lumesof.stream_kind"
LUMESOF_SUBSTRATE = "lumesof.substrate"
LUMESOF_USECASE = "lumesof.usecase"

_LOG_LEVEL_BY_NAME = {
    "CRITICAL": logging.CRITICAL,
    "FATAL": logging.CRITICAL,
    "ERROR": logging.ERROR,
    "WARNING": logging.WARNING,
    "WARN": logging.WARNING,
    "INFO": logging.INFO,
    "DEBUG": logging.DEBUG,
}
_STRUCTURED_CONTEXT: contextvars.ContextVar[dict[str, Any]] = contextvars.ContextVar(
    "lumesof_logging_structured_context",
    default={},
)
_RECORD_FACTORY_LOCK = threading.Lock()
_RECORD_FACTORY_DELEGATE = logging.getLogRecordFactory()
_RESERVED_LOG_RECORD_KEYS = (
    set(logging.LogRecord(None, 0, "", 0, "", (), None).__dict__.keys())
    | {"message", "asctime"}
)
_JSON_LOG_COMMON_FIELDS = ("timestamp", "severity", "logger", "message")
# Handler name for the stdout JSON destination; doubles as its dedupe key.
_STDOUT_JSON_HANDLER_NAME = "lumesof.stdout.json"


def _structuredRecordFactory(*args: Any, **kwargs: Any) -> logging.LogRecord:
    record = _RECORD_FACTORY_DELEGATE(*args, **kwargs)
    for key, value in _STRUCTURED_CONTEXT.get().items():
        record.__dict__.setdefault(key, value)
    return record


def _ensureStructuredRecordFactoryInstalled() -> None:
    global _RECORD_FACTORY_DELEGATE

    with _RECORD_FACTORY_LOCK:
        currentFactory = logging.getLogRecordFactory()
        if currentFactory is _structuredRecordFactory:
            return
        _RECORD_FACTORY_DELEGATE = currentFactory
        logging.setLogRecordFactory(_structuredRecordFactory)


def _normalizeDatetime(value: datetime) -> str:
    if value.tzinfo is None:
        utcValue = value.replace(tzinfo=timezone.utc)
    else:
        utcValue = value.astimezone(timezone.utc)
    return utcValue.isoformat().replace("+00:00", "Z")


def _normalizeLogValue(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, datetime):
        return _normalizeDatetime(value)
    if isinstance(value, Enum):
        return value.name
    if isinstance(value, (list, tuple)):
        return [_normalizeLogValue(item) for item in value]
    raise TypeError(f"Unsupported structured log value type: {type(value).__name__}")


def _normalizeStructuredAttrs(attrs: Mapping[str, Any] | None) -> dict[str, Any]:
    normalized: dict[str, Any] = {}
    if attrs is None:
        return normalized
    for key, value in attrs.items():
        if not isinstance(key, str):
            raise TypeError(f"Structured log key must be str, got {type(key).__name__}")
        normalizedKey = key.strip()
        if not normalizedKey:
            raise ValueError("Structured log key must be a non-empty string.")
        if normalizedKey in _RESERVED_LOG_RECORD_KEYS:
            raise KeyError(f"Structured log key is reserved: {normalizedKey}")
        normalized[normalizedKey] = _normalizeLogValue(value)
    return normalized


def _mergeStructuredAttrs(
    *,
    boundAttrs: Mapping[str, Any] | None = None,
    attrs: Mapping[str, Any] | None = None,
    event: str | None = None,
) -> dict[str, Any]:
    merged = _normalizeStructuredAttrs(boundAttrs)
    merged.update(_normalizeStructuredAttrs(attrs))
    if event is not None:
        merged[EVENT] = _normalizeLogValue(event)
    return merged


def _normalizeJsonValue(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): _normalizeJsonValue(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_normalizeJsonValue(item) for item in value]
    try:
        return _normalizeLogValue(value)
    except TypeError:
        return str(value)


def _extractStructuredRecordAttrs(record: logging.LogRecord) -> dict[str, Any]:
    structuredAttrs: dict[str, Any] = {}
    for key, value in record.__dict__.items():
        if key in _RESERVED_LOG_RECORD_KEYS or key.startswith("_"):
            continue
        structuredAttrs[key] = _normalizeJsonValue(value)
    return structuredAttrs


def _buildStructuredException(record: logging.LogRecord) -> dict[str, Any] | None:
    if record.exc_info:
        exceptionType, exceptionValue, exceptionTraceback = record.exc_info
        exceptionName = (
            exceptionType.__name__ if isinstance(exceptionType, type) else type(exceptionValue).__name__
        )
        return {
            "type": exceptionName,
            "message": str(exceptionValue),
            "stacktrace": "".join(
                traceback.format_exception(exceptionType, exceptionValue, exceptionTraceback)
            ).rstrip(),
        }
    if record.exc_text:
        return {
            "type": "",
            "message": "",
            "stacktrace": str(record.exc_text).rstrip(),
        }
    return None


class JsonLogFormatter(logging.Formatter):
    """One-line JSON formatter with stable common fields and top-level structured attrs.

    Top-level fields:
    - timestamp
    - severity
    - logger
    - message
    - exception (when present)
    - any additional non-reserved LogRecord attributes
    - each of ``serviceAttrs``, for keys the record does not already carry

    ``serviceAttrs`` is applied here rather than by a handler filter because
    a filter would have to write onto the LogRecord, and the record is shared
    with every other handler on the logger -- the on-disk shape of the local
    file destination would then depend on handler install order. Formatting
    also runs past ``Logger.makeRecord``, which raises ``KeyError`` when
    ``extra`` names a key the record already carries.
    """

    def __init__(
        self,
        *args: Any,
        serviceAttrs: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._serviceAttrs = dict(serviceAttrs or {})

    def getServiceAttrs(self) -> dict[str, Any]:
        return dict(self._serviceAttrs)

    def format(self, record: logging.LogRecord) -> str:
        logEntry: dict[str, Any] = {
            "timestamp": _normalizeDatetime(datetime.fromtimestamp(record.created, tz=timezone.utc)),
            "severity": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        exception = _buildStructuredException(record)
        if exception is not None:
            logEntry["exception"] = exception
        logEntry.update(_extractStructuredRecordAttrs(record))
        for key, value in self._serviceAttrs.items():
            # setdefault: a caller who bound the key themselves outranks the
            # process-wide default.
            logEntry.setdefault(key, value)
        return json.dumps(logEntry, separators=(",", ":"), ensure_ascii=True)


def _buildServiceAttrs(
    *,
    serviceName: str | None = "",
    serviceInstanceId: str | None = "",
    owner: str | None = "",
) -> dict[str, Any]:
    """Normalize the service identity attributes, dropping the unset ones.

    An unset attribute is omitted rather than emitted empty, because a blank
    ``service.name`` on every line reads downstream as a service genuinely
    named "".
    """
    attrs: dict[str, Any] = {}
    if (serviceName or "").strip():
        attrs[SERVICE_NAME] = serviceName.strip()
    if (serviceInstanceId or "").strip():
        attrs[SERVICE_INSTANCE_ID] = serviceInstanceId.strip()
    if (owner or "").strip():
        attrs[LUMESOF_OWNER] = owner.strip()
    return _normalizeStructuredAttrs(attrs)


@dataclass(slots=True)
class StructuredLogger:
    _logger: logging.Logger
    _boundAttrs: dict[str, Any] = field(default_factory=dict)

    def bind(self, **attrs: Any) -> StructuredLogger:
        mergedAttrs = _mergeStructuredAttrs(boundAttrs=self._boundAttrs, attrs=attrs)
        return StructuredLogger(self._logger, mergedAttrs)

    def debug(
        self,
        message: str,
        *args: Any,
        event: str | None = None,
        attrs: Mapping[str, Any] | None = None,
        exc_info: Any = False,
    ) -> None:
        self._log(logging.DEBUG, message, *args, event=event, attrs=attrs, exc_info=exc_info)

    def info(
        self,
        message: str,
        *args: Any,
        event: str | None = None,
        attrs: Mapping[str, Any] | None = None,
        exc_info: Any = False,
    ) -> None:
        self._log(logging.INFO, message, *args, event=event, attrs=attrs, exc_info=exc_info)

    def warning(
        self,
        message: str,
        *args: Any,
        event: str | None = None,
        attrs: Mapping[str, Any] | None = None,
        exc_info: Any = False,
    ) -> None:
        self._log(logging.WARNING, message, *args, event=event, attrs=attrs, exc_info=exc_info)

    def error(
        self,
        message: str,
        *args: Any,
        event: str | None = None,
        attrs: Mapping[str, Any] | None = None,
        exc_info: Any = False,
    ) -> None:
        self._log(logging.ERROR, message, *args, event=event, attrs=attrs, exc_info=exc_info)

    def exception(
        self,
        message: str,
        *args: Any,
        event: str | None = None,
        attrs: Mapping[str, Any] | None = None,
    ) -> None:
        self._log(logging.ERROR, message, *args, event=event, attrs=attrs, exc_info=True)

    def _log(
        self,
        level: int,
        message: str,
        *args: Any,
        event: str | None,
        attrs: Mapping[str, Any] | None,
        exc_info: Any,
    ) -> None:
        mergedAttrs = _mergeStructuredAttrs(boundAttrs=self._boundAttrs, attrs=attrs, event=event)
        contextToken = None
        currentContext = _STRUCTURED_CONTEXT.get()
        if currentContext:
            overlappingKeys = currentContext.keys() & mergedAttrs.keys()
            if overlappingKeys:
                filteredContext = {
                    key: value for key, value in currentContext.items() if key not in overlappingKeys
                }
                contextToken = _STRUCTURED_CONTEXT.set(filteredContext)
        try:
            self._logger.log(level, message, *args, extra=mergedAttrs, exc_info=exc_info)
        finally:
            if contextToken is not None:
                _STRUCTURED_CONTEXT.reset(contextToken)


def getLogger(name: str | None = None) -> StructuredLogger:
    _ensureStructuredRecordFactoryInstalled()
    return StructuredLogger(logging.getLogger(name))


@contextmanager
def loggingContext(**attrs: Any):
    _ensureStructuredRecordFactoryInstalled()
    mergedContext = _mergeStructuredAttrs(boundAttrs=_STRUCTURED_CONTEXT.get(), attrs=attrs)
    token = _STRUCTURED_CONTEXT.set(mergedContext)
    try:
        yield
    finally:
        _STRUCTURED_CONTEXT.reset(token)


def resolveLogLevelFromEnv(
    *,
    envVarName: str = LOG_LEVEL_ENV,
    defaultLevel: int = logging.WARNING,
) -> int:
    """Resolve a log level from the environment.

    ``defaultLevel`` applies both when the variable is unset and when it holds
    a value that names no known level, so a typo degrades to the caller's
    intent rather than to silence.
    """
    configuredLevel = os.environ.get(envVarName, "").strip().upper()
    if not configuredLevel:
        return defaultLevel
    return _LOG_LEVEL_BY_NAME.get(configuredLevel, defaultLevel)


def configureServiceLogging(
    *,
    defaultLevel: int = logging.INFO,
    logFormat: str = SERVICE_LOG_FORMAT,
    envVarName: str = LOG_LEVEL_ENV,
    jsonToStdout: bool = False,
    serviceName: str | None = "",
    serviceInstanceId: str | None = "",
    owner: str | None = "",
    destinations: LoggingDestinationsRuntime | None = None,
) -> int:
    """Configure root logging for a long-running service. Returns the level.

    Services call this as the first statement in ``main()``, in place of a
    hand-rolled ``logging.basicConfig``. The level comes from the environment
    rather than a command-line flag on purpose: argparse cannot run before the
    module-level loggers and imports that have already emitted records by the
    time ``main()`` is entered, so a flag would configure only the tail of a
    service's own startup.

    The default is INFO rather than the WARNING that bare
    ``resolveLogLevelFromEnv`` returns, because a service with no logging
    configuration should be observable; WARNING remains the right floor for
    sidecars, which share the variable but pass their own default.

    ``jsonToStdout`` installs one-line JSON on stdout instead of plain text
    on stderr, so a container log agent gets ``severity`` and ``message`` as
    fields rather than as a formatted prefix and every attribute bound
    through ``StructuredLogger`` or ``loggingContext`` survives as its own
    key. It is opt-in so everything outside the cluster -- tools, sidecars,
    local runs -- keeps the human-readable stderr output it has today. This
    replaces only the handler this function would itself have installed: a
    handler a library import already attached to the root logger stays, and
    is named in a warning, because records reaching it are then emitted
    twice in two different shapes.

    ``serviceName``/``serviceInstanceId``/``owner`` are stamped on every JSON
    record and ignored in plain-text mode, whose format string has nowhere to
    put them. Pass ``destinations`` to hand the stdout handler to a runtime
    that flushes and shuts down this process's other log destinations; that
    runtime also decides which logger is configured, the process root by
    default. Handing the same runtime back later is how a service binds its
    identity once the instance id is known.
    """
    resolvedLevel = resolveLogLevelFromEnv(envVarName=envVarName, defaultLevel=defaultLevel)
    destinationsRuntime = (
        destinations if destinations is not None else LoggingDestinationsRuntime()
    )
    rootLogger = destinationsRuntime.rootLogger
    foreignHandlers = _describeForeignRootHandlers(rootLogger) if jsonToStdout else []
    stdoutHandler = None
    if jsonToStdout:
        stdoutHandler = _addStdoutJsonDestination(
            runtime=destinationsRuntime,
            serviceName=serviceName,
            serviceInstanceId=serviceInstanceId,
            owner=owner,
        )
    if stdoutHandler is None:
        # Plain text on stderr is both the default destination and the
        # fallback for a JSON install that failed. _addStdoutJsonDestination
        # swallows its exception so a broken destination cannot take the
        # service down, and losing every log line is worse than the crash
        # that buys.
        logging.basicConfig(level=resolvedLevel, format=logFormat)
    # basicConfig sets the level only when it actually installs a handler,
    # and it is skipped entirely once the JSON destination is up. Set the
    # level unconditionally so the environment wins down every path.
    rootLogger.setLevel(resolvedLevel)
    if foreignHandlers:
        # Warned after setLevel so the level the operator asked for is the one
        # that decides whether they get to see this.
        LOG.warning(
            "Structured stdout logging installed alongside pre-existing root log handlers=%s; "
            "records reaching them are emitted more than once.",
            ", ".join(foreignHandlers),
        )
    return resolvedLevel


def resolveSidecarLogLevelFromEnv() -> int:
    return resolveLogLevelFromEnv(envVarName=SIDECAR_LOG_LEVEL_ENV)


def _runWithTimeout(
    *,
    fn: Any,
    timeoutSeconds: float,
    timeoutMessage: str,
    failureMessage: str,
) -> None:
    if not callable(fn):
        return
    failure: list[BaseException] = []

    def _runFn() -> None:
        try:
            fn()
        except BaseException as exc:  # pragma: no cover
            failure.append(exc)

    workerThread = threading.Thread(target=_runFn, daemon=True)
    workerThread.start()
    workerThread.join(max(timeoutSeconds, 0.0))
    if workerThread.is_alive():
        LOG.warning(timeoutMessage)
    if failure:
        raise RuntimeError(failureMessage) from failure[0]


@contextmanager
def _suppressException(message: str):
    try:
        yield
    except Exception:  # pragma: no cover
        LOG.exception(message)


@dataclass(slots=True)
class OtelLogRuntime:
    loggerProvider: Any
    handler: Any
    rootLogger: logging.Logger

    def flush(self, *, timeoutSeconds: float = 1.0) -> None:
        _runWithTimeout(
            fn=getattr(self.loggerProvider, "force_flush", None),
            timeoutSeconds=timeoutSeconds,
            timeoutMessage="Timed out while force flushing OTel logger provider.",
            failureMessage="OTel logger provider force_flush failed.",
        )

    def shutdown(self, *, timeoutSeconds: float = 1.0) -> None:
        self.rootLogger.removeHandler(self.handler)
        _runWithTimeout(
            fn=getattr(self.loggerProvider, "shutdown", None),
            timeoutSeconds=timeoutSeconds,
            timeoutMessage="Timed out while shutting down OTel logger provider.",
            failureMessage="OTel logger provider shutdown failed.",
        )


@dataclass(slots=True)
class LoggingDestinationsRuntime:
    rootLogger: logging.Logger = field(default_factory=logging.getLogger)
    otelRuntimes: list[OtelLogRuntime] = field(default_factory=list)
    localFileHandlers: list[logging.Handler] = field(default_factory=list)
    streamHandlers: list[logging.Handler] = field(default_factory=list)
    _otelEndpoints: set[str] = field(default_factory=set)
    _localLogPaths: set[str] = field(default_factory=set)

    def flush(self, *, timeoutSeconds: float = 1.0) -> None:
        for handler in list(self.localFileHandlers):
            try:
                handler.flush()
            except Exception:  # pragma: no cover
                LOG.exception(f"Failed to flush local file handler {type(handler).__name__}")
        for handler in list(self.streamHandlers):
            try:
                handler.flush()
            except Exception:  # pragma: no cover
                LOG.exception(f"Failed to flush stream handler {type(handler).__name__}")
        for runtime in list(self.otelRuntimes):
            runtime.flush(timeoutSeconds=timeoutSeconds)

    def shutdown(self, *, timeoutSeconds: float = 1.0) -> None:
        for handler in list(self.localFileHandlers):
            with _suppressException(
                f"Failed while removing local file handler {type(handler).__name__}"
            ):
                self.rootLogger.removeHandler(handler)
            with _suppressException(
                f"Failed while closing local file handler {type(handler).__name__}"
            ):
                handler.close()
        self.localFileHandlers.clear()
        self._localLogPaths.clear()
        for handler in list(self.streamHandlers):
            # close() does not close the underlying stream, so the process
            # keeps the stdout it still owns.
            with _suppressException(f"Failed while flushing stream handler {type(handler).__name__}"):
                handler.flush()
            with _suppressException(f"Failed while removing stream handler {type(handler).__name__}"):
                self.rootLogger.removeHandler(handler)
            with _suppressException(f"Failed while closing stream handler {type(handler).__name__}"):
                handler.close()
        self.streamHandlers.clear()
        for runtime in list(self.otelRuntimes):
            runtime.shutdown(timeoutSeconds=timeoutSeconds)
        self.otelRuntimes.clear()
        self._otelEndpoints.clear()


def addOtelLogFlags(
    parser: argparse.ArgumentParser,
    *,
    defaultServiceName: str = "lumesof-service",
    includeServiceNameFlag: bool = True,
) -> None:
    parser.add_argument(
        "--otel-logs-endpoint",
        default="",
        help=(
            "Optional OTLP gRPC endpoint target in parseTarget format. "
            "Examples: tcp://127.0.0.1:4317 or unix:///tmp/otel-logs.sock."
        ),
    )
    if includeServiceNameFlag:
        parser.add_argument(
            "--otel-logs-service-name",
            default=defaultServiceName,
            help="OTel service.name resource attribute for exported logs.",
        )
    parser.add_argument(
        "--otel-logs-max-queue-size",
        type=int,
        default=2048,
        help="Maximum queued log records before OTel exporter drops new records.",
    )
    parser.add_argument(
        "--otel-logs-max-export-batch-size",
        type=int,
        default=512,
        help="Maximum OTel log records per export batch.",
    )
    parser.add_argument(
        "--otel-logs-schedule-delay-ms",
        type=int,
        default=500,
        help="OTel batch processor schedule delay in milliseconds.",
    )
    parser.add_argument(
        "--otel-logs-export-timeout-ms",
        type=int,
        default=30000,
        help="OTel batch processor export timeout in milliseconds.",
    )


def _buildOtelGrpcEndpoint(target: str) -> str:
    normalizedTarget = target.strip()
    if not normalizedTarget.startswith(("tcp://", "unix:///")):
        normalizedTarget = f"tcp://{normalizedTarget}"
    _parsed = NetTarget.parseTarget(normalizedTarget)
    if _parsed.getPath() is not None:
        normalizedPath = _parsed.getPath()
        if not normalizedPath.startswith("/"):
            normalizedPath = f"/{normalizedPath}"
        return f"unix://{normalizedPath}"
    return f"http://{_parsed.getHost()}:{_parsed.getPort()}"


def _normalizeOtelGrpcEndpoint(target: str) -> str:
    normalizedTarget = target.strip()
    if not normalizedTarget:
        return ""
    if normalizedTarget.startswith(("http://", "https://", "unix://")):
        return normalizedTarget
    return _buildOtelGrpcEndpoint(normalizedTarget)


def _loadOtelDeps() -> tuple[Any, Any, Any, Any, Any]:
    try:
        from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
        from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
        from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
        from opentelemetry.sdk.resources import Resource
    except ImportError as exc:
        raise RuntimeError(
            "OTel log export requested but opentelemetry dependencies are unavailable."
        ) from exc
    return OTLPLogExporter, LoggerProvider, LoggingHandler, BatchLogRecordProcessor, Resource


def configureOtelLogExport(
    *,
    endpointTarget: str,
    serviceName: str,
    serviceInstanceId: str,
    maxQueueSize: int,
    maxExportBatchSize: int,
    scheduleDelayMs: int,
    exportTimeoutMs: int,
) -> OtelLogRuntime | None:
    normalizedTarget = endpointTarget.strip()
    if not normalizedTarget:
        return None
    if maxQueueSize <= 0:
        raise RuntimeError("--otel-logs-max-queue-size must be > 0")
    if maxExportBatchSize <= 0:
        raise RuntimeError("--otel-logs-max-export-batch-size must be > 0")
    if maxExportBatchSize > maxQueueSize:
        raise RuntimeError("--otel-logs-max-export-batch-size must be <= queue size")
    if scheduleDelayMs <= 0:
        raise RuntimeError("--otel-logs-schedule-delay-ms must be > 0")
    if exportTimeoutMs <= 0:
        raise RuntimeError("--otel-logs-export-timeout-ms must be > 0")

    OTLPLogExporter, LoggerProvider, LoggingHandler, BatchLogRecordProcessor, Resource = _loadOtelDeps()
    endpoint = _normalizeOtelGrpcEndpoint(normalizedTarget)
    resource = Resource.create(
        {
            "service.name": serviceName,
            "service.instance.id": serviceInstanceId,
        }
    )
    loggerProvider = LoggerProvider(resource=resource)
    exporter = OTLPLogExporter(
        endpoint=endpoint,
        insecure=True,
    )
    processor = BatchLogRecordProcessor(
        exporter,
        max_queue_size=maxQueueSize,
        max_export_batch_size=maxExportBatchSize,
        schedule_delay_millis=scheduleDelayMs,
        export_timeout_millis=exportTimeoutMs,
    )
    loggerProvider.add_log_record_processor(processor)
    handler = LoggingHandler(level=logging.NOTSET, logger_provider=loggerProvider)
    rootLogger = logging.getLogger()
    rootLogger.addHandler(handler)
    LOG.debug(f"Configured OTel log export endpoint={endpoint}")
    return OtelLogRuntime(
        loggerProvider=loggerProvider,
        handler=handler,
        rootLogger=rootLogger,
    )


def configureOtelLogExportFromArgs(
    *,
    args: argparse.Namespace,
    serviceInstanceId: str,
) -> OtelLogRuntime | None:
    endpointTarget = getattr(args, "otel_logs_endpoint", "")
    if not str(endpointTarget).strip():
        return None
    try:
        return configureOtelLogExport(
            endpointTarget=endpointTarget,
            serviceName=getattr(args, "otel_logs_service_name", "lumeflow-sidecar"),
            serviceInstanceId=serviceInstanceId,
            maxQueueSize=getattr(args, "otel_logs_max_queue_size", 2048),
            maxExportBatchSize=getattr(args, "otel_logs_max_export_batch_size", 512),
            scheduleDelayMs=getattr(args, "otel_logs_schedule_delay_ms", 500),
            exportTimeoutMs=getattr(args, "otel_logs_export_timeout_ms", 30000),
        )
    except Exception:
        LOG.error(
            "Failed to configure OTel log export from args endpoint=%s service_instance_id=%s",
            endpointTarget,
            serviceInstanceId,
            exc_info=True,
        )
        return None


def configureOtelLogExportFromEnv(
    *,
    defaultServiceName: str,
    defaultServiceInstanceId: str,
) -> OtelLogRuntime | None:
    endpointTarget = os.environ.get(LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT_ENV, "").strip()
    if not endpointTarget:
        endpointTarget = os.environ.get(OTEL_EXPORTER_OTLP_ENDPOINT_ENV, "").strip()
    if not endpointTarget:
        return None
    serviceName = os.environ.get(OTEL_SERVICE_NAME_ENV, "").strip() or defaultServiceName
    serviceInstanceId = os.environ.get(OTEL_SERVICE_INSTANCE_ID_ENV, "").strip() or defaultServiceInstanceId
    try:
        return configureOtelLogExport(
            endpointTarget=endpointTarget,
            serviceName=serviceName,
            serviceInstanceId=serviceInstanceId,
            maxQueueSize=2048,
            maxExportBatchSize=512,
            scheduleDelayMs=500,
            exportTimeoutMs=30000,
        )
    except Exception:
        LOG.error(
            "Failed to configure OTel log export from env endpoint=%s service_name=%s service_instance_id=%s",
            endpointTarget,
            serviceName,
            serviceInstanceId,
            exc_info=True,
        )
        return None


def _buildDefaultLocalLogFileName(serviceInstanceId: str) -> str:
    candidate = serviceInstanceId.strip() or "lumesof-service"
    safe = "".join(
        ch if ch.isalnum() or ch in ("-", "_", ".") else "_"
        for ch in candidate
    ).strip("._")
    if not safe:
        safe = "lumesof-service"
    return f"{safe}.log"


def _resolveLocalLogFilePath(*, logsDir: str, fileName: str) -> str:
    resolvedDir = os.path.abspath(logsDir.strip())
    return os.path.abspath(os.path.join(resolvedDir, fileName))


def _configureLocalFileLogging(*, logsDir: str, fileName: str) -> tuple[logging.Handler, str]:
    resolvedPath = _resolveLocalLogFilePath(logsDir=logsDir, fileName=fileName)
    return _configureLocalFileLoggingPath(resolvedPath=resolvedPath)


def _configureLocalFileLoggingPath(*, resolvedPath: str) -> tuple[logging.Handler, str]:
    normalizedPath = os.path.abspath(resolvedPath.strip())
    os.makedirs(os.path.dirname(normalizedPath), exist_ok=True)
    handler = logging.FileHandler(normalizedPath, encoding="utf-8")
    handler.setFormatter(JsonLogFormatter())
    rootLogger = logging.getLogger()
    rootLogger.addHandler(handler)
    LOG.info(f"Configured local file logging path={normalizedPath}")
    return handler, normalizedPath


def _describeForeignRootHandlers(rootLogger: logging.Logger) -> list[str]:
    return [
        type(handler).__name__
        for handler in rootLogger.handlers
        if getattr(handler, "name", None) != _STDOUT_JSON_HANDLER_NAME
    ]


def _takeStdoutJsonHandler(rootLogger: logging.Logger, *, stream: Any) -> logging.Handler | None:
    """Return the reusable stdout JSON handler, detaching any stale one.

    Matching on the name alone is not enough: anything that rebinds
    ``sys.stdout`` (``redirect_stdout``, a supervisor reopening fd 1, a
    post-fork reinit) leaves a handler whose stream nothing reads any more,
    and reusing it would send the service's logs to a dead object.
    """
    for handler in list(rootLogger.handlers):
        if getattr(handler, "name", None) != _STDOUT_JSON_HANDLER_NAME:
            continue
        if getattr(handler, "stream", None) is stream:
            return handler
        LOG.warning(
            "Replacing stdout JSON log handler bound to a stale stream; sys.stdout was rebound."
        )
        rootLogger.removeHandler(handler)
    return None


def _configureStdoutJsonLogging(
    *,
    rootLogger: logging.Logger | None = None,
    serviceName: str | None = "",
    serviceInstanceId: str | None = "",
    owner: str | None = "",
) -> logging.Handler:
    """Attach a one-line-JSON stdout handler to ``rootLogger`` and return it.

    An already-installed stdout JSON handler is reused rather than
    duplicated -- a second one would not fail loudly, it would silently
    double every line -- and the caller's service attributes are merged onto
    whatever it already carries, since a service reaches this through more
    than one entry point and the one carrying its identity may not be first.
    """
    # loggingContext attributes only reach records emitted through a plain
    # logging.getLogger() via the structured record factory.
    _ensureStructuredRecordFactoryInstalled()
    targetLogger = rootLogger if rootLogger is not None else logging.getLogger()
    serviceAttrs = _buildServiceAttrs(
        serviceName=serviceName,
        serviceInstanceId=serviceInstanceId,
        owner=owner,
    )
    existingHandler = _takeStdoutJsonHandler(targetLogger, stream=sys.stdout)
    if existingHandler is not None:
        if serviceAttrs:
            existingFormatter = existingHandler.formatter
            existingAttrs = (
                existingFormatter.getServiceAttrs()
                if isinstance(existingFormatter, JsonLogFormatter)
                else {}
            )
            # Merged rather than replaced: a caller naming only the owner
            # must not delete the service.name an earlier one bound. A key
            # this caller does name still wins.
            existingHandler.setFormatter(
                JsonLogFormatter(serviceAttrs={**existingAttrs, **serviceAttrs})
            )
        return existingHandler
    handler = logging.StreamHandler(sys.stdout)
    handler.set_name(_STDOUT_JSON_HANDLER_NAME)
    handler.setFormatter(JsonLogFormatter(serviceAttrs=serviceAttrs))
    targetLogger.addHandler(handler)
    LOG.info(
        "Configured stdout JSON logging service_name=%s service_instance_id=%s",
        serviceName,
        serviceInstanceId,
    )
    return handler


def _addOtelDestination(
    *,
    runtime: LoggingDestinationsRuntime,
    endpointTarget: str,
    serviceName: str,
    serviceInstanceId: str,
    maxQueueSize: int,
    maxExportBatchSize: int,
    scheduleDelayMs: int,
    exportTimeoutMs: int,
) -> None:
    try:
        normalizedEndpoint = _normalizeOtelGrpcEndpoint(endpointTarget)
        if not normalizedEndpoint:
            return
        if normalizedEndpoint in runtime._otelEndpoints:
            return
        otelRuntime = configureOtelLogExport(
            endpointTarget=normalizedEndpoint,
            serviceName=serviceName,
            serviceInstanceId=serviceInstanceId,
            maxQueueSize=maxQueueSize,
            maxExportBatchSize=maxExportBatchSize,
            scheduleDelayMs=scheduleDelayMs,
            exportTimeoutMs=exportTimeoutMs,
        )
        if otelRuntime is None:
            return
        runtime.otelRuntimes.append(otelRuntime)
        runtime._otelEndpoints.add(normalizedEndpoint)
        LOG.info(
            "Added logging destination type=otel endpoint=%s service_name=%s service_instance_id=%s",
            normalizedEndpoint,
            serviceName,
            serviceInstanceId,
        )
    except Exception:
        LOG.error(
            "Failed to add logging destination type=otel endpoint=%s service_name=%s service_instance_id=%s",
            endpointTarget,
            serviceName,
            serviceInstanceId,
            exc_info=True,
        )


def _addLocalFileDestination(
    *,
    runtime: LoggingDestinationsRuntime,
    logsDir: str,
    fileName: str,
) -> None:
    normalizedDir = logsDir.strip()
    if not normalizedDir:
        return
    resolvedPath = _resolveLocalLogFilePath(logsDir=normalizedDir, fileName=fileName)
    _addLocalFileDestinationPath(runtime=runtime, resolvedPath=resolvedPath)


def _addLocalFileDestinationPath(
    *,
    runtime: LoggingDestinationsRuntime,
    resolvedPath: str,
) -> None:
    normalizedPath = os.path.abspath(resolvedPath.strip())
    if not normalizedPath:
        return
    if normalizedPath in runtime._localLogPaths:
        return
    try:
        handler, path = _configureLocalFileLoggingPath(resolvedPath=normalizedPath)
    except Exception:
        LOG.error(
            "Failed to add logging destination type=local_file path=%s",
            normalizedPath,
            exc_info=True,
        )
        return
    runtime.localFileHandlers.append(handler)
    runtime._localLogPaths.add(path)
    LOG.info("Added logging destination type=local_file path=%s", path)


def _addStdoutJsonDestination(
    *,
    runtime: LoggingDestinationsRuntime,
    serviceName: str | None = "",
    serviceInstanceId: str | None = "",
    owner: str | None = "",
) -> logging.Handler | None:
    """Install or reconfigure the stdout JSON destination. Returns its handler.

    There is deliberately no "already added" flag on the runtime: the
    installed handler is the only authority on whether this destination
    exists. A guard here would make a second call with the same runtime a
    no-op, which is precisely the call that binds the service identity a
    bootstrap call did not yet know.
    """
    try:
        handler = _configureStdoutJsonLogging(
            rootLogger=runtime.rootLogger,
            serviceName=serviceName,
            serviceInstanceId=serviceInstanceId,
            owner=owner,
        )
    except Exception:
        LOG.error(
            "Failed to add logging destination type=stdout_json service_name=%s service_instance_id=%s",
            serviceName,
            serviceInstanceId,
            exc_info=True,
        )
        return None
    for trackedHandler in list(runtime.streamHandlers):
        # A stale-stream replacement hands back a different handler; stop
        # tracking the detached one rather than flushing it forever.
        if (
            getattr(trackedHandler, "name", None) == _STDOUT_JSON_HANDLER_NAME
            and trackedHandler is not handler
        ):
            runtime.streamHandlers.remove(trackedHandler)
    if handler in runtime.streamHandlers:
        return handler
    runtime.streamHandlers.append(handler)
    LOG.info(
        "Added logging destination type=stdout_json service_name=%s service_instance_id=%s",
        serviceName,
        serviceInstanceId,
    )
    return handler


def _resolveEnvLogsFilePath(
    *,
    logsFileValue: str,
    defaultLogsDir: str = DEFAULT_LUMESOF_LOGS_DIR,
) -> str:
    normalizedValue = logsFileValue.strip()
    if not normalizedValue:
        return ""
    expandedValue = os.path.expanduser(normalizedValue)
    if os.path.isabs(expandedValue):
        return os.path.abspath(expandedValue)
    baseDir = defaultLogsDir.strip() or DEFAULT_LUMESOF_LOGS_DIR
    return os.path.abspath(os.path.join(baseDir, expandedValue))


def configureLoggingDestinationsFromEnv(
    *,
    defaultServiceName: str,
    defaultServiceInstanceId: str,
    serviceName: str = "",
    logLevelEnvVar: str = LOG_LEVEL_ENV,
    otelEndpointEnvVar: str = OTEL_EXPORTER_OTLP_ENDPOINT_ENV,
    otelServiceNameEnvVar: str = OTEL_SERVICE_NAME_ENV,
    otelServiceInstanceIdEnvVar: str = OTEL_SERVICE_INSTANCE_ID_ENV,
    localLogsFileEnvVar: str = LUMESOF_LOGS_FILE_ENV,
    localLogsDefaultDir: str = DEFAULT_LUMESOF_LOGS_DIR,
) -> LoggingDestinationsRuntime:
    runtime = LoggingDestinationsRuntime()
    resolvedLevel = resolveLogLevelFromEnv(envVarName=logLevelEnvVar)
    try:
        runtime.rootLogger.setLevel(resolvedLevel)
        LOG.info(
            "Applied logging level from env var=%s level=%s",
            logLevelEnvVar,
            logging.getLevelName(resolvedLevel),
        )
    except Exception:
        LOG.error(
            "Failed to apply logging level from env var=%s level=%s",
            logLevelEnvVar,
            resolvedLevel,
            exc_info=True,
        )
    envLogsFile = os.environ.get(localLogsFileEnvVar, "").strip()
    if envLogsFile:
        resolvedPath = _resolveEnvLogsFilePath(
            logsFileValue=envLogsFile,
            defaultLogsDir=localLogsDefaultDir,
        )
        _addLocalFileDestinationPath(runtime=runtime, resolvedPath=resolvedPath)

    endpointTarget = os.environ.get(otelEndpointEnvVar, "").strip()
    if endpointTarget:
        resolvedServiceName = (
            serviceName.strip()
            or os.environ.get(otelServiceNameEnvVar, "").strip()
            or defaultServiceName
        )
        serviceInstanceId = (
            os.environ.get(otelServiceInstanceIdEnvVar, "").strip()
            or defaultServiceInstanceId
        )
        _addOtelDestination(
            runtime=runtime,
            endpointTarget=endpointTarget,
            serviceName=resolvedServiceName,
            serviceInstanceId=serviceInstanceId,
            maxQueueSize=2048,
            maxExportBatchSize=512,
            scheduleDelayMs=500,
            exportTimeoutMs=30000,
        )
    return runtime


def addLoggingDestinationsFromArgs(
    *,
    runtime: LoggingDestinationsRuntime,
    args: argparse.Namespace,
    serviceInstanceId: str,
    serviceName: str = "",
    localLogsDirArgName: str = "",
    localLogsFileName: str = "",
    otelEndpointArgName: str = "otel_logs_endpoint",
    otelServiceNameArgName: str = "otel_logs_service_name",
    otelMaxQueueSizeArgName: str = "otel_logs_max_queue_size",
    otelMaxExportBatchSizeArgName: str = "otel_logs_max_export_batch_size",
    otelScheduleDelayMsArgName: str = "otel_logs_schedule_delay_ms",
    otelExportTimeoutMsArgName: str = "otel_logs_export_timeout_ms",
) -> None:
    if localLogsDirArgName:
        try:
            argsLogsDir = getattr(args, localLogsDirArgName, "").strip()
            if argsLogsDir:
                _addLocalFileDestination(
                    runtime=runtime,
                    logsDir=argsLogsDir,
                    fileName=(localLogsFileName.strip() or _buildDefaultLocalLogFileName(serviceInstanceId)),
                )
        except Exception:
            LOG.error(
                "Failed to add local file destination from args arg=%s service_instance_id=%s",
                localLogsDirArgName,
                serviceInstanceId,
                exc_info=True,
            )

    argsEndpoint = getattr(args, otelEndpointArgName, "").strip()
    if argsEndpoint:
        try:
            resolvedServiceName = serviceName.strip() or getattr(
                args,
                otelServiceNameArgName,
                "lumeflow-sidecar",
            )
            _addOtelDestination(
                runtime=runtime,
                endpointTarget=argsEndpoint,
                serviceName=resolvedServiceName,
                serviceInstanceId=serviceInstanceId,
                maxQueueSize=int(getattr(args, otelMaxQueueSizeArgName, 2048)),
                maxExportBatchSize=int(getattr(args, otelMaxExportBatchSizeArgName, 512)),
                scheduleDelayMs=int(getattr(args, otelScheduleDelayMsArgName, 500)),
                exportTimeoutMs=int(getattr(args, otelExportTimeoutMsArgName, 30000)),
            )
        except Exception:
            LOG.error(
                "Failed to add OTel destination from args endpoint=%s service_instance_id=%s",
                argsEndpoint,
                serviceInstanceId,
                exc_info=True,
            )


def areOtelEndpointsEquivalent(leftTarget: str, rightTarget: str) -> bool:
    leftTrimmed = leftTarget.strip()
    rightTrimmed = rightTarget.strip()
    if not leftTrimmed and not rightTrimmed:
        return True
    try:
        leftNormalized = _normalizeOtelGrpcEndpoint(leftTrimmed)
    except RuntimeError:
        leftNormalized = leftTrimmed
    try:
        rightNormalized = _normalizeOtelGrpcEndpoint(rightTrimmed)
    except RuntimeError:
        rightNormalized = rightTrimmed
    return leftNormalized == rightNormalized


def flushRootLogHandlers() -> None:
    rootLogger = logging.getLogger()
    for handler in list(rootLogger.handlers):
        flush = getattr(handler, "flush", None)
        if callable(flush):
            try:
                flush()
            except Exception:  # pragma: no cover
                LOG.exception(f"Failed to flush log handler {type(handler).__name__}")
