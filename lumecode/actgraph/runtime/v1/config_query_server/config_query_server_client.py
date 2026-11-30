from __future__ import annotations

from lumecode.base.python.net.grpc_tls import buildChannelForTarget
from lumecode.actgraph.runtime.v1.config_query_server import (
    config_query_server_grpc,
    config_query_server_pb2,
)


class ConfigQueryClientError(ValueError):
    """Raised when a config value cannot be fetched or validated."""


class ConfigKeyNotFoundError(ConfigQueryClientError):
    """Raised when the config service holds no value for a key.

    The service reports an absent key two different ways: an `Unknown config
    key` NOT_FOUND for a key outside the snapshot, and a response carrying no
    entry. Both mean "no value", so both raise this, letting a caller with a
    fallback distinguish absence from a transport or validation failure without
    matching on message text. It subclasses ConfigQueryClientError, so callers
    that do not care keep catching what they caught before.
    """


def _isNotFound(exc: Exception) -> bool:
    """Whether a GetConfig failure was the service reporting an absent key.

    grpclib carries the status on the exception, so this reads the status
    rather than the rendered message.
    """
    status = getattr(exc, "status", None)
    return getattr(status, "name", "") == "NOT_FOUND"


def _normalizeTarget(target: str) -> str:
    if (
        target.startswith("tcp://")
        or target.startswith("tls://")
        or target.startswith("unix:///")
    ):
        return target
    return f"tcp://{target}"


async def async_getRequiredStringConfigValue(
    *,
    configServiceTarget: str,
    key: str,
    caCertPath: str = "",
) -> str:
    cleanedKey = key.strip()
    if not cleanedKey:
        raise ConfigQueryClientError("config key must be non-empty.")

    try:
        channel = buildChannelForTarget(
            target=_normalizeTarget(configServiceTarget),
            caCertPath=caCertPath,
        )
    except Exception as exc:
        raise ConfigQueryClientError(
            f"Failed to open config service channel target={configServiceTarget!r}: {exc}"
        ) from exc

    try:
        stub = config_query_server_grpc.ClusterConfigServiceStub(channel)
        response = await stub.GetConfig(
            config_query_server_pb2.GetConfigRequest(key=cleanedKey)
        )
    except Exception as exc:
        message = (
            f"Failed to fetch config key={cleanedKey!r} from target={configServiceTarget!r}: {exc}"
        )
        if _isNotFound(exc):
            raise ConfigKeyNotFoundError(message) from exc
        raise ConfigQueryClientError(message) from exc
    finally:
        channel.close()

    if not response.HasField("entry"):
        raise ConfigKeyNotFoundError(
            f"Config service returned no entry for key={cleanedKey!r}."
        )

    valueKind = response.entry.value.WhichOneof("kind")
    if valueKind != "string_value":
        raise ConfigQueryClientError(
            f"Config key={cleanedKey!r} must be a string value, got {valueKind or 'unset'}."
        )

    value = response.entry.value.string_value
    if not value.strip():
        raise ConfigQueryClientError(
            f"Config key={cleanedKey!r} must be a non-empty string."
        )
    return value


async def async_getRequiredStringListConfigValue(
    *,
    configServiceTarget: str,
    key: str,
    caCertPath: str = "",
) -> list[str]:
    cleanedKey = key.strip()
    if not cleanedKey:
        raise ConfigQueryClientError("config key must be non-empty.")

    try:
        channel = buildChannelForTarget(
            target=_normalizeTarget(configServiceTarget),
            caCertPath=caCertPath,
        )
    except Exception as exc:
        raise ConfigQueryClientError(
            f"Failed to open config service channel target={configServiceTarget!r}: {exc}"
        ) from exc

    try:
        stub = config_query_server_grpc.ClusterConfigServiceStub(channel)
        response = await stub.GetConfig(
            config_query_server_pb2.GetConfigRequest(key=cleanedKey)
        )
    except Exception as exc:
        message = (
            f"Failed to fetch config key={cleanedKey!r} from target={configServiceTarget!r}: {exc}"
        )
        if _isNotFound(exc):
            raise ConfigKeyNotFoundError(message) from exc
        raise ConfigQueryClientError(message) from exc
    finally:
        channel.close()

    if not response.HasField("entry"):
        raise ConfigKeyNotFoundError(
            f"Config service returned no entry for key={cleanedKey!r}."
        )

    valueKind = response.entry.value.WhichOneof("kind")
    if valueKind != "list_value":
        raise ConfigQueryClientError(
            f"Config key={cleanedKey!r} must be a list value, got {valueKind or 'unset'}."
        )

    values: list[str] = []
    for index, item in enumerate(response.entry.value.list_value.values):
        itemKind = item.WhichOneof("kind")
        if itemKind != "string_value":
            raise ConfigQueryClientError(
                f"Config key={cleanedKey!r} item {index} must be a string value, got {itemKind or 'unset'}."
            )
        itemValue = item.string_value.strip()
        if not itemValue:
            raise ConfigQueryClientError(
                f"Config key={cleanedKey!r} item {index} must be a non-empty string."
            )
        values.append(itemValue)

    if not values:
        raise ConfigQueryClientError(
            f"Config key={cleanedKey!r} must contain at least one string item."
        )
    return values
