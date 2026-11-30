"""The SDK version check (managed cluster API boundary design §9.1).

The ActGraph SDK sends `ActGraph-SDK-Version` with every request. A caller
that sends none (curl, a probe) is served. A version that is not PEP 440, or
is below the configured minimum, is refused with the stable
`UNSUPPORTED_SDK_VERSION` envelope. Only `/v1` routes are checked.
"""

from __future__ import annotations

from packaging.version import InvalidVersion, Version

from lumecode.actgraph.runtime.v1.cluster_api.errors import ApiError

__all__ = [
    "SDK_VERSION_HEADER",
    "UNSUPPORTED_SDK_VERSION",
    "checkSdkVersion",
    "parseMinimumSdkVersion",
]

SDK_VERSION_HEADER = "ActGraph-SDK-Version"
UNSUPPORTED_SDK_VERSION = "UNSUPPORTED_SDK_VERSION"


def parseMinimumSdkVersion(value: str) -> Version:
    """The configured minimum; `ValueError` when it is not a PEP 440 version."""
    try:
        return Version(value.strip())
    except InvalidVersion as error:
        raise ValueError(f"minimum SDK version {value!r} is not a PEP 440 version") from error


def checkSdkVersion(headerValue: str | None, minimum: Version) -> None:
    """Raise `ApiError` unless `headerValue` is absent or at least `minimum`.

    The refusal names the minimum, not the value sent.
    """
    if headerValue is None:
        return
    try:
        sent = Version(headerValue.strip())
    except InvalidVersion:
        sent = None
    if sent is not None and sent >= minimum:
        return
    raise ApiError(
        code=UNSUPPORTED_SDK_VERSION,
        message=(
            f"unsupported {SDK_VERSION_HEADER}; the minimum supported ActGraph SDK "
            f"version is {minimum}"
        ),
        http_status=400,
        retryable=False,
    )
