from __future__ import annotations

import datetime
from dataclasses import dataclass

from google.auth.exceptions import RefreshError
from google.auth.transport import Request
from google.oauth2.credentials import Credentials


@dataclass(frozen=True, slots=True)
class AccessTokenMetadata:
    principal: str | None = None
    expiry: datetime.datetime | None = None
    quotaProjectId: str | None = None


class ExplicitAccessTokenCredentials(Credentials):
    def __init__(
        self,
        accessToken: str,
        *,
        quotaProjectId: str | None = None,
        expiry: datetime.datetime | None = None,
        principal: str | None = None,
    ) -> None:
        if not accessToken:
            raise ValueError("access token must not be empty")
        if expiry is not None and (
            expiry.tzinfo is None or expiry.utcoffset() is None
        ):
            raise ValueError("expiry must include a UTC offset")
        googleAuthExpiry = (
            None
            if expiry is None
            else expiry.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        )
        super().__init__(
            token=accessToken,
            expiry=googleAuthExpiry,
            quota_project_id=quotaProjectId,
        )
        self._safeMetadata = AccessTokenMetadata(
            principal=principal,
            expiry=expiry,
            quotaProjectId=quotaProjectId,
        )

    @property
    def safeMetadata(self) -> AccessTokenMetadata:
        return self._safeMetadata

    def refresh(self, request: Request) -> None:
        del request
        raise RefreshError("explicit access-token credentials cannot refresh")

    def __repr__(self) -> str:
        return (
            "ExplicitAccessTokenCredentials("
            f"principal={self._safeMetadata.principal!r}, "
            f"expiry={self._safeMetadata.expiry!r}, "
            f"quotaProjectId={self._safeMetadata.quotaProjectId!r}, "
            "token=<redacted>)"
        )


def createAccessTokenCredentials(
    accessToken: str,
    *,
    quotaProjectId: str | None = None,
    expiry: datetime.datetime | None = None,
    principal: str | None = None,
) -> ExplicitAccessTokenCredentials:
    return ExplicitAccessTokenCredentials(
        accessToken,
        quotaProjectId=quotaProjectId,
        expiry=expiry,
        principal=principal,
    )
