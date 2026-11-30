from datetime import datetime, timezone
import re
from typing import Optional, Union

from google.cloud import secretmanager
from google.oauth2.credentials import Credentials as UserCredentials
from google.api_core.exceptions import NotFound


_SECRET_NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")

# A full, concrete version resource name. The project segment may be the
# project id or its number: Secret Manager returns the number in the names it
# hands back, and callers pin those names.
_EXACT_VERSION_RE = re.compile(
    r"projects/[^/]+/secrets/(?P<secret>[A-Za-z0-9_-]+)"
    r"/versions/(?P<version>[1-9][0-9]*)"
)

# A secret carrying this label with the value "true" only ever gains versions:
# `rotate()` and `disableVersion()` refuse it (SECRET_KEEPER.md §2-§3). The
# label guards SecretKeeper's callers only; Secret Manager ignores it.
APPEND_ONLY_LABEL = "lumesof-append-only"


class AppendOnlySecretError(Exception):
    """A rotation or disable was refused because the secret is append-only."""


class SecretKeeper:
    def __init__(self, *, project, access_token: Optional[str] = None):
        self.project = project
        if access_token:
            creds = UserCredentials(token=access_token)
            self.client = secretmanager.SecretManagerServiceClient(credentials=creds)
        else:
            self.client = secretmanager.SecretManagerServiceClient()

    def get(self, secret_name: str) -> str:
        """Return the latest version's payload as UTF-8 text."""
        secret_path = f"projects/{self.project}/secrets/{secret_name}/versions/latest"
        response = self.client.access_secret_version(name=secret_path)
        secret_value = response.payload.data.decode("UTF-8")
        return secret_value

    def getLatestWithStableVersion(self, secretName: str) -> tuple[str, str]:
        """Return the latest payload and the concrete version that was read."""
        if _SECRET_NAME_RE.fullmatch(secretName) is None:
            raise ValueError("secretName must be a non-empty Secret Manager secret id")

        secretResource = f"projects/{self.project}/secrets/{secretName}"
        response = self.client.access_secret_version(
            name=f"{secretResource}/versions/latest"
        )
        responseName = getattr(response, "name", "")
        versionMatch = None
        if isinstance(responseName, str):
            # Secret Manager names the project by number in responses even when
            # the request names it by id, so the project segment is not
            # compared; the secret id and a concrete version are.
            versionMatch = re.fullmatch(
                rf"projects/[^/]+/secrets/{re.escape(secretName)}"
                rf"/versions/(?P<version>[1-9][0-9]*)",
                responseName,
            )
        if versionMatch is None:
            raise ValueError(
                "Secret Manager response did not identify the requested "
                "secret with a stable version"
            )

        secretValue = response.payload.data.decode("UTF-8")
        return secretValue, versionMatch.group("version")

    def getLatestVersionName(self, secretName: str) -> str:
        """Return the full resource name of the version `latest` resolves to.

        One access of `versions/latest`, which `secretAccessor` permits (it
        cannot list versions). The response must name the same secret and a
        concrete numeric version; otherwise `ValueError`. The payload is never
        decoded or returned. A disabled or absent `latest` raises Secret
        Manager's own error (`FailedPrecondition`, `NotFound`).
        """
        if _SECRET_NAME_RE.fullmatch(secretName) is None:
            raise ValueError("secretName must be a non-empty Secret Manager secret id")

        response = self.client.access_secret_version(
            name=f"projects/{self.project}/secrets/{secretName}/versions/latest"
        )
        responseName = getattr(response, "name", "")
        responseMatch = None
        if isinstance(responseName, str):
            responseMatch = _EXACT_VERSION_RE.fullmatch(responseName)
        # The project segment is not compared: Secret Manager names the project
        # by number in responses even when the request names it by id.
        if responseMatch is None or responseMatch.group("secret") != secretName:
            raise ValueError(
                "Secret Manager response did not identify the requested "
                "secret with a stable version"
            )
        return responseName

    def getVersionBytes(self, versionName: str) -> bytes:
        """Return the raw payload of exactly one version, undecoded.

        `versionName` is the full resource name
        `projects/<id-or-number>/secrets/<secret>/versions/<n>`; `latest` and
        every other alias are refused before any call. A disabled, destroyed or
        absent version raises Secret Manager's own error and no other version is
        ever read in its place.
        """
        versionMatch = None
        if isinstance(versionName, str):
            versionMatch = _EXACT_VERSION_RE.fullmatch(versionName)
        if versionMatch is None:
            raise ValueError(
                "versionName must be a full version resource name "
                "projects/<project>/secrets/<secret>/versions/<n>"
            )

        response = self.client.access_secret_version(name=versionName)
        responseName = response.name
        responseMatch = None
        if isinstance(responseName, str):
            responseMatch = _EXACT_VERSION_RE.fullmatch(responseName)
        # The project segment is not compared: Secret Manager names the project
        # by number in responses even when the request names it by id.
        if (
            responseMatch is None
            or responseMatch.group("secret") != versionMatch.group("secret")
            or responseMatch.group("version") != versionMatch.group("version")
        ):
            raise ValueError(
                "Secret Manager response did not name the requested version"
            )
        return response.payload.data

    def getLabels(self, secret_name: str) -> dict[str, str]:
        """Return the secret's labels."""
        return self._labelsOf(f"projects/{self.project}/secrets/{secret_name}")

    def createSecret(self, secret_name: str, *, labels: dict[str, str]) -> str:
        """Create a secret with automatic replication and the given labels.

        Adds no version. Raises Secret Manager's `AlreadyExists` when the secret
        exists, which is left untouched. Returns the secret's resource name.
        """
        created = self.client.create_secret(
            parent=f"projects/{self.project}",
            secret_id=secret_name,
            secret={"replication": {"automatic": {}}, "labels": dict(labels)},
        )
        return created.name

    def set(
        self,
        secret_name: str,
        value: Union[str, bytes],
        *,
        create_if_missing: bool = True,
    ) -> str:
        parent = f"projects/{self.project}"
        secret_res = f"{parent}/secrets/{secret_name}"

        if isinstance(value, str):
            data = value.encode("utf-8")
        else:
            data = bytes(value)

        exists = True
        try:
            self.client.get_secret(name=secret_res)
        except NotFound:
            exists = False

        if not exists:
            if not create_if_missing:
                raise NotFound(f"Secret not found: {secret_res}")
            self.client.create_secret(
                parent=parent,
                secret_id=secret_name,
                secret={"replication": {"automatic": {}}},
            )

        resp = self.client.add_secret_version(
            parent=secret_res,
            payload={"data": data},
        )
        return resp.name

    def listEnabledVersions(self, secret_name: str) -> list[str]:
        """Return the resource names of every currently enabled version."""
        secret_res = f"projects/{self.project}/secrets/{secret_name}"
        return [
            version.name
            for version in self.client.list_secret_versions(parent=secret_res)
            if version.state.name == "ENABLED"
        ]

    def listVersions(self, secret_name: str) -> list[tuple[str, str]]:
        """Return every version's resource name and state name, as listed."""
        secret_res = f"projects/{self.project}/secrets/{secret_name}"
        return [
            (version.name, version.state.name)
            for version in self.client.list_secret_versions(parent=secret_res)
        ]

    def getVersionCreateTime(self, version_name: str) -> datetime:
        """Return when the named version was created, as Secret Manager records it."""
        createTime = self.client.get_secret_version(name=version_name).create_time
        if createTime.tzinfo is None:
            # Secret Manager's timestamps are UTC; a naive value is read as one.
            createTime = createTime.replace(tzinfo=timezone.utc)
        return createTime

    def disableVersion(self, version_name: str) -> None:
        """Disable one version by its full resource name.

        Refused with `AppendOnlySecretError` when the secret is append-only.
        """
        secretResource, separator, _ = version_name.partition("/versions/")
        if not separator:
            raise ValueError(
                "version_name must be a version resource name "
                "projects/<project>/secrets/<secret>/versions/<n>"
            )
        self._refuseAppendOnly(secretResource)
        self.client.disable_secret_version(name=version_name)

    def rotate(
        self,
        secret_name: str,
        value: Union[str, bytes],
        *,
        create_if_missing: bool = False,
    ) -> tuple[str, list[str]]:
        """Add a new version and disable every version enabled before it.

        Returns the new version's resource name and the names disabled. The
        enabled set is captured before the write, so the incoming version can
        never be disabled by its own rotation regardless of listing order.

        Refused with `AppendOnlySecretError`, before anything is added or
        disabled, when the secret is append-only.
        """
        try:
            self._refuseAppendOnly(f"projects/{self.project}/secrets/{secret_name}")
        except NotFound:
            # An absent secret has no labels; whether it may be created is
            # `create_if_missing`'s, below.
            if not create_if_missing:
                raise
        try:
            previously_enabled = self.listEnabledVersions(secret_name)
        except NotFound:
            # A secret that does not exist yet has nothing to disable. Listing
            # first is what lets a rotation avoid disabling the version it is
            # adding, so it runs before the write and has to tolerate absence
            # -- otherwise `create_if_missing` could never be reached.
            if not create_if_missing:
                raise
            previously_enabled = []
        added = self.set(secret_name, value, create_if_missing=create_if_missing)
        disabled = [name for name in previously_enabled if name != added]
        for name in disabled:
            self.disableVersion(name)
        return added, disabled

    def _labelsOf(self, secretResource: str) -> dict[str, str]:
        return dict(self.client.get_secret(name=secretResource).labels)

    def _refuseAppendOnly(self, secretResource: str) -> None:
        if self._labelsOf(secretResource).get(APPEND_ONLY_LABEL) == "true":
            raise AppendOnlySecretError(
                f"{secretResource} is labelled {APPEND_ONLY_LABEL}=true: its "
                "versions are never rotated or disabled through SecretKeeper"
            )
