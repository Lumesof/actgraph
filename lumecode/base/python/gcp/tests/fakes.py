from datetime import datetime, timezone

from google.api_core.exceptions import AlreadyExists, FailedPrecondition, NotFound


# Real Secret Manager answers with the project NUMBER in every resource name it
# returns, even when the request named the project by id, and accepts either the
# id or the number in a request. The fake does the same: every name it returns
# uses FAKE_PROJECT_NUMBER, and every name it accepts may use either, so callers
# that parse or round-trip response names are tested against the shape Google
# actually returns.
FAKE_PROJECT_NUMBER = "123456789012"


class _Payload:
    def __init__(self, data: bytes):
        self.data = data


class _AccessResp:
    def __init__(self, *, data: bytes, name: str):
        self.payload = _Payload(data)
        self.name = name


class _AddResp:
    def __init__(self, name: str):
        self.name = name

class _Secret:
    def __init__(self, name: str, labels: dict[str, str]):
        self.name = name
        self.labels = dict(labels)

class _State:
    def __init__(self, name: str): self.name = name

class _Version:
    def __init__(self, name: str, state: str, create_time: datetime | None = None):
        self.name = name
        self.state = _State(state)
        self.create_time = create_time

class FakeSecretManagerServiceClient:
    """
    Very small in-memory fake of Secret Manager:
      store:  {"projects/<p>/secrets/<id>": [b'version1', b'version2', ...]}
      states: {"projects/<p>/secrets/<id>": ["ENABLED", "DISABLED", ...]}
      createTimes: {"projects/<p>/secrets/<id>": [datetime, ...]}, each read
        from `clock` when the version is added; a test may replace `clock`.
      labels: {"projects/<p>/secrets/<id>": {"key": "value", ...}}, from the
        `labels` of the `secret` dict `create_secret` is given.

    As Secret Manager does, it refuses to read a version that is not ENABLED
    (`FailedPrecondition`) and to create a secret that exists (`AlreadyExists`).
    """
    def __init__(self, *args, **kwargs):
        self._store = {}
        self._states = {}
        self._createTimes = {}
        self._labels = {}
        self.clock = lambda: datetime.now(timezone.utc)
        # FAKE_PROJECT_NUMBER stands for the project id of the first secret
        # created, which is how the store learns the id it is keyed by.
        self._projectId = None

    def _normalizeName(self, name: str) -> str:
        """Map a request name that uses FAKE_PROJECT_NUMBER to the project-id key."""
        numberPrefix = f"projects/{FAKE_PROJECT_NUMBER}/"
        if self._projectId is not None and name.startswith(numberPrefix):
            return f"projects/{self._projectId}/{name[len(numberPrefix):]}"
        return name

    def _numberedName(self, name: str) -> str:
        """Render a project-id store key with the project number Google returns."""
        rest = name.split("/", 2)[2]
        return f"projects/{FAKE_PROJECT_NUMBER}/{rest}"

    def get_secret(self, *, name: str):
        name = self._normalizeName(name)
        if name not in self._store:
            raise NotFound(f"Secret not found: {name}")
        return _Secret(self._numberedName(name), self._labels.get(name, {}))

    def create_secret(self, *, parent: str, secret_id: str, secret: dict):
        parent = self._normalizeName(parent)
        if self._projectId is None:
            self._projectId = parent.split("/", 2)[1]
        name = f"{parent}/secrets/{secret_id}"
        if name in self._store:
            raise AlreadyExists(f"Secret [{name}] already exists.")
        self._store[name] = []
        self._states[name] = []
        self._labels[name] = dict(secret.get("labels") or {})
        return _Secret(self._numberedName(name), self._labels[name])

    def add_secret_version(self, *, parent: str, payload: dict):
        parent = self._normalizeName(parent)
        if parent not in self._store:
            raise NotFound(f"Secret not found: {parent}")
        data = payload.get("data", b"")
        if isinstance(data, str):
            data = data.encode("utf-8")
        self._store[parent].append(bytes(data))
        self._states.setdefault(parent, []).append("ENABLED")
        self._createTimes.setdefault(parent, []).append(self.clock())
        ver = len(self._store[parent])  # 1-based
        return _AddResp(self._numberedName(f"{parent}/versions/{ver}"))

    def list_secret_versions(self, *, parent: str):
        parent = self._normalizeName(parent)
        if parent not in self._store:
            raise NotFound(f"Secret not found: {parent}")
        return [
            _Version(self._numberedName(f"{parent}/versions/{index + 1}"), state)
            for index, state in enumerate(self._states.get(parent, []))
        ]

    def get_secret_version(self, *, name: str):
        name = self._normalizeName(name)
        secret_name, ver = name.rsplit("/versions/", 1)
        states = self._states.get(secret_name)
        if not states:
            raise NotFound(f"No versions for {secret_name}")
        idx = len(states) - 1 if ver == "latest" else int(ver) - 1
        if idx < 0 or idx >= len(states):
            raise NotFound(f"Version not found: {ver}")
        return _Version(
            self._numberedName(f"{secret_name}/versions/{idx + 1}"),
            states[idx],
            self._createTimes[secret_name][idx],
        )

    def disable_secret_version(self, *, name: str):
        name = self._normalizeName(name)
        secret_name, ver = name.rsplit("/versions/", 1)
        states = self._states.get(secret_name)
        if not states:
            raise NotFound(f"No versions for {secret_name}")
        idx = int(ver) - 1
        if idx < 0 or idx >= len(states):
            raise NotFound(f"Version not found: {ver}")
        states[idx] = "DISABLED"
        return _Version(self._numberedName(name), "DISABLED")

    def access_secret_version(self, *, name: str):
        # name = projects/<p>/secrets/<id>/versions/<n|latest>
        name = self._normalizeName(name)
        if "/versions/" not in name:
            raise ValueError("Bad version resource")
        secret_name, ver = name.rsplit("/versions/", 1)
        versions = self._store.get(secret_name)
        if not versions:
            raise NotFound(f"No versions for {secret_name}")
        if ver == "latest":
            resolvedVersion = len(versions)
        else:
            resolvedVersion = int(ver)
            idx = resolvedVersion - 1
            if idx < 0 or idx >= len(versions):
                raise NotFound(f"Version not found: {ver}")
        state = self._states[secret_name][resolvedVersion - 1]
        if state != "ENABLED":
            raise FailedPrecondition(
                f"{secret_name}/versions/{resolvedVersion} is in {state} state."
            )
        return _AccessResp(
            data=versions[resolvedVersion - 1],
            name=self._numberedName(f"{secret_name}/versions/{resolvedVersion}"),
        )
