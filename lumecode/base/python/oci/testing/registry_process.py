"""Run the real `distribution` registry as a local process for tests.

The registry listens on TCP at 127.0.0.1, as registries do in production.
Storage is a temporary directory. Its log, which includes one access log line
per request, goes to a file the tests read. Test targets carry the binary in
`data` and name its runfiles path in `DISTRIBUTION_REGISTRY_BINARY`.
"""

from __future__ import annotations

import logging
import os
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from python.runfiles import Runfiles

_LOGGER = logging.getLogger(__name__)

# Test targets set this to `$(rlocationpath @distribution_registry_linux_amd64//:registry)`.
REGISTRY_BINARY_ENV = "DISTRIBUTION_REGISTRY_BINARY"
_START_DEADLINE_SECONDS = 30.0
_START_ATTEMPTS = 3


def _freePort() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class RegistryProcess:
    """A started registry. Call `stop()` when done.

    With `htpasswd`, the content of an htpasswd file (bcrypt hashes), the
    registry requires Basic auth on every request, over plain HTTP.
    """

    def __init__(self, *, htpasswd: str | None = None) -> None:
        self._htpasswd = htpasswd
        self._binary = Runfiles.Create().Rlocation(os.environ[REGISTRY_BINARY_ENV])
        self._tempDir = tempfile.TemporaryDirectory()
        root = Path(self._tempDir.name)
        self._storageRoot = root / "storage"
        self._configPath = root / "config.yml"
        self._htpasswdPath = root / "htpasswd"
        self.logPath = root / "registry.log"
        self._logFile = None
        self._process = None
        try:
            self._start()
        except BaseException:
            self.stop()
            raise
        _LOGGER.info(f"registry serving on {self.address}")

    def _start(self) -> None:
        """Start the registry on a free port, retrying when another process took the port first."""
        for attempt in range(1, _START_ATTEMPTS + 1):
            self.address = f"127.0.0.1:{_freePort()}"
            self._configPath.write_text(
                "version: 0.1\n"
                "log:\n"
                "  level: info\n"
                "  formatter: text\n"
                "  accesslog:\n"
                "    disabled: false\n"
                "storage:\n"
                "  filesystem:\n"
                f"    rootdirectory: {self._storageRoot}\n"
                "http:\n"
                f"  addr: {self.address}\n"
                + self._authConfig()
            )
            if self._logFile is not None:
                self._logFile.close()
            self._logFile = open(self.logPath, "wb")
            self._process = subprocess.Popen(
                [self._binary, "serve", str(self._configPath)], stdout=self._logFile, stderr=subprocess.STDOUT
            )
            if self._waitUntilServing():
                return
            _LOGGER.info(f"port {self.address} was taken (attempt {attempt}); retrying")
        raise RuntimeError(f"registry could not bind a free port in {_START_ATTEMPTS} attempts: {self.logText()}")

    def _authConfig(self) -> str:
        if self._htpasswd is None:
            return ""
        self._htpasswdPath.write_text(self._htpasswd)
        return f"auth:\n  htpasswd:\n    realm: test\n    path: {self._htpasswdPath}\n"

    def _answersV2(self, request: urllib.request.Request | str) -> bool:
        """Send `request` to `/v2/`; return whether it was answered, 401 counting when auth is on."""
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status == 200
        except urllib.error.HTTPError as error:
            return self._htpasswd is not None and error.code == 401

    def _waitUntilServing(self) -> bool:
        """Wait until this process serves `/v2/`; return False if it exited because the port was taken.

        `/v2/` answering 200 is not enough on its own: another process may hold
        the port. The registry logs `msg="listening on 127.0.0.1:<port>"` once
        it has bound the address, so that line in this process's own log is
        also required.
        """
        listening = f'msg="listening on {self.address}"'
        deadline = time.monotonic() + _START_DEADLINE_SECONDS
        while True:
            if self._process.poll() is not None:
                if "address already in use" in self.logText():
                    return False
                raise RuntimeError(f"registry exited with {self._process.returncode}: {self.logText()}")
            if listening in self.logText():
                try:
                    if self._answersV2(f"http://{self.address}/v2/"):
                        return True
                except (urllib.error.URLError, ConnectionError):
                    pass
            if time.monotonic() > deadline:
                raise RuntimeError(f"registry did not answer /v2/ in time: {self.logText()}")
            time.sleep(0.1)

    def logText(self) -> str:
        return self.logPath.read_text(errors="replace")

    def markLog(self) -> int:
        """Send a marker request, wait until it is logged, and return the log length then.

        Requests made before this call are logged before the returned offset.
        """
        marker = f"log-mark-{uuid.uuid4()}"
        request = urllib.request.Request(f"http://{self.address}/v2/", headers={"User-Agent": marker})
        if not self._answersV2(request):
            raise RuntimeError(f"registry {self.address} did not answer the log marker request")
        deadline = time.monotonic() + 10.0
        while True:
            text = self.logText()
            index = text.find(f'"{marker}"')
            if index >= 0:
                return text.index("\n", index) + 1
            if time.monotonic() > deadline:
                raise RuntimeError(f"marker {marker} never reached the registry log")
            time.sleep(0.05)

    def blobDataPath(self, digest: str) -> Path:
        """Return the file in which the registry's filesystem storage keeps blob `digest`."""
        hexDigest = digest.removeprefix("sha256:")
        return self._storageRoot / "docker/registry/v2/blobs/sha256" / hexDigest[:2] / hexDigest / "data"

    def uploadStarts(self, repository: str, start: int, end: int) -> int:
        """Count access log lines between two offsets that open a blob upload in `repository`."""
        needle = f'"POST /v2/{repository}/blobs/uploads/ HTTP/1.1"'
        return self.logText()[start:end].count(needle)

    def stop(self) -> None:
        if self._process is not None and self._process.poll() is None:
            self._process.terminate()
            try:
                self._process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait()
        if self._logFile is not None:
            self._logFile.close()
        self._tempDir.cleanup()
