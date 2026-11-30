"""Requires a real Docker daemon. `bazel test --test_tag_filters=docker`.

`async_imageExists` promises three outcomes -- present, definitely absent, and
"could not be determined" -- and the stub-client tests in
`docker_image_exists_test.py` prove the adapter maps the SDK's exception classes
onto them. What those tests cannot prove is that the SDK raises what they say it
raises. A stub that raises `docker.errors.ImageNotFound` and an adapter that
catches `docker.errors.ImageNotFound` agree with each other whether or not a
real daemon ever produces one; that is the circularity this file breaks.

So each of the three is measured here against a live daemon:

    an image the daemon has          -> True
    the same name, after removal     -> False
    a client pointed at a dead socket -> raises

The middle one is deliberately the *same name* as the first. A check that
answered from the string -- "anything under `localhost/` is not real" -- would
pass a test that used two different names for the two answers, and this backend's
whole reason for wanting an existence check is a locally loaded image whose name
no registry serves.

The probe image is **built**, not pulled. `oci_load` tags look like
`localhost/lumeflow-even-odd-sync-sorter:latest` and no registry serves them, and
in any case a test that reached a registry would be measuring the network. A
two-line `FROM scratch` build is local, needs no credentials, and takes well
under a second.

Marked `manual`: it needs a daemon.
"""

from __future__ import annotations

import io
import os
import pathlib
import tarfile
import tempfile
import unittest
import uuid

from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    DockerApiError,
    DockerApiNotFoundError,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_client_adapter import (
    DockerClientAdapter,
)

#: A unix socket path that cannot exist, for the third outcome.
_DEAD_SOCKET_TARGET = "unix:///nonexistent/lumeflow-no-daemon-here/docker.sock"

#: Pinned so constructing the client does not probe the server for its API
#: version. `docker.DockerClient` with `version=None` calls `/version` inside
#: `__init__` and raises there, which would prove something about the
#: *constructor* and nothing at all about `async_imageExists`. With the version
#: given, the first request to the daemon is the one this test makes.
_PINNED_API_VERSION = "1.41"


def _buildScratchImageContext() -> io.BytesIO:
    """A build context for the smallest image a daemon will accept.

    `FROM scratch` plus one tiny file: no base image to fetch, so the build
    touches no registry and needs no credentials.
    """
    buffer = io.BytesIO()
    entries = (
        ("Dockerfile", b"FROM scratch\nCOPY marker /marker\n"),
        ("marker", b"lumeflow-image-exists-probe\n"),
    )
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        for name, payload in entries:
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))
    buffer.seek(0)
    return buffer


class DockerImageExistsDaemonTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        import docker

        self.docker = docker
        # An empty credential configuration, pointed at by `DOCKER_CONFIG` for
        # the duration of this test, so the build cannot depend on whatever
        # credential state the machine happens to carry.
        #
        # Under `bazel test` this is belt and braces: bazel sets `HOME` to a
        # scratch directory with no `.docker` in it, so `find_config_file` finds
        # nothing and no helper is ever invoked. It is load-bearing when the
        # file is run outside bazel -- `python tests/..._docker_test.py`, an IDE
        # runner, a debugger -- where `~/.docker/config.json` is read and
        # `images.build` shells out to whatever `credHelpers` names before it
        # sends anything. On a developer machine that is a cloud helper, and it
        # fails loudly and unrelatedly the moment its token has expired.
        #
        # Nothing built here comes from a registry, so there is nothing for a
        # helper to answer either way.
        configDirectory = tempfile.TemporaryDirectory(
            prefix="lumeflow-docker-config-"
        )
        self.addCleanup(configDirectory.cleanup)
        pathlib.Path(configDirectory.name, "config.json").write_text(
            "{}", encoding="utf-8"
        )
        previousConfig = os.environ.get("DOCKER_CONFIG")
        os.environ["DOCKER_CONFIG"] = configDirectory.name
        self.addCleanup(self._restoreDockerConfig, previousConfig)

        self.client = docker.from_env()
        self.addCleanup(self.client.close)

        # A name of the shape this whole track is about: a `localhost/`
        # repository that no registry serves, with a tag nothing else can
        # collide with.
        self.probeImage = (
            f"localhost/lumeflow-image-exists-{uuid.uuid4().hex[:12]}:latest"
        )
        self.client.images.build(
            fileobj=_buildScratchImageContext(),
            custom_context=True,
            tag=self.probeImage,
            rm=True,
            pull=False,
        )
        self.addCleanup(self._removeProbeImage)

        self.adapter = DockerClientAdapter.buildFromEnvironment()
        self.addAsyncCleanup(self.adapter.async_close)

    def _restoreDockerConfig(self, previousConfig: str | None) -> None:
        if previousConfig is None:
            os.environ.pop("DOCKER_CONFIG", None)
        else:
            os.environ["DOCKER_CONFIG"] = previousConfig

    def _removeProbeImage(self) -> None:
        try:
            self.client.images.remove(self.probeImage, force=True)
        except self.docker.errors.ImageNotFound:
            return

    async def test_anImageOnTheDaemonExists(self) -> None:
        """The case an unconditional pull gets wrong.

        A locally built or `oci_load`ed image is present and unpullable at the
        same time, which is why the caller needs to be able to ask.
        """
        self.assertIs(
            await self.adapter.async_imageExists(image=self.probeImage),
            True,
        )

    async def test_anImageTheDaemonDoesNotHaveDoesNotExist(self) -> None:
        """A name nothing has ever built, under a repository no registry serves."""
        absent = f"localhost/lumeflow-never-built-{uuid.uuid4().hex}:latest"
        self.assertIs(await self.adapter.async_imageExists(image=absent), False)

    async def test_theSameNameFlipsToFalseOnceTheImageIsRemoved(self) -> None:
        """True and False for one name: the answer is the daemon's, not the name's.

        An implementation that decided from the string would give the same
        answer both times, and would still satisfy the two tests above because
        they use different names.
        """
        self.assertIs(
            await self.adapter.async_imageExists(image=self.probeImage),
            True,
        )
        self.client.images.remove(self.probeImage, force=True)
        self.assertIs(
            await self.adapter.async_imageExists(image=self.probeImage),
            False,
        )

    async def test_aDeadDaemonSocketRaisesRatherThanAnsweringFalse(self) -> None:
        """The third outcome, against the real SDK and a real dead socket.

        This is the assertion that stops the three outcomes from being refactored
        back into two. There is no daemon at `_DEAD_SOCKET_TARGET`, so nothing is
        known about the image -- and `False` would be a claim.

        Note what is *not* being tested: `DockerClientAdapter.buildFromEnvironment`
        with a bogus `DOCKER_HOST` raises inside `docker.from_env()`, because the
        SDK probes `/version` while constructing the client. That failure never
        reaches `async_imageExists`. Pinning the API version moves the first
        request to the daemon into the call under test, which is the only
        arrangement in which this assertion is about this method.
        """
        deadClient = self.docker.DockerClient(
            base_url=_DEAD_SOCKET_TARGET,
            version=_PINNED_API_VERSION,
        )
        adapter = DockerClientAdapter(client=deadClient, requestTimeoutSeconds=10.0)
        self.addAsyncCleanup(adapter.async_close)
        with self.assertRaises(DockerApiError) as caught:
            await adapter.async_imageExists(image=self.probeImage)
        # Specifically not the not-found error -- but be clear about what that
        # does and does not pin. A dead socket raises
        # `requests.exceptions.ConnectionError`, which is outside the
        # `docker.errors` hierarchy altogether, so no widening *or* narrowing of
        # `_isNotFound` / `_isImageNotFound` can reach this case; only a broad
        # `except Exception` can. What this line rules out is a classifier that
        # decided a transport failure was an absence on some other grounds --
        # the message text, say, which contains "No such file or directory".
        # The not-found *taxonomy* is pinned by the 404 cases in
        # `docker_image_exists_test.py`, which is where a widened
        # `_isNotFound` actually goes red.
        self.assertNotIsInstance(caught.exception, DockerApiNotFoundError)
        self.assertEqual(caught.exception.details.phase, "image_exists")

    async def test_theSdkRaisesImageNotFoundForAnAbsentImage(self) -> None:
        """The fact the stub tests assume, measured here so they are not circular.

        `docker_image_exists_test.py` builds its 404s from the daemon's wire
        format and lets the SDK's own factory classify them. That is only
        meaningful if a live daemon really sends the body those fixtures use --
        so this asserts both halves: the class the SDK picks, and the phrase in
        the daemon's message that is the sole reason it picks it.
        """
        absent = f"localhost/lumeflow-never-built-{uuid.uuid4().hex}:latest"
        with self.assertRaises(self.docker.errors.ImageNotFound) as caught:
            self.client.images.get(absent)
        # `create_api_error_from_http_exception` promotes a 404 to
        # `ImageNotFound` only when the explanation contains one of four
        # phrases. If the daemon ever stopped saying "No such image", every 404
        # would arrive as a bare `NotFound` and `async_imageExists` would stop
        # answering `False` at all -- loudly, which is the right direction, but
        # this is where that change would first be visible.
        self.assertIn("No such image", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
