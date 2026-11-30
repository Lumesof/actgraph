"""Tests for the protocol's one read-only question: is this image here already?

`async_imageExists` exists so a caller can stop pulling an image it already has.
The whole difficulty is that "no" and "I could not ask" are *different answers*,
and the Docker SDK offers them through doors that are easy to mistake for one.

There are two ways to collapse them, one obvious and one not:

1. Catch broadly and return `False`. Then a dead daemon is a missing image.
2. Catch *any* not-found and return `False`. This one looks correct and is not.
   `docker.errors.NotFound` is the **parent** class, and the SDK reaches for it
   for every 404 whose body does not name an image
   (`create_api_error_from_http_exception`, docker 7.2.0 `errors.py:22-38`, which
   promotes to `ImageNotFound` only for four explanation fragments). A
   `DOCKER_HOST` pointing at a proxy, an ingress or a stale port-forward answers
   404 to a route it does not have; read as absence, that is a claim about an
   image nobody asked anything about.

So the assertions here are arranged around the three-way distinction and around
that taxonomy, rather than around the happy path:

    present                              -> True
    404 that says the image is absent    -> False
    404 that says anything else          -> raises
    403 / 400 / 500 / dead socket / hang -> raises

`_buildSdkError` builds the daemon's own wire format and runs **the SDK's own
factory** over it, so which exception class each case produces is the SDK's
decision rather than the test's opinion of it. A test that constructed
`docker.errors.ImageNotFound` directly could not have caught the parent-class
bug, because it would never have produced the bare `NotFound` that triggers it.

What no stub can settle -- that a real daemon really answers this way -- is
pinned by `docker_image_exists_docker_test.py` against a live one.
"""

from __future__ import annotations

import http.server
import inspect
import json
import os
import shutil
import socketserver
import tempfile
import threading
import unittest

import docker
import requests

from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    DockerApi,
    DockerApiError,
    DockerApiNotFoundError,
    DockerApiTimeoutError,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_failure import (
    DockerFailureDetails,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_client_adapter import (
    DockerClientAdapter,
)
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import (
    FakeDockerApi,
    RaisingDockerApi,
)

#: The shape this whole track is about: a Bazel `oci_load` tag. Present on the
#: daemon, served by no registry.
_LOCAL_IMAGE = "localhost/lumeflow-even-odd-sync-sorter:latest"
_ABSENT_IMAGE = "localhost/lumeflow-nothing-ever-built-this:latest"
_REGISTRY_IMAGE = "127.0.0.1:32768/lumeflow-even-odd-sync-sorter:abc123"


def _buildSdkError(
    *,
    statusCode: int,
    body: str,
    reason: str,
    contentType: str = "application/json",
) -> docker.errors.APIError:
    """The exception the SDK produces for one daemon reply, chosen by the SDK.

    A real `requests.Response` carrying the daemon's own status, reason and
    body, put through `docker.errors.create_api_error_from_http_exception` --
    the same function every SDK call routes its HTTP errors through. The class
    that comes back is therefore the class production would see, not one the
    test picked.

    That indirection is the point of this helper. The bug these tests exist to
    pin is that `ImageNotFound` and `NotFound` are *not* interchangeable, and a
    test that instantiated the exception classes by hand would be choosing the
    answer to the question under test.
    """
    response = requests.Response()
    response.status_code = statusCode
    response._content = body.encode()  # noqa: SLF001 - the documented way to stub one
    response.encoding = "utf-8"
    response.reason = reason
    response.url = "http+docker://localhost/v1.55/images/probe/json"
    response.headers["Content-Type"] = contentType
    try:
        response.raise_for_status()
    except requests.exceptions.HTTPError as httpError:
        try:
            docker.errors.create_api_error_from_http_exception(httpError)
        except docker.errors.APIError as apiError:
            return apiError
    raise AssertionError(f"status {statusCode} did not produce an SDK error")


def buildImageNotFound() -> docker.errors.APIError:
    """A 404 whose body says the image is absent. The one case meaning `False`."""
    return _buildSdkError(
        statusCode=404,
        body=f'{{"message": "No such image: {_ABSENT_IMAGE}"}}',
        reason="Not Found",
    )


def buildUnroutedEndpointNotFound() -> docker.errors.APIError:
    """A 404 from something that is not answering about images.

    This is what a socket proxy, an ingress or a stale port-forward returns for
    a route it does not have, and the SDK renders it as a bare
    `docker.errors.NotFound`. It carries no information about any image.
    """
    return _buildSdkError(
        statusCode=404,
        body='{"message": "page not found"}',
        reason="Not Found",
    )


def buildProxyHtmlNotFound() -> docker.errors.APIError:
    """The same thing again, from a reverse proxy that answers in HTML."""
    return _buildSdkError(
        statusCode=404,
        body="<html><head><title>404 Not Found</title></head><body>nginx</body></html>",
        reason="Not Found",
        contentType="text/html",
    )


def buildDaemonUnreachable() -> requests.exceptions.ConnectionError:
    """What the SDK raises when the daemon socket is not there.

    Measured, not guessed: pointing a `docker.DockerClient` at a unix socket
    path that does not exist and calling `images.get` produces exactly this,
    with this message. Note that it is a `requests` transport error and not a
    `docker.errors` class at all -- so no widening of the `docker.errors`
    hierarchy reaches it, and only a broad `except Exception` can lose it.
    """
    return requests.exceptions.ConnectionError(
        "('Connection aborted.', FileNotFoundError(2, 'No such file or directory'))"
    )


class _StubSdkImage:
    def __init__(self, name: str) -> None:
        self.id = f"sha256:{'0' * 64}"
        self.tags = [name]


class _StubImageCollection:
    """`client.images`, with a `get` that answers the way the daemon does.

    The signature mirrors the real `docker.models.images.ImageCollection.get`,
    which takes `name` positional-or-keyword. It is not tightened to
    keyword-only: an adapter calling it positionally would work perfectly well
    in production, so a stub that rejected one would be asserting a house style
    rather than a contract.

    `raises` is a real SDK or transport exception instance, not a sentinel. The
    thing under test is which *class* the adapter treats as absence, and a test
    that invented its own exception type would prove only that the adapter
    catches the type the test made up.
    """

    def __init__(
        self,
        *,
        present: set[str],
        raises: BaseException | None = None,
    ) -> None:
        self._present = present
        self._raises = raises
        self.getCalls: list[str] = []
        self.blockUntil: threading.Event | None = None

    def get(self, name: str) -> _StubSdkImage:
        self.getCalls.append(name)
        if self.blockUntil is not None:
            self.blockUntil.wait(30.0)
        if self._raises is not None:
            raise self._raises
        if name not in self._present:
            raise buildImageNotFound()
        return _StubSdkImage(name)


class _StubDockerClient:
    def __init__(self, images: _StubImageCollection) -> None:
        self.images = images

    def close(self) -> None:
        return


class SdkErrorTaxonomyTests(unittest.TestCase):
    """What the SDK actually returns for each reply. The premise of everything below.

    Asserted separately from the adapter so that a change in docker-py's
    classification shows up here, as a statement about the SDK, rather than as a
    puzzling adapter failure. `docker_image_exists_docker_test` confirms the
    live daemon really sends the body in the first row.
    """

    def test_a404NamingTheImageIsImageNotFound(self) -> None:
        self.assertIsInstance(buildImageNotFound(), docker.errors.ImageNotFound)

    def test_a404FromAnUnroutedEndpointIsOnlyTheParentClass(self) -> None:
        """The finding this whole file turns on.

        `NotFound` and not `ImageNotFound`, so a check written against the
        parent -- which is what `DockerClientAdapter._isNotFound` tests -- would
        accept it as an answer about an image.
        """
        error = buildUnroutedEndpointNotFound()
        self.assertIsInstance(error, docker.errors.NotFound)
        self.assertNotIsInstance(error, docker.errors.ImageNotFound)

    def test_a404HtmlErrorPageIsOnlyTheParentClass(self) -> None:
        error = buildProxyHtmlNotFound()
        self.assertIsInstance(error, docker.errors.NotFound)
        self.assertNotIsInstance(error, docker.errors.ImageNotFound)

    def test_otherStatusesAreNeitherKindOfNotFound(self) -> None:
        """403, 400 and 500 never reach the not-found branch at all."""
        for statusCode, body, reason in (
            (403, '{"message": "request denied by socket proxy"}', "Forbidden"),
            (400, '{"message": "client version 1.41 is too old"}', "Bad Request"),
            (500, '{"message": "internal server error"}', "Internal Server Error"),
        ):
            with self.subTest(statusCode=statusCode):
                error = _buildSdkError(
                    statusCode=statusCode, body=body, reason=reason
                )
                # `assertIsInstance(..., APIError)` here could not fail --
                # `_buildSdkError` returns one by construction. `type(...) is`
                # is a real claim: the factory picks the base class outright
                # rather than any subclass, so a future docker-py that added,
                # say, a `Forbidden` subclass would surface here.
                self.assertIs(type(error), docker.errors.APIError)
                self.assertNotIsInstance(error, docker.errors.NotFound)


class DockerClientAdapterImageExistsTests(unittest.IsolatedAsyncioTestCase):
    """The adapter's mapping from SDK exceptions onto the three outcomes."""

    def _buildAdapter(
        self,
        *,
        present: set[str] | None = None,
        raises: BaseException | None = None,
        requestTimeoutSeconds: float = 5.0,
    ) -> DockerClientAdapter:
        images = _StubImageCollection(
            present=set() if present is None else present,
            raises=raises,
        )
        self.images = images
        adapter = DockerClientAdapter(
            client=_StubDockerClient(images),
            requestTimeoutSeconds=requestTimeoutSeconds,
        )
        self.addAsyncCleanup(adapter.async_close)
        return adapter

    async def test_aPresentImageIsTrue(self) -> None:
        adapter = self._buildAdapter(present={_LOCAL_IMAGE})
        self.assertIs(await adapter.async_imageExists(image=_LOCAL_IMAGE), True)

    async def test_anImageTheDaemonReportsMissingIsFalse(self) -> None:
        """A 404 that names the image, and only that, becomes `False`."""
        adapter = self._buildAdapter(present={_LOCAL_IMAGE})
        self.assertIs(await adapter.async_imageExists(image=_ABSENT_IMAGE), False)

    async def test_theDaemonIsAskedForTheNamedImage(self) -> None:
        """The answer comes from the daemon, not from parsing the name.

        Without this, an implementation that returned `False` for anything
        beginning `localhost/` would pass every other assertion in this class.
        """
        adapter = self._buildAdapter(present={_LOCAL_IMAGE})
        await adapter.async_imageExists(image=_LOCAL_IMAGE)
        await adapter.async_imageExists(image=_ABSENT_IMAGE)
        self.assertEqual(self.images.getCalls, [_LOCAL_IMAGE, _ABSENT_IMAGE])

    async def test_a404FromAnUnroutedEndpointRaisesRatherThanAnsweringFalse(
        self,
    ) -> None:
        """The bug a `NotFound`-based check would have: a 404 is not an answer.

        `DOCKER_HOST` pointing at a socket proxy, an ingress or a stale
        port-forward gets a 404 for a route that does not exist. Nothing about
        any image has been established, so `False` would be an invention -- and
        an especially expensive one, because the caller would then pull, the
        pull would 404 the same way, and the reported cause would be a registry
        error about an image nobody looked for.

        This is the assertion the parent-class check cannot pass: the SDK class
        here is `docker.errors.NotFound`, so `_isNotFound` matches it and only
        `_isImageNotFound` rejects it.
        """
        adapter = self._buildAdapter(raises=buildUnroutedEndpointNotFound())
        with self.assertRaises(DockerApiError) as caught:
            await adapter.async_imageExists(image=_LOCAL_IMAGE)
        # Re-typed on the way out: this is not an absence, so it must not wear
        # the type that says one. See the method's docstring.
        self.assertNotIsInstance(caught.exception, DockerApiNotFoundError)
        self.assertEqual(caught.exception.details.phase, "image_exists")

    async def test_a404HtmlErrorPageRaisesRatherThanAnsweringFalse(self) -> None:
        """The same case with a body that is not even JSON.

        Worth its own assertion because the explanation the SDK matches on comes
        from `response.text` when the body will not parse, and an HTML error
        page is what a reverse proxy in front of a dead upstream actually sends.
        """
        adapter = self._buildAdapter(raises=buildProxyHtmlNotFound())
        with self.assertRaises(DockerApiError) as caught:
            await adapter.async_imageExists(image=_LOCAL_IMAGE)
        self.assertNotIsInstance(caught.exception, DockerApiNotFoundError)

    async def test_theClassificationSurvivesTheReTyping(self) -> None:
        """Downgrading the type must not cost the diagnosis.

        The non-image 404 is re-raised as a plain `DockerApiError`, and the
        whole point of doing that rather than swallowing it is that the operator
        reading the log still gets the daemon's own words.
        """
        adapter = self._buildAdapter(raises=buildUnroutedEndpointNotFound())
        with self.assertRaises(DockerApiError) as caught:
            await adapter.async_imageExists(image=_LOCAL_IMAGE)
        self.assertEqual(caught.exception.details.causeType, "NotFound")
        self.assertEqual(caught.exception.details.statusCode, "HTTP_404")
        self.assertIn("page not found", caught.exception.details.message)

    async def test_theCategoryDoesNotClaimTheImageWasMissing(self) -> None:
        """The same lie as the exception type, one field down -- and it is the
        field an operator actually reads.

        `classifyDockerFailure` matches the bare substring `"not found"`, and
        every 404 body contains it, so an unrebuilt classification arrives
        saying `category=image_not_found retryable=true` about a server that was
        never asked about an image. `local_executor` logs
        `category={exc.details.category}`, so that is what a human would be
        handed while debugging a stale port-forward.

        Asserted for both 404 shapes, because they reach the marker by different
        routes: the JSON body through `response.json()["message"]`, the HTML one
        through the `response.text` fallback. Fixing only the JSON path would
        leave the second reporting `image_not_found`.
        """
        for name, sdkError in (
            ("json body", buildUnroutedEndpointNotFound()),
            ("html error page", buildProxyHtmlNotFound()),
        ):
            with self.subTest(body=name):
                adapter = self._buildAdapter(raises=sdkError)
                with self.assertRaises(DockerApiError) as caught:
                    await adapter.async_imageExists(image=_LOCAL_IMAGE)
                details = caught.exception.details
                self.assertEqual(details.category, "unknown")
                self.assertFalse(details.retryable)
                # Still the honest 404 underneath: the rebuild replaces the two
                # derived fields and nothing else.
                self.assertEqual(details.causeType, "NotFound")
                self.assertEqual(details.statusCode, "HTTP_404")

    async def test_aNotFoundWithNoCauseRaisesRatherThanAnsweringFalse(self) -> None:
        """The `__cause__ is None` guard, which nothing else reaches.

        `_async_call` has a passthrough -- `except DockerApiError: raise` --
        that re-raises an already-classified error from the client *unchanged*,
        so its `__cause__` is `None` rather than an SDK exception. Every
        production path today arrives with a cause, which is exactly why this
        guard could be deleted without any other test noticing.

        `_isImageNotFound(None)` must be `False`, so the method raises. That is
        the safe direction and the one the whole fix rests on: a `False` here
        would be asserting absence from an exception that carries no evidence
        of it at all.
        """
        adapter = self._buildAdapter(
            raises=DockerApiNotFoundError(
                DockerFailureDetails(
                    phase="image_exists",
                    category="unknown",
                    retryable=False,
                    message="No such image: something that never touched the SDK",
                )
            ),
        )
        with self.assertRaises(DockerApiError) as caught:
            await adapter.async_imageExists(image=_LOCAL_IMAGE)
        self.assertIsNone(caught.exception.__cause__.__cause__)
        self.assertNotIsInstance(caught.exception, DockerApiNotFoundError)

    async def test_anUnreachableDaemonRaisesRatherThanAnsweringFalse(self) -> None:
        """A dead socket is not an absent image.

        Note that this one is not about the `docker.errors` hierarchy at all:
        the SDK raises a `requests.exceptions.ConnectionError`, which no
        widening or narrowing of `_isNotFound` / `_isImageNotFound` can reach.
        It is the broad-`except` guard, and nothing else.
        """
        adapter = self._buildAdapter(raises=buildDaemonUnreachable())
        with self.assertRaises(DockerApiError) as caught:
            await adapter.async_imageExists(image=_LOCAL_IMAGE)
        self.assertNotIsInstance(caught.exception, DockerApiNotFoundError)
        self.assertEqual(caught.exception.details.phase, "image_exists")

    async def test_aPermissionErrorRaisesRatherThanAnsweringFalse(self) -> None:
        """The other undeterminable case: the socket refuses us.

        A daemon that will not let this process talk to it knows nothing about
        which images are on disk, and neither do we.
        """
        adapter = self._buildAdapter(
            raises=docker.errors.DockerException(
                "Error while fetching server API version: "
                "('Connection aborted.', PermissionError(13, 'Permission denied'))"
            ),
        )
        with self.assertRaises(DockerApiError) as caught:
            await adapter.async_imageExists(image=_LOCAL_IMAGE)
        self.assertNotIsInstance(caught.exception, DockerApiNotFoundError)
        self.assertEqual(caught.exception.details.category, "permission_denied")

    async def test_aWedgedDaemonTimesOutRatherThanAnsweringFalse(self) -> None:
        """It goes through `_async_call`, so the check cannot hang a launch.

        A direct, unwrapped `images.get` would block the event loop for as long
        as the daemon felt like, and no assertion about `True`/`False` would
        notice.
        """
        released = threading.Event()
        self.addCleanup(released.set)
        adapter = self._buildAdapter(
            present={_LOCAL_IMAGE},
            requestTimeoutSeconds=0.05,
        )
        self.images.blockUntil = released
        with self.assertRaises(DockerApiTimeoutError) as caught:
            await adapter.async_imageExists(image=_LOCAL_IMAGE)
        self.assertEqual(caught.exception.operation, "image_exists")

    async def test_theThreeOutcomesAreThreeAndNotTwo(self) -> None:
        """The summary assertion: present, absent, and undeterminable differ.

        Written as one test because the property is that no two of the three
        collapse. Any implementation that answers a `bool` for all three -- the
        broad-`except` bug -- fails here even if it gets the first two right,
        and so does one that answers a `bool` for the non-image 404.
        """
        answering = self._buildAdapter(present={_LOCAL_IMAGE})
        self.assertIs(await answering.async_imageExists(image=_LOCAL_IMAGE), True)
        self.assertIs(await answering.async_imageExists(image=_ABSENT_IMAGE), False)

        for silent in (
            self._buildAdapter(raises=buildDaemonUnreachable()),
            self._buildAdapter(raises=buildUnroutedEndpointNotFound()),
        ):
            with self.assertRaises(DockerApiError):
                await silent.async_imageExists(image=_ABSENT_IMAGE)


class _NotADaemonHandler(http.server.BaseHTTPRequestHandler):
    """404s every route, the way a proxy or an ingress answers what it lacks."""

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler's name
        body = json.dumps({"message": "page not found"}).encode()
        self.send_response(404, "Not Found")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        """Silence the server's stderr access log; the test asserts on responses."""
        return


class NotADaemonEndToEndTests(unittest.IsolatedAsyncioTestCase):
    """`DOCKER_HOST` pointed at something that is not Docker, over a real socket.

    The stub-client cases above hand the adapter a pre-built SDK exception,
    which proves the mapping but skips the transport. This one runs the whole
    path -- real `requests` connection, real HTTP 404, real
    `create_api_error_from_http_exception` -- against an HTTP server that is not
    a daemon, because that is the production shape of the bug: a stale
    port-forward, an ingress, a socket proxy that 404s an unpermitted route.

    No Docker daemon is involved; the target is a loopback port this test owns.
    """

    async def asyncSetUp(self) -> None:
        self.server = http.server.ThreadingHTTPServer(
            ("127.0.0.1", 0), _NotADaemonHandler
        )
        self.serverThread = threading.Thread(
            target=self.server.serve_forever,
            name="not-a-daemon",
            daemon=True,
        )
        self.serverThread.start()
        self.addCleanup(self.serverThread.join, 10.0)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

        # Pinned so the client does not probe `/version` while constructing --
        # that probe would 404 too, and the failure would be the constructor's
        # rather than this method's. Same reasoning as the dead-socket case in
        # `docker_image_exists_docker_test.py`.
        self.client = docker.DockerClient(
            base_url=f"tcp://127.0.0.1:{self.server.server_address[1]}",
            version="1.41",
        )
        self.adapter = DockerClientAdapter(
            client=self.client,
            requestTimeoutSeconds=10.0,
        )
        self.addAsyncCleanup(self.adapter.async_close)

    async def test_aNonDaemon404RaisesRatherThanAnsweringFalse(self) -> None:
        """End to end, and this is the assertion the parent-class check fails.

        Everything a 404 from here tells us is that the server does not route
        `/images/.../json`. Answering `False` would convert "this is not a
        Docker daemon" into "your image is missing", and the caller's pull would
        then 404 identically and report a registry problem.
        """
        with self.assertRaises(DockerApiError) as caught:
            await self.adapter.async_imageExists(image=_LOCAL_IMAGE)
        self.assertNotIsInstance(caught.exception, DockerApiNotFoundError)
        self.assertEqual(caught.exception.details.phase, "image_exists")
        self.assertEqual(caught.exception.details.causeType, "NotFound")

    async def test_theSdkReallyProducesTheParentClassHere(self) -> None:
        """The premise, measured on this same live socket rather than assumed.

        Without this, the test above could be passing because of some unrelated
        transport failure rather than because a bare `NotFound` reached the
        adapter and was refused.
        """
        with self.assertRaises(docker.errors.NotFound) as caught:
            self.client.images.get(_LOCAL_IMAGE)
        self.assertNotIsInstance(caught.exception, docker.errors.ImageNotFound)


class FakeDockerApiImageExistsTests(unittest.IsolatedAsyncioTestCase):
    async def test_anImageOnTheLocalDaemonExists(self) -> None:
        api = FakeDockerApi(locallyPresentImages={_LOCAL_IMAGE})
        self.assertIs(await api.async_imageExists(image=_LOCAL_IMAGE), True)

    async def test_anImageNotOnTheLocalDaemonDoesNotExist(self) -> None:
        api = FakeDockerApi(locallyPresentImages={_LOCAL_IMAGE})
        self.assertIs(await api.async_imageExists(image=_ABSENT_IMAGE), False)

    async def test_theDefaultIsAnEmptyDaemonSoExistingCallersStillPull(self) -> None:
        """The default has to preserve what every other test in this package asserts.

        Every construction site that predates this field omits it -- stated
        that way rather than as a count, because a number in a docstring goes
        stale silently and this package has already carried one that did. If the
        bare fake answered "present", then the first caller written as
        `if not exists: pull` would stop pulling under all of them, including
        the ordering assertion in `local_executor_sidecar_test`, which would go
        red for a reason that has nothing to do with what it is testing.
        """
        api = FakeDockerApi()
        self.assertIs(await api.async_imageExists(image=_LOCAL_IMAGE), False)

    async def test_aLocallyLoadedImageIsPresentAndUnpullable(self) -> None:
        """The state this whole capability exists for, and the reason for two fields.

        A Bazel `oci_load` tag is on the daemon and in no registry. One field
        could not express it: in the set both succeed, out of it both fail. This
        combination is the input `StandaloneOperatorTestDriver` actually hands
        the executor, so a fake that could not hold it could not host a test of
        the behaviour being built.
        """
        api = FakeDockerApi(
            availableImages=set(),
            locallyPresentImages={_LOCAL_IMAGE},
        )
        self.assertIs(await api.async_imageExists(image=_LOCAL_IMAGE), True)
        with self.assertRaises(DockerApiError):
            await api.async_pullImage(image=_LOCAL_IMAGE)

    async def test_beingServableByARegistryIsNotBeingPresentLocally(self) -> None:
        """The converse, which is the ordinary case: pullable, not yet pulled."""
        api = FakeDockerApi(availableImages={_REGISTRY_IMAGE})
        self.assertIs(await api.async_imageExists(image=_REGISTRY_IMAGE), False)
        await api.async_pullImage(image=_REGISTRY_IMAGE)

    async def test_aSuccessfulPullMakesTheImageLocallyPresent(self) -> None:
        """After a pull, a check must say the image is there.

        Otherwise the fake can describe a sequence no daemon can produce, and a
        caller that pulls once and skips thereafter would be indistinguishable
        from one that pulls on every reconcile.
        """
        api = FakeDockerApi(availableImages={_REGISTRY_IMAGE})
        self.assertIs(await api.async_imageExists(image=_REGISTRY_IMAGE), False)
        await api.async_pullImage(image=_REGISTRY_IMAGE)
        self.assertIs(await api.async_imageExists(image=_REGISTRY_IMAGE), True)

    async def test_aFailedPullLeavesTheImageAbsent(self) -> None:
        api = FakeDockerApi(availableImages=set())
        with self.assertRaises(DockerApiError):
            await api.async_pullImage(image=_REGISTRY_IMAGE)
        self.assertIs(await api.async_imageExists(image=_REGISTRY_IMAGE), False)

    async def test_theCheckIsRecordedInTheCallLog(self) -> None:
        """Recorded, so a later unit can assert it happened *before* the pull.

        The orderings this package asserts are read out of `calls`; a check that
        left no trace would make "checked, then pulled" indistinguishable from
        "pulled without checking".
        """
        api = FakeDockerApi(locallyPresentImages={_LOCAL_IMAGE})
        await api.async_imageExists(image=_LOCAL_IMAGE)
        self.assertEqual(api.calls, [("image_exists", _LOCAL_IMAGE)])

    async def test_anInjectedFailureRaisesRatherThanAnsweringFalse(self) -> None:
        """The fake can express the third outcome, through the usual hook."""
        api = FakeDockerApi(locallyPresentImages={_LOCAL_IMAGE})
        api.failNext("image_exists", DockerApiTimeoutError(
            operation="image_exists", timeoutSeconds=1.0
        ))
        with self.assertRaises(DockerApiTimeoutError):
            await api.async_imageExists(image=_LOCAL_IMAGE)


class RaisingDockerApiImageExistsTests(unittest.IsolatedAsyncioTestCase):
    async def test_itRaisesRatherThanAnsweringFalse(self) -> None:
        """The fake for a daemon that cannot be reached must not say "absent".

        `RaisingDockerApi` stands in for exactly the condition `False` must
        never describe. A version that returned `False` here would hand every
        negative wiring test the wrong one of the three outcomes.
        """
        with self.assertRaises(DockerApiTimeoutError) as caught:
            await RaisingDockerApi().async_imageExists(image=_LOCAL_IMAGE)
        self.assertEqual(caught.exception.operation, "image_exists")


def _protocolMethodNames() -> list[str]:
    """Every `async_` method `DockerApi` declares, read off the Protocol itself.

    Derived rather than listed, so a method added to the protocol is checked
    against every implementation without anybody remembering to extend a
    literal here.
    """
    return sorted(name for name in vars(DockerApi) if name.startswith("async_"))


class ProtocolSignatureConformanceTests(unittest.IsolatedAsyncioTestCase):
    """Every implementation declares every protocol method with its signature.

    Deliberately *not* another `isinstance` check: `docker_list_by_labels_test`
    already asserts that all three implementations satisfy the runtime-checkable
    protocol, and a second copy of that under a second `ProtocolConformanceTests`
    class in the same package would be a trap for whoever greps for it.

    What this adds instead is the half `isinstance` cannot do. A
    `runtime_checkable` protocol compares attribute *names*, so a fake that grew
    `async_imageExists(self, image)` positionally, or returning something other
    than `bool`, satisfies `isinstance` and still fails at the call site. This
    moves with the protocol automatically: nothing here names a method.

    What it cannot catch, and does not claim: the comparison reads the
    implementations against `DockerApi`, so deleting a method from `DockerApi`
    itself leaves it green.
    """

    def _buildImplementations(self) -> list[object]:
        adapter = DockerClientAdapter(
            client=_StubDockerClient(_StubImageCollection(present=set())),
        )
        self.addAsyncCleanup(adapter.async_close)
        return [FakeDockerApi(), RaisingDockerApi(), adapter]

    async def test_everyImplementationMatchesTheProtocolSignature(self) -> None:
        """Same parameters, same keyword-only-ness, same annotations."""
        methodNames = _protocolMethodNames()
        # Not vacuous: an empty derivation would make every subTest below pass
        # while checking nothing, and `async_imageExists` in particular has to
        # be in the set for this class to be testing this PR at all.
        self.assertIn("async_imageExists", methodNames)
        for methodName in methodNames:
            expected = inspect.signature(getattr(DockerApi, methodName))
            for implementation in self._buildImplementations():
                with self.subTest(
                    implementation=type(implementation).__name__,
                    method=methodName,
                ):
                    self.assertEqual(
                        inspect.signature(getattr(type(implementation), methodName)),
                        expected,
                    )


class DockerClientAdapterTimeoutDefaultsTests(unittest.IsolatedAsyncioTestCase):
    """Docker calls are bounded in minutes, because a loaded daemon is slow.

    Every other adapter test passes its own `requestTimeoutSeconds`, so the
    default could drop back to 30 seconds -- the value that failed every
    operator of a healthy CI run on `create_container` -- with the whole suite
    green. These pin the default through the real constructors.
    """

    async def test_dockerCallsDefaultToAtLeastThreeMinutes(self) -> None:
        adapter = DockerClientAdapter(
            client=_StubDockerClient(_StubImageCollection(present=set(), raises=None))
        )
        self.addAsyncCleanup(adapter.async_close)
        self.assertGreaterEqual(adapter.getRequestTimeoutSeconds(), 180.0)

    def test_aPullTimeoutShorterThanTheRequestTimeoutIsRefused(self) -> None:
        """The SDK client's HTTP timeout is the pull timeout, so it must be longer.

        Refused before any client is built, so this needs no daemon.
        """
        with self.assertRaises(ValueError) as caught:
            DockerClientAdapter.buildFromEnvironment(
                requestTimeoutSeconds=700.0,
                pullTimeoutSeconds=600.0,
            )
        self.assertIn("pullTimeoutSeconds=600.0", str(caught.exception))
        self.assertIn("requestTimeoutSeconds=700.0", str(caught.exception))

    async def test_theDefaultSdkClientTimeoutOutlastsTheDefaultRequestTimeout(
        self,
    ) -> None:
        """`buildFromEnvironment`'s default HTTP timeout must not cut a call short.

        The SDK's own timeout bounds each blocking HTTP request, so if it sat
        below the request timeout the SDK would abort a call `_async_call` was
        still prepared to wait for. Built through the production constructor
        against a socket this test owns, which answers the one `/version` probe
        `docker.from_env` makes while constructing.
        """
        socketDir = tempfile.mkdtemp(prefix="docker-version-")
        self.addCleanup(shutil.rmtree, socketDir, True)
        socketPath = os.path.join(socketDir, "docker.sock")
        server = _UnixHttpServer(socketPath, _VersionOnlyDaemonHandler)
        serverThread = threading.Thread(
            target=server.serve_forever,
            name="version-only-daemon",
            daemon=True,
        )
        serverThread.start()
        self.addCleanup(serverThread.join, 10.0)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        previousHost = os.environ.get("DOCKER_HOST")
        os.environ["DOCKER_HOST"] = f"unix://{socketPath}"
        try:
            adapter = DockerClientAdapter.buildFromEnvironment()
        finally:
            if previousHost is None:
                os.environ.pop("DOCKER_HOST", None)
            else:
                os.environ["DOCKER_HOST"] = previousHost
        self.addAsyncCleanup(adapter.async_close)
        self.assertGreaterEqual(adapter.getRequestTimeoutSeconds(), 180.0)
        self.assertGreaterEqual(
            adapter._client.api.timeout,
            adapter.getRequestTimeoutSeconds(),
        )


class _UnixHttpServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


class _VersionOnlyDaemonHandler(http.server.BaseHTTPRequestHandler):
    """Answers `GET /version` the way a daemon does, and nothing else."""

    def address_string(self) -> str:
        return "unix"

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler's name
        if not self.path.endswith("/version"):
            self.send_error(404)
            return
        body = json.dumps({"ApiVersion": "1.41", "Version": "test"}).encode()
        self.send_response(200, "OK")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        """Silence the server's stderr access log; the test asserts on the client."""
        return

if __name__ == "__main__":
    unittest.main()
