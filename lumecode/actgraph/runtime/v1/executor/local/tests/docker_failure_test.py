"""Unit tests for the extracted Docker failure taxonomy."""

from __future__ import annotations

import unittest

from lumecode.actgraph.runtime.v1.executor.local import docker_failure


class _FakeResponse:
    def __init__(self, *, statusCode: int, payload=None, text: str = "", reason: str = ""):
        self.status_code = statusCode
        self._payload = payload
        self.text = text
        self.reason = reason

    def json(self):
        if self._payload is None:
            raise ValueError("no json body")
        return self._payload


class _FakeApiError(RuntimeError):
    def __init__(self, message: str, *, response=None):
        super().__init__(message)
        self.response = response


class DockerFailureClassificationTests(unittest.TestCase):
    def test_missingImageIsRetryable(self) -> None:
        details = docker_failure.classifyDockerFailure(
            phase="create_container",
            exc=_FakeApiError("No such image: registry.example/op:1"),
        )
        self.assertEqual(details.category, docker_failure.CATEGORY_IMAGE_NOT_FOUND)
        self.assertTrue(details.retryable)

    def test_authFailureIsNotRetryable(self) -> None:
        details = docker_failure.classifyDockerFailure(
            phase="pull_image",
            exc=_FakeApiError("Head ...: unauthorized: authentication failed"),
        )
        self.assertEqual(details.category, docker_failure.CATEGORY_AUTH)
        self.assertFalse(details.retryable)

    def test_permissionDeniedIsNotRetryable(self) -> None:
        details = docker_failure.classifyDockerFailure(
            phase="create_container",
            exc=_FakeApiError("error while creating mount source: permission denied"),
        )
        self.assertEqual(details.category, docker_failure.CATEGORY_PERMISSION_DENIED)
        self.assertFalse(details.retryable)

    def test_retryableErrnoIsTransport(self) -> None:
        details = docker_failure.classifyDockerFailure(
            phase="inspect_container",
            exc=_FakeApiError("connection failure errno=111 while dialing"),
        )
        self.assertEqual(details.category, docker_failure.CATEGORY_TRANSPORT)
        self.assertTrue(details.retryable)
        self.assertEqual(details.errno, 111)

    def test_invalidRequestIsNotRetryable(self) -> None:
        details = docker_failure.classifyDockerFailure(
            phase="create_container",
            exc=_FakeApiError("invalid argument: bad group id"),
        )
        self.assertEqual(details.category, docker_failure.CATEGORY_INVALID_REQUEST)
        self.assertFalse(details.retryable)

    def test_unclassifiedFailureIsUnknownAndNotRetryable(self) -> None:
        details = docker_failure.classifyDockerFailure(
            phase="start_container",
            exc=_FakeApiError("something nobody has seen before"),
        )
        self.assertEqual(details.category, docker_failure.CATEGORY_UNKNOWN)
        self.assertFalse(details.retryable)

    def test_causeTypeIsCarried(self) -> None:
        details = docker_failure.classifyDockerFailure(
            phase="pull_image",
            exc=_FakeApiError("boom"),
        )
        self.assertEqual(details.causeType, "_FakeApiError")


class DockerHttpExtractionTests(unittest.TestCase):
    def test_httpStatusIsReadOffAChainedResponse(self) -> None:
        inner = _FakeApiError("inner", response=_FakeResponse(statusCode=409))
        outer = RuntimeError("outer")
        outer.__cause__ = inner
        self.assertEqual(docker_failure.extractDockerHttpStatus(outer), "HTTP_409")

    def test_missingResponseYieldsNoStatus(self) -> None:
        self.assertIsNone(docker_failure.extractDockerHttpStatus(RuntimeError("x")))

    def test_daemonJsonMessageBeatsStrOfException(self) -> None:
        exc = _FakeApiError(
            "generic wrapper text",
            response=_FakeResponse(
                statusCode=404,
                payload={"message": "No such container: abc"},
            ),
        )
        self.assertEqual(
            docker_failure.formatDockerLaunchException(exc),
            "No such container: abc",
        )

    def test_responseTextIsUsedWhenJsonIsAbsent(self) -> None:
        exc = _FakeApiError(
            "wrapper",
            response=_FakeResponse(statusCode=500, text="internal server error"),
        )
        self.assertEqual(
            docker_failure.formatDockerLaunchException(exc),
            "internal server error",
        )

    def test_exceptionChainDoesNotLoopForever(self) -> None:
        first = RuntimeError("a")
        second = RuntimeError("b")
        first.__cause__ = second
        second.__cause__ = first
        self.assertEqual(len(docker_failure.iterExceptionChain(first)), 2)


class DockerRetryDelayTests(unittest.TestCase):
    def test_zeroBackoffMeansNoDelay(self) -> None:
        self.assertEqual(
            docker_failure.computeDockerRetryDelaySeconds(attemptIndex=3, backoffMs=0),
            0.0,
        )

    def test_delayGrowsExponentiallyFromTheFirstAttempt(self) -> None:
        self.assertEqual(
            docker_failure.computeDockerRetryDelaySeconds(attemptIndex=1, backoffMs=1000),
            1.0,
        )
        self.assertEqual(
            docker_failure.computeDockerRetryDelaySeconds(attemptIndex=2, backoffMs=1000),
            2.0,
        )

    def test_delayIsCapped(self) -> None:
        self.assertEqual(
            docker_failure.computeDockerRetryDelaySeconds(
                attemptIndex=20,
                backoffMs=1000,
            ),
            docker_failure.MAX_RETRY_DELAY_MS / 1000.0,
        )


class DockerMessageMarkerTests(unittest.TestCase):
    def test_nameConflictIsRecognized(self) -> None:
        self.assertTrue(
            docker_failure.isDockerNameConflictFailure(
                'Conflict. The container name "/lf-op-a-b" is already in use by '
                'container "abc".'
            )
        )

    def test_alreadyRunningIsRecognized(self) -> None:
        self.assertTrue(
            docker_failure.isDockerAlreadyRunningFailure("container is already running")
        )

    def test_missingImageMarkersAreCaseInsensitive(self) -> None:
        self.assertTrue(docker_failure.shouldAutoPullDockerImage("No Such Image: x"))


if __name__ == "__main__":
    unittest.main()
