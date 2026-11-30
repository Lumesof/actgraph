"""Where a gke command's Google access token comes from (`core/google_access_token.py`).

gcloud is a stand-in (`$LUMECTL_GCLOUD_BIN`) that prints a token or fails as
`gcloud auth print-access-token` does when nobody is signed in; Application
Default Credentials are pointed at a file that does not exist
(`$GOOGLE_APPLICATION_CREDENTIALS`), which google-auth refuses before any
network call, so no real credential on the host is ever read.
"""

from __future__ import annotations

import argparse
import logging
import os
import stat
import tempfile
import unittest
from pathlib import Path

from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.core.google_access_token import (
    GCLOUD_BIN_ENV_VAR,
    gcloudAccessTokenForArgs,
    resolveGoogleAccessToken,
)
from lumecode.actgraph.lumectl.tests.local_state_isolation import runTests

logger = logging.getLogger(__name__)


class GoogleAccessTokenTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO)

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="google_access_token_test_")
        self.addCleanup(tmp.cleanup)
        self._dir = Path(tmp.name)
        self._calls = self._dir / "gcloud_calls"
        self._setEnv("GOOGLE_APPLICATION_CREDENTIALS", str(self._dir / "no-adc.json"))

    def _setEnv(self, name: str, value: str | None) -> None:
        previous = os.environ.get(name)
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value

        def restore() -> None:
            if previous is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = previous

        self.addCleanup(restore)

    def _fakeGcloud(self, *, exitCode: int, stdout: str = "", stderr: str = "") -> None:
        script = self._dir / "gcloud"
        script.write_text(
            "#!/bin/sh\n"
            f'echo "$@" >> "{self._calls}"\n'
            f"printf '%s' '{stdout}'\n"
            f"printf '%s\\n' '{stderr}' >&2\n"
            f"exit {exitCode}\n",
            encoding="utf-8",
        )
        script.chmod(script.stat().st_mode | stat.S_IXUSR)
        self._setEnv(GCLOUD_BIN_ENV_VAR, str(script))

    def test_aGivenTokenWinsAndGcloudIsNotRun(self) -> None:
        self._fakeGcloud(exitCode=0, stdout="from-gcloud")
        self.assertEqual(resolveGoogleAccessToken(given=" given ", purpose="test"), "given")
        self.assertFalse(self._calls.exists())

    def test_gcloudsTokenIsUsedWhenNoneIsGiven(self) -> None:
        self._fakeGcloud(exitCode=0, stdout="ya29.from-gcloud\n")
        self.assertEqual(resolveGoogleAccessToken(purpose="test"), "ya29.from-gcloud")
        self.assertEqual(self._calls.read_text().split(), ["auth", "print-access-token"])

    def test_withNoTokenAnywhereTheRefusalNamesEveryWayAndWhyEachFailed(self) -> None:
        self._fakeGcloud(
            exitCode=1, stderr="ERROR: (gcloud.auth.print-access-token) You do not currently have an active account selected."
        )

        with self.assertRaises(LumeCliError) as caught:
            resolveGoogleAccessToken(purpose="lumectl clusters delete of gke:mj-gke")

        error = caught.exception
        self.assertEqual(error.exitCode, ExitCode.configError)
        self.assertIn("lumectl clusters delete of gke:mj-gke needs a Google access token", error.message)
        for way in ("gcloud auth login", "gcloud auth application-default login", "--gcloud-access-token"):
            self.assertIn(way, error.message)
        self.assertIn("You do not currently have an active account selected", error.message)
        self.assertIn("Application Default Credentials", error.message)

    def test_aMissingGcloudFallsThroughToApplicationDefaultCredentials(self) -> None:
        self._setEnv(GCLOUD_BIN_ENV_VAR, str(self._dir / "no-such-gcloud"))
        with self.assertRaises(LumeCliError) as caught:
            resolveGoogleAccessToken(purpose="test")
        self.assertIn("gcloud could not be run", caught.exception.message)
        self.assertIn("no usable Application Default Credentials", caught.exception.message)

    def test_onlyAGkeCommandLooksForATokenAndAsksOnce(self) -> None:
        self._fakeGcloud(exitCode=0, stdout="ya29.once")

        local = argparse.Namespace(gcloud_access_token="")
        self.assertEqual(gcloudAccessTokenForArgs(local, provider="local", purpose="t"), "")
        self.assertFalse(self._calls.exists())

        gke = argparse.Namespace(gcloud_access_token="")
        self.assertEqual(gcloudAccessTokenForArgs(gke, provider="gke", purpose="t"), "ya29.once")
        self.assertEqual(gcloudAccessTokenForArgs(gke, provider="gke", purpose="t"), "ya29.once")
        self.assertEqual(len(self._calls.read_text().splitlines()), 1)


if __name__ == "__main__":
    runTests()
