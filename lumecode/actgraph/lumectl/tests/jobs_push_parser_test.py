"""`lumectl jobs push`'s command line: its flags, its LORe URL and what it refuses.

Through the real root parser (`buildParser`) and `runCli`, with no servers: every
case here is refused or resolved before a token is minted or LORe is asked.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import logging
import os
import tempfile
import unittest

from lumecode.actgraph.lumectl.core.cli_root import buildParser, runCli
from lumecode.actgraph.lumectl.core.environments import DEV_DOMAIN_ENV_VAR
from lumecode.actgraph.lumectl.core.errors import ExitCode, LumeCliError
from lumecode.actgraph.lumectl.jobs.push import LORE_URL_ENV_VAR, resolveLoreUrl
from lumecode.actgraph.local_state.local_state import CONFIG_DIR_ENV_VAR

_PUSH = [
    "jobs",
    "push",
    "--dag-file",
    "/d.json",
    "--lore-instance",
    "acme",
    "--job-name",
    "nightly",
]


class JobsPushParserTest(unittest.TestCase):
    def setUp(self) -> None:
        self._parser = buildParser()

    def _parse(self, argv: list[str]) -> argparse.Namespace:
        return self._parser.parse_args(argv)

    def _usageError(self, argv: list[str]) -> tuple[int, str]:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            runCli(argv)
        return raised.exception.code, stderr.getvalue()

    def test_parsesTheFlags(self) -> None:
        parsed = self._parse([*_PUSH, "--tag", "v1", "--lore-url", "unix:///tmp/lore.sock"])

        self.assertEqual(parsed.commandPath, "jobs push")
        self.assertEqual(
            (parsed.dag_file, parsed.lore_instance, parsed.job_name, parsed.tag, parsed.lore_url),
            ("/d.json", "acme", "nightly", "v1", "unix:///tmp/lore.sock"),
        )

    def test_tagAndLoreUrlDefaultToUnset(self) -> None:
        parsed = self._parse(_PUSH)

        self.assertIsNone(parsed.tag)
        self.assertIsNone(parsed.lore_url)

    def test_eachRequiredFlagIsAUsageError(self) -> None:
        for flag in ("--dag-file", "--lore-instance", "--job-name"):
            with self.subTest(flag=flag):
                index = _PUSH.index(flag)
                argv = _PUSH[:index] + _PUSH[index + 2 :]
                code, stderr = self._usageError(argv)
                self.assertEqual(code, 2)
                self.assertIn(flag, stderr)

    def test_pushTakesNoClusterSelection(self) -> None:
        """`jobs push` reaches LORe only: no `--cluster`, `--provider` or `--cluster-id`."""
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout), self.assertRaises(SystemExit) as raised:
            self._parse(["jobs", "push", "--help"])
        self.assertEqual(raised.exception.code, 0)
        helpText = stdout.getvalue()
        self.assertIn("--lore-instance", helpText)
        for flag in ("--cluster", "--provider", "--cluster-id"):
            with self.subTest(flag=flag):
                self.assertNotIn(flag, helpText)
                code, stderr = self._usageError([*_PUSH, flag, "dev"])
                self.assertEqual(code, 2)
                self.assertIn("unrecognized arguments", stderr)

    def test_pullTakesATagOrADigestAndNoClusterSelection(self) -> None:
        pull = ["jobs", "pull", "--lore-instance", "acme", "--job-name", "nightly"]
        byTag = self._parse([*pull, "--tag", "v1", "-o", "out.json"])
        self.assertEqual(byTag.commandPath, "jobs pull")
        self.assertEqual(
            (byTag.lore_instance, byTag.job_name, byTag.tag, byTag.digest, byTag.output_path, byTag.lore_url),
            ("acme", "nightly", "v1", None, "out.json", None),
        )
        byDigest = self._parse([*pull, "--digest", "sha256:" + "a" * 64])
        self.assertEqual((byDigest.tag, byDigest.output_path), (None, None))
        for label, argv, expected in (
            ("neither", pull, "one of the arguments --tag --digest is required"),
            ("both", [*pull, "--tag", "v1", "--digest", "sha256:" + "a" * 64], "not allowed with argument"),
            ("--cluster", [*pull, "--tag", "v1", "--cluster", "dev"], "unrecognized arguments"),
        ):
            with self.subTest(label):
                code, stderr = self._usageError(argv)
                self.assertEqual(code, 2)
                self.assertIn(expected, stderr)

    def test_theOtherJobsCommandsStillTakeCluster(self) -> None:
        parsed = self._parse(["jobs", "list", "--cluster", "dev"])

        self.assertEqual(parsed.cluster, "dev")

    def test_theLoreUrlIsTheFlagThenTheVariableThenTheDevDomain(self) -> None:
        flag = self._parse([*_PUSH, "--lore-url", "https://lore.flag.example"])
        bare = self._parse(_PUSH)
        staging = self._parse(["--dev-domain", "lumesof-staging.dev", *_PUSH])
        env = {LORE_URL_ENV_VAR: "unix:///tmp/lore.sock", DEV_DOMAIN_ENV_VAR: "lumesof-staging.dev"}

        self.assertEqual(resolveLoreUrl(flag, env), "https://lore.flag.example")
        self.assertEqual(resolveLoreUrl(bare, env), "unix:///tmp/lore.sock")
        self.assertEqual(resolveLoreUrl(bare, {LORE_URL_ENV_VAR: "  "}), "https://lore.api.lumesof.dev")
        self.assertEqual(resolveLoreUrl(bare, {}), "https://lore.api.lumesof.dev")
        self.assertEqual(resolveLoreUrl(staging, {}), "https://lore.api.lumesof-staging.dev")
        self.assertEqual(
            resolveLoreUrl(bare, {DEV_DOMAIN_ENV_VAR: "lumesof-staging.dev"}),
            "https://lore.api.lumesof-staging.dev",
        )

    def test_aLoreUrlOfAnotherFormIsAConfigError(self) -> None:
        for url in ("lore.api.lumesof.dev", "ftp://lore", "unix://", "https://"):
            with self.subTest(url=url):
                with self.assertRaises(LumeCliError) as raised:
                    resolveLoreUrl(self._parse([*_PUSH, "--lore-url", url]), {})
                self.assertEqual(raised.exception.exitCode, ExitCode.configError)

    def test_plainHttpIsRefusedOffThisMachine(self) -> None:
        """The push carries the user's bearer token: https, or http on loopback only."""
        for url in ("http://lore.api.lumesof.dev", "http://10.0.0.5:8080", "http://localhost.example"):
            with self.subTest(url=url):
                for args, environ in (
                    (self._parse([*_PUSH, "--lore-url", url]), {}),
                    (self._parse(_PUSH), {LORE_URL_ENV_VAR: url}),
                ):
                    with self.assertRaises(LumeCliError) as raised:
                        resolveLoreUrl(args, environ)
                    self.assertEqual(raised.exception.exitCode, ExitCode.configError)
                    self.assertIn("https", raised.exception.message)
                    self.assertIn("--lore-url", raised.exception.message)

    def test_plainHttpOnLoopbackIsAccepted(self) -> None:
        for url in ("http://127.0.0.1:8080", "http://localhost:9000/", "HTTP://LOCALHOST"):
            with self.subTest(url=url):
                resolved = resolveLoreUrl(self._parse([*_PUSH, "--lore-url", url]), {})
                self.assertEqual(resolved, url.rstrip("/"))

    def test_aRootClusterIdIsRefused(self) -> None:
        """`--cluster-id` is a root flag: before the subcommand it parses, and push refuses it."""
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exitCode = runCli(["--output", "json", "--cluster-id", "deadbeef", *_PUSH])
        self.assertEqual(exitCode, int(ExitCode.validationError))
        error = json.loads(stdout.getvalue())["error"]
        self.assertEqual(error["code"], "validation.error")
        self.assertIn("--cluster-id", error["message"])

    def test_emptyValuesAreValidationErrorsBeforeAnyRequest(self) -> None:
        """Run through `runCli` with no session and no LORe: refused locally, exit 10."""
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            for flag in ("--lore-instance", "--job-name", "--tag", "--lore-url"):
                with self.subTest(flag=flag):
                    argv = list(_PUSH)
                    if flag in argv:
                        argv[argv.index(flag) + 1] = " "
                    else:
                        argv += [flag, ""]
                    stdout = io.StringIO()
                    with contextlib.redirect_stdout(stdout):
                        exitCode = runCli(["--output", "json", *argv])
                    self.assertEqual(exitCode, int(ExitCode.validationError))
                    error = json.loads(stdout.getvalue())["error"]
                    self.assertEqual(error["code"], "validation.error")
                    self.assertIn(flag, error["message"])

    def test_anUnreadableDagIsAValidationError(self) -> None:
        with tempfile.TemporaryDirectory() as configDir, _environ(CONFIG_DIR_ENV_VAR, configDir):
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exitCode = runCli(
                    ["--output", "json", *_PUSH[:3], f"{configDir}/missing.json", *_PUSH[4:]]
                )
        self.assertEqual(exitCode, int(ExitCode.validationError))
        self.assertIn("Unable to read DAG file", json.loads(stdout.getvalue())["error"]["message"])


@contextlib.contextmanager
def _environ(name: str, value: str):
    previous = os.environ.get(name)
    os.environ[name] = value
    try:
        yield
    finally:
        if previous is None:
            del os.environ[name]
        else:
            os.environ[name] = previous


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
