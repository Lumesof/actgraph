import contextlib
import io
import logging
import os
import tempfile
import unittest

import bazel.python.lock_check as lock_check

logging.basicConfig(level=logging.INFO)

_FRESH_LOCK = """\
grpclib==0.4.7 \\
    --hash=sha256:aaaa
protobuf==6.33.6 \\
    --hash=sha256:bbbb \\
    --hash=sha256:cccc

# The following packages are considered to be unsafe in a requirements file:
setuptools==80.9.0 \\
    --hash=sha256:dddd
"""

_FRESH_REQUIREMENTS = """\
# a comment
grpclib

protobuf<7
setuptools
"""


class LockCheckParseTests(unittest.TestCase):
    def test_parseLockKeepsOnlyPinLines(self):
        pins = lock_check.parseLock(_FRESH_LOCK)
        self.assertEqual(
            {str(name): str(version) for name, version in pins.items()},
            {
                "grpclib": "0.4.7",
                "protobuf": "6.33.6",
                "setuptools": "80.9.0",
            },
        )

    def test_parseLockCanonicalisesExtras(self):
        pins = lock_check.parseLock("Foo.Bar[extra1,extra2]==1.0 \\\n    --hash=sha256:a\n")
        self.assertEqual({str(k): str(v) for k, v in pins.items()}, {"foo-bar": "1.0"})

    def test_parseRequirementsStripsTrailingComments(self):
        # Real requirements files carry these; pip strips them, so must we.
        text = "grpclib>=0.4.7   # if using rules_proto_grpc for Python/asyncio\n"
        requirements = lock_check.parseRequirements(text)
        self.assertEqual([str(r) for r in requirements], ["grpclib>=0.4.7"])

    def test_parseRequirementsSkipsCommentsAndDirectives(self):
        text = "# comment\n\n--index-url https://example.invalid\nprotobuf<7\n"
        requirements = lock_check.parseRequirements(text)
        self.assertEqual([r.name for r in requirements], ["protobuf"])


class LockCheckEvaluateTests(unittest.TestCase):
    def test_freshLockHasNoViolations(self):
        exit_code, lines = lock_check.checkLock(_FRESH_LOCK, _FRESH_REQUIREMENTS)
        self.assertEqual((exit_code, lines), (0, []))

    def test_boundViolationReportsPinAndSpecifier(self):
        lock = "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n"
        exit_code, lines = lock_check.checkLock(lock, "protobuf<7\n")
        self.assertEqual(exit_code, 1)
        self.assertEqual(
            lines[0], "protobuf==7.35.1 violates protobuf<7 from requirements"
        )

    def test_requirementMissingFromLockIsAViolation(self):
        exit_code, lines = lock_check.checkLock(_FRESH_LOCK, "cryptography>=43\n")
        self.assertEqual(exit_code, 1)
        self.assertIn("cryptography is not in lock", lines[0])

    def test_requirementWithFalseMarkerIsSkipped(self):
        requirements = 'legacy-only==1.0 ; python_version < "3"\n'
        exit_code, lines = lock_check.checkLock(_FRESH_LOCK, requirements)
        self.assertEqual((exit_code, lines), (0, []))

    def test_extrasInRequirementMatchTheCanonicalPin(self):
        lock = "foo-bar==1.0 \\\n    --hash=sha256:aaaa\n"
        exit_code, lines = lock_check.checkLock(lock, "Foo.Bar[extra]>=1.0\n")
        self.assertEqual((exit_code, lines), (0, []))

    def test_violationsReportTheirCanonicalDistribution(self):
        lock = "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n"
        violations = lock_check.findViolations(
            lock_check.parseLock(lock),
            lock_check.parseRequirements("protobuf<7\nPyJWT>=2\n"),
        )
        self.assertEqual([name for name, _ in violations], ["protobuf", "pyjwt"])

    def test_knownStaleExcusesOnlyTheNamedDistribution(self):
        # The case the excuse exists to keep honest: protobuf is knowingly
        # stale, and a bound added later for another distribution still fails.
        lock = "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n"
        exit_code, lines = lock_check.checkLock(
            lock,
            "protobuf<7\ncryptography>=43\n",
            known_stale={"protobuf": "backlog"},
        )
        self.assertEqual(exit_code, 1)
        self.assertIn("cryptography is not in lock", lines[0])
        self.assertNotIn("protobuf", lines[0])

    def test_knownStaleExcusesEveryViolationOfThatDistribution(self):
        lock = "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n"
        exit_code, lines = lock_check.checkLock(
            lock, "protobuf<7\n", known_stale={"protobuf": "backlog"}
        )
        self.assertEqual(exit_code, 0)
        self.assertEqual(lines, ["lock_known_stale: protobuf: backlog"])

    def test_knownStaleForAFreshDistributionFails(self):
        exit_code, lines = lock_check.checkLock(
            _FRESH_LOCK, _FRESH_REQUIREMENTS, known_stale={"grpclib": "backlog"}
        )
        self.assertEqual(exit_code, 1)
        self.assertIn("remove it from lock_known_stale", lines[0])
        self.assertTrue(lines[0].startswith("grpclib is fresh;"), lines[0])

    def test_knownStaleKeysAreCanonicalisedByCheckLock(self):
        # checkLock is called directly by tests and could be called directly by
        # future tooling, so it canonicalises its own keys rather than trusting
        # the caller to have done it. A non-canonical spelling must excuse the
        # violation and must not also be reported as a fresh entry.
        lock = "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n"
        exit_code, lines = lock_check.checkLock(
            lock, "protobuf<7\n", known_stale={"Protobuf": "backlog"}
        )
        self.assertEqual((exit_code, lines), (0, ["lock_known_stale: protobuf: backlog"]))

    def test_emptyKnownStaleBehavesAsNone(self):
        lock = "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n"
        exit_code, lines = lock_check.checkLock(lock, "protobuf<7\n", known_stale={})
        self.assertEqual(exit_code, 1)
        self.assertEqual(
            lines[0], "protobuf==7.35.1 violates protobuf<7 from requirements"
        )


class LockCheckMainTests(unittest.TestCase):
    """Drives main() over real files, the way the generated test target does."""

    def _writeFiles(self, lock_text, requirements_text):
        directory = tempfile.mkdtemp()
        lock_path = os.path.join(directory, "requirements.lock")
        requirements_path = os.path.join(directory, "flattened.requirements.txt")
        with open(lock_path, "w", encoding="utf-8") as handle:
            handle.write(lock_text)
        with open(requirements_path, "w", encoding="utf-8") as handle:
            handle.write(requirements_text)
        return lock_path, requirements_path

    def test_mainReturnsZeroOnAFreshLock(self):
        lock_path, requirements_path = self._writeFiles(
            _FRESH_LOCK, _FRESH_REQUIREMENTS
        )
        self.assertEqual(lock_check.main([lock_path, requirements_path]), 0)

    def test_mainReturnsOneOnAStaleLock(self):
        lock_path, requirements_path = self._writeFiles(
            "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n", "protobuf<7\n"
        )
        self.assertEqual(lock_check.main([lock_path, requirements_path]), 1)

    def test_mainAcceptsKnownStaleOnAStaleLock(self):
        lock_path, requirements_path = self._writeFiles(
            "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n", "protobuf<7\n"
        )
        self.assertEqual(
            lock_check.main(
                [
                    lock_path,
                    requirements_path,
                    "--known-stale",
                    "protobuf=regenerated by PR 1",
                ]
            ),
            0,
        )

    def test_mainParsesRepeatedKnownStalePairsAndSplitsOnTheFirstEquals(self):
        # The macro passes one NAME=REASON word per distribution, and a reason
        # is free to contain further '=' characters (a bound, for instance).
        lock_path, requirements_path = self._writeFiles(
            "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n",
            "protobuf<7\ncryptography>=43\n",
        )
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            exit_code = lock_check.main(
                [
                    lock_path,
                    requirements_path,
                    "--known-stale",
                    "PyProtobuf.protobuf=lock pins protobuf==7.35.1, see #6425",
                    "--known-stale",
                    "cryptography=never locked",
                ]
            )
        self.assertEqual(exit_code, 1, stdout.getvalue())

        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            exit_code = lock_check.main(
                [
                    lock_path,
                    requirements_path,
                    "--known-stale",
                    "Protobuf=lock pins protobuf==7.35.1, see #6425",
                    "--known-stale",
                    "cryptography=never locked",
                ]
            )
        self.assertEqual(exit_code, 0, stdout.getvalue())
        self.assertIn(
            "lock_known_stale: protobuf: lock pins protobuf==7.35.1, see #6425",
            stdout.getvalue(),
        )
        self.assertIn("lock_known_stale: cryptography: never locked", stdout.getvalue())

    def test_mainRejectsAKnownStaleValueWithoutAnEquals(self):
        lock_path, requirements_path = self._writeFiles(
            "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n", "protobuf<7\n"
        )
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            lock_check.main(
                [lock_path, requirements_path, "--known-stale", "just a sentence"]
            )
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("--known-stale expects NAME=REASON", stderr.getvalue())

    def test_mainRejectsAKnownStaleWithAnEmptyReason(self):
        # An excuse with no reason records nothing about why the lock is stale
        # or what regenerates it, so the checker refuses it the way the macro
        # does at analysis time.
        lock_path, requirements_path = self._writeFiles(
            "protobuf==7.35.1 \\\n    --hash=sha256:aaaa\n", "protobuf<7\n"
        )
        for entry in ("protobuf=", "protobuf=   "):
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr), self.assertRaises(
                SystemExit
            ) as raised:
                lock_check.main(
                    [lock_path, requirements_path, "--known-stale", entry]
                )
            self.assertEqual(raised.exception.code, 2)
            self.assertIn(
                "--known-stale needs a non-empty reason for 'protobuf'",
                stderr.getvalue(),
            )


class LockCheckAgainstCommittedFixtureTests(unittest.TestCase):
    """Runs the checker over the committed fixture files themselves."""

    def _fixturePath(self, filename):
        return os.path.join(os.path.dirname(os.path.abspath(__file__)), filename)

    def test_committedFixtureIsStale(self):
        lock = self._fixturePath("lock_check_fixture_requirements.lock")
        requirements = self._fixturePath("lock_check_fixture_requirements.txt")
        logging.info("checking committed fixture lock %s", lock)
        self.assertEqual(lock_check.main([lock, requirements]), 1)
        self.assertEqual(
            lock_check.main(
                [lock, requirements, "--known-stale", "protobuf=fixture"]
            ),
            0,
        )
        # Excusing something else leaves the real violation failing.
        self.assertEqual(
            lock_check.main([lock, requirements, "--known-stale", "grpclib=fixture"]),
            1,
        )


if __name__ == "__main__":
    unittest.main()
