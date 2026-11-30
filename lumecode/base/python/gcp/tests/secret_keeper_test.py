from datetime import datetime, timedelta, timezone
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from google.api_core.exceptions import AlreadyExists, FailedPrecondition, NotFound

from lumecode.base.python.gcp.tests.fakes import (
    FAKE_PROJECT_NUMBER,
    FakeSecretManagerServiceClient,
)
from lumecode.base.python.gcp.secret_keeper import (
    APPEND_ONLY_LABEL,
    AppendOnlySecretError,
    SecretKeeper,
)

PATCH_TARGET = (
    "lumecode.base.python.gcp.secret_keeper."
    "secretmanager.SecretManagerServiceClient"
)


class SecretKeeperPatchedTest(unittest.TestCase):
    def setUp(self):
        self.patcher = patch(PATCH_TARGET, new=FakeSecretManagerServiceClient)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)

    def test_setThenGetCreatesAndVersions(self):
        secretKeeper = SecretKeeper(project="proj1")
        firstVersion = secretKeeper.set("my-secret", "hello")
        self.assertTrue(firstVersion.endswith("/versions/1"))
        self.assertEqual(secretKeeper.get("my-secret"), "hello")

        secondVersion = secretKeeper.set("my-secret", b"world")
        self.assertTrue(secondVersion.endswith("/versions/2"))
        self.assertEqual(secretKeeper.get("my-secret"), "world")

    def test_getLatestWithStableVersionTracksLatestConcreteVersion(self):
        secretKeeper = SecretKeeper(project="proj1")
        secretKeeper.set("my-secret", "hello")

        self.assertEqual(
            secretKeeper.getLatestWithStableVersion("my-secret"),
            ("hello", "1"),
        )

        secretKeeper.set("my-secret", "world")
        self.assertEqual(
            secretKeeper.getLatestWithStableVersion("my-secret"),
            ("world", "2"),
        )

    def test_getLatestWithStableVersionAcceptsTheProjectNumberGoogleReturns(self):
        requestedNames = []

        def accessSecretVersion(*, name):
            requestedNames.append(name)
            return SimpleNamespace(
                name="projects/123456789012/secrets/my-secret/versions/3",
                payload=SimpleNamespace(data=b"value"),
            )

        secretKeeper = SecretKeeper(project="example-project")
        secretKeeper.client.access_secret_version = accessSecretVersion

        self.assertEqual(
            secretKeeper.getLatestWithStableVersion("my-secret"),
            ("value", "3"),
        )
        self.assertEqual(
            requestedNames,
            ["projects/example-project/secrets/my-secret/versions/latest"],
        )

    def test_getLatestWithStableVersionRejectsInvalidSecretName(self):
        requestedNames = []

        def accessSecretVersion(*, name):
            requestedNames.append(name)
            raise AssertionError(f"access_secret_version must not be called: {name}")

        secretKeeper = SecretKeeper(project="proj1")
        secretKeeper.client.access_secret_version = accessSecretVersion

        for secretName in ("", " ", "my/secret", "my.secret"):
            with self.subTest(secretName=secretName):
                with self.assertRaisesRegex(ValueError, "secretName"):
                    secretKeeper.getLatestWithStableVersion(secretName)

        self.assertEqual(requestedNames, [])

    def test_getLatestWithStableVersionRejectsUnstableResponseName(self):
        secretValue = "must-not-appear-in-errors"
        secretKeeper = SecretKeeper(project="proj1")

        for responseName in (
            "",
            None,
            "projects/proj1/secrets/my-secret/versions/latest",
            "projects/proj1/secrets/my-secret/versions/-1",
            "projects/proj1/secrets/my-secret/versions/0",
            "projects/proj1/secrets/my-secret/versions/01",
            "projects/proj1/secrets/my-secret/versions/1/extra",
            "projects/proj1/secrets/other/versions/1",
            "projects/proj1/secrets/my-secret",
            "projects//secrets/my-secret/versions/1",
        ):
            with self.subTest(responseName=responseName):
                def accessSecretVersion(*, name, responseName=responseName):
                    return SimpleNamespace(
                        name=responseName,
                        payload=SimpleNamespace(data=secretValue.encode("utf-8")),
                    )

                secretKeeper.client.access_secret_version = accessSecretVersion
                with self.assertRaises(ValueError) as errorContext:
                    secretKeeper.getLatestWithStableVersion("my-secret")
                self.assertNotIn(secretValue, str(errorContext.exception))

    def test_setNoCreateRaises(self):
        secretKeeper = SecretKeeper(project="proj1")
        with self.assertRaises(NotFound):
            secretKeeper.set("absent", "x", create_if_missing=False)

    def test_getMissingRaises(self):
        secretKeeper = SecretKeeper(project="proj1")
        with self.assertRaises(NotFound):
            secretKeeper.get("does-not-exist")


    def test_rotateDisablesEveryPriorVersion(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", "first")
        sk.set("my-secret", "second")

        added, disabled = sk.rotate("my-secret", "third")

        self.assertTrue(added.endswith("/versions/3"))
        self.assertEqual(len(disabled), 2)
        self.assertEqual(sk.listEnabledVersions("my-secret"), [added])
        self.assertEqual(sk.get("my-secret"), "third")

    def test_rotateLeavesTheNewVersionEnabled(self):
        # The enabled set is captured before the write, so the incoming version
        # can never be disabled by its own rotation.
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", "first")

        added, _ = sk.rotate("my-secret", "second")

        self.assertIn(added, sk.listEnabledVersions("my-secret"))

    def test_rotateOnAFreshSecretDisablesNothing(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", "only")
        sk.disableVersion(sk.listEnabledVersions("my-secret")[0])

        added, disabled = sk.rotate("my-secret", "next")

        self.assertEqual(disabled, [])
        self.assertEqual(sk.listEnabledVersions("my-secret"), [added])

    def test_rotateWithoutCreateRaisesOnMissingSecret(self):
        sk = SecretKeeper(project="proj1")
        with self.assertRaises(NotFound):
            sk.rotate("absent", "x")

    def test_getVersionCreateTimeReturnsEachVersionsCreateTime(self):
        sk = SecretKeeper(project="proj1")
        firstTime = datetime(2026, 10, 22, 9, 0, tzinfo=timezone.utc)
        secondTime = firstTime + timedelta(hours=3)
        sk.client.clock = lambda: firstTime
        sk.set("my-secret", "first")
        sk.client.clock = lambda: secondTime
        sk.set("my-secret", "second")

        # The names a caller holds are the ones Secret Manager returned, with
        # the project number in them.
        (latest,) = [
            name for name in sk.listEnabledVersions("my-secret")
            if name.endswith("/versions/2")
        ]
        self.assertEqual(sk.getVersionCreateTime(latest), secondTime)
        first = latest.replace("/versions/2", "/versions/1")
        self.assertEqual(sk.getVersionCreateTime(first), firstTime)
        self.assertEqual(sk.getVersionCreateTime(first).tzinfo, timezone.utc)

    def test_getVersionCreateTimeReadsANaiveCreateTimeAsUtc(self):
        sk = SecretKeeper(project="proj1")
        naiveTime = datetime(2026, 10, 22, 9, 0)
        sk.client.clock = lambda: naiveTime
        added = sk.set("my-secret", "only")

        createTime = sk.getVersionCreateTime(added)

        self.assertEqual(createTime.tzinfo, timezone.utc)
        self.assertEqual(createTime, naiveTime.replace(tzinfo=timezone.utc))

    def test_getVersionCreateTimeOfAMissingVersionRaises(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", "only")
        with self.assertRaises(NotFound):
            sk.getVersionCreateTime("projects/proj1/secrets/my-secret/versions/2")

    # ---- getVersionBytes ----

    def test_getVersionBytesReturnsNonUtf8BytesUnchanged(self):
        sk = SecretKeeper(project="proj1")
        raw = b"\xff\x00\x80"
        added = sk.set("my-secret", raw)

        value = sk.getVersionBytes(added)

        self.assertIsInstance(value, bytes)
        self.assertEqual(value, raw)
        self.assertEqual(
            sk.getVersionBytes("projects/proj1/secrets/my-secret/versions/1"), raw
        )

    def test_getVersionBytesReadsExactlyTheNamedVersionWhenLaterOnesExist(self):
        sk = SecretKeeper(project="proj1")
        first = sk.set("my-secret", b"first")
        sk.set("my-secret", b"second")
        sk.set("my-secret", b"third")

        self.assertEqual(sk.getVersionBytes(first), b"first")
        self.assertEqual(
            sk.getVersionBytes("projects/proj1/secrets/my-secret/versions/2"),
            b"second",
        )

    def test_getVersionBytesAcceptsTheProjectNumberInTheResponse(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", b"value")
        requested = "projects/proj1/secrets/my-secret/versions/1"
        # The fake, like Secret Manager, answers with the project number.
        response = sk.client.access_secret_version(name=requested)
        self.assertEqual(
            response.name,
            f"projects/{FAKE_PROJECT_NUMBER}/secrets/my-secret/versions/1",
        )

        self.assertEqual(sk.getVersionBytes(requested), b"value")

    def test_getVersionBytesRefusesADisabledVersionAndReadsNoOther(self):
        sk = SecretKeeper(project="proj1")
        first = sk.set("my-secret", b"first")
        sk.set("my-secret", b"second")
        sk.disableVersion(first)

        with self.assertRaises(FailedPrecondition):
            sk.getVersionBytes(first)
        with self.assertRaises(FailedPrecondition):
            sk.getVersionBytes("projects/proj1/secrets/my-secret/versions/1")

    def test_getVersionBytesRefusesAnAbsentVersion(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", b"only")

        with self.assertRaises(NotFound):
            sk.getVersionBytes("projects/proj1/secrets/my-secret/versions/2")
        with self.assertRaises(NotFound):
            sk.getVersionBytes("projects/proj1/secrets/absent/versions/1")

    def test_getVersionBytesRejectsAliasesAndMalformedNamesBeforeAnyCall(self):
        requestedNames = []

        def accessSecretVersion(*, name):
            requestedNames.append(name)
            raise AssertionError(f"access_secret_version must not be called: {name}")

        sk = SecretKeeper(project="proj1")
        sk.client.access_secret_version = accessSecretVersion

        for versionName in (
            "projects/proj1/secrets/my-secret/versions/latest",
            "projects/proj1/secrets/my-secret/versions/0",
            "projects/proj1/secrets/my-secret/versions/01",
            "projects/proj1/secrets/my-secret/versions/-1",
            "projects/proj1/secrets/my-secret/versions/1/extra",
            "projects/proj1/secrets/my-secret/versions/",
            "projects/proj1/secrets/my-secret",
            "projects/proj1/secrets/my.secret/versions/1",
            "projects//secrets/my-secret/versions/1",
            "secrets/my-secret/versions/1",
            "my-secret",
            "",
            None,
        ):
            with self.subTest(versionName=versionName):
                with self.assertRaisesRegex(ValueError, "versionName"):
                    sk.getVersionBytes(versionName)

        self.assertEqual(requestedNames, [])

    def test_getVersionBytesRejectsAResponseNamingAnotherVersion(self):
        payload = b"must-not-appear-in-errors"
        sk = SecretKeeper(project="proj1")

        for responseName in (
            "projects/proj1/secrets/my-secret/versions/2",
            "projects/proj1/secrets/other/versions/1",
            "projects/proj1/secrets/my-secret/versions/latest",
            "projects/proj1/secrets/my-secret/versions/1/extra",
            "",
            None,
        ):
            with self.subTest(responseName=responseName):
                def accessSecretVersion(*, name, responseName=responseName):
                    return SimpleNamespace(
                        name=responseName,
                        payload=SimpleNamespace(data=payload),
                    )

                sk.client.access_secret_version = accessSecretVersion
                with self.assertRaises(ValueError) as errorContext:
                    sk.getVersionBytes("projects/proj1/secrets/my-secret/versions/1")
                self.assertNotIn(payload.decode(), str(errorContext.exception))

    # ---- getLatestVersionName ----

    def test_getLatestVersionNameNamesTheConcreteLatestVersionWithANonUtf8Payload(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", b"\xff\x00\x80")
        second = sk.set("my-secret", b"\x80\x81\xfe")

        # The payload is not UTF-8: a name read that decoded it would raise.
        self.assertEqual(sk.getLatestVersionName("my-secret"), second)
        self.assertEqual(
            second, f"projects/{FAKE_PROJECT_NUMBER}/secrets/my-secret/versions/2"
        )
        third = sk.set("my-secret", b"\xfe")
        self.assertEqual(sk.getLatestVersionName("my-secret"), third)

    def test_getLatestVersionNameAccessesLatestAndNeverLists(self):
        requestedNames = []
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", b"\xff")
        access = sk.client.access_secret_version

        def accessSecretVersion(*, name):
            requestedNames.append(name)
            return access(name=name)

        def listSecretVersions(*, parent):
            raise AssertionError("an accessor cannot list versions")

        sk.client.access_secret_version = accessSecretVersion
        sk.client.list_secret_versions = listSecretVersions

        sk.getLatestVersionName("my-secret")

        self.assertEqual(
            requestedNames, ["projects/proj1/secrets/my-secret/versions/latest"]
        )

    def test_getLatestVersionNameRefusesADisabledOrAbsentLatest(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", b"first")
        second = sk.set("my-secret", b"second")
        sk.disableVersion(second)

        with self.assertRaises(FailedPrecondition):
            sk.getLatestVersionName("my-secret")
        with self.assertRaises(NotFound):
            sk.getLatestVersionName("absent")

    def test_getLatestVersionNameRejectsAResponseNamingAnotherSecretOrNoVersion(self):
        payload = b"must-not-appear-in-errors"
        sk = SecretKeeper(project="proj1")

        for responseName in (
            "projects/proj1/secrets/other/versions/1",
            "projects/proj1/secrets/my-secret/versions/latest",
            "projects/proj1/secrets/my-secret/versions/0",
            "projects/proj1/secrets/my-secret",
            "",
            None,
        ):
            with self.subTest(responseName=responseName):
                def accessSecretVersion(*, name, responseName=responseName):
                    return SimpleNamespace(
                        name=responseName,
                        payload=SimpleNamespace(data=payload),
                    )

                sk.client.access_secret_version = accessSecretVersion
                with self.assertRaises(ValueError) as errorContext:
                    sk.getLatestVersionName("my-secret")
                self.assertNotIn(payload.decode(), str(errorContext.exception))

    def test_getLatestVersionNameRejectsAnInvalidSecretNameBeforeAnyCall(self):
        sk = SecretKeeper(project="proj1")

        def accessSecretVersion(*, name):
            raise AssertionError(f"access_secret_version must not be called: {name}")

        sk.client.access_secret_version = accessSecretVersion
        for secretName in ("", "a/b", "my.secret", "my-secret/versions/1"):
            with self.subTest(secretName=secretName):
                with self.assertRaisesRegex(ValueError, "secretName"):
                    sk.getLatestVersionName(secretName)

    # ---- labels, createSecret and the append-only guard ----

    def _createAppendOnly(self, sk, secretName):
        sk.createSecret(secretName, labels={APPEND_ONLY_LABEL: "true"})
        sk.set(secretName, b"first", create_if_missing=False)
        sk.set(secretName, b"second", create_if_missing=False)

    def _snapshot(self, sk, secretName):
        versions = sorted(sk.listVersions(secretName))
        payloads = [
            sk.getVersionBytes(name) for name, state in versions if state == "ENABLED"
        ]
        return versions, payloads

    def test_createSecretStoresTheLabelsAndAddsNoVersion(self):
        sk = SecretKeeper(project="proj1")

        name = sk.createSecret(
            "recovery", labels={APPEND_ONLY_LABEL: "true", "team": "platform"}
        )

        self.assertTrue(name.endswith("/secrets/recovery"), name)
        self.assertEqual(
            sk.getLabels("recovery"),
            {APPEND_ONLY_LABEL: "true", "team": "platform"},
        )
        self.assertEqual(sk.listVersions("recovery"), [])

    def test_createSecretRefusesAnExistingSecretAndLeavesIt(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", b"value")
        before = self._snapshot(sk, "my-secret")

        with self.assertRaises(AlreadyExists):
            sk.createSecret("my-secret", labels={APPEND_ONLY_LABEL: "true"})

        self.assertEqual(sk.getLabels("my-secret"), {})
        self.assertEqual(self._snapshot(sk, "my-secret"), before)

    def test_getLabelsOfAMissingSecretRaises(self):
        sk = SecretKeeper(project="proj1")
        with self.assertRaises(NotFound):
            sk.getLabels("absent")

    def test_listVersionsReturnsEveryVersionsState(self):
        sk = SecretKeeper(project="proj1")
        first = sk.set("my-secret", b"first")
        second = sk.set("my-secret", b"second")
        sk.disableVersion(first)

        self.assertEqual(
            sorted(sk.listVersions("my-secret")),
            [(first, "DISABLED"), (second, "ENABLED")],
        )

    def test_rotateRefusesAnAppendOnlySecretAndChangesNothing(self):
        sk = SecretKeeper(project="proj1")
        self._createAppendOnly(sk, "recovery")
        before = self._snapshot(sk, "recovery")
        self.assertEqual(len(before[0]), 2)

        with self.assertRaises(AppendOnlySecretError):
            sk.rotate("recovery", b"third")

        self.assertEqual(self._snapshot(sk, "recovery"), before)

    def test_disableVersionRefusesAnAppendOnlySecretAndLeavesItEnabled(self):
        sk = SecretKeeper(project="proj1")
        self._createAppendOnly(sk, "recovery")
        enabled = sk.listEnabledVersions("recovery")
        before = self._snapshot(sk, "recovery")

        for versionName in (
            enabled[0],
            "projects/proj1/secrets/recovery/versions/2",
        ):
            with self.subTest(versionName=versionName):
                with self.assertRaises(AppendOnlySecretError):
                    sk.disableVersion(versionName)

        self.assertEqual(sk.listEnabledVersions("recovery"), enabled)
        self.assertEqual(self._snapshot(sk, "recovery"), before)

    def test_rotateAndDisableStillWorkOnASecretNotLabelledAppendOnly(self):
        sk = SecretKeeper(project="proj1")
        # Any value but "true" leaves the secret ordinary.
        sk.createSecret("labelled-false", labels={APPEND_ONLY_LABEL: "false"})
        sk.createSecret("other-labels", labels={"team": "platform"})

        for secretName in ("labelled-false", "other-labels"):
            with self.subTest(secretName=secretName):
                first = sk.set(secretName, b"first", create_if_missing=False)
                added, disabled = sk.rotate(secretName, b"second")
                self.assertEqual(disabled, [first])
                self.assertEqual(sk.listEnabledVersions(secretName), [added])

                sk.disableVersion(added)
                self.assertEqual(sk.listEnabledVersions(secretName), [])

    def test_rotateWithCreateStillCreatesAnAbsentSecret(self):
        sk = SecretKeeper(project="proj1")

        added, disabled = sk.rotate("fresh", b"value", create_if_missing=True)

        self.assertTrue(added.endswith("/secrets/fresh/versions/1"), added)
        self.assertEqual(disabled, [])
        self.assertEqual(sk.getLabels("fresh"), {})
        self.assertEqual(sk.getVersionBytes(added), b"value")

    def test_disableVersionRejectsANameWithoutAVersion(self):
        sk = SecretKeeper(project="proj1")
        sk.set("my-secret", b"value")
        with self.assertRaises(ValueError):
            sk.disableVersion("projects/proj1/secrets/my-secret")
        self.assertEqual(len(sk.listEnabledVersions("my-secret")), 1)


if __name__ == "__main__":
    unittest.main()
