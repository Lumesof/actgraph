from __future__ import annotations

import datetime
import logging
import unittest
from unittest import mock

from google.auth.exceptions import RefreshError

from lumecode.base.python.gcp.access_token_credentials import (
    createAccessTokenCredentials,
)


class AccessTokenCredentialsTest(unittest.TestCase):
    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_constructsExplicitCredentialsWithoutAdc(self) -> None:
        expiry = datetime.datetime(
            2100,
            7,
            28,
            4,
            0,
            tzinfo=datetime.timezone.utc,
        )
        with mock.patch("google.auth.default", side_effect=AssertionError("ADC called")):
            credentials = createAccessTokenCredentials(
                "TOKEN_MARKER",
                quotaProjectId="quota-project",
                expiry=expiry,
                principal="engineer@lumesof.dev",
            )

        self.assertEqual(credentials.token, "TOKEN_MARKER")
        self.assertEqual(credentials.quota_project_id, "quota-project")
        self.assertEqual(
            credentials.expiry,
            expiry.replace(tzinfo=None),
        )
        self.assertTrue(credentials.valid)
        self.assertEqual(credentials.safeMetadata.expiry, expiry)
        self.assertEqual(
            credentials.safeMetadata.principal,
            "engineer@lumesof.dev",
        )

    def test_reprAndRefreshErrorAreRedacted(self) -> None:
        credentials = createAccessTokenCredentials("TOKEN_MARKER")

        self.assertNotIn("TOKEN_MARKER", repr(credentials))
        with self.assertRaises(RefreshError) as context:
            credentials.refresh(mock.Mock())
        self.assertNotIn("TOKEN_MARKER", str(context.exception))

    def test_rejectsEmptyTokenAndNaiveExpiry(self) -> None:
        with self.assertRaisesRegex(ValueError, "must not be empty"):
            createAccessTokenCredentials("")
        with self.assertRaisesRegex(ValueError, "UTC offset"):
            createAccessTokenCredentials(
                "token",
                expiry=datetime.datetime(2026, 7, 28, 4, 0),
            )


if __name__ == "__main__":
    unittest.main()
