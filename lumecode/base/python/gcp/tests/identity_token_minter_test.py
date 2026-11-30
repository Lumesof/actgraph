from __future__ import annotations

import base64
import datetime
import json
import logging
import unittest

from lumecode.base.python.gcp.access_token_credentials import (
    createAccessTokenCredentials,
)
from lumecode.base.python.gcp.identity_token_minter import (
    IdentityTokenMintError,
    async_mintIdentityToken,
)


class _FakeIamTransport:
    def __init__(self, token: str, error: Exception | None = None) -> None:
        self.token = token
        self.error = error
        self.calls: list[dict[str, object]] = []

    async def async_generateIdToken(self, **kwargs) -> str:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return self.token


class IdentityTokenMinterTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    async def test_mintsForExactHttpsAudienceWithSafeDefaults(self) -> None:
        now = datetime.datetime(
            2026,
            7,
            28,
            3,
            0,
            tzinfo=datetime.timezone.utc,
        )
        expiry = now + datetime.timedelta(minutes=20)
        token = _jwtWithExpiry(expiry)
        transport = _FakeIamTransport(token)
        credentials = createAccessTokenCredentials("ACCESS_TOKEN_MARKER")

        minted = await async_mintIdentityToken(
            sourceCredentials=credentials,
            targetServiceAccount=(
                "verifier@example-project.iam.gserviceaccount.com"
            ),
            audience="https://service-abc-uc.a.run.app",
            transport=transport,
            maximumLifetimeSeconds=300,
            now=now,
        )

        self.assertEqual(minted.reveal(), token)
        self.assertEqual(minted.expiresAt, expiry)
        self.assertEqual(
            minted.usableUntil,
            now + datetime.timedelta(minutes=5),
        )
        self.assertNotIn(token, repr(minted))
        self.assertNotIn("ACCESS_TOKEN_MARKER", repr(minted))
        self.assertEqual(len(transport.calls), 1)
        call = transport.calls[0]
        self.assertIs(call["sourceCredentials"], credentials)
        self.assertEqual(
            call["targetServiceAccount"],
            "verifier@example-project.iam.gserviceaccount.com",
        )
        self.assertEqual(
            call["audience"],
            "https://service-abc-uc.a.run.app",
        )
        self.assertEqual(call["delegates"], ())
        self.assertFalse(call["includeEmail"])

    async def test_rejectsUnsafeAudienceBeforeTransport(self) -> None:
        transport = _FakeIamTransport("unused")
        for audience in (
            "http://service.example",
            "https://user:pass@service.example",
            "https://service.example/#fragment",
            "/relative",
        ):
            with self.subTest(audience=audience):
                with self.assertRaisesRegex(ValueError, "HTTPS URL"):
                    await async_mintIdentityToken(
                        sourceCredentials=createAccessTokenCredentials("token"),
                        targetServiceAccount=(
                            "verifier@example-project.iam.gserviceaccount.com"
                        ),
                        audience=audience,
                        transport=transport,
                    )
        self.assertEqual(transport.calls, [])

    async def test_redactsTransportFailure(self) -> None:
        transport = _FakeIamTransport(
            "unused",
            error=RuntimeError("IDENTITY_TOKEN_MARKER"),
        )

        with self.assertRaises(IdentityTokenMintError) as context:
            await async_mintIdentityToken(
                sourceCredentials=createAccessTokenCredentials("ACCESS_TOKEN_MARKER"),
                targetServiceAccount=(
                    "verifier@example-project.iam.gserviceaccount.com"
                ),
                audience="https://service.example",
                transport=transport,
            )

        self.assertNotIn("IDENTITY_TOKEN_MARKER", str(context.exception))
        self.assertIsNone(context.exception.__cause__)


def _jwtWithExpiry(expiry: datetime.datetime) -> str:
    header = _encodeSegment({"alg": "none"})
    payload = _encodeSegment({"exp": int(expiry.timestamp())})
    return f"{header}.{payload}.signature"


def _encodeSegment(value: dict[str, object]) -> str:
    encoded = base64.urlsafe_b64encode(
        json.dumps(value, separators=(",", ":")).encode("utf-8")
    )
    return encoded.rstrip(b"=").decode("ascii")


if __name__ == "__main__":
    unittest.main()
