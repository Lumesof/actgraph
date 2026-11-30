from __future__ import annotations

import inspect
import logging
import re
import threading
import unittest
from collections.abc import Mapping

from lumecode.base.python.gcp import id_token_verifier
from lumecode.base.python.gcp.id_token_verifier import (
    _GOOGLE_ISSUERS,
    GoogleIdTokenVerifier,
)


_AUDIENCE = "https://um.example"


class _FakeVerify:
    """Stands in for Google's blocking verify call; records what it was given."""

    def __init__(
        self,
        *,
        claims: Mapping | None = None,
        error: Exception | None = None,
    ) -> None:
        self.claims = claims
        self.error = error
        self.calls: list[tuple[str, str]] = []
        self.threadIds: list[int] = []

    def __call__(self, token: str, audience: str) -> Mapping:
        self.calls.append((token, audience))
        self.threadIds.append(threading.get_ident())
        if self.error is not None:
            raise self.error
        return self.claims


class ModuleImportTest(unittest.TestCase):
    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_theModuleHasNoTopLevelGoogleImport(self) -> None:
        # No top-level google import: the names only appear inside the default
        # verify function, which no test here calls.
        self.assertNotIn("google", dir(id_token_verifier))
        self.assertNotIn("google", vars(id_token_verifier))
        # The namespace check alone misses `from google.oauth2 import id_token`,
        # which binds `id_token`, not `google`; so check the source as well.
        source = inspect.getsource(id_token_verifier)
        topLevel = [
            line
            for line in source.splitlines()
            if re.match(r"^(import|from) google\b", line)
        ]
        self.assertEqual(topLevel, [])


class GoogleIdTokenVerifierTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    async def test_acceptedIssuersReturnTheClaimsUnchanged(self) -> None:
        self.assertEqual(len(_GOOGLE_ISSUERS), 2)
        for issuer in _GOOGLE_ISSUERS:
            with self.subTest(issuer=issuer):
                claims = {
                    "iss": issuer,
                    "email": "svc@x.iam.gserviceaccount.com",
                    "aud": _AUDIENCE,
                }
                fake = _FakeVerify(claims=dict(claims))
                verifier = GoogleIdTokenVerifier(verify=fake)
                result = await verifier.async_verify("tok", _AUDIENCE)
                self.assertEqual(result, claims)
                self.assertEqual(fake.calls, [("tok", _AUDIENCE)])

    async def test_anUnexpectedIssuerIsRejected(self) -> None:
        fake = _FakeVerify(
            claims={
                "iss": "https://accounts.example.net",
                "email": "svc@x.iam.gserviceaccount.com",
                "aud": _AUDIENCE,
            }
        )
        verifier = GoogleIdTokenVerifier(verify=fake)
        with self.assertRaises(ValueError) as ctx:
            await verifier.async_verify("tok", _AUDIENCE)
        self.assertIn("unexpected issuer", str(ctx.exception))
        self.assertIn("https://accounts.example.net", str(ctx.exception))

        noIssuer = GoogleIdTokenVerifier(
            verify=_FakeVerify(claims={"email": "svc@x.iam.gserviceaccount.com"})
        )
        with self.assertRaises(ValueError) as ctx:
            await noIssuer.async_verify("tok", _AUDIENCE)
        self.assertIn("unexpected issuer", str(ctx.exception))

    async def test_anAudienceMismatchSurfacesTheLibraryError(self) -> None:
        error = ValueError("Token has wrong audience https://other")
        fake = _FakeVerify(error=error)
        verifier = GoogleIdTokenVerifier(verify=fake)
        with self.assertRaises(ValueError) as ctx:
            await verifier.async_verify("tok", _AUDIENCE)
        self.assertIs(ctx.exception, error)
        self.assertEqual(fake.calls, [("tok", _AUDIENCE)])

    async def test_verificationRunsOffTheEventLoopThread(self) -> None:
        fake = _FakeVerify(claims={"iss": _GOOGLE_ISSUERS[0]})
        verifier = GoogleIdTokenVerifier(verify=fake)
        loopThreadId = threading.get_ident()
        await verifier.async_verify("tok", _AUDIENCE)
        self.assertEqual(len(fake.threadIds), 1)
        self.assertNotEqual(fake.threadIds[0], loopThreadId)


if __name__ == "__main__":
    unittest.main()
