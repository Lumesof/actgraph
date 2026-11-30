from __future__ import annotations

import logging
import re
import unittest

from lumecode.base.python.net.cors import (
    AllowedOriginsError,
    parseAllowedOrigins,
    validateConfiguredOrigin,
)

# Every shape `RequestOriginPolicy.__post_init__` refuses, paired with the part
# of its refusal that identifies which check fired. Paired on purpose: a bare
# `assertRaises` here would pass when a different check rejects the value for
# the wrong reason, which is exactly how a parser drifts away from the policy
# again.
_SHAPES_THE_POLICY_REFUSES = (
    ("https://app.example:443", "states port 443, the default for https"),
    ("http://app.example:80", "states port 80, the default for http"),
    ("https://app.example.", "has host 'app.example.', which is not"),
    ("https://app_x.example", "has host 'app_x.example', which is not"),
    ("https://App.example", "must be lowercase"),
    ("https://app.example:", "ends in ':' with no port"),
    ("https://user@app.example", "must carry no userinfo"),
    ("https://app.example:99999", "has an invalid port"),
    # An IPv6 literal is refused on purpose -- `_HOST_CHARACTERS` admits no
    # ':' or '[' -- and no deployment configures one.
    ("https://[::1]:8443", "has host '::1', which is not"),
)

# Verbatim from `lumecode/services/service_deployments/*/services.yaml`. Every
# origin any environment configures today; if one of these ever stops parsing,
# a live service stops starting.
_ORIGINS_CONFIGURED_IN_SERVICES_YAML = (
    "https://app.lumesof-staging.dev",
    "https://app.lumesof.dev",
    "https://lumesof.com",
    "https://www.lumesof.com",
)


class ParseAllowedOriginsTest(unittest.TestCase):
    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_readsCommaSeparatedOriginsAndTrimsBlanks(self) -> None:
        self.assertEqual(
            parseAllowedOrigins(
                "X_ORIGINS",
                " https://a.example, ,https://b.example ",
            ),
            ("https://a.example", "https://b.example"),
        )

    def test_treatsAbsentAndBlankAsNoOrigins(self) -> None:
        self.assertEqual(parseAllowedOrigins("X_ORIGINS", None), ())
        self.assertEqual(parseAllowedOrigins("X_ORIGINS", "   "), ())
        self.assertEqual(parseAllowedOrigins("X_ORIGINS", " , "), ())

    def test_rejectsWildcard(self) -> None:
        """The case this helper exists to make unrepresentable."""
        with self.assertRaises(AllowedOriginsError):
            parseAllowedOrigins("X_ORIGINS", "*")
        with self.assertRaises(AllowedOriginsError):
            parseAllowedOrigins("X_ORIGINS", "https://a.example,*")

    def test_rejectsAnythingThatIsNotAnExactOrigin(self) -> None:
        for value in (
            "https://a.example/path",
            "https://a.example?query=1",
            "https://a.example#fragment",
            "ftp://a.example",
            "a.example",
            "https://",
        ):
            with self.subTest(value=value):
                with self.assertRaises(AllowedOriginsError):
                    parseAllowedOrigins("X_ORIGINS", value)

    def test_namesTheOffendingVariable(self) -> None:
        with self.assertRaisesRegex(AllowedOriginsError, "LORE_API_ALLOWED_ORIGINS"):
            parseAllowedOrigins("LORE_API_ALLOWED_ORIGINS", "*")

    def test_requiredRejectsAnEmptyList(self) -> None:
        with self.assertRaises(AllowedOriginsError):
            parseAllowedOrigins("X_ORIGINS", None, required=True)
        with self.assertRaises(AllowedOriginsError):
            parseAllowedOrigins("X_ORIGINS", "", required=True)

    def test_requiredAcceptsANonEmptyList(self) -> None:
        self.assertEqual(
            parseAllowedOrigins("X_ORIGINS", "https://a.example", required=True),
            ("https://a.example",),
        )

    def test_refusesEveryShapeTheRequestOriginPolicyRefuses(self) -> None:
        """The defect this parser had: it accepted all nine.

        Each one is a value no browser can serialize, so a service that took it
        from configuration refused every real request and looked broken. They
        are refused here, where the variable is read, instead of at the startup
        of whichever service adopted `RequestOriginPolicy`.
        """
        for origin, refusalFragment in _SHAPES_THE_POLICY_REFUSES:
            with self.subTest(origin=origin):
                with self.assertRaisesRegex(
                    AllowedOriginsError, re.escape(refusalFragment)
                ) as caught:
                    parseAllowedOrigins("X_ORIGINS", origin)
                self.assertEqual(str(caught.exception).count("X_ORIGINS"), 1)

    def test_acceptsEveryOriginConfiguredInServicesYaml(self) -> None:
        for origin in _ORIGINS_CONFIGURED_IN_SERVICES_YAML:
            with self.subTest(origin=origin):
                self.assertEqual(
                    parseAllowedOrigins("X_ORIGINS", origin, required=True),
                    (origin,),
                )
        self.assertEqual(
            parseAllowedOrigins(
                "ABOUT_API_ALLOWED_ORIGINS",
                "https://app.lumesof.dev,https://lumesof.com,https://www.lumesof.com",
                required=True,
            ),
            (
                "https://app.lumesof.dev",
                "https://lumesof.com",
                "https://www.lumesof.com",
            ),
        )


class ValidateConfiguredOriginTest(unittest.TestCase):
    """The rule itself, called the way `RequestOriginPolicy` calls it."""

    def setUp(self) -> None:
        logging.basicConfig(level=logging.INFO)

    def test_acceptsABareSerializedOrigin(self) -> None:
        for origin in (
            "https://a.example",
            # A non-default port stays legal; only the scheme's own default is
            # refused.
            "https://a.example:8443",
            "http://localhost:3000",
        ):
            with self.subTest(origin=origin):
                self.assertIsNone(validateConfiguredOrigin(origin))

    def test_refusesEveryShapeTheRequestOriginPolicyRefuses(self) -> None:
        for origin, refusalFragment in _SHAPES_THE_POLICY_REFUSES:
            with self.subTest(origin=origin):
                with self.assertRaisesRegex(
                    AllowedOriginsError, re.escape(refusalFragment)
                ):
                    validateConfiguredOrigin(origin)

    def test_refusalIsAValueError(self) -> None:
        """`RequestOriginPolicy`'s callers catch `ValueError`; keep them working."""
        with self.assertRaises(ValueError):
            validateConfiguredOrigin("https://app.example/")


if __name__ == "__main__":
    unittest.main()
