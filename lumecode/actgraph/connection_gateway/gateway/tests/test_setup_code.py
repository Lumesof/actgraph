"""The setup code's grammar and Validate's answer (CONNECTION_GATEWAY_DESIGN.md sections 7 and 8).

`parseSetupCode` and `classifyAnswer` are pure, so these run them on real
strings and nothing else.
"""

from __future__ import annotations

import logging
import unittest

from lumecode.actgraph.connection_gateway.gateway.setup_code import (
    REASON_ACCOUNT_ID,
    REASON_CLASS,
    REASON_DETAIL,
    REASON_LENGTH,
    REASON_PREFIX,
    REASON_VERSION,
    SETUP_CODE_CLASSES,
    SETUP_CODE_MAX_LENGTH,
    SOURCE_CUSTOMER,
    SOURCE_GENERATED,
    SetupCode,
    SetupCodeAnswer,
    SetupCodeError,
    classifyAnswer,
    parseSetupCode,
    projectNumberOf,
)

logger = logging.getLogger(__name__)

# A generated id as Cloud Connection draws it: lumesof- plus 22 characters.
_GENERATED_ID = "lumesof-q7k2m9x0c4-tv8wz1hn3p5"
# The longest id the grammar admits.
_ID_30 = "a" + "b" * 28 + "c"
_DETAIL_64 = "D" * 64

# CONNECTION_GATEWAY_DESIGN.md section 8's table, written out rather than read
# from the module, so a class added to or dropped from the module goes red.
_DESIGN_CLASSES = {
    # name: (retryable, regenerates)
    "COMPLETE": (False, False),
    "SA_NAME_COLLISION": (True, True),
    "TRANSIENT": (True, False),
    "NOT_AUTHENTICATED": (False, False),
    "PROJECT_NOT_FOUND": (False, False),
    "PERMISSION_DENIED": (False, False),
    "API_ENABLE_FAILED": (False, False),
    "ORG_POLICY_DENIED": (False, False),
    "ROLE_CREATE_FAILED": (False, False),
    "BINDING_FAILED": (False, False),
    "WIF_SETUP_FAILED": (False, False),
}
_NOT_RETRYABLE_CLASSES = sorted(
    name for name, (retryable, _) in _DESIGN_CLASSES.items() if not retryable and name != "COMPLETE"
)


class ParseSetupCodeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    def _assertRefused(self, text: str, reason: str) -> None:
        with self.assertRaises(SetupCodeError) as raised:
            parseSetupCode(text)
        logger.info(f"{text!r} refused: {raised.exception.reason} ({raised.exception.message})")
        self.assertEqual(raised.exception.reason, reason)

    def test_theClassTableIsTheDesignsEleven(self) -> None:
        self.assertEqual(
            {name: (entry.retryable, entry.regenerates) for name, entry in SETUP_CODE_CLASSES.items()},
            _DESIGN_CLASSES,
        )
        # Every class the gateway answers 422 for carries the change it asks for.
        for name in _NOT_RETRYABLE_CLASSES + ["SA_NAME_COLLISION"]:
            with self.subTest(name=name):
                self.assertTrue(SETUP_CODE_CLASSES[name].required_change)
        for name, entry in SETUP_CODE_CLASSES.items():
            with self.subTest(meaning=name):
                self.assertTrue(entry.meaning)

    def test_aWifSetupFailureParsesAsNotRetryable(self) -> None:
        code = parseSetupCode(
            "LUMESOF-SETUP-v2-WIF_SETUP_FAILED-lumesof-q7k2m9x0c4-tv8wz1hn3p5~iam.workloadIdentityPools.create.403"
        )

        self.assertEqual(code.class_name, "WIF_SETUP_FAILED")
        self.assertIs(
            classifyAnswer(code, source=SOURCE_GENERATED, locked=False),
            SetupCodeAnswer.NOT_RETRYABLE,
        )
        self.assertIsNone(projectNumberOf(code))

    def test_aCompleteCodesProjectNumberIsItsPnDetail(self) -> None:
        """Section 8: from v2 a COMPLETE code carries `pn.<digits>`."""
        prefix = "LUMESOF-SETUP-v2-COMPLETE-lumesof-q7k2m9x0c4-tv8wz1hn3p5"
        self.assertEqual(projectNumberOf(parseSetupCode(f"{prefix}~pn.123456789012")), 123456789012)
        self.assertEqual(
            projectNumberOf(parseSetupCode(f"{prefix}~pn.9223372036854775807")), 2**63 - 1
        )
        for detail in (
            "",                          # a v1 COMPLETE: no detail
            "~pn.",                      # no digits
            "~pn.0",                     # not a project number
            "~pn.0123",                  # a leading zero
            "~pn.12a4",                  # not digits
            "~pn.9223372036854775808",   # past the int64 column
            "~xpn.123",                  # not the pn. form
            "~pn.123.4",                 # trailing text
        ):
            with self.subTest(detail=detail):
                self.assertIsNone(projectNumberOf(parseSetupCode(f"{prefix}{detail}")))
        # Only a COMPLETE code carries one.
        failure = parseSetupCode(
            "LUMESOF-SETUP-v2-TRANSIENT-lumesof-q7k2m9x0c4-tv8wz1hn3p5~pn.123456789012"
        )
        self.assertIsNone(projectNumberOf(failure))

    def test_theLockedCollisionsRequiredChangeNamesTheConnection(self) -> None:
        connectionId = "0f8e2d5c-6a3b-4c1d-9e7f-1a2b3c4d5e6f"
        requiredChange = SETUP_CODE_CLASSES["SA_NAME_COLLISION"].requiredChangeFor(connectionId)
        logger.info(f"SA_NAME_COLLISION on a locked name: {requiredChange}")
        self.assertIn(f"restore its description to lumesof-connection:{connectionId}, ", requiredChange)
        self.assertNotIn("<connection id>", requiredChange)
        # A change that names no connection is unchanged.
        self.assertEqual(
            SETUP_CODE_CLASSES["BINDING_FAILED"].requiredChangeFor(connectionId),
            SETUP_CODE_CLASSES["BINDING_FAILED"].required_change,
        )

    def test_theDesignsExamplesParse(self) -> None:
        self.assertEqual(
            parseSetupCode(f"LUMESOF-SETUP-v1-COMPLETE-{_GENERATED_ID}"),
            SetupCode(version="v1", class_name="COMPLETE", account_id=_GENERATED_ID, detail=""),
        )
        self.assertEqual(
            parseSetupCode(f"LUMESOF-SETUP-v1-SA_NAME_COLLISION-{_GENERATED_ID}"),
            SetupCode(version="v1", class_name="SA_NAME_COLLISION", account_id=_GENERATED_ID, detail=""),
        )
        self.assertEqual(
            parseSetupCode("LUMESOF-SETUP-v1-TRANSIENT-acme-pipeline-runner~services.enable.503"),
            SetupCode(
                version="v1", class_name="TRANSIENT", account_id="acme-pipeline-runner", detail="services.enable.503",
            ),
        )

    def test_everyClassParses(self) -> None:
        for name in _DESIGN_CLASSES:
            with self.subTest(name=name):
                self.assertEqual(parseSetupCode(f"LUMESOF-SETUP-v1-{name}-{_GENERATED_ID}").class_name, name)

    def test_codesAtEachBoundParse(self) -> None:
        longest = f"LUMESOF-SETUP-v9999-ROLE_CREATE_FAILED-{_ID_30}~{_DETAIL_64}"
        logger.info(f"longest code ({len(longest)} characters): {longest}")
        self.assertEqual(len(longest), SETUP_CODE_MAX_LENGTH)
        self.assertEqual(SETUP_CODE_MAX_LENGTH, 134)
        # Within the validation record's varchar(160) and varchar(32).
        self.assertLessEqual(SETUP_CODE_MAX_LENGTH, 160)
        for text, expected in (
            (longest, SetupCode("v9999", "ROLE_CREATE_FAILED", _ID_30, _DETAIL_64)),
            ("LUMESOF-SETUP-v0-TRANSIENT-abcdef", SetupCode("v0", "TRANSIENT", "abcdef", "")),
            ("LUMESOF-SETUP-v1-TRANSIENT-abcdef~x", SetupCode("v1", "TRANSIENT", "abcdef", "x")),
            # Hyphens inside the id are the id's, not separators.
            ("LUMESOF-SETUP-v12-COMPLETE-a-b-c-d", SetupCode("v12", "COMPLETE", "a-b-c-d", "")),
        ):
            with self.subTest(text=text):
                self.assertEqual(parseSetupCode(text), expected)

    def test_oneCharacterPastEachBoundIsRefused(self) -> None:
        for text, reason in (
            (f"LUMESOF-SETUP-v99999-COMPLETE-{_GENERATED_ID}", REASON_VERSION),
            (f"LUMESOF-SETUP-v1-COMPLETE-{_ID_30}x", REASON_ACCOUNT_ID),
            ("LUMESOF-SETUP-v1-COMPLETE-abcde", REASON_ACCOUNT_ID),
            (f"LUMESOF-SETUP-v1-TRANSIENT-{_GENERATED_ID}~{_DETAIL_64}D", REASON_DETAIL),
            (f"LUMESOF-SETUP-v1-TRANSIENT-{_GENERATED_ID}~", REASON_DETAIL),
            (f"LUMESOF-SETUP-v9999-ROLE_CREATE_FAILED-{_ID_30}~{_DETAIL_64}D", REASON_LENGTH),
        ):
            with self.subTest(text=text):
                self._assertRefused(text, reason)

    def test_eachMalformedShapeIsRefused(self) -> None:
        for text, reason in (
            (f"LUMESOF-SETUP v1-COMPLETE-{_GENERATED_ID}", REASON_PREFIX),
            (f"lumesof-setup-v1-COMPLETE-{_GENERATED_ID}", REASON_PREFIX),
            (f"LUMESOF-OK-v1-COMPLETE-{_GENERATED_ID}", REASON_PREFIX),
            (f" LUMESOF-SETUP-v1-COMPLETE-{_GENERATED_ID}", REASON_PREFIX),
            ("", REASON_PREFIX),
            (f"LUMESOF-SETUP-1-COMPLETE-{_GENERATED_ID}", REASON_VERSION),
            (f"LUMESOF-SETUP-V1-COMPLETE-{_GENERATED_ID}", REASON_VERSION),
            (f"LUMESOF-SETUP-v-COMPLETE-{_GENERATED_ID}", REASON_VERSION),
            (f"LUMESOF-SETUP-v1-complete-{_GENERATED_ID}", REASON_CLASS),
            (f"LUMESOF-SETUP-v1-SUCCESS-{_GENERATED_ID}", REASON_CLASS),
            ("LUMESOF-SETUP-v1-COMPLETE", REASON_ACCOUNT_ID),
            ("LUMESOF-SETUP-v1-COMPLETE-", REASON_ACCOUNT_ID),
            (f"LUMESOF-SETUP-v1--{_GENERATED_ID}", REASON_CLASS),
            ("LUMESOF-SETUP-v1-COMPLETE-9abcdef", REASON_ACCOUNT_ID),
            ("LUMESOF-SETUP-v1-COMPLETE-abcdef-", REASON_ACCOUNT_ID),
            ("LUMESOF-SETUP-v1-COMPLETE-Abcdef", REASON_ACCOUNT_ID),
            (f"LUMESOF-SETUP-v1-COMPLETE-{_GENERATED_ID}@p.iam.gserviceaccount.com", REASON_ACCOUNT_ID),
            (f"LUMESOF-SETUP-v1-TRANSIENT-{_GENERATED_ID}~a-b", REASON_DETAIL),
            (f"LUMESOF-SETUP-v1-TRANSIENT-{_GENERATED_ID}~a b", REASON_DETAIL),
            (f"LUMESOF-SETUP-v1-TRANSIENT-{_GENERATED_ID}~a~b", REASON_DETAIL),
            (f"LUMESOF-SETUP-v1-COMPLETE-{_GENERATED_ID} ", REASON_ACCOUNT_ID),
            (f"LUMESOF-SETUP-v1-COMPLETE-{_GENERATED_ID}\n", REASON_ACCOUNT_ID),
            (f"LUMESOF-SETUP-v1-TRANSIENT-{_GENERATED_ID}~abc ", REASON_DETAIL),
        ):
            with self.subTest(text=text):
                self._assertRefused(text, reason)


class ClassifyAnswerTest(unittest.TestCase):
    def _code(self, className: str) -> SetupCode:
        return parseSetupCode(f"LUMESOF-SETUP-v1-{className}-{_GENERATED_ID}")

    def test_noCodeAndCompleteRunTheChecksWhateverTheRecord(self) -> None:
        for source in (SOURCE_GENERATED, SOURCE_CUSTOMER):
            for locked in (False, True):
                with self.subTest(source=source, locked=locked):
                    self.assertIs(classifyAnswer(None, source=source, locked=locked), SetupCodeAnswer.RUN_CHECKS)
                    self.assertIs(
                        classifyAnswer(self._code("COMPLETE"), source=source, locked=locked),
                        SetupCodeAnswer.RUN_CHECKS,
                    )

    def test_aCollisionRegeneratesOnlyAProvisionalGeneratedName(self) -> None:
        collision = self._code("SA_NAME_COLLISION")
        self.assertIs(classifyAnswer(collision, source=SOURCE_GENERATED, locked=False), SetupCodeAnswer.REGENERATE)
        # A name the customer chose is theirs: re-run or choose another id.
        self.assertIs(classifyAnswer(collision, source=SOURCE_CUSTOMER, locked=False), SetupCodeAnswer.RERUN)
        # The lock wins: treated as not retryable, whoever named it.
        self.assertIs(classifyAnswer(collision, source=SOURCE_GENERATED, locked=True), SetupCodeAnswer.NOT_RETRYABLE)
        self.assertIs(classifyAnswer(collision, source=SOURCE_CUSTOMER, locked=True), SetupCodeAnswer.NOT_RETRYABLE)

    def test_aTransientFailureIsReRunWhateverTheRecord(self) -> None:
        for source in (SOURCE_GENERATED, SOURCE_CUSTOMER):
            for locked in (False, True):
                with self.subTest(source=source, locked=locked):
                    self.assertIs(
                        classifyAnswer(self._code("TRANSIENT"), source=source, locked=locked),
                        SetupCodeAnswer.RERUN,
                    )

    def test_theOtherClassesAreNotRetryableWhateverTheRecord(self) -> None:
        self.assertEqual(len(_NOT_RETRYABLE_CLASSES), 8)
        for name in _NOT_RETRYABLE_CLASSES:
            for source in (SOURCE_GENERATED, SOURCE_CUSTOMER):
                for locked in (False, True):
                    with self.subTest(name=name, source=source, locked=locked):
                        self.assertIs(
                            classifyAnswer(self._code(name), source=source, locked=locked),
                            SetupCodeAnswer.NOT_RETRYABLE,
                        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
