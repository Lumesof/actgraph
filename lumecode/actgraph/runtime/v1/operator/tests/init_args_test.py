import unittest

from lumecode.actgraph.runtime.v1.operator import init_args


class NormalizeInitArgFlagTests(unittest.TestCase):
    def test_bareKeyGainsDoubleDash(self) -> None:
        self.assertEqual(init_args.normalizeInitArgFlag("threshold"), "--threshold")

    def test_alreadyPrefixedKeyIsUnchanged(self) -> None:
        self.assertEqual(init_args.normalizeInitArgFlag("--verbose"), "--verbose")

    def test_shortFlagIsNotDoublePrefixed(self) -> None:
        self.assertEqual(init_args.normalizeInitArgFlag("-v"), "-v")


class ValidateInitArgKeyTests(unittest.TestCase):
    def test_returnsNormalizedFlag(self) -> None:
        self.assertEqual(init_args.validateInitArgKey("threshold"), "--threshold")

    def test_emptyKeyRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.validateInitArgKey("")

    def test_whitespaceOnlyKeyRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.validateInitArgKey("   ")

    def test_internalWhitespaceRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.validateInitArgKey("two words")

    def test_equalsSignRejected(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            init_args.validateInitArgKey("threshold=5")
        self.assertIn("'='", str(ctx.exception))

    def test_reservedSidecarUriRejectedBare(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            init_args.validateInitArgKey("sidecar-uri")
        self.assertIn("reserved", str(ctx.exception))

    def test_reservedSidecarUriRejectedPrefixed(self) -> None:
        with self.assertRaises(ValueError):
            init_args.validateInitArgKey("--sidecar-uri")

    def test_reservedHelpRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.validateInitArgKey("help")

    def test_reservedShortHelpRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.validateInitArgKey("-h")


class ValidateInitArgsTests(unittest.TestCase):
    def test_noneIsAccepted(self) -> None:
        init_args.validateInitArgs(None)

    def test_emptyMappingIsAccepted(self) -> None:
        init_args.validateInitArgs({})

    def test_validMappingIsAccepted(self) -> None:
        init_args.validateInitArgs({"threshold": "5", "--mode": "fast"})

    def test_nonMappingRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.validateInitArgs(["threshold", "5"])

    def test_nonStringValueRejectedNamingOperatorAndKey(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            init_args.validateInitArgs({"threshold": 5}, operatorName="sorter")
        message = str(ctx.exception)
        self.assertIn("threshold", message)
        self.assertIn("sorter", message)
        self.assertIn("int", message)

    def test_reservedKeyRejectedNamingOperator(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            init_args.validateInitArgs({"sidecar-uri": "x"}, operatorName="sorter")
        self.assertIn("sorter", str(ctx.exception))


class ExpandInitArgsTests(unittest.TestCase):
    def test_emptyStringReturnsEmptyList(self) -> None:
        self.assertEqual(init_args.expandInitArgs(""), [])

    def test_whitespaceOnlyReturnsEmptyList(self) -> None:
        self.assertEqual(init_args.expandInitArgs("   "), [])

    def test_emptyJsonObjectReturnsEmptyList(self) -> None:
        self.assertEqual(init_args.expandInitArgs("{}"), [])

    def test_singleKeyValuePair(self) -> None:
        self.assertEqual(init_args.expandInitArgs('{"threshold": "5"}'), ["--threshold", "5"])

    def test_alreadyPrefixedKeyIsNotDoublePrefixed(self) -> None:
        self.assertEqual(init_args.expandInitArgs('{"--verbose": "true"}'), ["--verbose", "true"])

    def test_multipleKeysProduceFlatList(self) -> None:
        self.assertEqual(
            init_args.expandInitArgs('{"a": "1", "b": "2"}'), ["--a", "1", "--b", "2"]
        )

    def test_numericValueRejected(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            init_args.expandInitArgs('{"threshold": 5}')
        self.assertIn("must be a JSON string", str(ctx.exception))

    def test_boolValueRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.expandInitArgs('{"verbose": true}')

    def test_nullValueRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.expandInitArgs('{"threshold": null}')

    def test_nestedObjectValueRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.expandInitArgs('{"threshold": {"a": "1"}}')

    def test_nestedArrayValueRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.expandInitArgs('{"threshold": ["1"]}')

    def test_malformedJsonRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.expandInitArgs("{not valid json")

    def test_jsonArrayRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.expandInitArgs('["a", "b"]')

    def test_jsonStringRejected(self) -> None:
        with self.assertRaises(ValueError):
            init_args.expandInitArgs('"just a string"')

    def test_reservedKeyRejected(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            init_args.expandInitArgs('{"sidecar-uri": "unix:///tmp/evil.sock"}')
        self.assertIn("reserved", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
