"""Guards the graph tests against a protobuf major-version skew.

`graph_test` and `flow_graph_test` run with two complete `google/protobuf`
packages on `sys.path` at once:

  * the Bazel-provided pure-Python runtime, from `bazel_dep(name = "protobuf",
    version = "33.5")` in MODULE.bazel, which is google.protobuf 6.33.x; and
  * the pip wheel installed into `graph_test_site_packages_site` by
    `:graph_test_site_packages`, which also carries the `google._upb._message`
    extension the runtime binds to.

`google` is a namespace package, so which of the two supplies `google.protobuf`
is decided by `sys.path` order, which this repository does not control -- and
the `google._upb` C extension always comes from the pip wheel regardless. That
is survivable only while both copies share a major. The concrete failure is
recorded in `//lumecode/lumesof/lore/v1/runtime:requirements.txt`: pip protobuf
7.36.0's `_upb` extension needs `message.FrozenInstanceError`, which the 6.33.x
pure-Python runtime does not define, so the first proto import dies -- after a
clean build and a green test suite.

The assertions below are on the *major*, not on that attribute. Today an
unbounded resolve of this lock lands on protobuf 7.35.1, whose extension does
not need `FrozenInstanceError` yet, so an attribute check would be green right
up until pip floats one release further. The skew is the defect; the attribute
is one symptom of it, and only on some versions and some runners.

The bound that keeps them aligned lives in `graph/requirements.txt` and is
frozen into the committed `graph_test_requirements.lock`. Nothing else checks
it: the build succeeds, both other tests here pass on whichever runner happened
to order `sys.path` favourably, and the skew only shows up as a flake. These
tests are that check.
"""

import json
import logging
import os
import subprocess
import sys
import unittest

logging.basicConfig(level=logging.INFO)

_LOGGER = logging.getLogger(__name__)

# The major of the Bazel-provided protobuf runtime. MODULE.bazel pins
# `protobuf` 33.5, whose Python sources are google.protobuf 6.33.x.
_EXPECTED_MAJOR = "6"

# Imported by the child exactly as protobuf's own import chain does it:
# `descriptor` is the module that reaches into `message` and into the upb
# extension, so it is where a skew surfaces.
_CHILD_PROGRAM = """
import json
import sys

import google.protobuf
import google.protobuf.message
import google.protobuf.descriptor
from google.protobuf.internal import api_implementation

try:
    import google._upb._message as upb

    upbFile = upb.__file__
except ImportError:
    upbFile = None

json.dump(
    {
        "version": google.protobuf.__version__,
        "packageFile": google.protobuf.__file__,
        "messageFile": google.protobuf.message.__file__,
        "descriptorFile": google.protobuf.descriptor.__file__,
        "apiImplementation": api_implementation.Type(),
        "upbFile": upbFile,
    },
    sys.stdout,
)
"""


def _protobufCopiesOnSysPath() -> dict[str, str]:
    """Maps every importable `google/protobuf/__init__.py` to its `__version__`.

    Walks the real `sys.path` of this test process, which is the runfiles layout
    the other tests in this package run under.
    """
    copies: dict[str, str] = {}
    for entry in sys.path:
        if not entry:
            continue
        initPath = os.path.join(entry, "google", "protobuf", "__init__.py")
        if not os.path.isfile(initPath):
            continue
        realPath = os.path.realpath(initPath)
        if realPath in copies:
            continue
        version = ""
        with open(initPath, encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("__version__"):
                    version = line.split("=", 1)[1].strip().strip("'\"")
                    break
        copies[realPath] = version
    return copies


def _majorMinor(version: str) -> str:
    """`"6.33.6"` -> `"6.33"`. See the assertion that uses it."""
    parts = version.split(".")
    return ".".join(parts[:2])


def _wheelVersionBesideExtension(upb_file: str) -> str:
    """The protobuf wheel version installed in the same tree as `_upb`.

    `google/_upb/_message*.so` sits two directories below the site-packages
    root pip installed the wheel into, and pip writes `protobuf-<version>
    .dist-info/` into that same root. The extension exports no version of its
    own, so this is the only way to name the release it was built for.
    """
    extensionRoot = os.path.realpath(
        os.path.join(os.path.dirname(upb_file), os.pardir, os.pardir)
    )
    distInfos = sorted(
        name
        for name in os.listdir(extensionRoot)
        if name.startswith("protobuf-") and name.endswith(".dist-info")
    )
    if len(distInfos) != 1:
        raise AssertionError(
            f"expected exactly one protobuf dist-info beside the _upb "
            f"extension in {extensionRoot}, found {distInfos}"
        )
    return distInfos[0][len("protobuf-") : -len(".dist-info")]


class ProtobufRuntimeTest(unittest.TestCase):
    def test_everyProtobufOnSysPathSharesTheBazelRuntimeMajor(self) -> None:
        """The defect itself: two protobufs of different majors in one runfiles.

        This assertion does not depend on which copy wins the import, so it is
        red on every runner rather than only the unlucky ones.
        """
        copies = _protobufCopiesOnSysPath()
        _LOGGER.info(f"google.protobuf copies on sys.path: {copies}")

        self.assertNotEqual(copies, {}, msg=f"no google/protobuf found on sys.path={sys.path}")
        for path, version in copies.items():
            self.assertNotEqual(version, "", msg=f"no __version__ in {path}")
            self.assertEqual(
                version.split(".")[0],
                _EXPECTED_MAJOR,
                msg=(
                    f"{path} is protobuf {version}, but MODULE.bazel's protobuf module "
                    f"provides {_EXPECTED_MAJOR}.x. Copies found: {copies}"
                ),
            )

    def test_protobufImportsCleanlyInAFreshSubprocess(self) -> None:
        """Imports protobuf from scratch under this test's own runfiles.

        A fresh interpreter is the point: by the time a test body runs, the
        generated `*_pb2` modules have already imported protobuf, so an
        in-process import proves nothing about the import that fails.
        """
        environment = dict(os.environ)
        environment["PYTHONPATH"] = os.pathsep.join(entry for entry in sys.path if entry)

        completed = subprocess.run(
            [sys.executable, "-c", _CHILD_PROGRAM],
            env=environment,
            capture_output=True,
            text=True,
        )
        _LOGGER.info(f"child stdout: {completed.stdout}")
        _LOGGER.info(f"child stderr: {completed.stderr}")

        self.assertEqual(
            completed.returncode,
            0,
            msg=f"importing protobuf failed:\n{completed.stderr}",
        )

        report = json.loads(completed.stdout)
        self.assertEqual(
            report["version"].split(".")[0],
            _EXPECTED_MAJOR,
            msg=f"resolved protobuf {report['version']} from {report['messageFile']}",
        )
        # The pairing that actually produces the CI failure: the pure-Python
        # package that won the import against the C extension that is bound to
        # it.
        #
        # `message` versus `descriptor` was asserted here before and could not
        # fail. `google.protobuf` is a *regular* package in both trees, so once
        # one of them wins, every submodule under it comes from that same
        # `__path__` -- the two dirnames were equal by construction, on a
        # skewed runfiles as much as on a healthy one.
        #
        # `google._upb._message` is the one piece that does not follow the
        # winner. Bazel's `protobuf_python` ships no `_upb` at all, so the
        # extension is always the pip wheel's, whichever `google/protobuf`
        # `sys.path` order happened to select. When the pip wheel is 7.x and
        # the Bazel runtime wins at 6.x, that is exactly the pairing that dies
        # on `message.FrozenInstanceError`.
        #
        # The extension carries no version of its own, so its wheel's is read
        # from the `protobuf-*.dist-info` installed beside it -- the same
        # site-packages tree, by definition of how pip installs a wheel -- and
        # compared with the version of the package that won.
        upbFile = report["upbFile"]
        self.assertIsNotNone(
            upbFile,
            msg=(
                f"google._upb._message did not import, so the pip protobuf "
                f"wheel is not on the child's path at all and this test proves "
                f"nothing: {report}"
            ),
        )
        extensionVersion = _wheelVersionBesideExtension(upbFile)
        _LOGGER.info(
            f"winning google.protobuf {report['version']} against the "
            f"google._upb extension from protobuf {extensionVersion}"
        )
        # Compared on `major.minor`, not on the full version. The two are
        # already a patch apart in this repository -- MODULE.bazel pins
        # `protobuf` 33.5, so the Bazel runtime is 6.33.5, while the committed
        # lock resolves the pip wheel to 6.33.6 -- and that has never been the
        # defect. protobuf releases the pure-Python runtime and its upb
        # extension together per minor, so a shared `major.minor` is what
        # "these two are one runtime" means here, and a minor or major apart is
        # the skew: 7.36.0's extension needing `message.FrozenInstanceError`
        # from a 6.33.x runtime is exactly that, one minor at a time.
        self.assertEqual(
            _majorMinor(report["version"]),
            _majorMinor(extensionVersion),
            msg=(
                f"the google.protobuf package that won the import is "
                f"{report['version']} from {report['packageFile']}, but the "
                f"google._upb._message extension bound to it comes from "
                f"protobuf {extensionVersion} at {upbFile}. Those two are one "
                f"runtime and cannot be a minor apart: raise the `protobuf` "
                f"bazel_dep in MODULE.bazel, or bound this lock's "
                f"`requirements.txt` to the runtime's minor."
            ),
        )


if __name__ == "__main__":
    unittest.main()
