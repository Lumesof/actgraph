"""Requires a real Docker daemon. `bazel test --test_tag_filters=docker`.

`buildLabelFilterTerms` refuses a blank or whitespace-only label value, and its
docstring justifies that refusal with a claim about how Docker's `label` filter
behaves. That claim was wrong once already, in a way no unit test could catch:
the code said `label=key=` matches "the key with any value" and so *widens* a
listing, when the daemon in fact matches it against the empty string exactly and
so *narrows* the listing to nothing. The guard was right and its stated reason
was backwards, which is the worst shape a comment can have -- the next reader
reasons from the fiction rather than rediscovering the fact.

So the fact lives here, against the daemon, rather than only in prose. Every
line of the table in `buildLabelFilterTerms`'s docstring is one assertion below:

    label=<key>=TOKEN-A    -> TOKEN-A only
    label=<key>=           -> the empty-valued container only
    label=<key>=<3 spaces> -> the three-space container only
    label=<key>            -> every container carrying the key (key-presence)
    label=<key>= TOKEN-A   -> nothing: the daemon does not trim

A fake cannot make any of these claims; it would be asserting the assumption
under test. Note in particular that the daemon does *not* trim the filter value
-- the `docker` CLI does, in its own `--filter` flag parser, before the daemon
ever sees the term. Production here goes through the SDK and the HTTP API, so
the daemon's untrimmed behaviour is the one that governs, and it is why the
renderer must strip the value itself rather than relying on Docker to.

The last test is the one that ties all of this back to production code: a
container labelled by `buildIdentityLabels` with a padded token is found by
`async_listContainersByLabels` given that same padded token, which is only true
because the rendered term carries the *stripped* value. Return the original and
this goes red against a real daemon.

Marked `manual`: it needs a daemon and a network to pull `busybox` from.
"""

from __future__ import annotations

import unittest
import uuid

from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import ciSlotLabels
from lumecode.actgraph.runtime.v1.executor.local.docker_client_adapter import (
    DockerClientAdapter,
)
from lumecode.actgraph.runtime.v1.executor.local.tests import local_workload_fixtures

#: Small, and it never runs: every container here is created and left in
#: `created`, because a label filter reads `Config.Labels` and does not care.
_PROBE_IMAGE = "busybox:1.36"

_MANAGED_BY = local_launch_spec.LABEL_MANAGED_BY_KEY

_TOKEN_A = "TOKEN-A"
_TOKEN_B = "TOKEN-B"
_THREE_SPACES = "   "


class DockerLabelFilterSemanticsTests(unittest.IsolatedAsyncioTestCase):
    """What Docker's `label` filter actually does, measured not assumed."""

    async def asyncSetUp(self) -> None:
        import docker

        self.client = docker.from_env()
        self.addCleanup(self.client.close)
        try:
            self.client.images.get(_PROBE_IMAGE)
        except docker.errors.ImageNotFound:
            self.client.images.pull(_PROBE_IMAGE)

        # Every probe container carries this, and every listing below is
        # filtered on it as well. Without that scoping these assertions would
        # be about whatever else happens to be on the host -- including real
        # lumeflow containers from a concurrent run, which carry the very key
        # under test.
        self.runId = uuid.uuid4().hex
        self.probeKey = "lumeflow-filter-semantics-probe"
        self.namePrefix = f"lf-filter-probe-{self.runId[:12]}"

        self.byLabelValue: dict[str, str] = {}
        for suffix, managedBy in (
            ("a", _TOKEN_A),
            ("b", _TOKEN_B),
            ("empty", ""),
            ("spaces", _THREE_SPACES),
        ):
            self.byLabelValue[suffix] = self._createProbe(
                suffix=suffix,
                labels={self.probeKey: self.runId, _MANAGED_BY: managedBy},
            )

        # The daemon must have stored the awkward values verbatim; if it
        # normalised them, every assertion below would be measuring the
        # daemon's *writer* rather than its filter.
        self.assertEqual(self._readLabel("empty"), "")
        self.assertEqual(self._readLabel("spaces"), _THREE_SPACES)

    def _createProbe(self, *, suffix: str, labels: dict[str, str]) -> str:
        container = self.client.containers.create(
            _PROBE_IMAGE,
            ["true"],
            name=f"{self.namePrefix}-{suffix}",
            # The CI-slot label, so a run killed before its cleanups leaves
            # nothing the slot's own cleanup cannot find (AGENTS.md, "Docker in
            # tests"). It is not a key any filter below reads.
            labels={**labels, **ciSlotLabels()},
        )
        # Registered immediately, so a failure between create and the next
        # statement still removes the container.
        self.addCleanup(container.remove, force=True)
        return str(container.id)

    def _readLabel(self, suffix: str) -> str:
        container = self.client.containers.get(self.byLabelValue[suffix])
        return str(container.attrs["Config"]["Labels"].get(_MANAGED_BY, "<absent>"))

    def _listSuffixes(self, *terms: str) -> list[str]:
        """Probe containers matching `terms`, named by their suffix.

        The run-scoping term is added here rather than at each call site so no
        assertion can accidentally be written against the whole host.
        """
        containers = self.client.containers.list(
            all=True,
            filters={"label": [f"{self.probeKey}={self.runId}", *terms]},
        )
        return sorted(
            str(container.name).rsplit("-", 1)[-1] for container in containers
        )

    def test_anExactValueMatchesOnlyThatContainer(self) -> None:
        self.assertEqual(self._listSuffixes(f"{_MANAGED_BY}={_TOKEN_A}"), ["a"])

    def test_anEmptyValueMatchesOnlyTheEmptyValuedContainer(self) -> None:
        """The correction. `label=key=` narrows to `""`; it does not widen.

        If this ever returns `["a", "b", "empty", "spaces"]` then the original
        docstring was right after all and `buildLabelFilterTerms`'s stated
        reasoning has to be put back.
        """
        self.assertEqual(self._listSuffixes(f"{_MANAGED_BY}="), ["empty"])

    def test_aBareKeyIsTheKeyPresenceForm(self) -> None:
        """*This* is the "any value" filter -- no `=` at all.

        `buildLabelFilterTerms` renders `key=value` unconditionally and so can
        never emit this form, which is the reason a blank value is a narrowing
        bug rather than the widening one it was documented as.
        """
        self.assertEqual(
            self._listSuffixes(_MANAGED_BY),
            ["a", "b", "empty", "spaces"],
        )

    def test_aWhitespaceValueMatchesOnlyTheWhitespaceContainer(self) -> None:
        """The daemon does not trim: `key=<3 spaces>` is not `key=`.

        The `docker` CLI would have collapsed these two, in its own flag parser
        before the request is built. Production reaches the daemon through the
        SDK, so the untrimmed behaviour is the one that applies -- and a
        whitespace token is therefore its own unmatchable filter rather than an
        alias for the blank one.
        """
        self.assertEqual(
            self._listSuffixes(f"{_MANAGED_BY}={_THREE_SPACES}"),
            ["spaces"],
        )

    def test_aPaddedValueMatchesNothing(self) -> None:
        """Byte for byte, which is the whole case for stripping in the renderer.

        `buildIdentityLabels` writes the token stripped. A filter term carrying
        the unstripped spelling therefore matches no container this executor
        ever created.
        """
        self.assertEqual(self._listSuffixes(f"{_MANAGED_BY}= {_TOKEN_A} "), [])

    async def test_aPaddedTokenStillFindsTheContainerThroughTheAdapter(self) -> None:
        """End to end: the renderer's strip is what makes the sweep find it.

        The container is labelled by `buildIdentityLabels` -- which strips the
        token before writing it -- and looked up through the real adapter with
        the *padded* spelling. That only resolves because
        `buildLabelFilterTerms` strips the value too. A renderer that returned
        the original would render ` TOKEN-A `, which the test above shows the
        daemon matches against nothing.
        """
        paddedToken = f"  {self.runId[:8]}-padded  "
        writtenLabels = local_launch_spec.buildIdentityLabels(
            jobId=local_workload_fixtures.DEFAULT_JOB_ID,
            executorId=local_workload_fixtures.DEFAULT_EXECUTOR_ID,
            operatorName=local_workload_fixtures.DEFAULT_OPERATOR_NAME,
            managedByToken=paddedToken,
        )
        self.assertEqual(writtenLabels[_MANAGED_BY], paddedToken.strip())
        self._createProbe(
            suffix="adapter",
            labels={self.probeKey: self.runId, **writtenLabels},
        )

        adapter = DockerClientAdapter.buildFromEnvironment()
        self.addAsyncCleanup(adapter.async_close)
        observed = await adapter.async_listContainersByLabels(
            labels={self.probeKey: self.runId, _MANAGED_BY: paddedToken},
        )
        self.assertEqual(
            [container.name for container in observed],
            [f"{self.namePrefix}-adapter"],
        )


if __name__ == "__main__":
    unittest.main()
