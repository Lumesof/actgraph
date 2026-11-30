"""Tests for the one listing operation the narrow Docker protocol has.

`async_listContainersByLabels` is the operation the crash sweep uses to find a
container whose create landed and whose registration did not. Three properties
make it safe, and all three are easy to lose in a "simplification":

1. **It refuses an empty mapping.** `docker_api`'s module docstring claims this
   backend cannot enumerate the host. An unguarded `{}` would make that claim
   false through the only method that could, and the sweep would then be capable
   of finding -- and removing -- a concurrently running stack's live operator.
2. **It lists stopped containers.** `auto_remove=False` is deliberate, so the
   containers most in need of reclaiming are the ones that already exited. A
   running-only listing answers "nothing to do" in exactly that case.
3. **Matching is conjunctive.** Every label, or the container is not ours.

They are asserted here against both implementations of the protocol -- the SDK
adapter over a stub client, and the in-memory fake every other test in this
package reconciles against -- because a fake that is more permissive than the
real thing is how a test comes to prove the opposite of what it says.
"""

from __future__ import annotations

import threading
import unittest
from typing import Any

from lumecode.actgraph.runtime.v1.executor.local import local_launch_spec
from lumecode.actgraph.runtime.v1.executor.local.docker_api import (
    ContainerRunSpec,
    DockerApi,
    DockerApiTimeoutError,
    buildLabelFilterTerms,
)
from lumecode.actgraph.runtime.v1.executor.local.docker_client_adapter import (
    DockerClientAdapter,
)
from lumecode.actgraph.runtime.v1.executor.local.tests import local_workload_fixtures
from lumecode.actgraph.runtime.v1.executor.local.tests.fake_docker_api import (
    FakeDockerApi,
    RaisingDockerApi,
)

_RUN_TOKEN = "4242-0123456789ab"
_OTHER_RUN_TOKEN = "9999-ba9876543210"


class _StubSdkContainer:
    """A container shaped the way `docker inspect` shapes one.

    The nested `attrs` dictionary rather than a flat object, because
    `buildObservedContainer` is what flattens it and a stub that handed over
    already-flat fields would let the adapter skip that step undetected.
    """

    def __init__(
        self,
        *,
        containerId: str,
        name: str,
        labels: dict[str, str],
        running: bool,
        exitCode: int = 0,
    ) -> None:
        self.id = containerId
        self.name = name
        self.attrs = {
            # Leading slash, exactly as the daemon reports it.
            "Name": f"/{name}",
            "Config": {"Labels": dict(labels)},
            "State": {
                "Status": "running" if running else "exited",
                "Running": running,
                "ExitCode": exitCode,
                "OOMKilled": False,
            },
            "RestartCount": 0,
        }


class _StubContainerCollection:
    """`client.containers`, with a `list` that really filters.

    `all` and `filters` are keyword-only and have **no defaults**: an adapter
    that stopped passing either would raise `TypeError` here rather than quietly
    listing under whatever default the stub had chosen for it.
    """

    def __init__(self, containers: list[_StubSdkContainer]) -> None:
        self._containers = containers
        self.listCalls: list[dict[str, Any]] = []
        self.blockUntil: threading.Event | None = None

    def list(self, *, all: bool, filters: dict[str, Any]) -> list[_StubSdkContainer]:  # noqa: A002
        self.listCalls.append({"all": all, "filters": filters})
        if self.blockUntil is not None:
            self.blockUntil.wait(30.0)
        terms = set(filters.get("label", ()))
        matched = []
        for container in self._containers:
            labels = container.attrs["Config"]["Labels"]
            containerTerms = {f"{key}={value}" for key, value in labels.items()}
            if not terms.issubset(containerTerms):
                continue
            if not all and not container.attrs["State"]["Running"]:
                continue
            matched.append(container)
        return matched


class _StubDockerClient:
    def __init__(self, containers: list[_StubSdkContainer]) -> None:
        self.containers = _StubContainerCollection(containers)

    def close(self) -> None:
        return


def _buildManagedLabels(*, runToken: str) -> dict[str, str]:
    """The labels a container of ours actually carries, from the real renderer.

    `buildIdentityLabels` and not a dict literal, because the listing is only
    correct if it matches on the keys production *writes*. A fixture that
    planted `lumeflow-managed-by` by hand would keep passing if the renderer
    stopped writing it -- the listing would find nothing in production and
    everything here.
    """
    return local_launch_spec.buildIdentityLabels(
        jobId=local_workload_fixtures.DEFAULT_JOB_ID,
        executorId=local_workload_fixtures.DEFAULT_EXECUTOR_ID,
        operatorName=local_workload_fixtures.DEFAULT_OPERATOR_NAME,
        managedByToken=runToken,
    )


def _buildStubContainers() -> list[_StubSdkContainer]:
    return [
        _StubSdkContainer(
            containerId="aaaa0000",
            name="lf-op-running",
            labels=_buildManagedLabels(runToken=_RUN_TOKEN),
            running=True,
        ),
        _StubSdkContainer(
            containerId="bbbb0000",
            name="lf-op-exited",
            labels=_buildManagedLabels(runToken=_RUN_TOKEN),
            running=False,
            exitCode=137,
        ),
        _StubSdkContainer(
            containerId="cccc0000",
            name="lf-op-other-run",
            labels=_buildManagedLabels(runToken=_OTHER_RUN_TOKEN),
            running=True,
        ),
        # Not ours, and carrying none of our keys: the host is full of these,
        # and every one of them is a container the sweep must never see.
        _StubSdkContainer(
            containerId="dddd0000",
            name="somebody-elses-postgres",
            labels={},
            running=True,
        ),
    ]


class LabelFilterTermTests(unittest.TestCase):
    def test_termsAreRenderedSortedAsKeyEqualsValue(self) -> None:
        self.assertEqual(
            buildLabelFilterTerms({"z": "1", "a": "2"}),
            ["a=2", "z=1"],
        )

    def test_anEmptyMappingIsRefused(self) -> None:
        with self.assertRaises(ValueError):
            buildLabelFilterTerms({})

    def test_aBlankValueIsRefused(self) -> None:
        """`label=key=` is an exact match against the empty string.

        Measured on a live daemon, and pinned there by
        `docker_label_filter_semantics_docker_test`: `label=key=` returns only
        containers whose label is literally `""`, and the key-presence form is
        the bare `key` with no `=`, which this renderer never emits. Since
        `buildIdentityLabels` omits the label rather than writing a blank token,
        such a filter matches nothing this executor created -- so the danger is
        a sweep that reports confidently that the run owns nothing, not a
        widened one.
        """
        with self.assertRaises(ValueError):
            buildLabelFilterTerms({local_launch_spec.LABEL_MANAGED_BY_KEY: ""})

    def test_aWhitespaceOnlyValueIsRefused(self) -> None:
        """`"   "` is truthy, so an un-stripped guard lets it straight through.

        It renders `key=   `, which the daemon matches against a label that is
        literally three spaces -- a value `buildIdentityLabels` strips and so
        never writes. Exactly as confidently empty as the blank spelling, and
        harder to see in a filter string, which is why both reach one refusal.
        """
        with self.assertRaises(ValueError):
            buildLabelFilterTerms({local_launch_spec.LABEL_MANAGED_BY_KEY: "   "})

    def test_aBlankKeyIsRefused(self) -> None:
        with self.assertRaises(ValueError):
            buildLabelFilterTerms({"": _RUN_TOKEN})

    def test_aWhitespaceOnlyKeyIsRefused(self) -> None:
        """Keys get the same stripping as values, for the same reason.

        Nothing about a label key makes surrounding whitespace meaningful, and
        `key   =token` is a filter no container of ours can satisfy.
        """
        with self.assertRaises(ValueError):
            buildLabelFilterTerms({"   ": _RUN_TOKEN})

    def test_aBlankValueIsRefusedEvenBesideAGoodOne(self) -> None:
        """Every entry is checked, not just the first.

        A guard that stopped at `next(iter(labels))` would pass this mapping
        through, and the unmatchable term would sit beside a correctly scoped
        one where it is hardest to notice -- the conjunctive filter then
        matching nothing at all.
        """
        with self.assertRaises(ValueError):
            buildLabelFilterTerms(
                {
                    local_launch_spec.LABEL_APP_KEY: local_launch_spec.LABEL_APP_VALUE,
                    local_launch_spec.LABEL_MANAGED_BY_KEY: "",
                }
            )

    def test_aWhitespaceOnlyValueIsRefusedEvenBesideAGoodOne(self) -> None:
        with self.assertRaises(ValueError):
            buildLabelFilterTerms(
                {
                    local_launch_spec.LABEL_APP_KEY: local_launch_spec.LABEL_APP_VALUE,
                    local_launch_spec.LABEL_MANAGED_BY_KEY: "   ",
                }
            )

    def test_theRenderedTermCarriesTheStrippedValue(self) -> None:
        """Stripped, not original -- and that choice is what makes it match.

        The daemon compares the term against the stored label byte for byte, so
        ` TOKEN ` finds nothing, while `buildIdentityLabels` writes the token
        already stripped. Returning the original would render the one spelling
        that cannot match the container production actually labelled.
        """
        self.assertEqual(
            buildLabelFilterTerms(
                {local_launch_spec.LABEL_MANAGED_BY_KEY: f"  {_RUN_TOKEN}  "}
            ),
            [f"{local_launch_spec.LABEL_MANAGED_BY_KEY}={_RUN_TOKEN}"],
        )

    def test_theRenderedTermCarriesTheStrippedKey(self) -> None:
        self.assertEqual(
            buildLabelFilterTerms({f"  {local_launch_spec.LABEL_APP_KEY}  ": "v"}),
            [f"{local_launch_spec.LABEL_APP_KEY}=v"],
        )

    def test_keysDifferingOnlyByWhitespaceEmitBothTerms(self) -> None:
        """One term per entry, because collapsing would drop a caller's mapping.

        Two keys that strip to the same thing are a caller contradiction. The
        renderer emits both terms, so the conjunctive filter matches nothing --
        the loud answer. Collapsing through a stripped dict would silently keep
        whichever entry came last and return a confidently scoped listing built
        from half the caller's request, which is the same silent-wrong-answer
        shape the blank-value guard exists to prevent.
        """
        self.assertEqual(
            buildLabelFilterTerms({"a": "1", " a ": "2"}),
            ["a=1", "a=2"],
        )

    def test_paddedAndBareSpellingsRenderOneFilter(self) -> None:
        """A value that differs only by surrounding space is not a second filter.

        Asserted as an equality between the two renderings rather than against a
        literal, because the property is that the caller cannot accidentally
        produce two different listings for one intent.
        """
        self.assertEqual(
            buildLabelFilterTerms(
                {local_launch_spec.LABEL_MANAGED_BY_KEY: f"\t{_RUN_TOKEN} "}
            ),
            buildLabelFilterTerms(
                {local_launch_spec.LABEL_MANAGED_BY_KEY: _RUN_TOKEN}
            ),
        )


class DockerClientAdapterListTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.client = _StubDockerClient(_buildStubContainers())
        self.adapter = DockerClientAdapter(
            client=self.client,
            requestTimeoutSeconds=5.0,
        )
        self.addAsyncCleanup(self.adapter.async_close)

    async def test_stoppedContainersAreListedToo(self) -> None:
        """`all=True`, asserted through its effect and not only its argument.

        The exited container is the one the sweep exists for: `auto_remove` is
        false, so an operator that died leaves it on the daemon, and a listing
        that skipped it would report nothing to reclaim at the only moment there
        is something to reclaim.
        """
        observed = await self.adapter.async_listContainersByLabels(
            labels={local_launch_spec.LABEL_MANAGED_BY_KEY: _RUN_TOKEN},
        )
        self.assertEqual(
            sorted(container.name for container in observed),
            ["lf-op-exited", "lf-op-running"],
        )
        self.assertIs(self.client.containers.listCalls[0]["all"], True)

    async def test_theFilterIsTheRenderedLabelTerms(self) -> None:
        await self.adapter.async_listContainersByLabels(
            labels={
                local_launch_spec.LABEL_APP_KEY: local_launch_spec.LABEL_APP_VALUE,
                local_launch_spec.LABEL_MANAGED_BY_KEY: _RUN_TOKEN,
            },
        )
        self.assertEqual(
            self.client.containers.listCalls[0]["filters"],
            {
                "label": [
                    f"{local_launch_spec.LABEL_APP_KEY}="
                    f"{local_launch_spec.LABEL_APP_VALUE}",
                    f"{local_launch_spec.LABEL_MANAGED_BY_KEY}={_RUN_TOKEN}",
                ]
            },
        )

    async def test_anotherRunsContainersAreNotReturned(self) -> None:
        observed = await self.adapter.async_listContainersByLabels(
            labels={local_launch_spec.LABEL_MANAGED_BY_KEY: _OTHER_RUN_TOKEN},
        )
        self.assertEqual([container.name for container in observed], ["lf-op-other-run"])

    async def test_resultsGoThroughTheObservedContainerFlattener(self) -> None:
        """Same shape as every other read on this protocol.

        In particular the daemon's leading slash is gone from the name and the
        exit code is populated, both of which are `buildObservedContainer`'s
        doing. A listing that returned raw SDK objects would typecheck and then
        fail wherever a caller read `.name`.
        """
        observed = await self.adapter.async_listContainersByLabels(
            labels={local_launch_spec.LABEL_MANAGED_BY_KEY: _RUN_TOKEN},
        )
        byName = {container.name: container for container in observed}
        exited = byName["lf-op-exited"]
        self.assertEqual(exited.containerId, "bbbb0000")
        self.assertFalse(exited.running)
        self.assertEqual(exited.exitCode, 137)
        self.assertEqual(
            exited.getLabel(local_launch_spec.LABEL_MANAGED_BY_KEY),
            _RUN_TOKEN,
        )

    async def test_anEmptyMappingIsRefusedBeforeTheDaemonIsCalled(self) -> None:
        """Refused, and refused *early*.

        Asserting the exception alone would not distinguish this from a guard
        placed after the call, which would still have enumerated the host.
        """
        with self.assertRaises(ValueError):
            await self.adapter.async_listContainersByLabels(labels={})
        self.assertEqual(self.client.containers.listCalls, [])

    async def test_theCallIsBoundedByTheRequestTimeout(self) -> None:
        """It goes through `_async_call`, so a wedged daemon cannot hang a sweep.

        A direct, unwrapped SDK call would block the event loop for as long as
        the daemon felt like, and no assertion about the returned containers
        would notice.
        """
        released = threading.Event()
        self.addCleanup(released.set)
        client = _StubDockerClient(_buildStubContainers())
        client.containers.blockUntil = released
        adapter = DockerClientAdapter(client=client, requestTimeoutSeconds=0.05)
        self.addAsyncCleanup(adapter.async_close)
        with self.assertRaises(DockerApiTimeoutError) as caught:
            await adapter.async_listContainersByLabels(
                labels={local_launch_spec.LABEL_MANAGED_BY_KEY: _RUN_TOKEN},
            )
        self.assertEqual(caught.exception.operation, "list_containers_by_labels")


class FakeDockerApiListTests(unittest.IsolatedAsyncioTestCase):
    async def _async_create(self, *, name: str, runToken: str, running: bool) -> None:
        """Create with the renderer's labels, through the fake's own create path.

        Both halves matter. The labels come from `buildIdentityLabels`, so the
        listing is matching on keys production writes rather than on keys this
        test invented; and they arrive through `async_createContainer`, so the
        container exists in the fake the same way a launched one does.
        """
        await self.api.async_createContainer(
            spec=ContainerRunSpec(
                name=name,
                image=local_workload_fixtures.DEFAULT_OPERATOR_IMAGE,
                labels=_buildManagedLabels(runToken=runToken),
            )
        )
        containerId = self.api.containersByName[name].containerId
        await self.api.async_startContainer(containerId=containerId)
        if not running:
            await self.api.async_stopContainer(containerId=containerId, timeoutSeconds=0)

    async def asyncSetUp(self) -> None:
        self.api = FakeDockerApi()
        await self._async_create(name="lf-op-running", runToken=_RUN_TOKEN, running=True)
        await self._async_create(name="lf-op-exited", runToken=_RUN_TOKEN, running=False)
        await self._async_create(
            name="lf-op-other-run", runToken=_OTHER_RUN_TOKEN, running=True
        )
        self.assertFalse(self.api.containersByName["lf-op-exited"].running)

    async def test_stoppedContainersAreListedToo(self) -> None:
        """The fake matches the adapter's `all=True`.

        A fake that dropped exited containers would make the crash-sweep tests
        that use it pass while asserting the opposite of the truth: that a run
        whose operator died has nothing left to reclaim.
        """
        observed = await self.api.async_listContainersByLabels(
            labels={local_launch_spec.LABEL_MANAGED_BY_KEY: _RUN_TOKEN},
        )
        self.assertEqual(
            sorted(container.name for container in observed),
            ["lf-op-exited", "lf-op-running"],
        )

    async def test_everyLabelMustMatch(self) -> None:
        observed = await self.api.async_listContainersByLabels(
            labels={
                local_launch_spec.LABEL_APP_KEY: local_launch_spec.LABEL_APP_VALUE,
                local_launch_spec.LABEL_MANAGED_BY_KEY: _OTHER_RUN_TOKEN,
            },
        )
        self.assertEqual([container.name for container in observed], ["lf-op-other-run"])

    async def test_theCallIsRecordedWithItsRenderedFilter(self) -> None:
        """Recorded into the same ordered log as every other call.

        The reclaim path's claim is about ordering -- list, then stop, then
        remove -- and an operation that left no entry in this log could not be
        placed in that sequence at all.
        """
        await self.api.async_listContainersByLabels(
            labels={
                local_launch_spec.LABEL_MANAGED_BY_KEY: _RUN_TOKEN,
                local_launch_spec.LABEL_APP_KEY: local_launch_spec.LABEL_APP_VALUE,
            },
        )
        self.assertEqual(
            self.api.calls[-1],
            (
                "list_containers_by_labels",
                f"{local_launch_spec.LABEL_APP_KEY}="
                f"{local_launch_spec.LABEL_APP_VALUE},"
                f"{local_launch_spec.LABEL_MANAGED_BY_KEY}={_RUN_TOKEN}",
            ),
        )

    async def test_anEmptyMappingIsRefusedAndNotRecorded(self) -> None:
        with self.assertRaises(ValueError):
            await self.api.async_listContainersByLabels(labels={})
        self.assertNotIn("list_containers_by_labels", self.api.getOperations())

    async def test_theFakeAndTheAdapterAgreeOnAPaddedToken(self) -> None:
        """Same padded mapping, same answer -- or the fake is a second contract.

        This module's docstring stakes its credibility on asserting these
        properties "against both implementations of the protocol", and stripping
        is exactly the dimension the renderer governs. A fake matching the raw
        mapping would find nothing here while the adapter found two, so the next
        padded-token test written against the fake would prove the opposite of
        what the daemon test proves.
        """
        paddedLabels = {
            local_launch_spec.LABEL_MANAGED_BY_KEY: f"  {_RUN_TOKEN}  ",
        }
        fromFake = await self.api.async_listContainersByLabels(labels=paddedLabels)
        adapter = DockerClientAdapter(
            client=_StubDockerClient(_buildStubContainers()),
            requestTimeoutSeconds=5.0,
        )
        self.addAsyncCleanup(adapter.async_close)
        fromAdapter = await adapter.async_listContainersByLabels(labels=paddedLabels)
        self.assertEqual(
            sorted(container.name for container in fromFake),
            sorted(container.name for container in fromAdapter),
        )
        # Not vacuously equal: two empty listings would satisfy the comparison
        # above while proving that neither implementation can find anything.
        self.assertEqual(
            sorted(container.name for container in fromFake),
            ["lf-op-exited", "lf-op-running"],
        )

    async def test_theRaisingFakeRefusesAnEmptyMappingBeforeItRaises(self) -> None:
        """`RaisingDockerApi` fails every call -- but not with the wrong error.

        A caller distinguishing "cannot be asked" from "the daemon timed out"
        would get the wrong answer from a fake that reported a timeout for an
        argument the real backend rejects outright.
        """
        with self.assertRaises(ValueError):
            await RaisingDockerApi().async_listContainersByLabels(labels={})
        with self.assertRaises(DockerApiTimeoutError):
            await RaisingDockerApi().async_listContainersByLabels(
                labels={local_launch_spec.LABEL_MANAGED_BY_KEY: _RUN_TOKEN},
            )


class ProtocolConformanceTests(unittest.IsolatedAsyncioTestCase):
    async def test_everyImplementationSatisfiesTheProtocol(self) -> None:
        """Every implementation has the method. Not: the protocol declares it.

        `runtime_checkable` `isinstance` compares against the implementations'
        attributes, so deleting the method from `DockerApi` itself leaves this
        green -- that half is not testable this way and is not claimed. What it
        does catch is an implementation left behind, which is the state in which
        "the sweep found nothing" is indistinguishable from "the sweep could not
        look".
        """
        self.assertIsInstance(FakeDockerApi(), DockerApi)
        self.assertIsInstance(RaisingDockerApi(), DockerApi)
        adapter = DockerClientAdapter(client=_StubDockerClient([]))
        self.addAsyncCleanup(adapter.async_close)
        self.assertIsInstance(adapter, DockerApi)


if __name__ == "__main__":
    unittest.main()
