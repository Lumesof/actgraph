"""The deploy path's `DeployRecorder` over `lumectl`'s local state database.

`lumectl clusters create` and `redeploy` hand one of these to
`DeployOrchestrator`, so a deploy files its cluster in `tab_clusters` before it
touches the cluster, writes the `fake`-mode fixed capability token on that row,
and stamps `deployed_at` -- with the deploy inputs it ran with -- when it
succeeds (the lumectl design's *Local state*, "Row before token"). Cluster
Manager constructs its orchestrator without a recorder and never writes
`lumectl`'s state.

Each call opens the store for itself, so nothing is held open across the
minutes a deploy takes and a concurrent `lumectl` waits at most for one write.

The row normally exists before the deploy starts: `clusters create` inserts it
once the provider has resolved the cluster's name, under the UUID it generated,
and `clusters redeploy` deploys a cluster its record names. `recordDeployStart`
then keeps the recorded name, provider, provision inputs and deploy inputs, and
updates only where the cluster was deployed; the deploy inputs are replaced by
`markDeployed`, so a deploy that fails leaves them as they were. A deploy with
no row yet (a test, or a caller that records nothing first) inserts one, with
the deploy inputs, and the store refuses a name its provider already has
recorded for another UUID.

A deploy never writes `provision_inputs`: `clusters create` records them from
the provision request (`lumectl/clusters/commands.py`).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
import time

from lumecode.actgraph.local_state.local_state import (
    LocalStateError,
    LocalStateStore,
)

__all__ = [
    "LocalStateDeployRecorder",
]


class LocalStateDeployRecorder:
    """Records a deploy in the `lumectl.db` under `directory`."""

    def __init__(
        self,
        directory: Path,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._directory = Path(directory)
        self._clock = clock

    def _now(self) -> int:
        return int(self._clock())

    def recordDeployStart(
        self,
        *,
        clusterUuid: str,
        name: str,
        providerId: str,
        kubeContext: str,
        namespace: str,
        clusterApiUrl: str,
        serviceIdentityAuthority: str,
        deployInputs: Mapping[str, object],
    ) -> None:
        """File the deploy on the cluster's row; insert the row when there is none.

        An existing row keeps its name, provider, provision inputs and deploy
        inputs (module docstring). One transaction to read, one to write.

        Raises:
            ClusterNameConflictError: no row is recorded under `clusterUuid`
                and (`name`, `providerId`) is recorded for another UUID.
            LocalStateError: the row under `clusterUuid` records another
                provider, or the store could not be opened or written.
        """
        with LocalStateStore.open(self._directory) as store:
            recorded = store.getClusterByUuid(clusterUuid)
            if recorded is not None and recorded.provider != providerId:
                raise LocalStateError(
                    f"cluster {recorded.clusterUuid} is recorded for provider "
                    f"{recorded.provider!r}, not {providerId!r}",
                    path=store.path,
                )
            store.upsertClusterForDeploy(
                clusterUuid=clusterUuid,
                clusterName=recorded.clusterName if recorded is not None else name,
                provider=providerId,
                kubeContext=kubeContext or None,
                namespace=namespace or None,
                clusterApiUrl=clusterApiUrl or None,
                serviceIdentityAuthority=serviceIdentityAuthority or None,
                provisionInputs=recorded.provisionInputs if recorded is not None else {},
                deployInputs=recorded.deployInputs if recorded is not None else deployInputs,
                now=self._now(),
            )

    def writeFixedCapabilityToken(self, *, clusterUuid: str, token: str) -> None:
        """Write the cluster's fixed token on the row `recordDeployStart` wrote.

        Raises:
            LocalStateError: no row for `clusterUuid` (the deploy recorded
                none), or the write failed.
        """
        with LocalStateStore.open(self._directory) as store:
            store.writeFixedCapabilityToken(clusterUuid, token.strip())

    def markDeployed(self, *, clusterUuid: str, deployInputs: Mapping[str, object]) -> None:
        """Set `deployed_at` and the deploy inputs once the deploy has succeeded."""
        with LocalStateStore.open(self._directory) as store:
            store.markClusterDeployed(clusterUuid, self._now(), deployInputs=deployInputs)
