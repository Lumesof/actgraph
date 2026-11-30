"""Executor interface definitions."""

from __future__ import annotations

import abc
from typing import Any, Mapping

from lumecode.actgraph.runtime.v1.executor.executor_types_pb2 import JobResult


class Executor(abc.ABC):
    """Abstract base class defining the Executor API.

    Implementations must treat `appId` as a stable key and track each app lifecycle
    independently so a single executor instance can manage multiple apps at once.
    """

    def __init__(self, node_name: str) -> None:
        if not isinstance(node_name, str):
            raise TypeError("node_name must be a string.")
        normalized_name = node_name.strip()
        if not normalized_name:
            raise ValueError("node_name must not be empty.")
        self.node_name = normalized_name

    async def async_launchApp(
        self,
        appId: str,
        params: Mapping[str, Any] | None = None,
    ) -> JobResult:
        """Launch the specific app identified by `appId`."""
        _ = appId
        _ = params
        raise NotImplementedError("async_launchApp is not implemented.")

    @abc.abstractmethod
    async def async_getAppStatus(self, appId: str) -> JobResult:
        """Fetch the latest lifecycle status for the specific app `appId`."""
        raise NotImplementedError

    async def async_getStatus(self, appId: str) -> JobResult:
        """Compatibility helper; prefer async_getAppStatus."""
        return await self.async_getAppStatus(appId)

    async def async_tearDownApp(self, appId: str) -> None:
        """Terminate and clean up only the app identified by `appId`."""
        await self.async_killProcess(appId)

    async def async_killProcess(self, job_id: str) -> None:
        """Terminate the process associated with the provided job id."""
        raise NotImplementedError
