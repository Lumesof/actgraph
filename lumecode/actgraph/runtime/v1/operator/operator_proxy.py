"""Abstract interface contracts for operator stream relays."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Sequence, Tuple

from lumecode.actgraph.runtime.v1.operator import operator_pb2
from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.opnet.opnet_types_pb2 import Result


class OperatorUpstream(ABC):
    """Interface for retrieving deliveries and acknowledging them."""

    @abstractmethod
    async def async_getOpNetMessage(self) -> Tuple[Result, operator_pb2.DeliverRequest]:
        raise NotImplementedError

    @abstractmethod
    async def async_ack(self, request: operator_pb2.AckRequest) -> Result:
        raise NotImplementedError

    @abstractmethod
    async def async_reset(self, reset_id: str) -> Result:
        raise NotImplementedError


class OperatorDownstream(ABC):
    """Interface for forwarding outbound publish requests to a backend."""

    @abstractmethod
    async def async_putOpNetMessage(self, request: operator_pb2.DeliverRequest) -> Result:
        raise NotImplementedError


class OperatorProxy(OperatorUpstream, OperatorDownstream):
    """Composite proxy surface exposing upstream and downstream operations."""

    @abstractmethod
    async def async_setup(
        self,
        *,
        connections: Sequence[opnet_types_pb2.OpNetConnection],
    ) -> Result:
        raise NotImplementedError

    @abstractmethod
    async def async_hasWork(self) -> bool:
        raise NotImplementedError
