from __future__ import annotations

import uuid
from dataclasses import dataclass

from grpclib.client import Channel

from lumecode.base.python.net.grpc_tls import buildChannelForTarget


@dataclass(frozen=True)
class SubstrateConfig:
    groupId: str
    managerTarget: str
    nodeTarget: str
    pendingAckMaxDurationMillis: int
    managerTargets: tuple[str, ...] = ()
    nodeTargets: tuple[str, ...] = ()
    caCertPath: str = ""
    # Each voting replica's own node target, in replica order (substrate design
    # §5.3). Not seeds: the hibernation RPCs call every one of them, and
    # `nodeTargets` (a load-balanced Service in a cluster) never stands in.
    replicaNodeTargets: tuple[str, ...] = ()
    # The configured voting replica count; `replicaNodeTargets` must match it.
    replicaCount: int = 0

    def buildLinkRef(self, *, link_id: uuid.UUID | str) -> str:
        return f"braft://{self.groupId}/{link_id}"

    def parseLinkId(self, *, link_ref: str) -> uuid.UUID:
        cleaned = link_ref.strip()
        if not cleaned:
            raise ValueError("link_ref must be provided")
        if cleaned.startswith("braft://"):
            rest = cleaned[len("braft://") :]
            pivot = rest.find("/")
            if pivot <= 0:
                raise ValueError(f"invalid braft link_ref: {link_ref}")
            group_id = rest[:pivot]
            link_id = rest[pivot + 1 :]
            if not group_id or not link_id:
                raise ValueError(f"invalid braft link_ref: {link_ref}")
            if group_id != self.groupId:
                raise ValueError(f"unexpected braft group id in link_ref: {group_id}")
            return uuid.UUID(link_id)
        if "://" in cleaned:
            raise ValueError(f"unsupported link_ref: {link_ref}")
        return uuid.UUID(cleaned)


def _channelFromTarget(target: str, *, caCertPath: str = "") -> Channel:
    return buildChannelForTarget(target, caCertPath=caCertPath)
