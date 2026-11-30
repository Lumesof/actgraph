from __future__ import annotations

import asyncio
import collections
import types
import uuid
from dataclasses import dataclass
from typing import Deque, Dict, Iterable, List, Optional

from google.api_core.exceptions import AlreadyExists, NotFound


@dataclass
class _StoredMessage:
    data: bytes


@dataclass
class _FakePullResponse:
    received_messages: List["_FakeReceivedMessage"]


@dataclass
class _FakePubsubMessage:
    data: bytes


@dataclass
class _FakeReceivedMessage:
    ack_id: str
    message: _FakePubsubMessage


@dataclass
class _FakePublishResponse:
    message_ids: List[str]


class FakePubSubEnvironment:
    """Shared, in-memory simulation of the pieces of Cloud Pub/Sub used by the plugins."""

    def __init__(self) -> None:
        self._topics: set[str] = set()
        self._subscriptions: Dict[str, str] = {}  # subscription -> topic
        self._topic_to_subs: Dict[str, set[str]] = collections.defaultdict(set)
        self._queues: Dict[str, Deque[_StoredMessage]] = collections.defaultdict(collections.deque)
        self._in_flight: Dict[str, tuple[str, _StoredMessage]] = {}
        self._ack_seq = 0
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------ factory helpers

    def create_publisher_client(self):
        return _FakePublisherClient(self)

    def create_subscriber_client(self):
        return _FakeSubscriberClient(self)

    def create_monitoring_client(self):
        return _FakeMonitoringClient(self)

    # ------------------------------------------------------------------ core operations

    async def create_topic(self, topic: str) -> None:
        async with self._lock:
            if topic in self._topics:
                raise AlreadyExists("topic already exists")
            self._topics.add(topic)

    async def delete_topic(self, topic: str) -> None:
        async with self._lock:
            if topic not in self._topics:
                raise NotFound("topic not found")
            self._topics.remove(topic)
            subs = list(self._topic_to_subs.pop(topic, []))
            for sub in subs:
                self._subscriptions.pop(sub, None)
                self._queues.pop(sub, None)
            for ack_id, (sub, _) in list(self._in_flight.items()):
                if sub in subs:
                    self._in_flight.pop(ack_id, None)

    async def create_subscription(self, subscription: str, topic: str) -> None:
        async with self._lock:
            if subscription in self._subscriptions:
                raise AlreadyExists("subscription exists")
            if topic not in self._topics:
                raise NotFound("topic missing")
            self._subscriptions[subscription] = topic
            self._topic_to_subs[topic].add(subscription)
            self._queues.setdefault(subscription, collections.deque())

    async def delete_subscription(self, subscription: str) -> None:
        async with self._lock:
            if subscription not in self._subscriptions:
                raise NotFound("subscription missing")
            topic = self._subscriptions.pop(subscription)
            self._topic_to_subs[topic].discard(subscription)
            self._queues.pop(subscription, None)
            for ack_id, (sub, _) in list(self._in_flight.items()):
                if sub == subscription:
                    self._in_flight.pop(ack_id, None)

    async def get_topic(self, topic: str):
        async with self._lock:
            if topic not in self._topics:
                raise NotFound("topic missing")
            return types.SimpleNamespace(name=topic)

    async def get_subscription(self, subscription: str):
        async with self._lock:
            if subscription not in self._subscriptions:
                raise NotFound("subscription missing")
            return types.SimpleNamespace(name=subscription, topic=self._subscriptions[subscription])

    async def publish(self, topic: str, messages: Iterable[_StoredMessage]) -> List[str]:
        async with self._lock:
            if topic not in self._topics:
                raise NotFound("topic missing")
            subs = list(self._topic_to_subs.get(topic, []))
            message_ids: List[str] = []
            for msg in messages:
                message_id = uuid.uuid4().hex
                message_ids.append(message_id)
                for sub in subs:
                    self._queues[sub].append(_StoredMessage(data=msg.data))
            return message_ids

    async def pull(self, subscription: str, max_messages: int) -> List[_FakeReceivedMessage]:
        async with self._lock:
            if subscription not in self._subscriptions:
                raise NotFound("subscription missing")
            delivered: List[_FakeReceivedMessage] = []
            queue = self._queues.setdefault(subscription, collections.deque())
            for _ in range(max_messages):
                if not queue:
                    break
                stored = queue.popleft()
                ack_id = self._next_ack_id()
                self._in_flight[ack_id] = (subscription, stored)
                delivered.append(_FakeReceivedMessage(ack_id=ack_id, message=_FakePubsubMessage(data=stored.data)))
            return delivered

    async def acknowledge(self, subscription: str, ack_ids: Iterable[str]) -> None:
        async with self._lock:
            for ack_id in ack_ids:
                self._in_flight.pop(ack_id, None)

    async def modify_ack_deadline(self, subscription: str, ack_ids: Iterable[str], ack_deadline_seconds: int) -> None:
        async with self._lock:
            if ack_deadline_seconds != 0:
                return
            queue = self._queues.setdefault(subscription, collections.deque())
            for ack_id in ack_ids:
                entry = self._in_flight.pop(ack_id, None)
                if entry and entry[0] == subscription:
                    queue.appendleft(entry[1])

    async def backlog(self, subscription: str) -> int:
        async with self._lock:
            queue = self._queues.get(subscription)
            return len(queue) if queue is not None else 0

    def _next_ack_id(self) -> str:
        self._ack_seq += 1
        return f"ack-{self._ack_seq}"


class _FakePublisherClient:
    def __init__(self, env: FakePubSubEnvironment) -> None:
        self._env = env

    async def create_topic(self, request, timeout=None):
        await self._env.create_topic(request["name"])
        return types.SimpleNamespace()

    async def get_topic(self, request, timeout=None):
        return await self._env.get_topic(request["topic"])

    async def delete_topic(self, request, timeout=None):
        await self._env.delete_topic(request["topic"])
        return types.SimpleNamespace()

    async def publish(self, request, timeout=None):
        messages = [_StoredMessage(bytes(msg.data)) for msg in request.get("messages", [])]
        message_ids = await self._env.publish(request["topic"], messages)
        return _FakePublishResponse(message_ids=message_ids)


class _FakeSubscriberClient:
    def __init__(self, env: FakePubSubEnvironment) -> None:
        self._env = env

    async def create_subscription(self, request, timeout=None):
        await self._env.create_subscription(request["name"], request["topic"])
        return types.SimpleNamespace()

    async def get_subscription(self, request, timeout=None):
        return await self._env.get_subscription(request["subscription"])

    async def delete_subscription(self, request, timeout=None):
        await self._env.delete_subscription(request["subscription"])
        return types.SimpleNamespace()

    async def pull(self, request, timeout=None):
        delivered = await self._env.pull(request["subscription"], int(request.get("max_messages", 1) or 1))
        return _FakePullResponse(received_messages=delivered)

    async def acknowledge(self, request, timeout=None):
        await self._env.acknowledge(request["subscription"], request.get("ack_ids", []))
        return types.SimpleNamespace()

    async def modify_ack_deadline(self, request, timeout=None):
        await self._env.modify_ack_deadline(
            request["subscription"],
            request.get("ack_ids", []),
            int(request.get("ack_deadline_seconds", 0)),
        )
        return types.SimpleNamespace()


class _FakeMonitoringIterator:
    def __init__(self, env: FakePubSubEnvironment, subscription: str) -> None:
        self._env = env
        self._subscription = subscription
        self._done = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._done:
            raise StopAsyncIteration
        self._done = True
        backlog = await self._env.backlog(self._subscription)
        value = types.SimpleNamespace(int64_value=backlog)
        point = types.SimpleNamespace(value=value)
        return types.SimpleNamespace(points=[point])


class _FakeMonitoringClient:
    def __init__(self, env: FakePubSubEnvironment) -> None:
        self._env = env

    def list_time_series(self, request, timeout=None):
        project_name = request.get("name", "")
        project_id = project_name.split("/", 1)[1] if "/" in project_name else project_name
        filter_expr = request.get("filter", "")
        subscription_id = self._parse_subscription_id(filter_expr)
        subscription = f"projects/{project_id}/subscriptions/{subscription_id}"
        return _FakeMonitoringIterator(self._env, subscription)

    @staticmethod
    def _parse_subscription_id(filter_expr: str) -> str:
        marker = 'resource.labels.subscription_id = "'
        start = filter_expr.find(marker)
        if start < 0:
            return ""
        start += len(marker)
        end = filter_expr.find('"', start)
        if end < 0:
            return ""
        return filter_expr[start:end]
