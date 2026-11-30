"""An operator that drives the Promise and Future API from one sync activation.

The request is a `Struct` whose `scenario` field picks what the activation
does; the response is a `Struct` the test checks. Every activation logs one
"PromiseTestOperator handleInput invoked" line, and every task run logs one
"PromiseTestOperator task ran" line, so a test can count them in operator.log.
"""

import argparse
import asyncio
import logging
from collections import Counter
from typing import Optional

from google.protobuf import struct_pb2, wrappers_pb2
from google.protobuf.message import Message

from lumecode.actgraph.runtime.v1.opnet import opnet_types_pb2
from lumecode.actgraph.runtime.v1.operator.operator import Operator, operator_ports
from lumecode.actgraph.runtime.v1.operator.promise import Promise, PromiseFailedError

_STRUCT_TYPE = struct_pb2.Struct.DESCRIPTOR.full_name
_WAIT_FOR_BLOCKER_SECONDS = 60.0
# The size of the message the "long_error" task raises, over the substrate's inline outcome limit.
LONG_ERROR_BYTES = 10240
# The size of the string the "big_value" task returns, over the substrate's inline outcome limit.
BIG_VALUE_BYTES = 5000


@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": _STRUCT_TYPE,
            },
        ],
        "egress": [
            {
                "name": "output",
                "serialization_format": opnet_types_pb2.OpNetPayloadType.PROTO,
                "type_url": _STRUCT_TYPE,
            },
        ],
    }
)
class PromiseTestOperator(Operator):
    def __init__(self, fail_first_attempt: bool = False, slow_task_ms: int = 0) -> None:
        super().__init__()
        self.failFirstAttempt = fail_first_attempt
        self.slowTaskMs = slow_task_ms
        # Task runs in this process, keyed by task input.
        self.runCounts: Counter[str] = Counter()
        self._blockerStarted = asyncio.Event()
        self._blockerRelease = asyncio.Event()

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--fail_first_attempt",
            type=lambda raw: raw.strip().lower() == "true",
            default=False,
            help="Fail the activation's first delivery after it made its Promises.",
        )
        parser.add_argument(
            "--slow_task_ms",
            type=int,
            default=0,
            help="Milliseconds the slow task sleeps before it returns.",
        )

    @Operator.task("work", input=wrappers_pb2.StringValue, output=struct_pb2.Struct)
    async def work(self, *, promise: Promise, message: Message) -> struct_pb2.Struct:
        self.runCounts[message.value] += 1
        logging.info(f"PromiseTestOperator task ran name=work input={message.value} root_id={promise.rootId}")
        return struct_pb2.Struct(
            fields={
                "input": struct_pb2.Value(string_value=message.value),
                "runs": struct_pb2.Value(number_value=self.runCounts[message.value]),
            }
        )

    @Operator.task("blocker", input=wrappers_pb2.StringValue, output=struct_pb2.Struct)
    async def blocker(self, *, promise: Promise, message: Message) -> struct_pb2.Struct:
        self.runCounts[message.value] += 1
        logging.info(f"PromiseTestOperator task ran name=blocker input={message.value}")
        self._blockerStarted.set()
        await self._blockerRelease.wait()
        return struct_pb2.Struct()

    @Operator.task("slow", input=wrappers_pb2.StringValue, output=struct_pb2.Struct)
    async def slow(self, *, promise: Promise, message: Message) -> struct_pb2.Struct:
        self.runCounts[message.value] += 1
        logging.info(f"PromiseTestOperator task ran name=slow input={message.value}")
        await asyncio.sleep(self.slowTaskMs / 1000)
        await self.async_fulfillPromise(
            promise, struct_pb2.Struct(fields={"slept_ms": struct_pb2.Value(number_value=self.slowTaskMs)})
        )
        return None

    @Operator.task("long_error", input=wrappers_pb2.StringValue, output=struct_pb2.Struct)
    async def longError(self, *, promise: Promise, message: Message) -> struct_pb2.Struct:
        self.runCounts[message.value] += 1
        logging.info(f"PromiseTestOperator task ran name=long_error input={message.value}")
        raise RuntimeError("e" * LONG_ERROR_BYTES)

    @Operator.task("big_value", input=wrappers_pb2.StringValue, output=struct_pb2.Struct)
    async def bigValue(self, *, promise: Promise, message: Message) -> struct_pb2.Struct:
        self.runCounts[message.value] += 1
        logging.info(f"PromiseTestOperator task ran name=big_value input={message.value}")
        return struct_pb2.Struct(fields={"data": struct_pb2.Value(string_value="v" * BIG_VALUE_BYTES)})

    @Operator.on_ingress("input")
    async def handleInput(self, *, input_port: str, message: Message) -> None:
        attempt = self.currentDeliveryAttempt()
        scenario = message.fields["scenario"].string_value
        logging.info(
            f"PromiseTestOperator handleInput invoked scenario={scenario} attempt={attempt} "
            f"message_id={self.currentMessageId()}"
        )
        if scenario == "two_tasks":
            response = await self._async_runTwoTasks(attempt=attempt)
        elif scenario == "cancelled":
            response = await self._async_runCancelled()
        elif scenario == "slow_wait":
            response = await self._async_runSlowWait()
        elif scenario == "long_error":
            response = await self._async_runLongError()
        elif scenario == "big_value":
            response = await self._async_runBigValue()
        else:
            raise ValueError(f"unknown scenario '{scenario}'")
        response.fields["attempt"].number_value = attempt or 0
        await self.async_emit(output_port="output", message=response)

    async def _async_runTwoTasks(self, *, attempt: Optional[int]) -> struct_pb2.Struct:
        # Parallel work is N independent Promises the activation creates and
        # then awaits.
        made = [
            await self.async_makePromise(self.work(wrappers_pb2.StringValue(value=name))) for name in ("a", "b")
        ]
        if self.failFirstAttempt and attempt == 1:
            raise RuntimeError("PromiseTestOperator fails the first attempt after it made its Promises")
        # Both tasks are already queued, so awaiting one after the other loses
        # no time: the node runs one Promise task at a time, so they run one
        # after the other either way.
        values = [await self.async_awaitFuture(future, timeout=60.0) for _, future in made]
        response = struct_pb2.Struct()
        response.fields["make_replayed"].bool_value = all(promise.replayed for promise, _ in made)
        outcomes = response.fields["outcomes"].list_value
        for value in values:
            outcomes.values.add().struct_value.CopyFrom(value)
        return response

    async def _async_runCancelled(self) -> struct_pb2.Struct:
        # The blocker holds the node's one task slot, so the target cannot be
        # delivered until it has been cancelled.
        _, blockerFuture = await self.async_makePromise(self.blocker(wrappers_pb2.StringValue(value="blocker")))
        await asyncio.wait_for(self._blockerStarted.wait(), _WAIT_FOR_BLOCKER_SECONDS)
        _, targetFuture = await self.async_makePromise(self.work(wrappers_pb2.StringValue(value="target")))
        await self.async_cancelFuture(targetFuture, reason="test cancels before delivery")
        self._blockerRelease.set()
        await self.async_awaitFuture(blockerFuture, timeout=60.0)
        # The probe's task is queued after the target's, and the node takes
        # one task at a time, so the target was handled once the probe is done.
        _, probeFuture = await self.async_makePromise(self.work(wrappers_pb2.StringValue(value="probe")))
        await self.async_awaitFuture(probeFuture, timeout=60.0)
        response = struct_pb2.Struct()
        response.fields["target_runs"].number_value = self.runCounts["target"]
        response.fields["probe_runs"].number_value = self.runCounts["probe"]
        return response

    async def _async_runSlowWait(self) -> struct_pb2.Struct:
        _, future = await self.async_makePromise(self.slow(wrappers_pb2.StringValue(value="slow")))
        value = await self.async_awaitFuture(future, timeout=120.0)
        response = struct_pb2.Struct()
        response.fields["slept_ms"].number_value = value.fields["slept_ms"].number_value
        return response

    async def _async_runLongError(self) -> struct_pb2.Struct:
        _, future = await self.async_makePromise(self.longError(wrappers_pb2.StringValue(value="long_error")))
        response = struct_pb2.Struct()
        try:
            await self.async_awaitFuture(future, timeout=30.0)
            response.fields["outcome"].string_value = "fulfilled"
        except PromiseFailedError as exc:
            response.fields["outcome"].string_value = "failed"
            response.fields["error"].string_value = str(exc)
        except TimeoutError:
            # The substrate refused the fail, so the task keeps being redelivered.
            response.fields["outcome"].string_value = "timed_out"
        response.fields["runs"].number_value = self.runCounts["long_error"]
        return response

    async def _async_runBigValue(self) -> struct_pb2.Struct:
        _, future = await self.async_makePromise(self.bigValue(wrappers_pb2.StringValue(value="big_value")))
        response = struct_pb2.Struct()
        try:
            await self.async_awaitFuture(future, timeout=30.0)
            response.fields["outcome"].string_value = "fulfilled"
        except PromiseFailedError as exc:
            response.fields["outcome"].string_value = "failed"
            response.fields["error"].string_value = str(exc)
        except TimeoutError:
            # The substrate refused the fulfill, so the task keeps being redelivered.
            response.fields["outcome"].string_value = "timed_out"
        response.fields["runs"].number_value = self.runCounts["big_value"]
        return response


def main(argv: Optional[list[str]] = None) -> None:
    PromiseTestOperator.runMain(argv)


if __name__ == "__main__":
    main()
