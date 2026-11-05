"""Matching replies from the mesh to the packets this service sent.

Replies carry the id of the packet they answer in `decoded.requestId`: routing
packets report ACKs and errors, and modules such as telemetry and traceroute
send their answer the same way. Replies are kept for a few minutes because
one can be dispatched before the sender starts waiting for it.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

import anyio

from mesh_node_mcp.gateway.events import MeshEvent

TOPIC_ROUTING = "meshtastic.receive.routing"
BROADCAST_NUM = 0xFFFFFFFF
REPLY_RETENTION_SECONDS = 300.0

type Delivery = Literal["sent", "relayed", "delivered", "failed", "no_ack"]


@dataclass(frozen=True, slots=True)
class Reply:
    from_num: int
    topic: str
    decoded: dict[str, Any]
    received: float

    @property
    def routing_error(self) -> str | None:
        """Error reason of a routing reply; None for successes and non-routing replies."""
        if self.topic != TOPIC_ROUTING:
            return None
        reason = (self.decoded.get("routing") or {}).get("errorReason", "NONE")
        return None if reason == "NONE" else reason


@dataclass(frozen=True, slots=True)
class ResponseOutcome:
    reply: Reply | None
    error_reason: str | None

    @property
    def received(self) -> bool:
        return self.reply is not None


@dataclass(frozen=True, slots=True)
class RemoteOutcome:
    reply: Reply | None
    error_reason: str | None
    # True when the error came from the destination itself, which means it
    # received the packet and refused it; otherwise the packet never got there.
    error_from_target: bool = False

    @property
    def received(self) -> bool:
        return self.reply is not None


class ResponseTracker:
    def __init__(self, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._replies: dict[tuple[str, int], list[Reply]] = {}
        self._changed: dict[tuple[str, int], asyncio.Event] = {}

    def on_event(self, event: MeshEvent) -> None:
        packet = event.data.get("packet") or {}
        decoded = packet.get("decoded") or {}
        request_id = decoded.get("requestId")
        if request_id is None or "from" not in packet:
            return
        now = self._clock()
        self._prune(now)
        key = (event.gateway_id, int(request_id))
        # The SDK adds the parsed protobuf object under "raw"; keep only plain data.
        clean = {k: _without_raw(v) for k, v in decoded.items() if k != "payload"}
        self._replies.setdefault(key, []).append(
            Reply(int(packet["from"]), event.topic, clean, now)
        )
        waiter = self._changed.get(key)
        if waiter is not None:
            waiter.set()

    async def wait_for_ack(
        self,
        gateway_id: str,
        packet_id: int,
        *,
        destination_num: int,
        timeout_seconds: float,
        on_heard: Callable[[], None] | None = None,
    ) -> tuple[Delivery, str | None]:
        """Resolve the delivery state of a packet sent with wantAck.

        A successful routing reply from anyone but the destination only means a
        neighbour was heard rebroadcasting it (an implicit ACK); for a broadcast
        that is the final state, for a direct message it keeps waiting for the
        destination. `on_heard` is called once, on the first routing reply of
        any kind.
        """
        broadcast = destination_num == BROADCAST_NUM
        relayed = False
        heard = False

        def evaluate(replies: list[Reply]) -> tuple[Delivery, str | None] | None:
            nonlocal relayed, heard
            for reply in replies:
                if reply.topic != TOPIC_ROUTING:
                    continue
                if not heard:
                    heard = True
                    if on_heard is not None:
                        on_heard()
                if reply.routing_error is not None:
                    return "failed", reply.routing_error
                if not broadcast and reply.from_num == destination_num:
                    return "delivered", None
                relayed = True
            return ("relayed", None) if broadcast and relayed else None

        result = await self._wait(gateway_id, packet_id, evaluate, timeout_seconds)
        if result is not None:
            return result
        return ("relayed" if relayed else "no_ack"), None

    async def wait_for_response(
        self,
        gateway_id: str,
        packet_id: int,
        *,
        topic: str,
        source_num: int,
        timeout_seconds: float,
    ) -> ResponseOutcome:
        """Wait for a reply on `topic` from `source_num`, or a routing error."""

        def evaluate(replies: list[Reply]) -> ResponseOutcome | None:
            for reply in replies:
                if reply.routing_error is not None:
                    return ResponseOutcome(None, reply.routing_error)
                if reply.topic == topic and reply.from_num == source_num:
                    return ResponseOutcome(reply, None)
            return None

        result = await self._wait(gateway_id, packet_id, evaluate, timeout_seconds)
        return result if result is not None else ResponseOutcome(None, None)

    async def wait_for_remote(
        self,
        gateway_id: str,
        packet_id: int,
        *,
        topic: str,
        target_num: int,
        timeout_seconds: float,
    ) -> RemoteOutcome:
        """Wait for the answer of a remote node, telling refusals from delivery failures.

        A routing error from the target is its refusal; one from any other node,
        normally the gateway's own, means the packet could not be encrypted or
        delivered. A successful routing reply from another node is only an
        implicit ACK and is ignored.
        """

        def evaluate(replies: list[Reply]) -> RemoteOutcome | None:
            for reply in replies:
                if reply.routing_error is not None:
                    return RemoteOutcome(
                        None, reply.routing_error, error_from_target=reply.from_num == target_num
                    )
                if reply.topic == topic and reply.from_num == target_num:
                    return RemoteOutcome(reply, None)
            return None

        result = await self._wait(gateway_id, packet_id, evaluate, timeout_seconds)
        return result if result is not None else RemoteOutcome(None, None)

    async def _wait[R](
        self,
        gateway_id: str,
        packet_id: int,
        evaluate: Callable[[list[Reply]], R | None],
        timeout_seconds: float,
    ) -> R | None:
        key = (gateway_id, packet_id)
        try:
            with anyio.move_on_after(timeout_seconds):
                while True:
                    # Create the waiter before inspecting replies so one arriving in
                    # between still wakes this loop.
                    waiter = self._changed[key] = asyncio.Event()
                    result = evaluate(list(self._replies.get(key, [])))
                    if result is not None:
                        return result
                    await waiter.wait()
        finally:
            self._changed.pop(key, None)
        return None

    def _prune(self, now: float) -> None:
        expired = [
            key
            for key, replies in self._replies.items()
            if now - replies[-1].received > REPLY_RETENTION_SECONDS
        ]
        for key in expired:
            self._replies.pop(key, None)


def _without_raw(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _without_raw(v) for k, v in value.items() if k != "raw"}
    if isinstance(value, list):
        return [_without_raw(v) for v in value]
    return value
