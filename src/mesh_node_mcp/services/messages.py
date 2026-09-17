"""Text messages: recording what gateways receive, sending, and delivery tracking."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

import anyio
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.gateway.manager import GatewayNotFoundError
from mesh_node_mcp.gateway.models import GatewayStatus
from mesh_node_mcp.safety.policy import ensure_writable
from mesh_node_mcp.safety.rate_limit import MeshRateLimiter
from mesh_node_mcp.services.access import GatewayCaller, call_gateway
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.nodes import resolve_node, snapshot_nodes
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    Direction,
    MessageQuery,
    MessageRecord,
    insert_message,
    query_messages,
    update_delivery,
)

logger = logging.getLogger(__name__)

TOPIC_TEXT = "meshtastic.receive.text"
TOPIC_ROUTING = "meshtastic.receive.routing"
BROADCAST_NUM = 0xFFFFFFFF

# Meshtastic apps cap message text at 200 bytes so it fits a LoRa packet with headers.
MAX_TEXT_BYTES = 200
SEND_TIMEOUT_SECONDS = 15.0
RECORDER_BUFFER = 1000
# Routing results are kept briefly so an ACK that arrives before the sender starts
# waiting is not lost.
ACK_RETENTION_SECONDS = 300.0

type Delivery = Literal["sent", "relayed", "delivered", "failed", "no_ack"]

DELIVERY_DESCRIPTION = (
    "sent: transmitted, not waiting for an acknowledgement; "
    "relayed: another node was heard rebroadcasting it (for direct messages this does not "
    "prove delivery); delivered: the destination acknowledged it; failed: the node reported "
    "an error (see error_reason); no_ack: nothing was heard before the timeout"
)


class GatewayStatusLookup(Protocol):
    def get_status(self, gateway_id: str) -> GatewayStatus: ...


class SendResult(BaseModel):
    gateway: str
    message_id: int = Field(description="Id in this service's message history")
    packet_id: int
    to: str = Field(description="'broadcast' or the destination node id")
    channel_index: int
    delivery: Delivery = Field(description=DELIVERY_DESCRIPTION)
    error_reason: str | None = None


class MessageItem(BaseModel):
    id: int
    time: datetime
    direction: Literal["in", "out"]
    from_id: str
    from_name: str | None = None
    to: str = Field(description="'broadcast' or the destination node id")
    channel_index: int
    text: str
    snr: float | None = None
    rssi: int | None = None
    hops: int | None = Field(default=None, description="Hops taken; 0 means heard directly")
    via_mqtt: bool = False
    delivery: str | None = None
    error_reason: str | None = None


class MessageListResult(BaseModel):
    gateway: str
    returned: int
    messages: list[MessageItem]


@dataclass(frozen=True, slots=True)
class _Ack:
    from_num: int
    error_reason: str
    received: float


class AckTracker:
    def __init__(self, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._acks: dict[tuple[str, int], list[_Ack]] = {}
        self._changed: dict[tuple[str, int], asyncio.Event] = {}

    def on_event(self, event: MeshEvent) -> None:
        if event.topic != TOPIC_ROUTING:
            return
        packet = event.data.get("packet") or {}
        decoded = packet.get("decoded") or {}
        request_id = decoded.get("requestId")
        if request_id is None or "from" not in packet:
            return
        routing = decoded.get("routing") or {}
        key = (event.gateway_id, int(request_id))
        now = self._clock()
        self._prune(now)
        self._acks.setdefault(key, []).append(
            _Ack(int(packet["from"]), routing.get("errorReason", "NONE"), now)
        )
        waiter = self._changed.get(key)
        if waiter is not None:
            waiter.set()

    async def wait(
        self,
        gateway_id: str,
        packet_id: int,
        *,
        destination_num: int,
        timeout_seconds: float,
    ) -> tuple[Delivery, str | None]:
        key = (gateway_id, packet_id)
        broadcast = destination_num == BROADCAST_NUM
        relayed = False
        try:
            with anyio.move_on_after(timeout_seconds):
                while True:
                    # Create the waiter before inspecting results so an ACK arriving in
                    # between still wakes this loop.
                    waiter = self._changed[key] = asyncio.Event()
                    for ack in self._acks.get(key, []):
                        if ack.error_reason != "NONE":
                            return "failed", ack.error_reason
                        if not broadcast and ack.from_num == destination_num:
                            return "delivered", None
                        relayed = True
                    if broadcast and relayed:
                        return "relayed", None
                    await waiter.wait()
        finally:
            self._changed.pop(key, None)
        return ("relayed" if relayed else "no_ack"), None

    def _prune(self, now: float) -> None:
        expired = [
            key
            for key, acks in self._acks.items()
            if now - acks[-1].received > ACK_RETENTION_SECONDS
        ]
        for key in expired:
            self._acks.pop(key, None)
            self._changed.pop(key, None)


class MessageRecorder:
    """Stores text messages received by any gateway."""

    def __init__(self, database: Database) -> None:
        self._database = database
        self._send, self._receive = anyio.create_memory_object_stream[MessageRecord](
            RECORDER_BUFFER
        )

    def on_event(self, event: MeshEvent) -> None:
        if event.topic != TOPIC_TEXT:
            return
        record = incoming_record(event.gateway_id, event.data.get("packet") or {}, int(time.time()))
        if record is None:
            return
        try:
            self._send.send_nowait(record)
        except anyio.WouldBlock:
            logger.warning("message recorder is behind; dropped a message on %s", event.gateway_id)

    async def run(self) -> None:
        async with self._receive:
            async for record in self._receive:
                try:
                    await self._database.run(lambda conn, r=record: insert_message(conn, r))
                except Exception:
                    logger.exception("failed to store message from %s", record.gateway_id)


def incoming_record(
    gateway_id: str, packet: dict[str, Any], received_at: int
) -> MessageRecord | None:
    """Build a record for a received text packet.

    The time is when this service received the packet, not the packet's rxTime:
    rxTime comes from the node's clock, which is often seconds off or unset, and
    mixing it with the service clock used for sent messages breaks ordering.
    """
    decoded = packet.get("decoded") or {}
    text = decoded.get("text")
    if not isinstance(text, str) or "from" not in packet or "to" not in packet:
        return None
    return MessageRecord(
        gateway_id=gateway_id,
        direction="in",
        packet_id=packet.get("id"),
        from_num=int(packet["from"]),
        to_num=int(packet["to"]),
        channel_index=int(packet.get("channel", 0)),
        text=text,
        time=received_at,
        rx_snr=packet.get("rxSnr"),
        rx_rssi=packet.get("rxRssi"),
        hop_start=packet.get("hopStart"),
        hop_limit=packet.get("hopLimit"),
        via_mqtt=bool(packet.get("viaMqtt", False)),
    )


@dataclass(frozen=True, slots=True)
class _SendPlan:
    own_num: int
    destination_num: int
    destination: str


class MessageService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        database: Database,
        acks: AckTracker,
        limiter: MeshRateLimiter,
        audit: AuditLog,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._database = database
        self._acks = acks
        self._limiter = limiter
        self._audit = audit

    async def send(
        self,
        gateway: str,
        text: str,
        *,
        channel_index: int = 0,
        to: str | None = None,
        wait_for_ack: bool = True,
        ack_timeout_seconds: float = 30.0,
        principal: str | None = None,
    ) -> SendResult:
        parameters = {"channel_index": channel_index, "to": to, "text_bytes": len(text.encode())}
        try:
            validate_text(text)
            ensure_writable(self._status(gateway))
            plan = await call_gateway(
                self._caller, gateway, lambda i: plan_send(i, channel_index, to)
            )
            retry_after = self._limiter.try_acquire(gateway)
            if retry_after is not None:
                raise ToolFailure(
                    "rate_limited",
                    f"too many transmissions on gateway '{gateway}'",
                    hint=f"Retry in {retry_after:.0f} seconds.",
                )
            packet_id = await call_gateway(
                self._caller,
                gateway,
                lambda i: transmit_text(i, text, plan.destination_num, channel_index),
                timeout_seconds=SEND_TIMEOUT_SECONDS,
            )
        except ToolFailure as failure:
            await self._audit.record(
                action="message_send",
                principal=principal,
                gateway_id=gateway,
                target=to or f"channel {channel_index}",
                parameters=parameters,
                outcome="failure" if failure.code == "gateway_timeout" else "rejected",
                detail=str(failure),
            )
            raise

        record = MessageRecord(
            gateway_id=gateway,
            direction="out",
            packet_id=packet_id,
            from_num=plan.own_num,
            to_num=plan.destination_num,
            channel_index=channel_index,
            text=text,
            time=int(time.time()),
            delivery="sent",
            principal=principal,
        )
        message_id = await self._database.run(lambda conn: insert_message(conn, record))
        assert message_id is not None

        delivery: Delivery = "sent"
        error_reason: str | None = None
        if wait_for_ack:
            delivery, error_reason = await self._acks.wait(
                gateway,
                packet_id,
                destination_num=plan.destination_num,
                timeout_seconds=ack_timeout_seconds,
            )
            await self._database.run(
                lambda conn: update_delivery(conn, message_id, delivery, error_reason)
            )

        await self._audit.record(
            action="message_send",
            principal=principal,
            gateway_id=gateway,
            target=plan.destination,
            parameters=parameters,
            outcome="failure" if delivery == "failed" else "success",
            detail=f"packet {packet_id} {delivery}"
            + (f" ({error_reason})" if error_reason else ""),
        )
        return SendResult(
            gateway=gateway,
            message_id=message_id,
            packet_id=packet_id,
            to=plan.destination,
            channel_index=channel_index,
            delivery=delivery,
            error_reason=error_reason,
        )

    async def list_messages(
        self,
        gateway: str,
        *,
        channel_index: int | None = None,
        node: str | None = None,
        direction: Direction | None = None,
        since_minutes: int | None = None,
        limit: int = 50,
    ) -> MessageListResult:
        self._status(gateway)
        nodes: dict[str, dict[str, Any]] = {}
        try:
            nodes, _ = await call_gateway(self._caller, gateway, snapshot_nodes)
        except ToolFailure as failure:
            if failure.code != "gateway_not_connected":
                raise
        node_num = _node_num(nodes, node) if node else None
        query = MessageQuery(
            gateway_id=gateway,
            channel_index=channel_index,
            node_num=node_num,
            direction=direction,
            since=int(time.time()) - since_minutes * 60 if since_minutes else None,
            limit=limit,
        )
        records = await self._database.run(lambda conn: query_messages(conn, query))
        names = {int(n["num"]): (n.get("user") or {}).get("longName") for n in nodes.values()}
        items = [_message_item(record, names) for record in records]
        return MessageListResult(gateway=gateway, returned=len(items), messages=items)

    def _status(self, gateway: str) -> GatewayStatus:
        try:
            return self._statuses.get_status(gateway)
        except GatewayNotFoundError:
            raise ToolFailure(
                "gateway_not_found",
                f"no gateway with id '{gateway}'",
                hint="Call gateway_list to see the available gateway ids.",
            ) from None


def validate_text(text: str) -> None:
    if not text.strip():
        raise ToolFailure("invalid_argument", "message text is empty")
    size = len(text.encode("utf-8"))
    if size > MAX_TEXT_BYTES:
        raise ToolFailure(
            "invalid_argument",
            f"message is {size} bytes; the limit is {MAX_TEXT_BYTES} bytes of UTF-8",
            hint="Shorten the text; CJK characters and emoji take 3-4 bytes each.",
        )


def plan_send(interface: MeshInterfaceLike, channel_index: int, to: str | None) -> _SendPlan:
    channels = {c.index: c for c in interface.localNode.channels or []}
    channel = channels.get(channel_index)
    if channel is None or channel.role == 0:
        enabled = sorted(i for i, c in channels.items() if c.role != 0)
        raise ToolFailure(
            "invalid_argument",
            f"channel {channel_index} is not enabled on this gateway",
            hint=f"Enabled channel indexes: {enabled}. Use channel_list for names.",
        )
    nodes, own_num = snapshot_nodes(interface)
    if to is None:
        return _SendPlan(own_num, BROADCAST_NUM, "broadcast")
    target = resolve_node(nodes, to)
    target_num = int(target["num"])
    if target_num == own_num:
        raise ToolFailure("invalid_argument", "cannot send a direct message to the gateway itself")
    return _SendPlan(own_num, target_num, f"!{target_num:08x}")


def transmit_text(
    interface: MeshInterfaceLike, text: str, destination_num: int, channel_index: int
) -> int:
    packet = interface.sendText(
        text, destinationId=destination_num, wantAck=True, channelIndex=channel_index
    )
    return int(packet.id)


def _node_num(nodes: dict[str, dict[str, Any]], ref: str) -> int:
    text = ref.strip().removeprefix("!")
    if len(text) == 8:
        try:
            return int(text, 16)
        except ValueError:
            pass
    if text.isdigit():
        return int(text)
    return int(resolve_node(nodes, ref)["num"])


def _message_item(record: MessageRecord, names: dict[int, str | None]) -> MessageItem:
    hops = None
    if record.hop_start is not None and record.hop_limit is not None:
        hops = record.hop_start - record.hop_limit
    return MessageItem(
        id=record.id or 0,
        time=datetime.fromtimestamp(record.time, UTC),
        direction=record.direction,
        from_id=f"!{record.from_num:08x}",
        from_name=names.get(record.from_num),
        to="broadcast" if record.to_num == BROADCAST_NUM else f"!{record.to_num:08x}",
        channel_index=record.channel_index,
        text=record.text,
        snr=record.rx_snr,
        rssi=record.rx_rssi,
        hops=hops,
        via_mqtt=record.via_mqtt,
        delivery=record.delivery,
        error_reason=record.error_reason,
    )
