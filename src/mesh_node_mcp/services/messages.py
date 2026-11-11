"""Text messages: recording what gateways receive, sending, and delivery tracking."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Literal

import anyio
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.safety.policy import ensure_writable
from mesh_node_mcp.safety.rate_limit import MeshRateLimiter
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.channels import read_channels
from mesh_node_mcp.services.nodes import resolve_node, snapshot_nodes
from mesh_node_mcp.services.responses import BROADCAST_NUM, Delivery, ResponseTracker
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

# Meshtastic apps allow 200 bytes of text per packet. A longer packet stays on
# air longer and is lost more often to collisions and fading on weak or busy
# links, so this service keeps to less.
MAX_TEXT_BYTES = 150
SEND_TIMEOUT_SECONDS = 15.0
RECORDER_BUFFER = 1000
# An acknowledgement over several hops can take longer than a caller waits; one
# arriving within this long of sending still updates the message's delivery.
LATE_ACK_SECONDS = 300.0


DELIVERY_DESCRIPTION = (
    "sent: transmitted, not waiting for an acknowledgement; "
    "relayed: another node was heard rebroadcasting it (for direct messages this does not "
    "prove delivery); delivered: the destination acknowledged it; failed: the node reported "
    "an error (see error_reason); no_ack: nothing was heard before the timeout"
)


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


type MessageListener = Callable[[MessageRecord], None]


class MessageFeed:
    """Announces received messages once they are stored.

    Listeners get the record with its message id. A packet the node resends
    after a reconnect is not stored again, so it is not announced again either.
    Listeners run on the event loop and must not block.
    """

    def __init__(self) -> None:
        self._listeners: list[MessageListener] = []

    def add_listener(self, listener: MessageListener) -> None:
        self._listeners.append(listener)

    def publish(self, record: MessageRecord) -> None:
        for listener in self._listeners:
            try:
                listener(record)
            except Exception:
                logger.exception("message listener failed on %s", record.gateway_id)


class MessageRecorder:
    """Stores text messages received by any gateway."""

    def __init__(self, database: Database, feed: MessageFeed | None = None) -> None:
        self._database = database
        self._feed = feed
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
                    message_id = await self._database.run(
                        lambda conn, r=record: insert_message(conn, r)
                    )
                except Exception:
                    logger.exception("failed to store message from %s", record.gateway_id)
                    continue
                if message_id is not None and self._feed is not None:
                    self._feed.publish(replace(record, id=message_id))


def incoming_record(
    gateway_id: str, packet: dict[str, Any], received_at: int
) -> MessageRecord | None:
    """Build a record for a received text packet.

    The time is when this service received the packet, not the packet's rxTime:
    rxTime is stamped by the gateway node's clock, which is unset when the node
    has no time source, and mixing it with the service clock used for sent
    messages breaks ordering.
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
class _Unsettled:
    gateway_id: str
    message_id: int
    packet_id: int
    destination_num: int
    delivery: Delivery
    deadline: float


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
        acks: ResponseTracker,
        limiter: MeshRateLimiter,
        audit: AuditLog,
        *,
        late_ack_seconds: float = LATE_ACK_SECONDS,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._database = database
        self._acks = acks
        self._limiter = limiter
        self._audit = audit
        self._late_ack = late_ack_seconds
        self._send_unsettled, self._unsettled = anyio.create_memory_object_stream[_Unsettled](
            RECORDER_BUFFER
        )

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
            ensure_writable(lookup_status(self._statuses, gateway))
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
            delivery, error_reason = await self.settle_delivery(
                gateway,
                message_id,
                packet_id,
                destination_num=plan.destination_num,
                timeout_seconds=ack_timeout_seconds,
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

    async def settle_delivery(
        self,
        gateway: str,
        message_id: int,
        packet_id: int,
        *,
        destination_num: int,
        timeout_seconds: float,
        on_heard: Callable[[], None] | None = None,
    ) -> tuple[Delivery, str | None]:
        """Wait for a sent message's acknowledgement and record the outcome.

        An outcome that can still change (no_ack, or a direct message only
        relayed so far) is watched further in the background, see run().
        """
        deadline = time.monotonic() + self._late_ack
        delivery, error_reason = await self._acks.wait_for_ack(
            gateway,
            packet_id,
            destination_num=destination_num,
            timeout_seconds=timeout_seconds,
            on_heard=on_heard,
        )
        await self._database.run(
            lambda conn: update_delivery(conn, message_id, delivery, error_reason)
        )
        if delivery == "no_ack" or (delivery == "relayed" and destination_num != BROADCAST_NUM):
            unsettled = _Unsettled(
                gateway, message_id, packet_id, destination_num, delivery, deadline
            )
            try:
                self._send_unsettled.send_nowait(unsettled)
            except anyio.WouldBlock:
                logger.warning("not watching for a late acknowledgement of message %s", message_id)
        return delivery, error_reason

    async def run(self) -> None:
        """Records acknowledgements that arrive after their sender stopped waiting."""
        async with self._unsettled, anyio.create_task_group() as tg:
            async for unsettled in self._unsettled:
                tg.start_soon(self._record_late_ack, unsettled)

    async def _record_late_ack(self, unsettled: _Unsettled) -> None:
        remaining = unsettled.deadline - time.monotonic()
        if remaining <= 0:
            return
        try:
            delivery, error_reason = await self._acks.wait_for_ack(
                unsettled.gateway_id,
                unsettled.packet_id,
                destination_num=unsettled.destination_num,
                timeout_seconds=remaining,
            )
            if delivery != unsettled.delivery:
                await self._database.run(
                    lambda conn: update_delivery(conn, unsettled.message_id, delivery, error_reason)
                )
        except Exception:
            logger.exception("failed to record a late acknowledgement of %s", unsettled.message_id)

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
        lookup_status(self._statuses, gateway)
        nodes: dict[str, dict[str, Any]] = {}
        try:
            nodes, _ = await call_gateway(self._caller, gateway, snapshot_nodes)
        except ToolFailure as failure:
            if failure.code != "gateway_not_connected":
                raise
        node_num = resolve_node_num(nodes, node) if node else None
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
        items = [message_item(record, names) for record in records]
        return MessageListResult(gateway=gateway, returned=len(items), messages=items)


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


def resolve_node_num(nodes: dict[str, dict[str, Any]], ref: str) -> int:
    text = ref.strip().removeprefix("!")
    if len(text) == 8:
        try:
            return int(text, 16)
        except ValueError:
            pass
    if text.isdigit():
        return int(text)
    return int(resolve_node(nodes, ref)["num"])


@dataclass(frozen=True, slots=True)
class MessageContext:
    """What a gateway knows that turns a stored message into something readable."""

    own_num: int
    nodes: dict[str, dict[str, Any]]
    channel_names: dict[int, str]

    @property
    def names(self) -> dict[int, str | None]:
        return {
            int(node["num"]): (node.get("user") or {}).get("longName")
            for node in self.nodes.values()
            if "num" in node
        }


def read_message_context(interface: MeshInterfaceLike) -> MessageContext:
    nodes, own_num = snapshot_nodes(interface)
    channels = {
        channel.index: channel.display_name
        for channel in read_channels(interface)
        if channel.role != "DISABLED"
    }
    return MessageContext(own_num=own_num, nodes=nodes, channel_names=channels)


def is_direct_to(record: MessageRecord, own_num: int | None) -> bool:
    """Whether a received message was addressed to the gateway itself.

    When the gateway's node number cannot be read, anything not broadcast is
    taken as direct.
    """
    if own_num is None:
        return record.to_num != BROADCAST_NUM
    return record.to_num == own_num


def message_item(record: MessageRecord, names: dict[int, str | None]) -> MessageItem:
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
