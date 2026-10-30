"""Chat mode: relaying a conversation with a channel or one node (E-20 to E-24).

The transport is stateless and cannot push to an agent, and an agent only acts
when the user speaks or a tool returns. Without a webhook the agent therefore
long-polls chat_wait for replies. When the token has a webhook endpoint, new
messages of the chat are posted there instead; a message whose push fails is
handed back to chat_wait and chat_send, so nothing is lost either way.

Chats live in memory only and end on a service restart. What a chat has
returned is tracked by message id against the stored messages, so no message
text is kept here.
"""

from __future__ import annotations

import logging
import re
import secrets
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal, Protocol

import anyio
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.messages import (
    DELIVERY_DESCRIPTION,
    MAX_TEXT_BYTES,
    MessageContext,
    MessageItem,
    MessageService,
    is_direct_to,
    message_item,
    read_message_context,
)
from mesh_node_mcp.services.nodes import resolve_node
from mesh_node_mcp.services.responses import BROADCAST_NUM
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    ConversationQuery,
    MessageRecord,
    latest_message_id,
    query_conversation,
)

logger = logging.getLogger(__name__)

type ChatKind = Literal["channel", "direct"]
type ChatDelivery = Literal["webhook", "poll"]

IDLE_SECONDS = 30 * 60
MAX_CHATS_PER_TOKEN = 5
RECENT_MESSAGES = 10
MAX_RETURNED = 50
MAX_PARTS = 5
DEFAULT_WAIT_SECONDS = 60
MAX_WAIT_SECONDS = 300
# An acknowledgement over several hops can take tens of seconds.
ACK_TIMEOUT_SECONDS = 120.0
# A part is sent once the previous one was heard relayed or acknowledged (at
# most PART_GAP_SECONDS), and no sooner than PART_INTERVAL_SECONDS after it.
# LoRa radios cannot listen while they transmit: a part sent back to back is
# lost while neighbours relay the previous one, and one sent right after the
# relay is lost while a neighbour sends something of its own, such as a bot
# answering the previous part.
PART_GAP_SECONDS = 10.0
PART_INTERVAL_SECONDS = 8.0
# Delivery results that end a chat_wait at once; successful ones wait for a
# message or the timeout, so a send does not cost the agent an extra round trip.
_UNSUCCESSFUL = frozenset({"failed", "no_ack"})
# Longer than every webhook retry together, so a push that never reports back
# (its notification was dropped) is handed to the tools instead of being lost.
PUSH_GIVE_UP_SECONDS = 10 * 60
# An ended chat is remembered this long, so later calls can say why it ended.
ENDED_KEPT_SECONDS = 60 * 60

# Each part of a split text starts with "(1/3) " so the receiver knows how many
# to expect and notices one lost on air.
_MARKER_BYTES = len(f"({MAX_PARTS}/{MAX_PARTS}) ".encode())
# Where a long text is preferably split: after whitespace or punctuation,
# including the full-width punctuation of CJK text.
_BREAK = re.compile(r"[\s,.;:!?，。、；：！？]")  # noqa: RUF001


class WebhookAvailability(Protocol):
    def can_push(self, principal: str | None) -> bool: ...


class ChatInfo(BaseModel):
    chat_id: str
    gateway: str
    kind: ChatKind = Field(description="channel: a channel's broadcasts; direct: one node")
    channel_index: int = Field(description="Channel the chat is on, or that direct messages use")
    channel_name: str | None = None
    peer: str | None = Field(default=None, description="The other node of a direct chat")
    peer_name: str | None = None
    delivery: ChatDelivery = Field(
        description="webhook: new messages are posted to the token's endpoint; poll: use chat_wait"
    )
    started_at: datetime
    last_activity_at: datetime = Field(description="Last message sent or received in the chat")
    active: bool
    ended_reason: str | None = None


class SentPart(BaseModel):
    message_id: int
    packet_id: int
    text: str = Field(description="Text as sent, with its part marker when the text was split")


class DeliveryUpdate(BaseModel):
    message_id: int
    delivery: str = Field(description=DELIVERY_DESCRIPTION)
    error_reason: str | None = None


class ChatStartResult(BaseModel):
    chat: ChatInfo
    recent: list[MessageItem] = Field(
        description="Latest messages of this conversation, oldest first"
    )
    next_step: str


class ChatUpdate(BaseModel):
    chat_id: str
    active: bool
    ended_reason: str | None = None
    delivery: ChatDelivery
    messages: list[MessageItem] = Field(
        description="Messages received since the last call, oldest first; show them to the user"
    )
    more: bool = Field(default=False, description="More messages are waiting; call again")
    deliveries: list[DeliveryUpdate] = Field(
        default_factory=list, description="Final delivery status of messages sent earlier"
    )
    notice: str | None = None


class ChatSendResult(ChatUpdate):
    sent: list[SentPart] = Field(description="Packets sent; long text is split into several")
    unsent_text: str | None = Field(
        default=None, description="Text not sent because sending stopped part way; see error"
    )
    error: str | None = None


class ChatStopResult(BaseModel):
    chat_id: str
    stopped: bool = Field(description="False when the chat had already ended")
    ended_reason: str | None = None


class ChatListResult(BaseModel):
    chats: list[ChatInfo]
    idle_timeout_minutes: int


@dataclass
class _Chat:
    id: str
    principal: str | None
    gateway_id: str
    kind: ChatKind
    channel_index: int
    own_num: int
    peer_num: int | None
    delivery: ChatDelivery
    cursor: int
    started_at: float
    last_activity: float
    ended_reason: str | None = None
    ended_at: float | None = None
    # Message ids above the cursor already returned or pushed.
    seen: set[int] = field(default_factory=set)
    # Message ids being pushed by webhook, with when the push began.
    pushing: dict[int, float] = field(default_factory=dict)
    deliveries: list[DeliveryUpdate] = field(default_factory=list)
    notice: str | None = None
    changed: anyio.Event = field(default_factory=anyio.Event)

    @property
    def active(self) -> bool:
        return self.ended_reason is None

    def matches(self, record: MessageRecord) -> bool:
        if record.direction != "in" or record.gateway_id != self.gateway_id:
            return False
        if self.kind == "channel":
            return record.to_num == BROADCAST_NUM and record.channel_index == self.channel_index
        return record.from_num == self.peer_num and is_direct_to(record, self.own_num)

    def wake(self) -> None:
        self.changed.set()
        self.changed = anyio.Event()


@dataclass(frozen=True, slots=True)
class _AckJob:
    chat_id: str
    gateway_id: str
    message_id: int
    packet_id: int
    destination_num: int
    # Set once the message was heard relayed, acknowledged or refused, or given up on.
    heard: anyio.Event = field(default_factory=anyio.Event, compare=False)


class ChatService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        database: Database,
        messages: MessageService,
        webhooks: WebhookAvailability | None = None,
        *,
        idle_seconds: float = IDLE_SECONDS,
        ack_timeout_seconds: float = ACK_TIMEOUT_SECONDS,
        part_gap_seconds: float = PART_GAP_SECONDS,
        part_interval_seconds: float = PART_INTERVAL_SECONDS,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._database = database
        self._messages = messages
        self._webhooks = webhooks
        self._idle_seconds = idle_seconds
        self._ack_timeout = ack_timeout_seconds
        self._part_gap = part_gap_seconds
        self._part_interval = part_interval_seconds
        self._chats: dict[str, _Chat] = {}
        self._send, self._receive = anyio.create_memory_object_stream[_AckJob](1000)

    # --- tools ---------------------------------------------------------------

    async def start(
        self,
        principal: str | None,
        gateway: str,
        *,
        channel_index: int | None = None,
        to: str | None = None,
        delivery: Literal["auto", "webhook", "poll"] = "auto",
    ) -> ChatStartResult:
        lookup_status(self._statuses, gateway)
        context = await call_gateway(self._caller, gateway, read_message_context)
        index = 0 if channel_index is None else channel_index
        if index not in context.channel_names:
            raise ToolFailure(
                "invalid_argument",
                f"channel {index} is not enabled on this gateway",
                hint=f"Enabled channel indexes: {sorted(context.channel_names)}.",
            )
        peer_num: int | None = None
        if to is not None:
            peer_num = int(resolve_node(context.nodes, to)["num"])
            if peer_num == context.own_num:
                raise ToolFailure("invalid_argument", "cannot chat with the gateway itself")
        mode = self._delivery_mode(principal, delivery)
        self._purge()
        open_chats = [c for c in self._chats.values() if c.principal == principal and c.active]
        if len(open_chats) >= MAX_CHATS_PER_TOKEN:
            raise ToolFailure(
                "too_many_chats",
                f"at most {MAX_CHATS_PER_TOKEN} chats can be open at once",
                hint="End one with chat_stop; chat_list shows the open chats.",
            )

        now = time.monotonic()
        cursor = await self._database.run(latest_message_id)
        chat = _Chat(
            id=secrets.token_hex(6),
            principal=principal,
            gateway_id=gateway,
            kind="channel" if peer_num is None else "direct",
            channel_index=index,
            own_num=context.own_num,
            peer_num=peer_num,
            delivery=mode,
            cursor=cursor,
            started_at=now,
            last_activity=now,
        )
        recent = await self._database.run(
            lambda conn: query_conversation(
                conn,
                _conversation(
                    chat, include_outgoing=True, limit=RECENT_MESSAGES, newest_first=True
                ),
            )
        )
        self._chats[chat.id] = chat
        logger.info(
            "chat %s started on %s (%s, %s) by %s", chat.id, gateway, chat.kind, mode, principal
        )
        return ChatStartResult(
            chat=self._info(chat, context),
            recent=[message_item(record, context.names) for record in reversed(recent)],
            next_step=_next_step(chat),
        )

    async def send(self, principal: str | None, chat_id: str, text: str) -> ChatSendResult:
        chat = self._get(principal, chat_id)
        if not chat.active:
            raise ToolFailure(
                "chat_ended",
                f"chat {chat_id} has ended ({chat.ended_reason})",
                hint="Start a new chat with chat_start if the user wants to continue.",
            )
        pieces = split_message(text)
        if len(pieces) > MAX_PARTS:
            raise ToolFailure(
                "invalid_argument",
                f"text needs {len(pieces)} messages; at most {MAX_PARTS} are sent for one call",
                hint=f"Each mesh message holds {MAX_TEXT_BYTES} bytes; shorten the text.",
            )
        parts = number_parts(pieces)
        to = f"!{chat.peer_num:08x}" if chat.peer_num is not None else None
        destination = chat.peer_num if chat.peer_num is not None else BROADCAST_NUM
        sent: list[SentPart] = []
        unsent: str | None = None
        error: str | None = None
        previous: tuple[float, anyio.Event | None] | None = None
        for position, part in enumerate(parts):
            if previous is not None:
                await self._pace(*previous)
            try:
                result = await self._messages.send(
                    chat.gateway_id,
                    part,
                    channel_index=chat.channel_index,
                    to=to,
                    wait_for_ack=False,
                    principal=principal,
                )
            except ToolFailure as failure:
                if not sent:
                    raise
                unsent = " ".join(pieces[position:])
                error = str(failure)
                break
            sent.append(
                SentPart(message_id=result.message_id, packet_id=result.packet_id, text=part)
            )
            chat.last_activity = time.monotonic()
            heard = self._queue_ack(chat, result.message_id, result.packet_id, destination)
            previous = (chat.last_activity, heard)
        update = await self._collect(chat)
        return ChatSendResult(**update.model_dump(), sent=sent, unsent_text=unsent, error=error)

    async def wait(
        self, principal: str | None, chat_id: str, *, timeout_seconds: float = DEFAULT_WAIT_SECONDS
    ) -> ChatUpdate:
        chat = self._get(principal, chat_id)
        deadline = time.monotonic() + timeout_seconds
        while True:
            self._check_idle(chat)
            changed = chat.changed
            final = time.monotonic() >= deadline
            update = await self._collect(chat, keep_successes=not final)
            if update.messages or update.deliveries or update.notice or not update.active or final:
                return update
            remaining = min(deadline, chat.last_activity + self._idle_seconds) - time.monotonic()
            if remaining <= 0:
                continue
            with anyio.move_on_after(remaining):
                await changed.wait()

    async def stop(self, principal: str | None, chat_id: str) -> ChatStopResult:
        chat = self._get(principal, chat_id)
        if not chat.active:
            return ChatStopResult(chat_id=chat_id, stopped=False, ended_reason=chat.ended_reason)
        self._end(chat, "stopped")
        return ChatStopResult(chat_id=chat_id, stopped=True, ended_reason="stopped")

    async def list_chats(self, principal: str | None) -> ChatListResult:
        self._purge()
        chats = [c for c in self._chats.values() if c.principal == principal]
        contexts: dict[str, MessageContext | None] = {}
        for gateway in sorted({c.gateway_id for c in chats}):
            try:
                contexts[gateway] = await call_gateway(self._caller, gateway, read_message_context)
            except ToolFailure:
                contexts[gateway] = None
        for chat in chats:
            self._check_idle(chat)
        return ChatListResult(
            chats=[self._info(c, contexts.get(c.gateway_id)) for c in chats],
            idle_timeout_minutes=int(self._idle_seconds // 60),
        )

    # --- events --------------------------------------------------------------

    def on_message(self, record: MessageRecord) -> None:
        """MessageFeed listener: wakes the chats a received message belongs to."""
        if record.id is None:
            return
        for chat in self._chats.values():
            if not chat.active or not chat.matches(record):
                continue
            chat.last_activity = time.monotonic()
            if chat.delivery == "webhook":
                # Held back from the tools until the push succeeds or is given up.
                chat.pushing[record.id] = time.monotonic()
            else:
                chat.wake()

    def webhook_chats(self, record: MessageRecord) -> dict[str, list[str]]:
        routes: dict[str, list[str]] = {}
        for chat in self._chats.values():
            if record.id in chat.pushing and chat.principal is not None:
                routes.setdefault(chat.principal, []).append(chat.id)
        return routes

    def push_settled(self, chat_ids: Sequence[str], message_id: int, *, delivered: bool) -> None:
        for chat_id in chat_ids:
            chat = self._chats.get(chat_id)
            if chat is None or chat.pushing.pop(message_id, None) is None:
                continue
            if delivered:
                chat.seen.add(message_id)
            else:
                chat.wake()

    def endpoint_removed(self, principal: str) -> None:
        for chat in self._chats.values():
            if chat.principal == principal and chat.active and chat.delivery == "webhook":
                chat.delivery = "poll"
                chat.notice = (
                    "The webhook endpoint was removed, so this chat now uses chat_wait for replies."
                )
                chat.wake()

    def webhook_chat_ids(self, principal: str) -> list[str]:
        return [
            c.id
            for c in self._chats.values()
            if c.principal == principal and c.active and c.delivery == "webhook"
        ]

    async def forget_gateway(self, gateway_id: str) -> None:
        for chat in self._chats.values():
            if chat.gateway_id == gateway_id and chat.active:
                self._end(chat, "gateway_removed")

    async def run(self) -> None:
        """Waits for the acknowledgements of chat messages in the background."""
        async with self._receive, anyio.create_task_group() as tg:
            async for job in self._receive:
                tg.start_soon(self._settle, job)

    # --- internals -------------------------------------------------------------

    def _delivery_mode(
        self, principal: str | None, requested: Literal["auto", "webhook", "poll"]
    ) -> ChatDelivery:
        can_push = self._webhooks is not None and self._webhooks.can_push(principal)
        if requested == "webhook" and not can_push:
            raise ToolFailure(
                "webhook_not_registered",
                "this token has no webhook endpoint to push the chat to",
                hint="Register one with webhook_set, or use delivery 'auto' or 'poll'.",
            )
        if requested == "auto":
            return "webhook" if can_push else "poll"
        return requested

    def _get(self, principal: str | None, chat_id: str) -> _Chat:
        chat = self._chats.get(chat_id)
        # Another token's chat is reported as missing, not as forbidden.
        if chat is None or chat.principal != principal:
            raise ToolFailure(
                "chat_not_found",
                f"no chat with id '{chat_id}'",
                hint=(
                    "Chats end when the service restarts. chat_list shows the open chats; "
                    "start a new one with chat_start."
                ),
            )
        self._check_idle(chat)
        return chat

    def _check_idle(self, chat: _Chat) -> None:
        if chat.active and time.monotonic() - chat.last_activity >= self._idle_seconds:
            self._end(chat, "idle")

    def _end(self, chat: _Chat, reason: str) -> None:
        chat.ended_reason = reason
        chat.ended_at = time.monotonic()
        chat.wake()
        logger.info("chat %s ended: %s", chat.id, reason)

    def _purge(self) -> None:
        now = time.monotonic()
        for chat in list(self._chats.values()):
            self._check_idle(chat)
            if chat.ended_at is not None and now - chat.ended_at > ENDED_KEPT_SECONDS:
                del self._chats[chat.id]

    async def _collect(self, chat: _Chat, *, keep_successes: bool = False) -> ChatUpdate:
        """Messages not yet returned or pushed, and delivery results, since the last call.

        With keep_successes, delivery results stay queued when they are all
        successful and there is nothing else to return.
        """
        now = time.monotonic()
        for message_id, began in list(chat.pushing.items()):
            if now - began > PUSH_GIVE_UP_SECONDS:
                del chat.pushing[message_id]
        records = await self._database.run(
            lambda conn: query_conversation(
                conn, _conversation(chat, after_id=chat.cursor, limit=MAX_RETURNED * 4)
            )
        )
        fresh = [r for r in records if r.id not in chat.seen and r.id not in chat.pushing]
        returned = fresh[:MAX_RETURNED]
        chat.seen.update(r.id for r in returned if r.id is not None)
        _advance(chat, [r.id for r in records if r.id is not None])

        context: MessageContext | None = None
        if returned:
            try:
                context = await call_gateway(self._caller, chat.gateway_id, read_message_context)
            except ToolFailure:
                context = None
        names = context.names if context else {}
        notice, chat.notice = chat.notice, None
        hold = (
            keep_successes
            and not returned
            and notice is None
            and chat.active
            and not any(d.delivery in _UNSUCCESSFUL for d in chat.deliveries)
        )
        deliveries: list[DeliveryUpdate] = []
        if not hold:
            deliveries, chat.deliveries = chat.deliveries, []
        if not chat.active:
            notice = notice or _ended_notice(chat.ended_reason, self._idle_seconds)
        return ChatUpdate(
            chat_id=chat.id,
            active=chat.active,
            ended_reason=chat.ended_reason,
            delivery=chat.delivery,
            messages=[message_item(r, names) for r in returned],
            more=len(fresh) > len(returned),
            deliveries=deliveries,
            notice=notice,
        )

    def _queue_ack(
        self, chat: _Chat, message_id: int, packet_id: int, destination: int
    ) -> anyio.Event | None:
        """Track a sent message's delivery; the event is set once it was heard."""
        job = _AckJob(chat.id, chat.gateway_id, message_id, packet_id, destination)
        try:
            self._send.send_nowait(job)
        except anyio.WouldBlock:
            logger.warning("chat %s: not tracking delivery of message %s", chat.id, message_id)
            return None
        return job.heard

    async def _pace(self, sent_at: float, heard: anyio.Event | None) -> None:
        if heard is not None:
            with anyio.move_on_after(self._part_gap):
                await heard.wait()
        await anyio.sleep(max(0.0, sent_at + self._part_interval - time.monotonic()))

    async def _settle(self, job: _AckJob) -> None:
        try:
            await self._record_delivery(job)
        finally:
            job.heard.set()

    async def _record_delivery(self, job: _AckJob) -> None:
        try:
            delivery, error = await self._messages.settle_delivery(
                job.gateway_id,
                job.message_id,
                job.packet_id,
                destination_num=job.destination_num,
                timeout_seconds=self._ack_timeout,
                on_heard=job.heard.set,
            )
        except Exception:
            logger.exception("chat %s: delivery of message %s unknown", job.chat_id, job.message_id)
            return
        chat = self._chats.get(job.chat_id)
        if chat is None:
            return
        chat.deliveries.append(
            DeliveryUpdate(message_id=job.message_id, delivery=delivery, error_reason=error)
        )
        if chat.delivery == "poll":
            chat.wake()

    def _info(self, chat: _Chat, context: MessageContext | None) -> ChatInfo:
        names = context.names if context else {}
        channels = context.channel_names if context else {}
        return ChatInfo(
            chat_id=chat.id,
            gateway=chat.gateway_id,
            kind=chat.kind,
            channel_index=chat.channel_index,
            channel_name=channels.get(chat.channel_index),
            peer=f"!{chat.peer_num:08x}" if chat.peer_num is not None else None,
            peer_name=names.get(chat.peer_num) if chat.peer_num is not None else None,
            delivery=chat.delivery,
            started_at=_wall(chat.started_at),
            last_activity_at=_wall(chat.last_activity),
            active=chat.active,
            ended_reason=chat.ended_reason,
        )


def split_message(text: str) -> list[str]:
    """Split text into the pieces chat_send sends, leaving room for part markers."""
    pieces = split_text(text)
    if len(pieces) <= 1:
        return pieces
    return split_text(text, MAX_TEXT_BYTES - _MARKER_BYTES)


def number_parts(pieces: list[str]) -> list[str]:
    if len(pieces) <= 1:
        return pieces
    return [f"({n}/{len(pieces)}) {piece}" for n, piece in enumerate(pieces, 1)]


def split_text(text: str, limit: int = MAX_TEXT_BYTES) -> list[str]:
    """Split text into pieces of at most `limit` UTF-8 bytes without breaking a character.

    A piece ends after whitespace or punctuation when one falls in its second
    half, so words and sentences stay together where possible.
    """
    remaining = text.strip()
    parts: list[str] = []
    while len(remaining.encode()) > limit:
        cut = _longest_prefix(remaining, limit)
        breaks = [m.end() for m in _BREAK.finditer(remaining, 0, cut)]
        if breaks and breaks[-1] >= cut // 2:
            cut = breaks[-1]
        parts.append(remaining[:cut].rstrip())
        remaining = remaining[cut:].lstrip()
    if remaining:
        parts.append(remaining)
    return parts


def _longest_prefix(text: str, limit: int) -> int:
    size = 0
    for index, char in enumerate(text):
        size += len(char.encode())
        if size > limit:
            return index
    return len(text)


def _advance(chat: _Chat, ids: list[int]) -> None:
    """Move the cursor past every message that is already accounted for.

    The cursor only passes a message once it was returned or pushed, so one
    still being pushed, or whose push failed, is returned by a later call.
    """
    for message_id in sorted(ids):
        if message_id not in chat.seen:
            break
        chat.cursor = message_id
    chat.seen = {m for m in chat.seen if m > chat.cursor}


def _conversation(
    chat: _Chat,
    *,
    after_id: int = 0,
    include_outgoing: bool = False,
    limit: int,
    newest_first: bool = False,
) -> ConversationQuery:
    return ConversationQuery(
        gateway_id=chat.gateway_id,
        broadcast_num=BROADCAST_NUM,
        channel_index=chat.channel_index,
        own_num=chat.own_num,
        peer_num=chat.peer_num,
        after_id=after_id,
        include_outgoing=include_outgoing,
        limit=limit,
        newest_first=newest_first,
    )


def _next_step(chat: _Chat) -> str:
    relay = (
        "Send every message the user writes, unchanged, with chat_send and this chat_id. "
        "Show the user each received message with its sender. "
        "When the user wants to leave chat mode, call chat_stop."
    )
    if chat.delivery == "webhook":
        return (
            f"{relay} Replies are posted to this token's webhook endpoint as "
            f"'message.received' events whose chat_ids include '{chat.id}', so do not poll; "
            "chat_send also returns anything the endpoint did not receive."
        )
    return (
        f"{relay} Call chat_wait to receive replies; it returns as soon as a message "
        "arrives. Call it again after showing them, unless the chat has ended."
    )


def _ended_notice(reason: str | None, idle_seconds: float) -> str:
    if reason == "idle":
        return (
            f"The chat ended after {idle_seconds / 60:.0f} minutes without messages. Tell the "
            "user, and start a new chat if they want to continue."
        )
    if reason == "gateway_removed":
        return "The chat ended because its gateway was removed."
    return "The chat has ended."


def _wall(monotonic_time: float) -> datetime:
    return datetime.fromtimestamp(time.time() - (time.monotonic() - monotonic_time), UTC)
