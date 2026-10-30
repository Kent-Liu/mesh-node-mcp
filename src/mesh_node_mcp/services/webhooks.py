"""Webhook endpoints, subscriptions and delivery (E-1 to E-13).

Each token registers at most one endpoint and subscribes it to channels or to
direct messages. A received message is posted once per endpoint, however many
of that endpoint's subscriptions match, and carries the message itself so the
client does not have to fetch it.

Delivery is best effort: a notification is retried a few times and then
given up and logged, and pending notifications live only in memory. Every
notification carries the message id, which is enough for a client to fetch
anything it missed with message_list.
"""

from __future__ import annotations

import json
import logging
import secrets
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

import anyio
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.messages import (
    MessageContext,
    is_direct_to,
    message_item,
    read_message_context,
    resolve_node_num,
)
from mesh_node_mcp.services.responses import BROADCAST_NUM
from mesh_node_mcp.services.webhook_transport import (
    PostOutcome,
    WebhookSender,
    parse_target,
)
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    MessageRecord,
    SubscriptionKind,
    WebhookEndpoint,
    WebhookFailure,
    WebhookSubscription,
    count_webhook_subscriptions,
    delete_gateway_subscriptions,
    delete_webhook_endpoint,
    delete_webhook_subscription,
    get_webhook_endpoint,
    insert_webhook_failure,
    insert_webhook_subscription,
    list_webhook_endpoints,
    list_webhook_failures,
    list_webhook_subscriptions,
    record_webhook_result,
    upsert_webhook_endpoint,
)

logger = logging.getLogger(__name__)

EVENT_MESSAGE = "message.received"
EVENT_PING = "ping"

# Waits before the second, third and fourth attempt.
RETRY_DELAYS_SECONDS: tuple[float, ...] = (10, 60, 300)
MAX_CONCURRENT_PER_ENDPOINT = 4
MAX_AUTHORIZATION_LENGTH = 1024
# Notifications waiting for one endpoint, retries included; more are dropped and
# logged, so an endpoint that is down cannot make memory grow without bound.
MAX_PENDING_PER_ENDPOINT = 200
MAX_SUBSCRIPTIONS_PER_TOKEN = 32
DISPATCH_BUFFER = 1000


class ChatRouter(Protocol):
    """Chat mode's part in notifications (6-6), so one message gives one notification."""

    def webhook_chats(self, record: MessageRecord) -> dict[str, list[str]]:
        """Chats, by token, waiting for this message to be pushed to their endpoint."""
        ...

    def push_settled(self, chat_ids: Sequence[str], message_id: int, *, delivered: bool) -> None:
        """The push of a message ended; if it was not delivered the chat must return it."""
        ...

    def endpoint_removed(self, principal: str) -> None: ...

    def webhook_chat_ids(self, principal: str) -> list[str]: ...


class SubscriptionItem(BaseModel):
    id: int
    gateway: str
    kind: Literal["channel", "direct"] = Field(
        description="channel: broadcasts on one channel; direct: messages sent to the gateway"
    )
    channel_index: int | None = None
    channel_name: str | None = None
    from_node: str | None = Field(
        default=None, description="Only direct messages from this node; none means any sender"
    )
    from_name: str | None = None
    since: datetime


class EndpointStatus(BaseModel):
    url: str
    registered_at: datetime
    updated_at: datetime
    last_attempt_at: datetime | None = None
    last_success_at: datetime | None = None
    last_status: int | None = Field(default=None, description="HTTP status of the last attempt")
    last_error: str | None = None
    consecutive_failures: int = Field(
        description="Notifications given up on since the last success; subscriptions stay active"
    )
    healthy: bool = Field(description="False when the most recent notification failed")
    authorization: bool = Field(
        default=False,
        description="Whether an Authorization header is sent; its value is never shown",
    )


class WebhookSetResult(BaseModel):
    url: str
    replaced: bool = Field(description="Whether an earlier endpoint of this token was replaced")
    ping_status: int = Field(description="HTTP status the endpoint answered the test event with")
    subscriptions: int = Field(description="Subscriptions now delivered to this endpoint")


class WebhookRemoveResult(BaseModel):
    removed: bool
    subscriptions_removed: int = 0


class WebhookSubscribeResult(BaseModel):
    subscription: SubscriptionItem
    created: bool = Field(description="False when the same subscription already existed")


class WebhookUnsubscribeResult(BaseModel):
    removed: SubscriptionItem


class WebhookStatusResult(BaseModel):
    endpoint: EndpointStatus | None = Field(
        default=None, description="None until webhook_set registers one"
    )
    subscriptions: list[SubscriptionItem]
    webhook_chats: list[str] = Field(
        default_factory=list, description="Open chats whose messages are pushed to the endpoint"
    )
    failure_retention_days: int
    note: str | None = None


class FailureItem(BaseModel):
    time: datetime
    event: str
    delivery_id: str
    gateway: str | None = None
    message_id: int | None = Field(
        default=None, description="Message that was not delivered; message_list returns it"
    )
    host: str
    attempts: int
    status: int | None = Field(default=None, description="HTTP status of the last attempt")
    error: str | None = None


class WebhookFailuresResult(BaseModel):
    returned: int
    failures: list[FailureItem]
    retention_days: int = Field(description="How long failures are kept")


@dataclass
class _Delivery:
    principal: str
    event: str
    delivery_id: str
    body: bytes
    gateway_id: str | None = None
    message_id: int | None = None
    chat_ids: list[str] = field(default_factory=list)


class WebhookService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        database: Database,
        audit: AuditLog,
        sender: WebhookSender,
        *,
        principals: frozenset[str] | None = None,
        failure_retention_days: int,
        retry_delays: Sequence[float] = RETRY_DELAYS_SECONDS,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._database = database
        self._audit = audit
        self._sender = sender
        # Tokens in the current configuration; endpoints of removed tokens get nothing.
        self._principals = principals
        self._failure_retention_days = failure_retention_days
        self._retry_delays = tuple(retry_delays)
        self._endpoints: dict[str, WebhookEndpoint] = {}
        self._subscriptions: list[WebhookSubscription] = []
        self._chats: ChatRouter | None = None
        self._limits: dict[str, anyio.Semaphore] = {}
        self._pending: dict[str, int] = {}
        self._send, self._receive = anyio.create_memory_object_stream[MessageRecord](
            DISPATCH_BUFFER
        )

    def attach_chats(self, chats: ChatRouter) -> None:
        self._chats = chats

    def can_push(self, principal: str | None) -> bool:
        """Whether notifications for this token would currently be posted."""
        return principal is not None and principal in self._endpoints and self._is_active(principal)

    async def restore(self) -> None:
        endpoints = await self._database.run(list_webhook_endpoints)
        self._endpoints = {endpoint.principal: endpoint for endpoint in endpoints}
        self._subscriptions = await self._database.run(list_webhook_subscriptions)
        inactive = sorted(
            p for p in self._endpoints if self._principals is not None and p not in self._principals
        )
        if inactive:
            logger.info(
                "webhook endpoints of tokens no longer configured are not used: %s",
                ", ".join(inactive),
            )
        logger.info(
            "%d webhook endpoints, %d subscriptions", len(endpoints), len(self._subscriptions)
        )

    async def forget_gateway(self, gateway_id: str) -> None:
        """Drop a removed gateway's subscriptions (E-13)."""
        removed = await self._database.run(
            lambda conn: delete_gateway_subscriptions(conn, gateway_id)
        )
        self._subscriptions = [s for s in self._subscriptions if s.gateway_id != gateway_id]
        if removed:
            logger.info("removed %d webhook subscriptions of gateway %s", removed, gateway_id)

    async def set_endpoint(
        self, principal: str | None, url: str, secret: str, *, authorization: str | None = None
    ) -> WebhookSetResult:
        owner = _require(principal)
        _check_authorization(authorization)
        delivery_id = _delivery_id()
        body = _encode(
            {
                "event": EVENT_PING,
                "delivery_id": delivery_id,
                "sent_at": _now_iso(),
                "note": "Test notification sent when this endpoint was registered.",
            }
        )
        host: str | None = None
        try:
            target = parse_target(url)
            host = target.host
            outcome = await self._sender.post(
                target, secret, EVENT_PING, delivery_id, body, authorization=authorization
            )
            if not outcome.ok:
                raise _ping_failure(target.host, outcome)
        except ToolFailure as failure:
            await self._record_audit("webhook_set", owner, "rejected", host, str(failure))
            raise

        now = int(time.time())
        replaced = await self._database.run(
            lambda conn: upsert_webhook_endpoint(
                conn, owner, url, secret, at=now, authorization=authorization
            )
        )
        previous = self._endpoints.get(owner)
        self._endpoints[owner] = WebhookEndpoint(
            principal=owner,
            url=url,
            secret=secret,
            authorization=authorization,
            created_at=previous.created_at if previous else now,
            updated_at=now,
        )
        await self._record_audit(
            "webhook_set",
            owner,
            "success",
            host,
            f"{'replaced' if replaced else 'registered'}"
            f"{' with an authorization header' if authorization else ''}; "
            f"test event answered {outcome.status}",
        )
        return WebhookSetResult(
            url=url,
            replaced=replaced,
            ping_status=outcome.status or 0,
            subscriptions=sum(1 for s in self._subscriptions if s.principal == owner),
        )

    async def remove_endpoint(self, principal: str | None) -> WebhookRemoveResult:
        owner = _require(principal)
        endpoint = self._endpoints.get(owner)
        removed = await self._database.run(lambda conn: delete_webhook_endpoint(conn, owner))
        if removed is None:
            return WebhookRemoveResult(removed=False)
        self._endpoints.pop(owner, None)
        self._subscriptions = [s for s in self._subscriptions if s.principal != owner]
        if self._chats is not None:
            self._chats.endpoint_removed(owner)
        host = parse_target(endpoint.url).host if endpoint else None
        await self._record_audit(
            "webhook_remove", owner, "success", host, f"{removed} subscriptions removed"
        )
        return WebhookRemoveResult(removed=True, subscriptions_removed=removed)

    async def subscribe(
        self,
        principal: str | None,
        gateway: str,
        kind: SubscriptionKind,
        *,
        channel_index: int | None = None,
        from_node: str | None = None,
    ) -> WebhookSubscribeResult:
        owner = _require(principal)
        parameters = {"kind": kind, "channel_index": channel_index, "from_node": from_node}
        try:
            if owner not in self._endpoints:
                raise ToolFailure(
                    "webhook_not_registered",
                    "this token has no webhook endpoint",
                    hint="Call webhook_set with the URL and secret first.",
                )
            lookup_status(self._statuses, gateway)
            context = await self._context(gateway)
            from_num = _check_subscription(kind, channel_index, from_node, context)
            count = await self._database.run(lambda conn: count_webhook_subscriptions(conn, owner))
            if count >= MAX_SUBSCRIPTIONS_PER_TOKEN:
                raise ToolFailure(
                    "too_many_subscriptions",
                    f"a token can have at most {MAX_SUBSCRIPTIONS_PER_TOKEN} subscriptions",
                    hint="Remove some with webhook_unsubscribe; webhook_status lists them.",
                )
        except ToolFailure as failure:
            await self._record_audit(
                "webhook_subscribe", owner, "rejected", None, str(failure), gateway, parameters
            )
            raise

        now = int(time.time())
        subscription, created = await self._database.run(
            lambda conn: insert_webhook_subscription(
                conn, owner, gateway, kind, channel_index, from_num, at=now
            )
        )
        if created:
            self._subscriptions.append(subscription)
        item = _subscription_item(subscription, context)
        await self._record_audit(
            "webhook_subscribe",
            owner,
            "success",
            None,
            f"subscription {subscription.id} {'created' if created else 'already existed'}",
            gateway,
            parameters,
        )
        return WebhookSubscribeResult(subscription=item, created=created)

    async def unsubscribe(
        self, principal: str | None, subscription_id: int
    ) -> WebhookUnsubscribeResult:
        owner = _require(principal)
        removed = await self._database.run(
            lambda conn: delete_webhook_subscription(conn, owner, subscription_id)
        )
        if removed is None:
            raise ToolFailure(
                "subscription_not_found",
                f"this token has no subscription {subscription_id}",
                hint="webhook_status lists this token's subscriptions.",
            )
        self._subscriptions = [s for s in self._subscriptions if s.id != subscription_id]
        await self._record_audit(
            "webhook_unsubscribe",
            owner,
            "success",
            None,
            f"subscription {subscription_id} removed",
            removed.gateway_id,
            {"subscription_id": subscription_id},
        )
        contexts = await self._contexts({removed.gateway_id})
        return WebhookUnsubscribeResult(
            removed=_subscription_item(removed, contexts.get(removed.gateway_id))
        )

    async def status(self, principal: str | None) -> WebhookStatusResult:
        owner = _require(principal)
        current = await self._database.run(lambda conn: get_webhook_endpoint(conn, owner))
        subscriptions = [s for s in self._subscriptions if s.principal == owner]
        contexts = await self._contexts({s.gateway_id for s in subscriptions})
        result = WebhookStatusResult(
            endpoint=_endpoint_status(current) if current else None,
            subscriptions=[
                _subscription_item(s, contexts.get(s.gateway_id)) for s in subscriptions
            ],
            webhook_chats=self._chats.webhook_chat_ids(owner) if self._chats else [],
            failure_retention_days=self._failure_retention_days,
        )
        if result.endpoint is None:
            result.note = "No endpoint is registered for this token; call webhook_set to add one."
        elif not result.endpoint.healthy:
            result.note = "The last notification failed; webhook_failures shows what was missed."
        return result

    async def failures(
        self, principal: str | None, *, since_hours: int, limit: int
    ) -> WebhookFailuresResult:
        owner = _require(principal)
        since = int(time.time()) - since_hours * 3600
        rows = await self._database.run(
            lambda conn: list_webhook_failures(conn, owner, since=since, limit=limit)
        )
        return WebhookFailuresResult(
            returned=len(rows),
            failures=[
                FailureItem(
                    time=datetime.fromtimestamp(row.time, UTC),
                    event=row.event,
                    delivery_id=row.delivery_id,
                    gateway=row.gateway_id,
                    message_id=row.message_id,
                    host=row.host,
                    attempts=row.attempts,
                    status=row.status,
                    error=row.error,
                )
                for row in rows
            ],
            retention_days=self._failure_retention_days,
        )

    def on_message(self, record: MessageRecord) -> None:
        """MessageFeed listener; runs on the event loop, so it only queues the message."""
        try:
            self._send.send_nowait(record)
        except anyio.WouldBlock:
            logger.warning("webhook dispatch is behind; dropped message %s", record.id)

    async def run(self) -> None:
        async with self._receive, anyio.create_task_group() as tg:
            async for record in self._receive:
                try:
                    deliveries = await self._deliveries_for(record)
                except Exception:
                    logger.exception("failed to match message %s to webhooks", record.id)
                    continue
                for delivery in deliveries:
                    if self._pending.get(delivery.principal, 0) >= MAX_PENDING_PER_ENDPOINT:
                        await self._give_up(delivery, 0, PostOutcome(error="too many pending"))
                        self._settle_chats(delivery, delivered=False)
                        continue
                    self._pending[delivery.principal] = self._pending.get(delivery.principal, 0) + 1
                    tg.start_soon(self._deliver, delivery)

    async def _deliveries_for(self, record: MessageRecord) -> list[_Delivery]:
        if record.direction != "in" or record.id is None:
            return []
        candidates = [s for s in self._subscriptions if s.gateway_id == record.gateway_id]
        chat_routes: dict[str, list[str]] = {}
        if not candidates and self._chats is None:
            return []
        context = await self._context(record.gateway_id, quiet=True)
        own_num = context.own_num if context else None

        matched: dict[str, list[int]] = {}
        for subscription in candidates:
            if _matches(subscription, record, own_num):
                matched.setdefault(subscription.principal, []).append(subscription.id)
        if self._chats is not None:
            chat_routes = self._chats.webhook_chats(record)

        deliveries: list[_Delivery] = []
        for principal in sorted(set(matched) | set(chat_routes)):
            if not self.can_push(principal):
                if principal in chat_routes and self._chats is not None:
                    self._chats.push_settled(chat_routes[principal], record.id, delivered=False)
                continue
            delivery_id = _delivery_id()
            chat_ids = chat_routes.get(principal, [])
            payload = {
                "event": EVENT_MESSAGE,
                "delivery_id": delivery_id,
                "sent_at": _now_iso(),
                "gateway": record.gateway_id,
                "subscription_ids": matched.get(principal, []),
                "chat_ids": chat_ids,
                "message": _message_payload(record, context),
            }
            deliveries.append(
                _Delivery(
                    principal=principal,
                    event=EVENT_MESSAGE,
                    delivery_id=delivery_id,
                    body=_encode(payload),
                    gateway_id=record.gateway_id,
                    message_id=record.id,
                    chat_ids=chat_ids,
                )
            )
        return deliveries

    async def _deliver(self, delivery: _Delivery) -> None:
        delivered = False
        try:
            delivered = await self._attempt_all(delivery)
        except Exception:
            logger.exception("webhook delivery %s failed unexpectedly", delivery.delivery_id)
        finally:
            self._pending[delivery.principal] -= 1
            self._settle_chats(delivery, delivered=delivered)

    def _settle_chats(self, delivery: _Delivery, *, delivered: bool) -> None:
        if delivery.chat_ids and delivery.message_id is not None and self._chats is not None:
            self._chats.push_settled(delivery.chat_ids, delivery.message_id, delivered=delivered)

    async def _attempt_all(self, delivery: _Delivery) -> bool:
        """Post a notification, retrying as needed; True once the endpoint accepted it."""
        outcome = PostOutcome(error="not attempted")
        attempts = 0
        endpoint: WebhookEndpoint | None = None
        for delay in (0, *self._retry_delays):
            if delay:
                await anyio.sleep(delay)
            endpoint = self._endpoints.get(delivery.principal)
            if endpoint is None:
                # Removed while the notification was pending: nobody wants it any more.
                return False
            limit = self._limits.setdefault(
                delivery.principal, anyio.Semaphore(MAX_CONCURRENT_PER_ENDPOINT)
            )
            async with limit:
                outcome = await self._sender.post(
                    parse_target(endpoint.url),
                    endpoint.secret,
                    delivery.event,
                    delivery.delivery_id,
                    delivery.body,
                    authorization=endpoint.authorization,
                )
            attempts += 1
            if outcome.ok or not outcome.retryable:
                break

        assert endpoint is not None
        url = endpoint.url
        now = int(time.time())
        await self._database.run(
            lambda conn: record_webhook_result(
                conn,
                delivery.principal,
                url,
                at=now,
                ok=outcome.ok,
                status=outcome.status,
                error=None if outcome.ok else outcome.describe(),
            )
        )
        if not outcome.ok:
            await self._give_up(delivery, attempts, outcome)
        return outcome.ok

    async def _give_up(self, delivery: _Delivery, attempts: int, outcome: PostOutcome) -> None:
        endpoint = self._endpoints.get(delivery.principal)
        host = parse_target(endpoint.url).host if endpoint else "-"
        failure = WebhookFailure(
            principal=delivery.principal,
            time=int(time.time()),
            event=delivery.event,
            delivery_id=delivery.delivery_id,
            gateway_id=delivery.gateway_id,
            message_id=delivery.message_id,
            host=host,
            attempts=attempts,
            status=outcome.status,
            error=None if outcome.status is not None else outcome.error,
        )
        logger.warning(
            "webhook notification %s for %s given up after %d attempts: %s",
            delivery.delivery_id,
            delivery.principal,
            attempts,
            outcome.describe(),
        )
        await self._database.run(lambda conn: insert_webhook_failure(conn, failure))

    def _is_active(self, principal: str) -> bool:
        return self._principals is None or principal in self._principals

    async def _context(self, gateway: str, *, quiet: bool = False) -> MessageContext | None:
        """Names and the gateway's node number, or None while it is not connected."""
        try:
            return await call_gateway(self._caller, gateway, read_message_context)
        except ToolFailure as failure:
            if failure.code == "gateway_not_found" and not quiet:
                raise
            return None

    async def _contexts(self, gateways: set[str]) -> dict[str, MessageContext]:
        contexts: dict[str, MessageContext] = {}
        for gateway in sorted(gateways):
            try:
                contexts[gateway] = await call_gateway(self._caller, gateway, read_message_context)
            except ToolFailure:
                continue
        return contexts

    async def _record_audit(
        self,
        action: str,
        principal: str,
        outcome: Literal["success", "rejected"],
        host: str | None,
        detail: str,
        gateway: str | None = None,
        parameters: dict[str, Any] | None = None,
    ) -> None:
        # Only the host goes into the audit log: the path or query string of a
        # webhook URL often carries a token of the receiving service.
        await self._audit.record(
            action=action,
            principal=principal,
            gateway_id=gateway,
            target=host,
            parameters=parameters,
            outcome=outcome,
            detail=detail,
        )


def _require(principal: str | None) -> str:
    if principal is None:
        raise ToolFailure(
            "unauthenticated",
            "webhooks belong to the token that registers them, and this request has none",
            hint="Connect over HTTP with a bearer token.",
        )
    return principal


def _check_subscription(
    kind: SubscriptionKind,
    channel_index: int | None,
    from_node: str | None,
    context: MessageContext | None,
) -> int | None:
    """Validate a subscription request; returns the sender's node number, if limited to one."""
    if kind == "channel":
        if channel_index is None:
            raise ToolFailure("invalid_argument", "a channel subscription needs channel_index")
        if from_node is not None:
            raise ToolFailure(
                "invalid_argument",
                "from_node applies to direct message subscriptions only",
                hint="Use kind 'direct' to receive one node's direct messages.",
            )
        if context is not None and channel_index not in context.channel_names:
            raise ToolFailure(
                "invalid_argument",
                f"channel {channel_index} is not enabled on this gateway",
                hint=f"Enabled channel indexes: {sorted(context.channel_names)}.",
            )
        return None
    if channel_index is not None:
        raise ToolFailure(
            "invalid_argument",
            "a direct message subscription takes no channel_index",
            hint="Direct messages are matched by their destination, whatever the channel.",
        )
    if from_node is None:
        return None
    from_num = resolve_node_num(context.nodes if context else {}, from_node)
    if context is not None and from_num == context.own_num:
        raise ToolFailure("invalid_argument", "from_node is the gateway itself")
    return from_num


def _matches(subscription: WebhookSubscription, record: MessageRecord, own_num: int | None) -> bool:
    if subscription.kind == "channel":
        return record.to_num == BROADCAST_NUM and record.channel_index == subscription.channel_index
    if not is_direct_to(record, own_num):
        return False
    return subscription.from_num is None or subscription.from_num == record.from_num


def _message_payload(record: MessageRecord, context: MessageContext | None) -> dict[str, Any]:
    names = context.names if context else {}
    payload = message_item(record, names).model_dump(mode="json", exclude_none=True)
    if context is not None and record.channel_index in context.channel_names:
        payload["channel_name"] = context.channel_names[record.channel_index]
    return payload


def _subscription_item(
    subscription: WebhookSubscription, context: MessageContext | None
) -> SubscriptionItem:
    names = context.names if context else {}
    channel_name = None
    if context is not None and subscription.channel_index is not None:
        channel_name = context.channel_names.get(subscription.channel_index)
    return SubscriptionItem(
        id=subscription.id,
        gateway=subscription.gateway_id,
        kind=subscription.kind,
        channel_index=subscription.channel_index,
        channel_name=channel_name,
        from_node=f"!{subscription.from_num:08x}" if subscription.from_num is not None else None,
        from_name=names.get(subscription.from_num) if subscription.from_num is not None else None,
        since=datetime.fromtimestamp(subscription.created_at, UTC),
    )


def _endpoint_status(endpoint: WebhookEndpoint) -> EndpointStatus:
    return EndpointStatus(
        url=endpoint.url,
        registered_at=datetime.fromtimestamp(endpoint.created_at, UTC),
        updated_at=datetime.fromtimestamp(endpoint.updated_at, UTC),
        last_attempt_at=_moment(endpoint.last_attempt_at),
        last_success_at=_moment(endpoint.last_success_at),
        last_status=endpoint.last_status,
        last_error=endpoint.last_error,
        consecutive_failures=endpoint.consecutive_failures,
        healthy=endpoint.consecutive_failures == 0,
        authorization=endpoint.authorization is not None,
    )


def _ping_failure(host: str, outcome: PostOutcome) -> ToolFailure:
    if outcome.refused:
        return ToolFailure(
            "webhook_target_refused",
            outcome.error or f"{host} may not be posted to",
            hint="Webhook endpoints must be reachable on the public internet.",
        )
    return ToolFailure(
        "webhook_unreachable",
        f"the test notification to {host} failed: {outcome.describe()}",
        hint=(
            "The endpoint must answer the 'ping' event with a 2xx status; check that the "
            "receiver is running and accepts this request. A receiver that authenticates "
            "with a token (HTTP 401 or 403) needs it in `authorization`. "
            "The endpoint was not changed."
        ),
    )


def _check_authorization(value: str | None) -> None:
    if value is None:
        return
    if not value.strip():
        raise ToolFailure("invalid_argument", "authorization must not be blank")
    if len(value) > MAX_AUTHORIZATION_LENGTH:
        raise ToolFailure(
            "invalid_argument",
            f"authorization is longer than {MAX_AUTHORIZATION_LENGTH} characters",
        )
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in value):
        raise ToolFailure(
            "invalid_argument",
            "authorization must not contain line breaks or other control characters",
        )


def _delivery_id() -> str:
    return secrets.token_hex(8)


def _encode(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()


def _now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _moment(value: int | None) -> datetime | None:
    return datetime.fromtimestamp(value, UTC) if value else None
