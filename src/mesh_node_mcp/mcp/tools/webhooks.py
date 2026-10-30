from __future__ import annotations

from typing import Annotated, Literal

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.config import DEFAULT_WEBHOOK_FAILURE_RETENTION_DAYS
from mesh_node_mcp.mcp.tools.common import (
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.webhook_transport import (
    DELIVERY_HEADER,
    EVENT_HEADER,
    SIGNATURE_HEADER,
)
from mesh_node_mcp.services.webhooks import (
    MAX_AUTHORIZATION_LENGTH,
    WebhookFailuresResult,
    WebhookRemoveResult,
    WebhookService,
    WebhookSetResult,
    WebhookStatusResult,
    WebhookSubscribeResult,
    WebhookUnsubscribeResult,
)

WEBHOOK_SET_DESCRIPTION = f"""\
Register the webhook endpoint of the token making this call, or replace it.
Messages matching this token's subscriptions (webhook_subscribe) are then
POSTed to it as JSON, with the message itself included, so there is no need to
poll message_list. A token has one endpoint; its subscriptions are kept when
the endpoint is replaced.

The URL must be https and reach a public address. Before saving, a 'ping'
event is sent; unless the endpoint answers it with a 2xx status nothing is
changed. Every request carries `{EVENT_HEADER}`, `{DELIVERY_HEADER}` (the same
on retries) and `{SIGNATURE_HEADER}: t=<unix seconds>,v1=<hex>`, where v1 is the
HMAC-SHA256 of "<t>.<body>" keyed with `secret`; the receiver should check it
and reject old timestamps.

Some receivers, such as automation services, authenticate with a token in the
Authorization header instead and answer 401 or 403 without it. Pass the whole
header value in `authorization` (for example "Bearer <token>"); it is sent with
every request, kept like the secret and never returned. Calling webhook_set
again without it removes it.

Risk: write. Changes where this service sends notifications; recorded in the
audit log (host only).
"""

WEBHOOK_REMOVE_DESCRIPTION = """\
Remove the webhook endpoint of the token making this call, together with all
of its subscriptions. Chats that were pushed to it switch to chat_wait.

Risk: write. Changes where this service sends notifications; recorded in the
audit log.
"""

WEBHOOK_SUBSCRIBE_DESCRIPTION = """\
Have messages a gateway receives posted to this token's webhook endpoint:
either every broadcast on one channel (kind 'channel' with channel_index), or
the direct messages sent to the gateway (kind 'direct'), optionally only those
from one node. Several tokens can subscribe to the same channel; each gets its
own notification.

Only received messages are posted, never what is sent through this service.
A message matching several of this token's subscriptions is posted once,
listing all of them. Requires an endpoint registered with webhook_set.

Risk: write. Changes what this service sends to the endpoint; recorded in the
audit log. Does not transmit on the mesh.
"""

WEBHOOK_UNSUBSCRIBE_DESCRIPTION = """\
Remove one of this token's webhook subscriptions by its id (see webhook_status).

Risk: write. Changes what this service sends to the endpoint; recorded in the
audit log.
"""

WEBHOOK_STATUS_DESCRIPTION = """\
Show this token's webhook setup: the endpoint, every subscription with its
channel or node name, how the most recent notification went, how many
notifications in a row have failed, and which open chats are pushed to the
endpoint. Use this when the user asks what they are subscribed to.

A failing endpoint is not disabled; it stays subscribed and is flagged here.
webhook_failures lists the notifications that were given up on.

Risk: read-only. Reads this service's settings; does not transmit on the mesh.
"""

WEBHOOK_FAILURES_DESCRIPTION = f"""\
List notifications to this token's endpoint that were given up on, newest
first: when, which message, how many attempts, and the last HTTP status or
error. A notification is attempted up to four times over about six minutes,
and only retried after a connection error, a timeout, 429 or 5xx.

Use the message ids with message_list to fetch what was missed. Failures are
kept for {DEFAULT_WEBHOOK_FAILURE_RETENTION_DAYS} days unless the operator set
another period.

Risk: read-only. Reads this service's delivery log; does not transmit on the mesh.
"""

WEBHOOK_SET = ToolSpec(
    name="webhook_set",
    title="Set webhook endpoint",
    description=WEBHOOK_SET_DESCRIPTION,
    risk=Risk.WRITE,
)

WEBHOOK_REMOVE = ToolSpec(
    name="webhook_remove",
    title="Remove webhook endpoint",
    description=WEBHOOK_REMOVE_DESCRIPTION,
    risk=Risk.WRITE,
)

WEBHOOK_SUBSCRIBE = ToolSpec(
    name="webhook_subscribe",
    title="Subscribe to messages",
    description=WEBHOOK_SUBSCRIBE_DESCRIPTION,
    risk=Risk.WRITE,
)

WEBHOOK_UNSUBSCRIBE = ToolSpec(
    name="webhook_unsubscribe",
    title="Unsubscribe from messages",
    description=WEBHOOK_UNSUBSCRIBE_DESCRIPTION,
    risk=Risk.WRITE,
)

WEBHOOK_STATUS = ToolSpec(
    name="webhook_status",
    title="Webhook status",
    description=WEBHOOK_STATUS_DESCRIPTION,
    risk=Risk.READ,
)

WEBHOOK_FAILURES = ToolSpec(
    name="webhook_failures",
    title="Failed webhook notifications",
    description=WEBHOOK_FAILURES_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (
    WEBHOOK_SET,
    WEBHOOK_REMOVE,
    WEBHOOK_SUBSCRIBE,
    WEBHOOK_UNSUBSCRIBE,
    WEBHOOK_STATUS,
    WEBHOOK_FAILURES,
)


def register(tools: ToolRegistrar, service: WebhookService) -> None:
    @tools.tool(WEBHOOK_SET)
    async def webhook_set(
        url: Annotated[str, Field(min_length=9, description="https URL that receives POSTs")],
        secret: Annotated[
            str,
            Field(
                min_length=16,
                max_length=256,
                description="Key for the HMAC signature; never returned by any tool",
            ),
        ],
        ctx: Context,
        authorization: Annotated[
            str | None,
            Field(
                min_length=1,
                max_length=MAX_AUTHORIZATION_LENGTH,
                description=(
                    "Authorization header value the receiver requires, such as 'Bearer <token>'; "
                    "never returned by any tool"
                ),
            ),
        ] = None,
    ) -> WebhookSetResult:
        with reported_failures():
            return await service.set_endpoint(
                principal_of(ctx), url, secret, authorization=authorization
            )

    @tools.tool(WEBHOOK_REMOVE)
    async def webhook_remove(ctx: Context) -> WebhookRemoveResult:
        with reported_failures():
            return await service.remove_endpoint(principal_of(ctx))

    @tools.tool(WEBHOOK_SUBSCRIBE)
    async def webhook_subscribe(
        gateway: GatewayArg,
        kind: Annotated[
            Literal["channel", "direct"],
            Field(
                description="'channel': broadcasts on a channel; 'direct': messages to the gateway"
            ),
        ],
        ctx: Context,
        channel_index: Annotated[
            int | None,
            Field(ge=0, le=7, description="Channel index from channel_list; for kind 'channel'"),
        ] = None,
        from_node: Annotated[
            str | None,
            Field(
                description=(
                    "For kind 'direct': only messages from this node (id such as !a1b2c3d4, "
                    "hex, number or exact name); omit for any sender"
                )
            ),
        ] = None,
    ) -> WebhookSubscribeResult:
        with reported_failures():
            return await service.subscribe(
                principal_of(ctx),
                gateway,
                kind,
                channel_index=channel_index,
                from_node=from_node,
            )

    @tools.tool(WEBHOOK_UNSUBSCRIBE)
    async def webhook_unsubscribe(
        subscription_id: Annotated[int, Field(ge=1, description="Id from webhook_status")],
        ctx: Context,
    ) -> WebhookUnsubscribeResult:
        with reported_failures():
            return await service.unsubscribe(principal_of(ctx), subscription_id)

    @tools.tool(WEBHOOK_STATUS)
    async def webhook_status(ctx: Context) -> WebhookStatusResult:
        with reported_failures():
            return await service.status(principal_of(ctx))

    @tools.tool(WEBHOOK_FAILURES)
    async def webhook_failures(
        ctx: Context,
        since_hours: Annotated[int, Field(ge=1, le=8760, description="How far back to look")] = 24
        * DEFAULT_WEBHOOK_FAILURE_RETENTION_DAYS,
        limit: Annotated[int, Field(ge=1, le=200, description="Maximum failures")] = 50,
    ) -> WebhookFailuresResult:
        with reported_failures():
            return await service.failures(principal_of(ctx), since_hours=since_hours, limit=limit)
