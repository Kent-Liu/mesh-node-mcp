from __future__ import annotations

from typing import Annotated, Literal

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.config import DEFAULT_MESSAGE_RETENTION_DAYS
from mesh_node_mcp.mcp.tools.common import (
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.messages import (
    LATE_ACK_SECONDS,
    MAX_TEXT_BYTES,
    MessageListResult,
    MessageService,
    SendResult,
)

MESSAGE_SEND_DESCRIPTION = f"""\
Send a text message through a gateway, either to everyone on a channel or as a
direct message to one node.

Text is limited to {MAX_TEXT_BYTES} bytes of UTF-8 (CJK characters and emoji use
3-4 bytes each). By default the tool waits for an acknowledgement and reports
`delivery`; for broadcasts the best available confirmation is `relayed`.
`no_ack`, or `relayed` for a direct message, is not final: over several hops an
acknowledgement can take longer than the wait, and one arriving within
{LATE_ACK_SECONDS / 60:.0f} minutes of sending still updates the delivery that
message_list shows.

Risk: write. Transmits on the mesh and uses shared airtime; transmissions are
rate limited per gateway and refused on read-only gateways. Every call is
recorded in the audit log.
"""

MESSAGE_LIST_DESCRIPTION = f"""\
List text messages this service has recorded for a gateway, newest first:
messages received since the service started watching the gateway, and messages
sent through it. Messages sent or received while the service was not running
are not available.

Messages older than the retention period the operator set
({DEFAULT_MESSAGE_RETENTION_DAYS} days by default) have been deleted, so a long
`since_minutes` can cover more than the history that exists.

Risk: read-only. Reads this service's message history; nothing is sent on the mesh.
"""


MESSAGE_SEND = ToolSpec(
    name="message_send",
    title="Send text message",
    description=MESSAGE_SEND_DESCRIPTION,
    risk=Risk.WRITE,
)

MESSAGE_LIST = ToolSpec(
    name="message_list",
    title="List messages",
    description=MESSAGE_LIST_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (
    MESSAGE_SEND,
    MESSAGE_LIST,
)


def register(tools: ToolRegistrar, service: MessageService) -> None:
    @tools.tool(MESSAGE_SEND)
    async def message_send(
        gateway: GatewayArg,
        text: Annotated[str, Field(min_length=1, description="Message text")],
        ctx: Context,
        to: Annotated[
            str | None,
            Field(
                description=(
                    "Destination node for a direct message (id such as !a1b2c3d4, hex, "
                    "number or exact name); omit to broadcast on the channel"
                )
            ),
        ] = None,
        channel_index: Annotated[
            int, Field(ge=0, le=7, description="Channel index from channel_list")
        ] = 0,
        wait_for_ack: Annotated[
            bool, Field(description="Wait for an acknowledgement before returning")
        ] = True,
        ack_timeout_seconds: Annotated[
            int, Field(ge=5, le=120, description="How long to wait for an acknowledgement")
        ] = 30,
    ) -> SendResult:
        with reported_failures():
            return await service.send(
                gateway,
                text,
                channel_index=channel_index,
                to=to,
                wait_for_ack=wait_for_ack,
                ack_timeout_seconds=ack_timeout_seconds,
                principal=principal_of(ctx),
            )

    @tools.tool(MESSAGE_LIST)
    async def message_list(
        gateway: GatewayArg,
        channel_index: Annotated[
            int | None, Field(ge=0, le=7, description="Only this channel index")
        ] = None,
        node: Annotated[
            str | None,
            Field(description="Only messages from or to this node (id, hex, number or name)"),
        ] = None,
        direction: Annotated[
            Literal["in", "out"] | None,
            Field(description="'in' for received, 'out' for sent"),
        ] = None,
        since_minutes: Annotated[
            int | None, Field(ge=1, le=525600, description="Only the last N minutes")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=200, description="Maximum messages")] = 50,
    ) -> MessageListResult:
        with reported_failures():
            return await service.list_messages(
                gateway,
                channel_index=channel_index,
                node=node,
                direction=direction,
                since_minutes=since_minutes,
                limit=limit,
            )
