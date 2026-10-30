from __future__ import annotations

from typing import Annotated, Literal

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.mcp.tools.common import (
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.chat import (
    ACK_TIMEOUT_SECONDS,
    DEFAULT_WAIT_SECONDS,
    IDLE_SECONDS,
    MAX_PARTS,
    MAX_WAIT_SECONDS,
    PART_GAP_SECONDS,
    PART_INTERVAL_SECONDS,
    ChatListResult,
    ChatSendResult,
    ChatService,
    ChatStartResult,
    ChatStopResult,
    ChatUpdate,
)
from mesh_node_mcp.services.messages import MAX_TEXT_BYTES

ChatIdArg = Annotated[str, Field(min_length=1, description="Chat id returned by chat_start")]

CHAT_START_DESCRIPTION = f"""\
Start chat mode: from now on relay what the user writes to a channel, or to
one node as direct messages, and show the user what comes back. Use it when
the user wants to talk with the mesh through you rather than send one message.

Returns a chat_id, the latest messages of the conversation for context, and
`next_step` with how to carry on. With a webhook endpoint registered for this
token (webhook_set), replies are posted to it and there is no need to poll
(delivery 'auto' picks this); otherwise replies are fetched with chat_wait.

A chat ends with chat_stop, or by itself after {IDLE_SECONDS // 60} minutes
without any message sent or received; it also ends when the service restarts.

Risk: read-only. Starting a chat transmits nothing; chat_send does.
"""

CHAT_SEND_DESCRIPTION = f"""\
Send the user's text in a chat, unchanged. Text over {MAX_TEXT_BYTES} bytes
of UTF-8 is split into several mesh messages (at most {MAX_PARTS}), preferably
at spaces or punctuation, and each part starts with a marker such as "(1/3) "
so the receiver can tell when one is missing; `sent` lists each part as sent.
Each part waits until the
previous one was heard relayed or acknowledged (at most {PART_GAP_SECONDS:.0f} seconds)
and at least {PART_INTERVAL_SECONDS:.0f} seconds after it, because a part sent right after
another is easily lost on air; a long text therefore takes a while. If sending
stops part way, for example at the rate limit, `unsent_text` holds the rest and
`error` says why.

The call does not wait for acknowledgements: delivery results of sent messages
arrive in `deliveries` of later chat_send or chat_wait calls, which over several
hops can take up to {ACK_TIMEOUT_SECONDS / 60:.0f} minutes. It also returns
any messages received since the last call; show them to the user.

Risk: write. Transmits on the mesh and uses shared airtime; rate limited per
gateway, refused on read-only gateways, and recorded in the audit log.
"""

CHAT_WAIT_DESCRIPTION = f"""\
Wait for replies in a chat. Returns as soon as a message arrives or a sent
message turns out not to be delivered, or with an empty `messages` list when
`timeout_seconds` passes (not an error). Successful delivery results of sent
messages do not end the wait; they come with the next return. Show the messages
to the user, then call again to keep listening, unless `active` is false, which
means the chat has ended (`notice` says why).

Each call is a round trip for you, so prefer long timeouts; but while you wait,
what the user types is only relayed after the call returns. A chat pushed to a
webhook endpoint does not need this tool, though it still returns any message
the endpoint failed to receive.

Default timeout {DEFAULT_WAIT_SECONDS} seconds, at most {MAX_WAIT_SECONDS}; the
client's own tool call timeout must be longer than the value used.

Risk: read-only. Reads this service's message history; nothing is sent on the mesh.
"""

CHAT_STOP_DESCRIPTION = """\
End chat mode for a chat. Messages keep being recorded as usual and remain
available through message_list.

Risk: read-only. Changes nothing on the node and transmits nothing.
"""

CHAT_LIST_DESCRIPTION = """\
List this token's chats: open ones, and ones that ended within the last hour
with the reason. Use it to find a chat_id again.

Risk: read-only. Does not transmit on the mesh.
"""

CHAT_START = ToolSpec(
    name="chat_start",
    title="Start chat mode",
    description=CHAT_START_DESCRIPTION,
    risk=Risk.READ,
)

CHAT_SEND = ToolSpec(
    name="chat_send",
    title="Send in chat",
    description=CHAT_SEND_DESCRIPTION,
    risk=Risk.WRITE,
)

CHAT_WAIT = ToolSpec(
    name="chat_wait",
    title="Wait for chat replies",
    description=CHAT_WAIT_DESCRIPTION,
    risk=Risk.READ,
)

CHAT_STOP = ToolSpec(
    name="chat_stop",
    title="Stop chat mode",
    description=CHAT_STOP_DESCRIPTION,
    risk=Risk.READ,
)

CHAT_LIST = ToolSpec(
    name="chat_list",
    title="List chats",
    description=CHAT_LIST_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (CHAT_START, CHAT_SEND, CHAT_WAIT, CHAT_STOP, CHAT_LIST)


def register(tools: ToolRegistrar, service: ChatService) -> None:
    @tools.tool(CHAT_START)
    async def chat_start(
        gateway: GatewayArg,
        ctx: Context,
        to: Annotated[
            str | None,
            Field(
                description=(
                    "Node to chat with by direct message (id such as !a1b2c3d4, hex, number or "
                    "exact name); omit to chat on a channel"
                )
            ),
        ] = None,
        channel_index: Annotated[
            int | None,
            Field(
                ge=0,
                le=7,
                description="Channel from channel_list; for a direct chat, the channel to send on",
            ),
        ] = None,
        delivery: Annotated[
            Literal["auto", "webhook", "poll"],
            Field(
                description=(
                    "How replies reach you: 'webhook' posts them to this token's endpoint, "
                    "'poll' uses chat_wait, 'auto' picks webhook when an endpoint is registered"
                )
            ),
        ] = "auto",
    ) -> ChatStartResult:
        with reported_failures():
            return await service.start(
                principal_of(ctx), gateway, channel_index=channel_index, to=to, delivery=delivery
            )

    @tools.tool(CHAT_SEND)
    async def chat_send(
        chat_id: ChatIdArg,
        text: Annotated[str, Field(min_length=1, description="What the user wrote")],
        ctx: Context,
    ) -> ChatSendResult:
        with reported_failures():
            return await service.send(principal_of(ctx), chat_id, text)

    @tools.tool(CHAT_WAIT)
    async def chat_wait(
        chat_id: ChatIdArg,
        ctx: Context,
        timeout_seconds: Annotated[
            int,
            Field(ge=1, le=MAX_WAIT_SECONDS, description="How long to wait for a reply"),
        ] = DEFAULT_WAIT_SECONDS,
    ) -> ChatUpdate:
        with reported_failures():
            return await service.wait(principal_of(ctx), chat_id, timeout_seconds=timeout_seconds)

    @tools.tool(CHAT_STOP)
    async def chat_stop(chat_id: ChatIdArg, ctx: Context) -> ChatStopResult:
        with reported_failures():
            return await service.stop(principal_of(ctx), chat_id)

    @tools.tool(CHAT_LIST)
    async def chat_list(ctx: Context) -> ChatListResult:
        with reported_failures():
            return await service.list_chats(principal_of(ctx))
