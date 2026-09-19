"""Sending admin messages to a gateway's own node.

Admin messages go from the service to the directly connected node over the
serial or TCP link; they are not transmitted over LoRa. The SDK's Node helpers
are not used for writes because they print to stdout, exit the process on
invalid input and do not return the packet id needed to match the reply.

The firmware answers an admin message that asks for a response with a routing
packet: error NONE when it accepted the command, or a reason such as
NOT_AUTHORIZED or BAD_REQUEST. On a TCP link to a node in Wi-Fi power saving,
a command sent right after the node wakes up is occasionally lost, so a command
without a reply is sent once more; every command used here sets a state and is
safe to repeat. A command still without a reply is reported as not
acknowledged rather than failed, because a node that restarts to apply a
change can drop the link before answering.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from google.protobuf import json_format
from meshtastic.protobuf import admin_pb2, portnums_pb2

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.services.access import GatewayCaller, call_gateway
from mesh_node_mcp.services.responses import TOPIC_ROUTING, ResponseTracker

TOPIC_ADMIN = "meshtastic.receive.admin"

logger = logging.getLogger(__name__)

SEND_TIMEOUT_SECONDS = 15.0
ACK_TIMEOUT_SECONDS = 8.0
SEND_ATTEMPTS = 2

RESTART_WARNING = (
    "The node may restart to apply this change. The service reconnects automatically; "
    "the gateway can show as disconnected for up to a minute."
)


@dataclass(frozen=True, slots=True)
class AdminReport:
    sent: int
    acknowledged: int

    def as_detail(self) -> dict[str, Any]:
        return {
            "admin_messages_sent": self.sent,
            "admin_messages_acknowledged": self.acknowledged,
        }


class AdminSender:
    def __init__(self, caller: GatewayCaller, responses: ResponseTracker) -> None:
        self._caller = caller
        self._responses = responses

    async def send(
        self,
        gateway: str,
        messages: Sequence[admin_pb2.AdminMessage],
        *,
        after: Callable[[MeshInterfaceLike], None] | None = None,
    ) -> AdminReport:
        """Send messages in order, stopping at the first one the node rejects.

        Several messages are wrapped in an edit transaction so the node saves
        and restarts once, after the last one. `after` runs on the worker thread
        once every message was sent, to bring the SDK's in-memory copy of the
        node state in line with the change.
        """
        batch = list(messages)
        if len(batch) > 1:
            batch = [
                admin_pb2.AdminMessage(begin_edit_settings=True),
                *batch,
                admin_pb2.AdminMessage(commit_edit_settings=True),
            ]
        acknowledged = 0
        for position, message in enumerate(batch):
            for attempt in range(1, SEND_ATTEMPTS + 1):
                packet_id, own_num = await call_gateway(
                    self._caller,
                    gateway,
                    lambda i, m=message: send_admin(i, m),
                    timeout_seconds=SEND_TIMEOUT_SECONDS,
                )
                outcome = await self._responses.wait_for_response(
                    gateway,
                    packet_id,
                    topic=TOPIC_ROUTING,
                    source_num=own_num,
                    timeout_seconds=ACK_TIMEOUT_SECONDS,
                )
                if outcome.error_reason is not None:
                    raise _rejected(outcome.error_reason, earlier_accepted=position > 0)
                if outcome.received:
                    acknowledged += 1
                    break
                logger.warning(
                    "gateway %s: admin packet %#x not acknowledged (attempt %d of %d)",
                    gateway,
                    packet_id,
                    attempt,
                    SEND_ATTEMPTS,
                )

        if after is not None:
            try:
                await call_gateway(self._caller, gateway, after)
            except ToolFailure:
                # The node restarted before the copy was updated; reconnecting
                # reads the new state from the node anyway.
                logger.info("gateway %s: state refresh skipped, link is down", gateway)
        return AdminReport(sent=len(batch), acknowledged=acknowledged)

    async def query(
        self,
        gateway: str,
        request: admin_pb2.AdminMessage,
        *,
        answer: str,
        attempts: int = SEND_ATTEMPTS,
        timeout_seconds: float | None = None,
    ) -> admin_pb2.AdminMessage:
        """Ask the gateway's own node for state and return its answer.

        The node answers a get request with an admin message whose oneof field
        `answer` is set, for example get_config_response. Reads are safe to
        repeat, so an unanswered request is sent again up to `attempts` times.
        Requests served by optional firmware modules get no answer at all when
        the module is not built in, so callers pass a single short attempt.
        """
        wait = ACK_TIMEOUT_SECONDS if timeout_seconds is None else timeout_seconds
        for attempt in range(1, attempts + 1):
            packet_id, own_num = await call_gateway(
                self._caller,
                gateway,
                lambda i: send_admin(i, request),
                timeout_seconds=SEND_TIMEOUT_SECONDS,
            )
            outcome = await self._responses.wait_for_response(
                gateway,
                packet_id,
                topic=TOPIC_ADMIN,
                source_num=own_num,
                timeout_seconds=wait,
            )
            if outcome.error_reason is not None:
                raise _rejected(outcome.error_reason, earlier_accepted=False)
            if outcome.reply is not None:
                response = parse_admin(outcome.reply.decoded.get("admin") or {})
                if response.WhichOneof("payload_variant") == answer:
                    return response
            logger.warning(
                "gateway %s: admin request %#x not answered (attempt %d of %d)",
                gateway,
                packet_id,
                attempt,
                attempts,
            )
        raise ToolFailure(
            "gateway_timeout",
            f"the node of gateway '{gateway}' did not answer the {answer} request",
            hint="Retry in a few seconds; the node may be restarting.",
        )


def parse_admin(data: dict[str, Any]) -> admin_pb2.AdminMessage:
    """Rebuild an admin message from the dict form the SDK publishes."""
    message = admin_pb2.AdminMessage()
    json_format.ParseDict(data, message, ignore_unknown_fields=True)
    return message


def _rejected(reason: str, *, earlier_accepted: bool) -> ToolFailure:
    applied = " Earlier commands of this request were already accepted." if earlier_accepted else ""
    return ToolFailure(
        "node_rejected",
        f"the node rejected the command: {reason}.{applied}",
        hint=_REJECTION_HINTS.get(reason, "Check the values and the node firmware version."),
    )


_REJECTION_HINTS = {
    "NOT_AUTHORIZED": (
        "The node refused the admin command; it may be in managed mode, which blocks "
        "changes from directly connected clients."
    ),
    "BAD_REQUEST": "The node considered the values invalid for this hardware or firmware.",
}


def send_admin(interface: MeshInterfaceLike, message: admin_pb2.AdminMessage) -> tuple[int, int]:
    """Send one admin message to the gateway's own node; return (packet id, node number)."""
    own_num = int(interface.myInfo.my_node_num)
    entry = (getattr(interface, "nodesByNum", None) or {}).get(own_num) or {}
    passkey = entry.get("adminSessionPassKey")
    if passkey:
        message.session_passkey = passkey
    packet = interface.sendData(
        message,
        destinationId=own_num,
        portNum=portnums_pb2.PortNum.ADMIN_APP,
        wantAck=True,
        wantResponse=True,
        channelIndex=admin_channel_index(interface),
    )
    return int(packet.id), own_num


def admin_channel_index(interface: MeshInterfaceLike) -> int:
    # Firmware before PKI administration used a secondary channel named "admin";
    # nodes that still have one expect admin messages there.
    for channel in interface.localNode.channels or []:
        if channel.settings.name.lower() == "admin":
            return int(channel.index)
    return 0
