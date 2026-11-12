"""Sending admin messages to remote nodes through a gateway.

The gateway node encrypts the packet with the destination's public key from
its NodeDB (PKI), and the remote node accepts it only when the gateway's public
key is one of its admin keys. Rules from AdminModule and Router in firmware
2.7.15:

- Get requests are authorized like any other command, so a device metadata
  request tells whether the node trusts this gateway.
- Every other command must carry the session passkey from a recent answer of
  that node, or it is refused with ADMIN_BAD_SESSION_KEY. The node keeps a
  passkey for 300 seconds from when it made it and makes a new one when asked
  more than 150 seconds later, so a passkey in an answer stays valid for at
  least 150 seconds after the request was sent.
- When the gateway has no public key for the destination, or is in licensed
  mode, the gateway itself answers PKI_FAILED. A remote node that cannot decrypt
  the packet refuses it with PKI_UNKNOWN_PUBKEY when it has no public key for
  the gateway and NO_CHANNEL when it holds a different one (ReliableRouter in
  firmware 2.7.15 and 2.7.26).
- A command the node carries out is never acknowledged. AdminModule marks its
  closing NONE reply for PKI because the request was, Router::perhapsEncode
  refuses to PKI-encrypt routing packets and drops it with PKI_FAILED, and
  the transport ACK is skipped because a module reply was already queued
  (firmware 2.7.15 to 2.7.26 and develop at the time of writing). Refusals
  from the key and passkey checks are sent without PKI and do arrive. With no
  ACK, a gateway that hears no neighbour relaying the packet retransmits it
  until it reports MAX_RETRANSMIT, although the node may have carried it out.

Commands are sent once. The firmware retransmits packets sent with want_ack and
reports MAX_RETRANSMIT when nothing acknowledged them; repeating them here
would only use more shared airtime. The SDK's Node helpers are not used, for
the same reasons as in admin.py, and because their passkey cache never expires.
"""

from __future__ import annotations

import base64
import binascii
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

import anyio
from meshtastic.protobuf import admin_pb2, portnums_pb2

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.safety.rate_limit import MeshRateLimiter
from mesh_node_mcp.services.access import GatewayCaller, call_gateway
from mesh_node_mcp.services.admin import TOPIC_ADMIN, parse_admin
from mesh_node_mcp.services.nodes import resolve_node, snapshot_nodes
from mesh_node_mcp.services.responses import TOPIC_ROUTING, RemoteOutcome, ResponseTracker

SEND_TIMEOUT_SECONDS = 15.0
# Gateway reports that do not show whether a command reached the node, see above.
UNACKNOWLEDGED_REASONS = frozenset({"MAX_RETRANSMIT"})
# Below the 150 seconds a passkey is guaranteed to last, leaving time for the
# command that uses it to reach the node.
SESSION_REUSE_SECONDS = 120.0

KEY_UNKNOWN_HINT = (
    "The gateway learns a node's public key from its NodeInfo broadcast; wait until "
    "the node is heard announcing itself again, then retry."
)

type AnswerState = Literal["answered", "rejected", "failed", "no_response"]


@dataclass(frozen=True, slots=True)
class RemoteTarget:
    gateway: str
    gateway_num: int
    # Base64 public key of the gateway node; trust is given to this key.
    gateway_key: str
    num: int
    id: str
    long_name: str | None


@dataclass(frozen=True, slots=True)
class RemoteAnswer:
    packet_id: int
    sent_at: float
    outcome: RemoteOutcome
    # The admin answer to a get request; None for commands and without an answer.
    message: admin_pb2.AdminMessage | None = None

    @property
    def state(self) -> AnswerState:
        """answered: the node answered or accepted; rejected: the node refused;
        failed: the packet was not encrypted or delivered; no_response: nothing yet."""
        if self.outcome.error_reason is not None:
            return "rejected" if self.outcome.error_from_target else "failed"
        return "answered" if self.outcome.received else "no_response"

    @property
    def error_reason(self) -> str | None:
        return self.outcome.error_reason


class RemoteAdminSender:
    def __init__(
        self,
        caller: GatewayCaller,
        responses: ResponseTracker,
        limiter: MeshRateLimiter,
        *,
        reply_timeout_seconds: float,
        command_wait_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._caller = caller
        self._responses = responses
        self._limiter = limiter
        self._timeout = reply_timeout_seconds
        self._command_wait = command_wait_seconds
        self._clock = clock
        # (gateway id, node number) -> (passkey, when the request that got it was sent)
        self._passkeys: dict[tuple[str, int], tuple[bytes, float]] = {}

    @property
    def reply_timeout_seconds(self) -> float:
        return self._timeout

    @property
    def command_wait_seconds(self) -> float:
        return self._command_wait

    async def resolve(self, gateway: str, node: str) -> RemoteTarget:
        return await call_gateway(
            self._caller, gateway, lambda i: plan_remote_target(i, gateway, node)
        )

    def has_session(self, target: RemoteTarget) -> bool:
        entry = self._passkeys.get((target.gateway, target.num))
        return entry is not None and self._clock() - entry[1] < SESSION_REUSE_SECONDS

    def forget_session(self, target: RemoteTarget) -> None:
        self._passkeys.pop((target.gateway, target.num), None)

    async def request(
        self,
        target: RemoteTarget,
        message: admin_pb2.AdminMessage,
        *,
        answer: str | None = None,
        wait_for_airtime: bool = False,
    ) -> RemoteAnswer:
        """Send one admin message to the remote node and wait for its answer.

        `answer` names the admin field a get request is answered with; without
        it the message is a command, which only a refusal answers, and the wait
        is command_wait_seconds. Commands carry the cached passkey; callers
        make sure there is a current one (has_session). With wait_for_airtime
        a full rate limit is waited out instead of failing, for calls that
        send a series of requests and for background work.
        """
        while (retry_after := self._limiter.try_acquire(target.gateway)) is not None:
            if not wait_for_airtime:
                raise ToolFailure(
                    "rate_limited",
                    f"too many transmissions on gateway '{target.gateway}'",
                    hint=f"Retry in {retry_after:.0f} seconds.",
                )
            await anyio.sleep(retry_after)
        if answer is None:
            entry = self._passkeys.get((target.gateway, target.num))
            if entry is not None:
                message.session_passkey = entry[0]
        sent_at = self._clock()
        packet_id = await call_gateway(
            self._caller,
            target.gateway,
            lambda i: send_remote_admin(i, target.num, message),
            timeout_seconds=SEND_TIMEOUT_SECONDS,
        )
        timeout = self._timeout if answer is not None else self._command_wait
        return await self.await_answer(
            target, packet_id, sent_at, answer=answer, timeout_seconds=timeout
        )

    async def await_answer(
        self,
        target: RemoteTarget,
        packet_id: int,
        sent_at: float,
        *,
        answer: str | None,
        timeout_seconds: float,
    ) -> RemoteAnswer:
        """Wait for the answer to a packet already sent; also used for late answers."""
        outcome = await self._responses.wait_for_remote(
            target.gateway,
            packet_id,
            topic=TOPIC_ADMIN if answer is not None else TOPIC_ROUTING,
            target_num=target.num,
            timeout_seconds=timeout_seconds,
        )
        parsed = None
        if outcome.reply is not None and answer is not None:
            parsed = parse_admin(outcome.reply.decoded.get("admin") or {})
            if len(parsed.session_passkey) > 0:
                self._passkeys[(target.gateway, target.num)] = (
                    bytes(parsed.session_passkey),
                    sent_at,
                )
            if parsed.WhichOneof("payload_variant") != answer:
                parsed = None
        return RemoteAnswer(packet_id, sent_at, outcome, parsed)


def plan_remote_target(interface: MeshInterfaceLike, gateway: str, ref: str) -> RemoteTarget:
    """Resolve a remote node and check that the gateway can reach it with PKI."""
    nodes, own_num = snapshot_nodes(interface)
    raw = resolve_node(nodes, ref)
    num = int(raw["num"])
    if num == own_num:
        raise ToolFailure(
            "invalid_argument",
            "the target is the gateway itself",
            hint="Use the gateway tools such as config_get for the gateway's own node.",
        )
    own_user = next((n.get("user") or {} for n in nodes.values() if n.get("num") == own_num), {})
    own_key = bytes(interface.localNode.localConfig.security.public_key)
    if own_user.get("isLicensed") or len(own_key) != 32:
        raise ToolFailure(
            "remote_admin_unavailable",
            f"gateway '{gateway}' cannot send PKI encrypted admin messages",
            hint=(
                "The gateway needs a key pair and must not be in licensed (ham) mode, which "
                "turns encryption off; see remote_admin_key_info."
            ),
        )
    user = raw.get("user") or {}
    node_id = user.get("id") or f"!{num:08x}"
    if len(_decoded_key(user.get("publicKey"))) != 32:
        raise ToolFailure(
            "remote_key_unknown",
            f"gateway '{gateway}' has no public key for {node_id}",
            hint=KEY_UNKNOWN_HINT,
        )
    return RemoteTarget(
        gateway=gateway,
        gateway_num=own_num,
        gateway_key=base64.b64encode(own_key).decode(),
        num=num,
        id=node_id,
        long_name=user.get("longName") or None,
    )


def send_remote_admin(
    interface: MeshInterfaceLike, destination: int, message: admin_pb2.AdminMessage
) -> int:
    # PKI packets carry no channel hash: the firmware sends them on channel 0.
    packet = interface.sendData(
        message,
        destinationId=destination,
        portNum=portnums_pb2.PortNum.ADMIN_APP,
        wantAck=True,
        wantResponse=True,
        channelIndex=0,
        pkiEncrypted=True,
    )
    return int(packet.id)


def _decoded_key(value: object) -> bytes:
    if not isinstance(value, str) or not value:
        return b""
    try:
        return base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError):
        return b""
