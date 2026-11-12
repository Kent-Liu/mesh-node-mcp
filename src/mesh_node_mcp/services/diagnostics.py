"""Requests that ask a remote node for fresh data: telemetry, traceroute, user
info, position and neighbor info.

All of them transmit on the mesh, so they are subject to the same read-only
policy, rate limit and audit as sending a message. Each attempt is also stored
in the probes table, answered or not, which is what success rates are computed
from. Every request goes through the same send, wait and record steps; a
request only supplies its packet and how its answer is read.
"""

from __future__ import annotations

import base64
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

import anyio
from meshtastic.protobuf import mesh_pb2, paxcount_pb2, portnums_pb2, telemetry_pb2
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.safety.policy import ensure_writable
from mesh_node_mcp.safety.rate_limit import MeshRateLimiter
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.node_settings import read_stored_user
from mesh_node_mcp.services.nodes import (
    parse_node_id,
    resolve_node,
    snake_keys,
    snapshot_nodes,
)
from mesh_node_mcp.services.pacing import FirmwarePacer, PacedKind
from mesh_node_mcp.services.responses import BROADCAST_NUM, ResponseOutcome, ResponseTracker
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import ProbeRecord, insert_probe

TOPIC_TELEMETRY = "meshtastic.receive.telemetry"
TOPIC_TRACEROUTE = "meshtastic.receive.traceroute"
TOPIC_USER = "meshtastic.receive.user"
TOPIC_POSITION = "meshtastic.receive.position"
TOPIC_NEIGHBORINFO = "meshtastic.receive.neighborinfo"
TOPIC_PAXCOUNTER = "meshtastic.receive.paxcounter"
SEND_TIMEOUT_SECONDS = 15.0
# Field experience on SHORT_* and MEDIUM_* presets: a telemetry or traceroute
# answer that has not arrived within about 30 seconds almost never arrives.
DEFAULT_REPLY_TIMEOUT_SECONDS = 35
# Firmware reports SNR in traceroutes as dB * 4; this value marks an unknown hop.
UNKNOWN_SNR = -128

type TelemetryType = Literal[
    "device", "environment", "air_quality", "power", "local_stats", "health", "pax"
]
type RequestOutcome = Literal["received", "failed", "no_response"]
type PublicKeyStatus = Literal["same", "new", "differs"]

_TELEMETRY_FIELDS: dict[str, tuple[str, str]] = {
    # type: (protobuf oneof field, key in the SDK's decoded dict)
    "device": ("device_metrics", "deviceMetrics"),
    "environment": ("environment_metrics", "environmentMetrics"),
    "air_quality": ("air_quality_metrics", "airQualityMetrics"),
    "power": ("power_metrics", "powerMetrics"),
    "local_stats": ("local_stats", "localStats"),
    "health": ("health_metrics", "healthMetrics"),
}

OUTCOME_DESCRIPTION = (
    "received: the node answered; failed: the mesh reported an error (see error_reason, "
    "e.g. NO_RESPONSE when the node does not provide this data); no_response: nothing "
    "arrived before the timeout"
)
WAITED_DESCRIPTION = "Seconds spent waiting for the firmware's spacing before sending"
ELAPSED_DESCRIPTION = (
    "Seconds from sending the request to the answer or the timeout; waited_seconds is not included"
)
PUBLIC_KEY_STATUS_DESCRIPTION = (
    "same: the answer carries the public key the gateway already stores; new: the gateway "
    "had no key for the node and keeps this one; differs: the gateway keeps its stored key "
    "and ignores this answer; null: the answer carries no key"
)
KEY_DIFFERS_HINT = (
    "The gateway's firmware keeps the first public key it learned for a node and drops "
    "NodeInfo carrying another, so encrypted direct messages to this node fail until the "
    "stored key is replaced. Confirm with the node's owner that the key changed, then "
    "replace it with node_add (node_id and public_key; needs confirmation)."
)


class TelemetryRequestResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    telemetry_type: TelemetryType
    outcome: RequestOutcome = Field(description=OUTCOME_DESCRIPTION)
    error_reason: str | None = None
    metrics: dict[str, Any] | None = None
    waited_seconds: float = Field(default=0.0, description=WAITED_DESCRIPTION)
    elapsed_seconds: float = Field(description=ELAPSED_DESCRIPTION)


class RouteHop(BaseModel):
    node_id: str = Field(
        description="Node id, or 'unknown' for a relay that could not be identified"
    )
    name: str | None = None
    snr_db: float | None = Field(
        default=None, description="SNR of the link into this hop; null for the origin or unknown"
    )


class TracerouteResult(BaseModel):
    gateway: str
    destination: str
    destination_name: str | None = None
    outcome: RequestOutcome = Field(description=OUTCOME_DESCRIPTION)
    error_reason: str | None = None
    towards: list[RouteHop] = Field(
        default_factory=list, description="Path from the gateway to the destination"
    )
    back: list[RouteHop] | None = Field(
        default=None, description="Path from the destination back to the gateway, when reported"
    )
    waited_seconds: float = Field(default=0.0, description=WAITED_DESCRIPTION)
    elapsed_seconds: float = Field(description=ELAPSED_DESCRIPTION)


class NodeInfoRequestResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    outcome: RequestOutcome = Field(description=OUTCOME_DESCRIPTION)
    error_reason: str | None = None
    user: dict[str, Any] | None = Field(
        default=None, description="The node's user info: names, hardware model, role, public key"
    )
    public_key_status: PublicKeyStatus | None = Field(
        default=None, description=PUBLIC_KEY_STATUS_DESCRIPTION
    )
    stored_public_key: str | None = Field(
        default=None, description="The key the gateway keeps, when the answer carries another"
    )
    next_step: str | None = None
    elapsed_seconds: float = Field(description=ELAPSED_DESCRIPTION)


class PositionRequestResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    outcome: RequestOutcome = Field(description=OUTCOME_DESCRIPTION)
    error_reason: str | None = None
    position: dict[str, Any] | None = Field(
        default=None, description="latitude and longitude in degrees, altitude in metres, time"
    )
    precision_bits: int | None = Field(
        default=None,
        description=(
            "Precision the node shares on this channel; below 32 the coordinates are "
            "truncated and only locate the node to within an area"
        ),
    )
    waited_seconds: float = Field(default=0.0, description=WAITED_DESCRIPTION)
    elapsed_seconds: float = Field(description=ELAPSED_DESCRIPTION)


class Neighbor(BaseModel):
    node_id: str
    name: str | None = None
    snr_db: float | None = Field(default=None, description="SNR of the last packet heard from it")


class NeighborInfoRequestResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    outcome: RequestOutcome = Field(description=OUTCOME_DESCRIPTION)
    error_reason: str | None = None
    neighbors: list[Neighbor] | None = Field(
        default=None, description="Nodes the node hears directly"
    )
    broadcast_interval_seconds: int | None = Field(
        default=None, description="How often the node broadcasts its neighbor info"
    )
    elapsed_seconds: float = Field(description=ELAPSED_DESCRIPTION)


@dataclass(frozen=True, slots=True)
class _Target:
    own_num: int
    num: int
    channel_index: int
    hop_limit: int
    names: dict[int, str | None]
    user: dict[str, Any] = field(default_factory=dict)
    """The node's user info as stored by the gateway before the request was sent."""

    @property
    def id(self) -> str:
        return node_id(self.num)


@dataclass(frozen=True, slots=True)
class _Sent:
    target: _Target
    packet_id: int
    at: int
    started: float
    """Clock reading right before the send; the wait for an answer is timed from here."""
    waited_seconds: float


@dataclass(frozen=True, slots=True)
class _Request:
    """What sets one kind of request apart; everything else is shared."""

    action: str
    operation: str
    """Value of probes.operation."""
    paced: PacedKind | None
    topic: str
    answer_key: str
    """Key of the answer in the SDK's decoded packet."""
    send: Callable[[MeshInterfaceLike, _Target], int]
    unknown_ok: bool = False
    """Accept a !id missing from the gateway's NodeDB; the request then goes out on channel 0."""


@dataclass(frozen=True, slots=True)
class _Exchange:
    sent: _Sent
    response: ResponseOutcome
    answer_key: str
    elapsed_seconds: float

    @property
    def target(self) -> _Target:
        return self.sent.target

    @property
    def outcome(self) -> RequestOutcome:
        return _outcome(self.response.received, self.response.error_reason)

    @property
    def answer(self) -> dict[str, Any] | None:
        reply = self.response.reply
        return None if reply is None else reply.decoded.get(self.answer_key) or {}

    def common(self, gateway: str) -> dict[str, Any]:
        """Result fields every request reports the same way."""
        return {
            "gateway": gateway,
            "node": self.target.id,
            "node_name": self.target.names.get(self.target.num),
            "outcome": self.outcome,
            "error_reason": self.response.error_reason,
            "elapsed_seconds": self.elapsed_seconds,
        }


@dataclass(frozen=True, slots=True)
class JobContext:
    """Ties a request to a background job, which waits out the rate limit instead of failing."""

    job_id: str
    on_commit: Callable[[], None]
    """Called right before the request is handed to the gateway; it cannot be withdrawn after."""


class DiagnosticsService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        responses: ResponseTracker,
        limiter: MeshRateLimiter,
        audit: AuditLog,
        *,
        database: Database | None = None,
        pacer: FirmwarePacer | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._responses = responses
        self._limiter = limiter
        self._audit = audit
        self._database = database
        self._pacer = pacer or FirmwarePacer()
        self._clock = clock

    async def request_telemetry(
        self,
        gateway: str,
        node: str,
        *,
        telemetry_type: TelemetryType = "device",
        timeout_seconds: float = DEFAULT_REPLY_TIMEOUT_SECONDS,
        principal: str | None = None,
        job: JobContext | None = None,
    ) -> TelemetryRequestResult:
        parameters = _parameters(job, node=node, telemetry_type=telemetry_type)
        if telemetry_type == "pax":
            # Pax counts have their own port and message; the client API does not throttle it.
            request = _Request(
                action="telemetry_request",
                operation="telemetry",
                paced=None,
                topic=TOPIC_PAXCOUNTER,
                answer_key="paxcounter",
                send=send_paxcounter_request,
            )
        else:
            request = _Request(
                action="telemetry_request",
                operation="telemetry",
                paced="telemetry",
                topic=TOPIC_TELEMETRY,
                answer_key="telemetry",
                send=lambda i, t: send_telemetry_request(i, t, telemetry_type),
            )
        exchange = await self._exchange(
            request, gateway, node, parameters, principal, job, timeout_seconds
        )
        answer = exchange.answer
        metrics = None
        if answer is not None and telemetry_type == "pax":
            metrics = snake_keys(answer)
        elif answer is not None:
            metrics = snake_keys(answer.get(_TELEMETRY_FIELDS[telemetry_type][1]))
        result = TelemetryRequestResult(
            **exchange.common(gateway),
            telemetry_type=telemetry_type,
            metrics=metrics,
            waited_seconds=exchange.sent.waited_seconds,
        )
        await self._record(
            request,
            gateway,
            parameters,
            principal,
            job,
            exchange,
            result=None if metrics is None else {"metrics": metrics},
            telemetry_type=telemetry_type,
        )
        return result

    async def traceroute(
        self,
        gateway: str,
        node: str,
        *,
        timeout_seconds: float = DEFAULT_REPLY_TIMEOUT_SECONDS,
        principal: str | None = None,
        job: JobContext | None = None,
    ) -> TracerouteResult:
        parameters = _parameters(job, node=node)
        request = _Request(
            action="traceroute",
            operation="traceroute",
            paced="traceroute",
            topic=TOPIC_TRACEROUTE,
            answer_key="traceroute",
            send=send_traceroute,
        )
        exchange = await self._exchange(
            request, gateway, node, parameters, principal, job, timeout_seconds
        )
        target = exchange.target
        route = exchange.answer
        towards: list[RouteHop] = []
        back: list[RouteHop] | None = None
        if route is not None:
            towards = build_path(
                target.own_num,
                route.get("route"),
                target.num,
                route.get("snrTowards"),
                target.names,
            )
            if "snrBack" in route or "routeBack" in route:
                back = build_path(
                    target.num,
                    route.get("routeBack"),
                    target.own_num,
                    route.get("snrBack"),
                    target.names,
                )
        result = TracerouteResult(
            gateway=gateway,
            destination=target.id,
            destination_name=target.names.get(target.num),
            outcome=exchange.outcome,
            error_reason=exchange.response.error_reason,
            towards=towards,
            back=back,
            waited_seconds=exchange.sent.waited_seconds,
            elapsed_seconds=exchange.elapsed_seconds,
        )
        received = route is not None
        snrs = [hop.snr_db for hop in towards[1:] + (back or [])[1:] if hop.snr_db is not None]
        await self._record(
            request,
            gateway,
            parameters,
            principal,
            job,
            exchange,
            result=(
                {
                    "towards": [hop.model_dump() for hop in towards],
                    "back": None if back is None else [hop.model_dump() for hop in back],
                }
                if received
                else None
            ),
            hops_towards=len(towards) - 1 if received else None,
            hops_back=len(back) - 1 if back else None,
            weakest_snr=min(snrs, default=None),
        )
        return result

    async def request_nodeinfo(
        self,
        gateway: str,
        node: str,
        *,
        timeout_seconds: float = DEFAULT_REPLY_TIMEOUT_SECONDS,
        principal: str | None = None,
    ) -> NodeInfoRequestResult:
        parameters = {"node": node}
        request = _Request(
            action="nodeinfo_request",
            operation="nodeinfo",
            paced=None,
            topic=TOPIC_USER,
            answer_key="user",
            send=send_nodeinfo_request,
            unknown_ok=True,
        )
        exchange = await self._exchange(
            request, gateway, node, parameters, principal, None, timeout_seconds
        )
        target = exchange.target
        answer = exchange.answer
        user = None
        status: PublicKeyStatus | None = None
        stored_key = target.user.get("publicKey") or None
        if answer is not None:
            user = snake_keys({k: v for k, v in answer.items() if k != "macaddr"})
            status = _key_status(stored_key, answer.get("publicKey") or None)
            if stored_key and status != "same":
                # The firmware dropped this NodeInfo (NodeDB::updateUser), but the
                # SDK has already copied it; put back what the node really keeps.
                await call_gateway(
                    self._caller, gateway, lambda i: restore_user(i, target.num, target.user)
                )
        result = NodeInfoRequestResult(
            **exchange.common(gateway),
            user=user,
            public_key_status=status,
            stored_public_key=stored_key if status == "differs" else None,
            next_step=KEY_DIFFERS_HINT if status == "differs" else None,
        )
        recorded = None if user is None else {"user": user, "public_key_status": status}
        await self._record(request, gateway, parameters, principal, None, exchange, result=recorded)
        return result

    async def request_position(
        self,
        gateway: str,
        node: str,
        *,
        timeout_seconds: float = DEFAULT_REPLY_TIMEOUT_SECONDS,
        principal: str | None = None,
    ) -> PositionRequestResult:
        parameters = {"node": node}
        request = _Request(
            action="position_request",
            operation="position",
            paced="position",
            topic=TOPIC_POSITION,
            answer_key="position",
            send=send_position_request,
        )
        exchange = await self._exchange(
            request, gateway, node, parameters, principal, None, timeout_seconds
        )
        answer = exchange.answer
        position = None if answer is None else read_position(answer)
        result = PositionRequestResult(
            **exchange.common(gateway),
            position=position,
            precision_bits=None if position is None else position.get("precision_bits"),
            waited_seconds=exchange.sent.waited_seconds,
        )
        recorded = None if position is None else {"position": position}
        await self._record(request, gateway, parameters, principal, None, exchange, result=recorded)
        return result

    async def request_neighborinfo(
        self,
        gateway: str,
        node: str,
        *,
        timeout_seconds: float = DEFAULT_REPLY_TIMEOUT_SECONDS,
        principal: str | None = None,
    ) -> NeighborInfoRequestResult:
        parameters = {"node": node}
        request = _Request(
            action="neighborinfo_request",
            operation="neighborinfo",
            paced=None,
            topic=TOPIC_NEIGHBORINFO,
            answer_key="neighborinfo",
            send=send_neighborinfo_request,
        )
        exchange = await self._exchange(
            request, gateway, node, parameters, principal, None, timeout_seconds
        )
        answer = exchange.answer
        neighbors = None
        interval = None
        if answer is not None:
            names = exchange.target.names
            neighbors = [
                Neighbor(
                    node_id=node_id(int(entry.get("nodeId", 0))),
                    name=names.get(int(entry.get("nodeId", 0))),
                    snr_db=entry.get("snr"),
                )
                for entry in answer.get("neighbors") or []
            ]
            interval = answer.get("nodeBroadcastIntervalSecs")
        result = NeighborInfoRequestResult(
            **exchange.common(gateway),
            neighbors=neighbors,
            broadcast_interval_seconds=interval,
        )
        recorded = (
            None
            if neighbors is None
            else {
                "neighbors": [n.model_dump() for n in neighbors],
                "broadcast_interval_seconds": interval,
            }
        )
        await self._record(request, gateway, parameters, principal, None, exchange, result=recorded)
        return result

    async def _exchange(
        self,
        request: _Request,
        gateway: str,
        node: str,
        parameters: dict[str, Any],
        principal: str | None,
        job: JobContext | None,
        timeout_seconds: float,
    ) -> _Exchange:
        sent = await self._transmit(request, gateway, node, parameters, principal, job)
        response = await self._responses.wait_for_response(
            gateway,
            sent.packet_id,
            topic=request.topic,
            source_num=sent.target.num,
            timeout_seconds=timeout_seconds,
        )
        return _Exchange(sent, response, request.answer_key, round(self._clock() - sent.started, 1))

    async def _transmit(
        self,
        request: _Request,
        gateway: str,
        node: str,
        parameters: dict[str, Any],
        principal: str | None,
        job: JobContext | None,
    ) -> _Sent:
        try:
            ensure_writable(lookup_status(self._statuses, gateway))
            target = await call_gateway(
                self._caller, gateway, lambda i: plan_target(i, node, unknown_ok=request.unknown_ok)
            )
            async with self._pacer.turn(gateway, request.paced) as turn:
                await self._acquire_airtime(gateway, wait=job is not None)
                if job is not None:
                    job.on_commit()
                sent_at = int(time.time())
                started = self._clock()
                packet_id = await call_gateway(
                    self._caller,
                    gateway,
                    lambda i: request.send(i, target),
                    timeout_seconds=SEND_TIMEOUT_SECONDS,
                )
                turn.sent = True
        except ToolFailure as failure:
            await self._audit.record(
                action=request.action,
                principal=principal,
                gateway_id=gateway,
                target=node,
                parameters=parameters,
                outcome="failure" if failure.code == "gateway_timeout" else "rejected",
                detail=str(failure),
            )
            raise
        return _Sent(target, packet_id, sent_at, started, turn.waited_seconds)

    async def _acquire_airtime(self, gateway: str, *, wait: bool) -> None:
        while (retry_after := self._limiter.try_acquire(gateway)) is not None:
            if not wait:
                raise ToolFailure(
                    "rate_limited",
                    f"too many transmissions on gateway '{gateway}'",
                    hint=f"Retry in {retry_after:.0f} seconds.",
                )
            await anyio.sleep(retry_after)

    async def _record(
        self,
        request: _Request,
        gateway: str,
        parameters: dict[str, Any],
        principal: str | None,
        job: JobContext | None,
        exchange: _Exchange,
        *,
        result: dict[str, Any] | None,
        **probe_fields: Any,
    ) -> None:
        outcome = exchange.outcome
        error_reason = exchange.response.error_reason
        target = exchange.target
        await self._audit.record(
            action=request.action,
            principal=principal,
            gateway_id=gateway,
            target=target.id,
            parameters=parameters,
            outcome="failure" if outcome == "failed" else "success",
            detail=outcome + (f" ({error_reason})" if error_reason else ""),
        )
        if self._database is None:
            return
        probe = ProbeRecord(
            gateway_id=gateway,
            node_num=target.num,
            node_id=target.id,
            operation=request.operation,
            job_id=None if job is None else job.job_id,
            principal=principal,
            sent_at=exchange.sent.at,
            finished_at=int(time.time()),
            outcome=outcome,
            error_reason=error_reason,
            waited_seconds=exchange.sent.waited_seconds,
            elapsed_seconds=exchange.elapsed_seconds,
            result=result,
            **probe_fields,
        )
        await self._database.run(lambda conn: insert_probe(conn, probe))


def _parameters(job: JobContext | None, **values: Any) -> dict[str, Any]:
    return values if job is None else {**values, "job_id": job.job_id}


def plan_target(interface: MeshInterfaceLike, ref: str, *, unknown_ok: bool = False) -> _Target:
    nodes, own_num = snapshot_nodes(interface)
    raw: dict[str, Any]
    try:
        raw = resolve_node(nodes, ref)
    except ToolFailure:
        num = parse_node_id(ref) if unknown_ok else None
        if num is None:
            raise
        raw = {"num": num}
    num = int(raw["num"])
    if num == own_num:
        raise ToolFailure(
            "invalid_argument",
            "the target is the gateway itself",
            hint="Use node_get_info or telemetry_get for the gateway's own data.",
        )
    names = {int(n["num"]): (n.get("user") or {}).get("longName") for n in nodes.values()}
    return _Target(
        own_num=own_num,
        num=num,
        # Direct requests must use the channel the node was heard on.
        channel_index=int(raw.get("channel", 0)),
        hop_limit=int(interface.localNode.localConfig.lora.hop_limit) or 3,
        names=names,
        user=dict(raw.get("user") or {}),
    )


def _send_request(
    interface: MeshInterfaceLike, target: _Target, payload: Any, port: int, **options: Any
) -> int:
    packet = interface.sendData(
        payload,
        destinationId=target.num,
        portNum=port,
        wantResponse=True,
        channelIndex=target.channel_index,
        **options,
    )
    return int(packet.id)


def send_telemetry_request(
    interface: MeshInterfaceLike, target: _Target, telemetry_type: TelemetryType
) -> int:
    field_name, _ = _TELEMETRY_FIELDS[telemetry_type]
    request = telemetry_pb2.Telemetry()
    getattr(request, field_name).SetInParent()
    return _send_request(interface, target, request, portnums_pb2.PortNum.TELEMETRY_APP)


def send_paxcounter_request(interface: MeshInterfaceLike, target: _Target) -> int:
    return _send_request(
        interface, target, paxcount_pb2.Paxcount(), portnums_pb2.PortNum.PAXCOUNTER_APP
    )


def send_traceroute(interface: MeshInterfaceLike, target: _Target) -> int:
    return _send_request(
        interface,
        target,
        mesh_pb2.RouteDiscovery(),
        portnums_pb2.PortNum.TRACEROUTE_APP,
        hopLimit=target.hop_limit,
    )


def send_nodeinfo_request(interface: MeshInterfaceLike, target: _Target) -> int:
    # The receiver stores this user as the gateway's, and the firmware passes it
    # on unchanged, so it must be the gateway's own entry and nothing else.
    user = read_stored_user(interface, target.own_num)
    user.id = node_id(target.own_num)
    return _send_request(interface, target, user, portnums_pb2.PortNum.NODEINFO_APP)


def send_position_request(interface: MeshInterfaceLike, target: _Target) -> int:
    # Only the time: the firmware treats a client's position as real coordinates,
    # so anything else would publish a position for the gateway.
    request = mesh_pb2.Position(time=int(time.time()))
    return _send_request(
        interface,
        target,
        request,
        portnums_pb2.PortNum.POSITION_APP,
        priority=mesh_pb2.MeshPacket.Priority.BACKGROUND,
    )


def send_neighborinfo_request(interface: MeshInterfaceLike, target: _Target) -> int:
    return _send_request(
        interface, target, mesh_pb2.NeighborInfo(), portnums_pb2.PortNum.NEIGHBORINFO_APP
    )


def read_position(answer: dict[str, Any]) -> dict[str, Any]:
    position = (
        snake_keys({k: v for k, v in answer.items() if k not in ("latitude", "longitude")}) or {}
    )
    for key in ("latitude", "longitude"):
        raw = position.pop(f"{key}_i", None)
        if raw is not None:
            position[key] = round(int(raw) * 1e-7, 7)
    return position


def restore_user(interface: MeshInterfaceLike, num: int, user: dict[str, Any]) -> None:
    entry = (getattr(interface, "nodesByNum", None) or {}).get(num)
    if entry is not None and user:
        entry["user"] = user


def _key_status(stored: str | None, received: str | None) -> PublicKeyStatus | None:
    if received is None:
        return None
    if stored is None:
        return "new"
    return "same" if _key_bytes(stored) == _key_bytes(received) else "differs"


def _key_bytes(key: str) -> bytes:
    try:
        return base64.b64decode(key)
    except ValueError:
        return key.encode()


def build_path(
    origin: int,
    relays: list[int] | None,
    destination: int,
    snrs: list[int] | None,
    names: dict[int, str | None],
) -> list[RouteHop]:
    hops = [RouteHop(node_id=node_id(origin), name=names.get(origin))]
    path: list[int] = [int(num) for num in relays or []] + [destination]
    snr_values: list[int] = [int(value) for value in snrs or []]
    for index, num in enumerate(path):
        raw_snr = snr_values[index] if index < len(snr_values) else None
        snr = None if raw_snr is None or raw_snr == UNKNOWN_SNR else raw_snr / 4
        hops.append(RouteHop(node_id=node_id(num), name=names.get(num), snr_db=snr))
    return hops


def node_id(num: int) -> str:
    return "unknown" if int(num) == BROADCAST_NUM else f"!{int(num):08x}"


def _outcome(received: bool, error_reason: str | None) -> RequestOutcome:
    if received:
        return "received"
    return "failed" if error_reason else "no_response"
