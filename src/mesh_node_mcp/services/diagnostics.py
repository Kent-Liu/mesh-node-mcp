"""Requests that ask a remote node for fresh data: telemetry and traceroute.

Both transmit on the mesh, so they are subject to the same read-only policy,
rate limit and audit as sending a message. Each attempt is also stored in the
probes table, answered or not, which is what success rates are computed from.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

import anyio
from meshtastic.protobuf import mesh_pb2, portnums_pb2, telemetry_pb2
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
from mesh_node_mcp.services.nodes import resolve_node, snake_keys, snapshot_nodes
from mesh_node_mcp.services.pacing import FirmwarePacer, PacedKind
from mesh_node_mcp.services.responses import BROADCAST_NUM, ResponseTracker
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import ProbeRecord, insert_probe

TOPIC_TELEMETRY = "meshtastic.receive.telemetry"
TOPIC_TRACEROUTE = "meshtastic.receive.traceroute"
SEND_TIMEOUT_SECONDS = 15.0
# Field experience on SHORT_* and MEDIUM_* presets: a telemetry or traceroute
# answer that has not arrived within about 30 seconds almost never arrives.
DEFAULT_REPLY_TIMEOUT_SECONDS = 35
# Firmware reports SNR in traceroutes as dB * 4; this value marks an unknown hop.
UNKNOWN_SNR = -128

type TelemetryType = Literal["device", "environment", "air_quality", "power", "local_stats"]
type RequestOutcome = Literal["received", "failed", "no_response"]

_TELEMETRY_FIELDS: dict[str, tuple[str, str]] = {
    # type: (protobuf oneof field, key in the SDK's decoded dict)
    "device": ("device_metrics", "deviceMetrics"),
    "environment": ("environment_metrics", "environmentMetrics"),
    "air_quality": ("air_quality_metrics", "airQualityMetrics"),
    "power": ("power_metrics", "powerMetrics"),
    "local_stats": ("local_stats", "localStats"),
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


@dataclass(frozen=True, slots=True)
class _Target:
    own_num: int
    num: int
    channel_index: int
    hop_limit: int
    names: dict[int, str | None]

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
        sent = await self._transmit(
            "telemetry_request",
            "telemetry",
            gateway,
            node,
            parameters,
            principal,
            job,
            lambda i, t: send_telemetry_request(i, t, telemetry_type),
        )
        target = sent.target
        outcome = await self._responses.wait_for_response(
            gateway,
            sent.packet_id,
            topic=TOPIC_TELEMETRY,
            source_num=target.num,
            timeout_seconds=timeout_seconds,
        )
        metrics = None
        if outcome.reply is not None:
            _, key = _TELEMETRY_FIELDS[telemetry_type]
            metrics = snake_keys((outcome.reply.decoded.get("telemetry") or {}).get(key))
        result = TelemetryRequestResult(
            gateway=gateway,
            node=target.id,
            node_name=target.names.get(target.num),
            telemetry_type=telemetry_type,
            outcome=_outcome(outcome.received, outcome.error_reason),
            error_reason=outcome.error_reason,
            metrics=metrics,
            waited_seconds=sent.waited_seconds,
            elapsed_seconds=round(self._clock() - sent.started, 1),
        )
        await self._record(
            "telemetry_request",
            gateway,
            parameters,
            principal,
            result.outcome,
            result.error_reason,
            ProbeRecord(
                gateway_id=gateway,
                node_num=target.num,
                node_id=target.id,
                operation="telemetry",
                telemetry_type=telemetry_type,
                job_id=None if job is None else job.job_id,
                principal=principal,
                sent_at=sent.at,
                finished_at=int(time.time()),
                outcome=result.outcome,
                error_reason=result.error_reason,
                waited_seconds=result.waited_seconds,
                elapsed_seconds=result.elapsed_seconds,
                result=None if metrics is None else {"metrics": metrics},
            ),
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
        sent = await self._transmit(
            "traceroute", "traceroute", gateway, node, parameters, principal, job, send_traceroute
        )
        target = sent.target
        outcome = await self._responses.wait_for_response(
            gateway,
            sent.packet_id,
            topic=TOPIC_TRACEROUTE,
            source_num=target.num,
            timeout_seconds=timeout_seconds,
        )
        towards: list[RouteHop] = []
        back: list[RouteHop] | None = None
        if outcome.reply is not None:
            route = outcome.reply.decoded.get("traceroute") or {}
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
            outcome=_outcome(outcome.received, outcome.error_reason),
            error_reason=outcome.error_reason,
            towards=towards,
            back=back,
            waited_seconds=sent.waited_seconds,
            elapsed_seconds=round(self._clock() - sent.started, 1),
        )
        received = outcome.reply is not None
        snrs = [hop.snr_db for hop in towards[1:] + (back or [])[1:] if hop.snr_db is not None]
        await self._record(
            "traceroute",
            gateway,
            parameters,
            principal,
            result.outcome,
            result.error_reason,
            ProbeRecord(
                gateway_id=gateway,
                node_num=target.num,
                node_id=target.id,
                operation="traceroute",
                job_id=None if job is None else job.job_id,
                principal=principal,
                sent_at=sent.at,
                finished_at=int(time.time()),
                outcome=result.outcome,
                error_reason=result.error_reason,
                waited_seconds=result.waited_seconds,
                elapsed_seconds=result.elapsed_seconds,
                hops_towards=len(towards) - 1 if received else None,
                hops_back=len(back) - 1 if back else None,
                weakest_snr=min(snrs, default=None),
                result=(
                    {
                        "towards": [hop.model_dump() for hop in towards],
                        "back": None if back is None else [hop.model_dump() for hop in back],
                    }
                    if received
                    else None
                ),
            ),
        )
        return result

    async def _transmit(
        self,
        action: str,
        kind: PacedKind,
        gateway: str,
        node: str,
        parameters: dict[str, Any],
        principal: str | None,
        job: JobContext | None,
        send: Callable[[MeshInterfaceLike, _Target], int],
    ) -> _Sent:
        try:
            ensure_writable(lookup_status(self._statuses, gateway))
            target = await call_gateway(self._caller, gateway, lambda i: plan_target(i, node))
            async with self._pacer.turn(gateway, kind) as turn:
                await self._acquire_airtime(gateway, wait=job is not None)
                if job is not None:
                    job.on_commit()
                sent_at = int(time.time())
                started = self._clock()
                packet_id = await call_gateway(
                    self._caller,
                    gateway,
                    lambda i: send(i, target),
                    timeout_seconds=SEND_TIMEOUT_SECONDS,
                )
                turn.sent = True
        except ToolFailure as failure:
            await self._audit.record(
                action=action,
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
        action: str,
        gateway: str,
        parameters: dict[str, Any],
        principal: str | None,
        outcome: RequestOutcome,
        error_reason: str | None,
        probe: ProbeRecord,
    ) -> None:
        await self._audit.record(
            action=action,
            principal=principal,
            gateway_id=gateway,
            target=probe.node_id,
            parameters=parameters,
            outcome="failure" if outcome == "failed" else "success",
            detail=outcome + (f" ({error_reason})" if error_reason else ""),
        )
        if self._database is not None:
            await self._database.run(lambda conn: insert_probe(conn, probe))


def _parameters(job: JobContext | None, **values: Any) -> dict[str, Any]:
    return values if job is None else {**values, "job_id": job.job_id}


def plan_target(interface: MeshInterfaceLike, ref: str) -> _Target:
    nodes, own_num = snapshot_nodes(interface)
    raw = resolve_node(nodes, ref)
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
    )


def send_telemetry_request(
    interface: MeshInterfaceLike, target: _Target, telemetry_type: TelemetryType
) -> int:
    field, _ = _TELEMETRY_FIELDS[telemetry_type]
    request = telemetry_pb2.Telemetry()
    getattr(request, field).SetInParent()
    packet = interface.sendData(
        request,
        destinationId=target.num,
        portNum=portnums_pb2.PortNum.TELEMETRY_APP,
        wantResponse=True,
        channelIndex=target.channel_index,
    )
    return int(packet.id)


def send_traceroute(interface: MeshInterfaceLike, target: _Target) -> int:
    packet = interface.sendData(
        mesh_pb2.RouteDiscovery(),
        destinationId=target.num,
        portNum=portnums_pb2.PortNum.TRACEROUTE_APP,
        wantResponse=True,
        channelIndex=target.channel_index,
        hopLimit=target.hop_limit,
    )
    return int(packet.id)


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
