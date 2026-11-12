"""Node information from a gateway's in-memory state.

Everything here reads what the SDK already holds (the NodeDB and the local
node's config received at connect time) and the last packet the service saw
from each node; nothing is transmitted on the mesh.
"""

from __future__ import annotations

import re
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike, read_identity
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.gateway.models import NodeIdentity
from mesh_node_mcp.services.access import GatewayCaller, call_gateway
from mesh_node_mcp.services.arrivals import ArrivalIndex
from mesh_node_mcp.services.protobuf import enum_name

_SNAPSHOT_ATTEMPTS = 3
# Without heard_within_minutes the path counts cover the whole arrival index.
ARRIVAL_WINDOW_DEFAULT_MINUTES = 7 * 24 * 60
# Far above any firmware NodeDB; only bounds memory if a bridge floods made-up senders.
_MAX_HEARD_NODES = 5000
_HEX_ID = re.compile(r"^!?([0-9a-fA-F]{8})$")


# Firmware reports 101 as the battery level of a node on external power.
EXTERNAL_POWER_LEVEL = 101


def battery_fields(level: int | None) -> tuple[int | None, bool]:
    """Battery percent and whether the node reported external power."""
    if level is None:
        return None, False
    if level == EXTERNAL_POWER_LEVEL:
        return None, True
    return (level, False) if 0 <= level <= 100 else (None, False)


class DeviceMetrics(BaseModel):
    battery_percent: int | None = Field(
        default=None, description="Battery percent; null when unknown or on external power"
    )
    external_power: bool = False
    voltage: float | None = None
    channel_utilization: float | None = Field(
        default=None, description="Percent of airtime in use on the channel, as heard by the node"
    )
    air_util_tx: float | None = Field(
        default=None, description="Percent of airtime used by the node's own transmissions"
    )
    uptime_seconds: int | None = None


class Position(BaseModel):
    latitude: float | None = None
    longitude: float | None = None
    altitude: int | None = Field(default=None, description="Meters")
    time: datetime | None = None
    location_source: str | None = None


class LoraSummary(BaseModel):
    region: str
    use_preset: bool
    modem_preset: str | None = Field(default=None, description="Only meaningful when use_preset")
    hop_limit: int
    tx_enabled: bool
    tx_power: int = Field(description="dBm; 0 means the region default")
    channel_num: int = Field(description="Frequency slot; 0 means derived from the channel name")


class GatewayNodeInfo(BaseModel):
    gateway: str
    node: NodeIdentity
    device_metrics: DeviceMetrics | None
    position: Position | None
    lora: LoraSummary
    has_wifi: bool | None = None
    has_bluetooth: bool | None = None
    has_pkc: bool | None = Field(default=None, description="Supports public key encryption")
    can_shutdown: bool | None = None
    reboot_count: int | None = None
    nodedb_size: int = Field(description="Number of nodes in the gateway's NodeDB")


class NodeBrief(BaseModel):
    id: str
    long_name: str | None = None
    short_name: str | None = None
    role: str | None = None
    is_favorite: bool
    last_heard: datetime | None = None
    snr: float | None = None
    hops_away: int | None = None
    via_mqtt: bool = False
    battery_percent: int | None = None
    external_power: bool = False
    window_lora: int | None = Field(
        default=None, description="Packets received over radio in the path window"
    )
    window_mqtt: int | None = Field(
        default=None, description="Packets received through MQTT in the path window"
    )


class NodeDetail(NodeBrief):
    num: int
    hw_model: str | None = None
    is_gateway: bool = Field(description="True for the gateway node itself")
    is_ignored: bool = Field(description="The gateway drops packets from this node")
    position: Position | None = None


class NodeCounts(BaseModel):
    last_packet_radio: int = Field(description="Matching nodes whose last packet came over radio")
    last_packet_mqtt: int = Field(description="Matching nodes whose last packet came through MQTT")
    window_lora_only: int | None = None
    window_mqtt_only: int | None = None
    window_mixed: int | None = Field(
        default=None, description="Heard over both radio and MQTT within the path window"
    )
    window_unknown: int | None = Field(
        default=None, description="No packet counted in the path window (known from the NodeDB)"
    )


class PathWindow(BaseModel):
    minutes: int
    complete: bool = Field(
        description="False when the index holds no data from before the start of the window"
    )


class NodeListResult(BaseModel):
    gateway: str
    total_matching: int
    returned: int
    counts: NodeCounts
    path_window: PathWindow | None = None
    nodes: list[NodeDetail | NodeBrief]


class TelemetrySnapshot(BaseModel):
    gateway: str
    node: NodeDetail
    device_metrics: dict[str, Any] | None = None
    environment_metrics: dict[str, Any] | None = None
    air_quality_metrics: dict[str, Any] | None = None
    power_metrics: dict[str, Any] | None = None
    local_stats: dict[str, Any] | None = None
    updated_at: dict[str, datetime] = Field(
        default_factory=dict,
        description=(
            "When this service received the newest report of each metric group, by group "
            "name. A group missing here holds a value from before the service connected."
        ),
    )


@dataclass(frozen=True, slots=True)
class HeardPacket:
    time: int
    snr: float | None
    hops: int | None
    via_mqtt: bool
    # Metric group name -> time of the newest telemetry packet carrying it.
    metrics: dict[str, int]


_METRIC_GROUPS = {
    "deviceMetrics": "device_metrics",
    "environmentMetrics": "environment_metrics",
    "airQualityMetrics": "air_quality_metrics",
    "powerMetrics": "power_metrics",
    "localStats": "local_stats",
}


class HeardTracker:
    """The last packet of any kind each gateway received from each node.

    The SDK refreshes a node's lastHeard, snr and lastReceived only for text and
    NodeInfo packets, so a node that sends position or telemetry looks silent.
    The times come from the packet's rxTime, the gateway node's clock, which is
    the clock the NodeDB's lastHeard uses too. Kept in memory only: after a
    restart the connect-time NodeDB is the best source again.
    """

    def __init__(
        self, *, max_nodes: int = _MAX_HEARD_NODES, clock: Callable[[], float] = time.time
    ) -> None:
        self._max_nodes = max_nodes
        self._clock = clock
        self._heard: dict[str, OrderedDict[int, HeardPacket]] = {}

    def on_event(self, event: MeshEvent) -> None:
        if not event.topic.startswith("meshtastic.receive"):
            return
        packet = event.data.get("packet") or {}
        source = packet.get("from")
        if source is None:
            return
        num = int(source)
        nodes = self._heard.setdefault(event.gateway_id, OrderedDict())
        previous = nodes.pop(num, None)
        # Same rules as the firmware's NodeDB::updateFrom: a missing SNR or an
        # unusable hop count leaves the stored value alone.
        snr = packet.get("rxSnr")
        hops = _packet_hops(packet)
        if previous is not None:
            snr = previous.snr if snr is None else snr
            hops = previous.hops if hops is None else hops
        received_at = int(packet.get("rxTime") or self._clock())
        metrics = dict(previous.metrics) if previous is not None else {}
        telemetry = (packet.get("decoded") or {}).get("telemetry") or {}
        for key, group in _METRIC_GROUPS.items():
            if key in telemetry:
                metrics[group] = received_at
        nodes[num] = HeardPacket(
            time=received_at,
            snr=snr,
            hops=hops,
            via_mqtt=bool(packet.get("viaMqtt", False)),
            metrics=metrics,
        )
        if len(nodes) > self._max_nodes:
            nodes.popitem(last=False)

    def snapshot(self, gateway_id: str) -> dict[int, HeardPacket]:
        return dict(self._heard.get(gateway_id) or {})

    async def forget_gateway(self, gateway_id: str) -> None:
        self._heard.pop(gateway_id, None)


class NodeService:
    def __init__(
        self,
        caller: GatewayCaller,
        heard: HeardTracker | None = None,
        arrivals: ArrivalIndex | None = None,
    ) -> None:
        self._caller = caller
        self._heard = heard or HeardTracker()
        self._arrivals = arrivals

    async def gateway_info(self, gateway: str) -> GatewayNodeInfo:
        return await call_gateway(self._caller, gateway, lambda i: read_gateway_info(gateway, i))

    async def list_nodes(
        self,
        gateway: str,
        *,
        favorites_only: bool = False,
        heard_within_minutes: int | None = None,
        name_contains: str | None = None,
        last_packet_via_mqtt: bool | None = None,
        include_self: bool = False,
        detail: Literal["compact", "full"] = "compact",
        limit: int = 50,
        now: datetime | None = None,
    ) -> NodeListResult:
        nodes, own_num = await call_gateway(self._caller, gateway, snapshot_nodes)
        heard = self._heard.snapshot(gateway)
        summaries = [
            node_detail(raw, own_num, heard.get(int(raw.get("num", 0)))) for raw in nodes.values()
        ]

        if not include_self:
            summaries = [s for s in summaries if not s.is_gateway]
        if favorites_only:
            summaries = [s for s in summaries if s.is_favorite]
        if last_packet_via_mqtt is not None:
            summaries = [s for s in summaries if s.via_mqtt is last_packet_via_mqtt]
        if heard_within_minutes is not None:
            cutoff = (now or datetime.now(UTC)) - timedelta(minutes=heard_within_minutes)
            summaries = [
                s for s in summaries if s.last_heard is not None and s.last_heard >= cutoff
            ]
        if name_contains:
            needle = name_contains.casefold()
            summaries = [
                s
                for s in summaries
                if any(needle in (v or "").casefold() for v in (s.long_name, s.short_name, s.id))
            ]

        counts = NodeCounts(
            last_packet_radio=sum(1 for s in summaries if not s.via_mqtt),
            last_packet_mqtt=sum(1 for s in summaries if s.via_mqtt),
        )
        path_window = None
        if self._arrivals is not None:
            minutes = heard_within_minutes or ARRIVAL_WINDOW_DEFAULT_MINUTES
            window = await self._arrivals.window(gateway, minutes)
            path_window = PathWindow(minutes=minutes, complete=window.complete)
            counts.window_lora_only = counts.window_mqtt_only = 0
            counts.window_mixed = counts.window_unknown = 0
            for s in summaries:
                s.window_lora, s.window_mqtt = window.counts.get(s.num, (0, 0))
                if s.window_lora and s.window_mqtt:
                    counts.window_mixed += 1
                elif s.window_lora:
                    counts.window_lora_only += 1
                elif s.window_mqtt:
                    counts.window_mqtt_only += 1
                else:
                    counts.window_unknown += 1

        epoch = datetime.fromtimestamp(0, UTC)
        summaries.sort(key=lambda s: s.last_heard or epoch, reverse=True)
        selected = summaries[:limit]
        rows: list[NodeDetail | NodeBrief] = [
            s if detail == "full" else NodeBrief.model_validate(s.model_dump(include=_BRIEF_FIELDS))
            for s in selected
        ]
        return NodeListResult(
            gateway=gateway,
            total_matching=len(summaries),
            returned=len(selected),
            counts=counts,
            path_window=path_window,
            nodes=rows,
        )

    async def telemetry(self, gateway: str, node: str) -> TelemetrySnapshot:
        nodes, own_num = await call_gateway(self._caller, gateway, snapshot_nodes)
        raw = resolve_node(nodes, node)
        heard = self._heard.snapshot(gateway).get(int(raw["num"]))
        return TelemetrySnapshot(
            gateway=gateway,
            node=node_detail(raw, own_num, heard),
            device_metrics=snake_keys(raw.get("deviceMetrics")),
            environment_metrics=snake_keys(raw.get("environmentMetrics")),
            air_quality_metrics=snake_keys(raw.get("airQualityMetrics")),
            power_metrics=snake_keys(raw.get("powerMetrics")),
            local_stats=snake_keys(raw.get("localStats")),
            updated_at={
                group: datetime.fromtimestamp(received, UTC)
                for group, received in (heard.metrics if heard is not None else {}).items()
            },
        )


def read_gateway_info(gateway: str, interface: MeshInterfaceLike) -> GatewayNodeInfo:
    identity = read_identity(interface)
    own = interface.getMyNodeInfo() or {}
    metadata = interface.metadata
    lora = interface.localNode.localConfig.lora
    return GatewayNodeInfo(
        gateway=gateway,
        node=identity,
        device_metrics=_device_metrics(own.get("deviceMetrics")),
        position=_position(own.get("position")),
        lora=LoraSummary(
            region=enum_name(lora, "region"),
            use_preset=lora.use_preset,
            modem_preset=enum_name(lora, "modem_preset") if lora.use_preset else None,
            hop_limit=lora.hop_limit,
            tx_enabled=lora.tx_enabled,
            tx_power=lora.tx_power,
            channel_num=lora.channel_num,
        ),
        has_wifi=metadata.hasWifi if metadata is not None else None,
        has_bluetooth=metadata.hasBluetooth if metadata is not None else None,
        has_pkc=metadata.hasPKC if metadata is not None else None,
        can_shutdown=metadata.canShutdown if metadata is not None else None,
        reboot_count=interface.myInfo.reboot_count if interface.myInfo is not None else None,
        nodedb_size=len(_node_entries(interface)),
    )


def snapshot_nodes(interface: MeshInterfaceLike) -> tuple[dict[str, dict[str, Any]], int]:
    """Copy the NodeDB, keyed by node id, and return it with the gateway's own node number.

    The SDK reader thread mutates the NodeDB concurrently, so a copy can fail
    with a size-changed error and is retried.
    """
    own_num = int(interface.myInfo.my_node_num)
    for attempt in range(_SNAPSHOT_ATTEMPTS):
        try:
            return _copy_nodedb(interface), own_num
        except RuntimeError:
            if attempt == _SNAPSHOT_ATTEMPTS - 1:
                raise
    raise AssertionError("unreachable")


# The SDK keeps two views of the NodeDB. `nodes`, keyed by user id, only gets
# entries from the connect-time NodeDB and NodeInfo packets; `nodesByNum` also
# holds every node first heard through any other packet, under a user the SDK
# makes up. Both views share the same entry objects.


def _node_entries(interface: MeshInterfaceLike) -> dict[int, dict[str, Any]]:
    entries: dict[int, dict[str, Any]] = {}
    for source in (getattr(interface, "nodesByNum", None), getattr(interface, "nodes", None)):
        for entry in dict(source or {}).values():
            if "num" in entry:
                entries.setdefault(int(entry["num"]), entry)
    return entries


def _copy_nodedb(interface: MeshInterfaceLike) -> dict[str, dict[str, Any]]:
    copied: dict[str, dict[str, Any]] = {}
    for num, entry in _node_entries(interface).items():
        node = _deep_copy(entry)
        user = node.get("user") or {}
        # hwModel UNSET is the protobuf default, which real NodeInfo dicts omit, so
        # the string only appears in the SDK's placeholder user.
        if user.get("hwModel") == "UNSET":
            node["user"] = {"id": user.get("id") or f"!{num:08x}"}
        copied[node["user"]["id"] if node.get("user") else f"!{num:08x}"] = node
    return copied


def resolve_node(nodes: dict[str, dict[str, Any]], ref: str) -> dict[str, Any]:
    """Find a node by !id, 8-digit hex, decimal node number, or exact long/short name."""
    text = ref.strip()
    by_num = {int(n["num"]): n for n in nodes.values() if "num" in n}

    match = _HEX_ID.match(text)
    if match is not None:
        found = by_num.get(int(match.group(1), 16))
        if found is not None:
            return found
    if text.isdigit() and int(text) in by_num:
        return by_num[int(text)]

    folded = text.casefold()
    named = [
        n
        for n in nodes.values()
        if folded
        in {
            (n.get("user", {}).get("longName") or "").casefold(),
            (n.get("user", {}).get("shortName") or "").casefold(),
        }
    ]
    if len(named) == 1:
        return named[0]
    if len(named) > 1:
        ids = ", ".join(sorted(n.get("user", {}).get("id", "?") for n in named))
        raise ToolFailure(
            "node_ambiguous",
            f"'{ref}' matches several nodes: {ids}",
            hint="Use the node id (for example !a1b2c3d4) instead of the name.",
        )
    raise ToolFailure(
        "node_not_found",
        f"no node matching '{ref}' in the gateway's NodeDB",
        hint="Use node_list to search by name; nodes appear only after they have been heard.",
    )


def parse_node_id(ref: str) -> int | None:
    """The node number in a !id such as !a1b2c3d4, for nodes the NodeDB may not hold."""
    text = ref.strip()
    if text.startswith("!") and (match := _HEX_ID.match(text)) is not None:
        return int(match.group(1), 16)
    return None


def node_detail(raw: dict[str, Any], own_num: int, heard: HeardPacket | None = None) -> NodeDetail:
    num = int(raw.get("num", 0))
    user = raw.get("user") or {}
    metrics = raw.get("deviceMetrics") or {}
    last_heard = raw.get("lastHeard")
    snr = raw.get("snr")
    hops_away = _hops_away(raw)
    via_mqtt = _via_mqtt(raw)
    if heard is not None and heard.time >= (last_heard or 0):
        last_heard = heard.time
        snr = heard.snr if heard.snr is not None else snr
        hops_away = heard.hops if heard.hops is not None else hops_away
        via_mqtt = heard.via_mqtt
    battery_percent, external_power = battery_fields(metrics.get("batteryLevel"))
    return NodeDetail(
        num=num,
        id=user.get("id") or f"!{num:08x}",
        long_name=user.get("longName"),
        short_name=user.get("shortName"),
        hw_model=user.get("hwModel"),
        # Protobuf-to-dict conversion omits the default role.
        role=user.get("role", "CLIENT") if user else None,
        is_gateway=num == own_num,
        is_favorite=bool(raw.get("isFavorite", False)),
        is_ignored=bool(raw.get("isIgnored", False)),
        last_heard=datetime.fromtimestamp(last_heard, UTC) if last_heard else None,
        snr=snr,
        hops_away=hops_away,
        via_mqtt=via_mqtt,
        battery_percent=battery_percent,
        external_power=external_power,
        position=_position(raw.get("position")),
    )


_BRIEF_FIELDS = set(NodeBrief.model_fields)


# The SDK takes hopsAway and viaMqtt from the NodeDB sent at connect time and never
# updates them; afterwards only text and NodeInfo packets reach the node entry, as
# `lastReceived`. Packets converted to dicts omit false and zero fields.


def _hops_away(raw: dict[str, Any]) -> int | None:
    hops = _packet_hops(raw.get("lastReceived") or {})
    return hops if hops is not None else raw.get("hopsAway")


def _packet_hops(packet: dict[str, Any]) -> int | None:
    hop_start = packet.get("hopStart", 0)
    hop_limit = packet.get("hopLimit", 0)
    # Same rule the firmware applies in NodeDB::updateFrom: a packet without a
    # usable hop count leaves the stored value alone.
    if hop_start and hop_limit <= hop_start:
        return hop_start - hop_limit
    return None


def _via_mqtt(raw: dict[str, Any]) -> bool:
    packet = raw.get("lastReceived")
    if packet:
        return bool(packet.get("viaMqtt", False))
    return bool(raw.get("viaMqtt", False))


def _device_metrics(raw: dict[str, Any] | None) -> DeviceMetrics | None:
    if not raw:
        return None
    battery_percent, external_power = battery_fields(raw.get("batteryLevel"))
    return DeviceMetrics(
        battery_percent=battery_percent,
        external_power=external_power,
        voltage=raw.get("voltage"),
        channel_utilization=raw.get("channelUtilization"),
        air_util_tx=raw.get("airUtilTx"),
        uptime_seconds=raw.get("uptimeSeconds"),
    )


def _position(raw: dict[str, Any] | None) -> Position | None:
    if not raw or ("latitude" not in raw and "longitude" not in raw):
        return None
    timestamp = raw.get("time")
    return Position(
        latitude=raw.get("latitude"),
        longitude=raw.get("longitude"),
        altitude=raw.get("altitude"),
        time=datetime.fromtimestamp(timestamp, UTC) if timestamp else None,
        location_source=raw.get("locationSource"),
    )


def snake_case(key: str) -> str:
    """Protobuf field names arrive camelCased from the SDK's JSON conversion."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower()


def snake_keys(raw: dict[str, Any] | None) -> dict[str, Any] | None:
    if not raw:
        return None
    return {snake_case(key): value for key, value in raw.items()}


def _deep_copy(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _deep_copy(v) for k, v in dict(value).items()}
    if isinstance(value, list):
        return [_deep_copy(v) for v in list(value)]
    return value
