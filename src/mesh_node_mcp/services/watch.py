"""The watch list and the samples kept for the nodes on it (W-1, W-2).

Query tools only report a node's current state: position, telemetry and node
info packets are dropped once the SDK's copy of the NodeDB is updated. For the
few nodes an operator cares about over time, everything received is stored so
that trends can be queried later.

Contents are stored as JSON keyed by field name rather than as one column per
metric. Firmware keeps adding telemetry fields and moves metrics between the
telemetry variants, and a query by field name stays continuous across such a
change without migrating stored rows.
"""

from __future__ import annotations

import logging
import time
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, Literal

import anyio
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.safety.diff import FieldChange
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.nodes import (
    HeardTracker,
    battery_fields,
    node_detail,
    resolve_node,
    snake_case,
    snapshot_nodes,
)
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    SampleQuery,
    SampleRecord,
    WatchEntry,
    count_samples,
    delete_watch_entries,
    delete_watch_entry,
    insert_sample,
    insert_watch_entry,
    list_watch_entries,
    probe_stats,
    query_samples,
    update_watch_name,
    watch_stats,
    watched_nodes,
)

logger = logging.getLogger(__name__)

# Packet types kept for watched nodes, by the SDK's pubsub topic. The topic
# names come from the SDK's decoder table, which is why "user" carries node info.
SAMPLE_KINDS: dict[str, str] = {
    "meshtastic.receive.position": "position",
    "meshtastic.receive.user": "nodeinfo",
    "meshtastic.receive.telemetry": "telemetry",
    "meshtastic.receive.routing": "routing",
    "meshtastic.receive.traceroute": "traceroute",
    "meshtastic.receive.neighborinfo": "neighborinfo",
}

# Key under `decoded` holding the parsed contents of each kind.
_DECODED_KEY: dict[str, str] = {
    "position": "position",
    "nodeinfo": "user",
    "telemetry": "telemetry",
    "routing": "routing",
    "traceroute": "traceroute",
    "neighborinfo": "neighborinfo",
}

type SampleKind = Literal[
    "position", "nodeinfo", "telemetry", "routing", "traceroute", "neighborinfo"
]

RECORDER_BUFFER = 1000

# A series is grouped into this many points unless an interval is given, and
# never returns more than MAX_SERIES_POINTS; MAX_SCANNED_SAMPLES bounds how much
# is read to build one.
SERIES_POINTS = 60
MAX_SERIES_POINTS = 500
MAX_SCANNED_SAMPLES = 20000


class WatchSet:
    """The watch list as the recorder sees it.

    Event listeners run on the event loop and must not touch the database, so
    membership is kept in memory and updated whenever the list changes.
    """

    def __init__(self) -> None:
        self._entries: set[tuple[str, int]] = set()

    def replace(self, entries: set[tuple[str, int]]) -> None:
        self._entries = set(entries)

    def add(self, gateway_id: str, node_num: int) -> None:
        self._entries.add((gateway_id, node_num))

    def discard(self, gateway_id: str, node_num: int) -> None:
        self._entries.discard((gateway_id, node_num))

    def discard_gateway(self, gateway_id: str) -> None:
        self._entries = {entry for entry in self._entries if entry[0] != gateway_id}

    def __contains__(self, entry: tuple[str, int]) -> bool:
        return entry in self._entries

    def __len__(self) -> int:
        return len(self._entries)


class SampleRecorder:
    """Stores the packets received from nodes on a watch list."""

    def __init__(self, database: Database, watched: WatchSet) -> None:
        self._database = database
        self._watched = watched
        self._send, self._receive = anyio.create_memory_object_stream[SampleRecord](RECORDER_BUFFER)

    def on_event(self, event: MeshEvent) -> None:
        kind = SAMPLE_KINDS.get(event.topic)
        if kind is None:
            return
        packet = event.data.get("packet") or {}
        source = packet.get("from")
        if source is None or (event.gateway_id, int(source)) not in self._watched:
            return
        record = sample_from_packet(event.gateway_id, kind, packet, int(time.time()))
        if record is None:
            return
        try:
            self._send.send_nowait(record)
        except anyio.WouldBlock:
            logger.warning(
                "sample recorder is behind; dropped a %s sample on %s", kind, event.gateway_id
            )

    async def run(self) -> None:
        async with self._receive:
            async for record in self._receive:
                try:
                    await self._database.run(lambda conn, r=record: insert_sample(conn, r))
                    name = record.payload.get("long_name") if record.kind == "nodeinfo" else None
                    if isinstance(name, str) and name:
                        await self._database.run(
                            lambda conn, r=record, n=name: update_watch_name(
                                conn, r.gateway_id, r.node_num, n
                            )
                        )
                except Exception:
                    logger.exception(
                        "failed to store a %s sample from %s", record.kind, record.gateway_id
                    )


def sample_from_packet(
    gateway_id: str, kind: str, packet: dict[str, Any], received_at: int
) -> SampleRecord | None:
    """Build a sample from a received packet, or None when it carries nothing.

    The time is when this service received the packet, not the packet's rxTime,
    for the same reason as messages: rxTime is stamped by the gateway node's
    clock, which is unset when the node has no time source.
    """
    decoded = packet.get("decoded") or {}
    contents = decoded.get(_DECODED_KEY[kind])
    if not isinstance(contents, dict):
        return None
    variant: str | None = None
    if kind == "telemetry":
        variant, contents = _telemetry_part(contents)
        if variant is None:
            return None
    payload = _clean(contents)
    if not payload:
        return None
    hop_start, hop_limit = packet.get("hopStart"), packet.get("hopLimit")
    return SampleRecord(
        gateway_id=gateway_id,
        node_num=int(packet["from"]),
        time=received_at,
        kind=kind,
        variant=variant,
        packet_id=packet.get("id"),
        rx_snr=packet.get("rxSnr"),
        rx_rssi=packet.get("rxRssi"),
        hops=hop_start - hop_limit if hop_start is not None and hop_limit is not None else None,
        channel_index=packet.get("channel", 0),
        via_mqtt=bool(packet.get("viaMqtt", False)),
        payload=payload,
    )


def _telemetry_part(telemetry: dict[str, Any]) -> tuple[str | None, dict[str, Any]]:
    """The telemetry variant's name and its fields.

    A packet carries one variant. The name is derived from the field name
    instead of a fixed list, so a variant added by newer firmware is stored too.
    """
    for key, value in telemetry.items():
        if key in {"time", "raw"} or not isinstance(value, dict):
            continue
        return snake_case(key).removesuffix("_metrics"), value
    return None, {}


def _clean(value: Any) -> Any:
    """Snake-case the field names and drop the protobuf objects the SDK adds."""
    if isinstance(value, dict):
        return {snake_case(key): _clean(item) for key, item in value.items() if key != "raw"}
    if isinstance(value, list):
        return [_clean(item) for item in value]
    if isinstance(value, bytes):
        return value.hex()
    return value


class WatchEntryItem(BaseModel):
    gateway: str
    node: str
    node_num: int
    name: str | None = Field(
        default=None,
        description="Long name; the last one seen when the node is no longer in the NodeDB",
    )
    label: str | None = Field(default=None, description="Note given when the node was added")
    since: datetime = Field(description="When the node was put on the list")
    samples: int = Field(description="Packets stored for this node")
    first_sample: datetime | None = None
    last_sample: datetime | None = None
    nodedb_present: bool | None = Field(
        default=None,
        description="Whether the gateway's NodeDB holds the node; null when the gateway is offline",
    )
    last_heard: datetime | None = Field(
        default=None,
        description=(
            "Newest of the gateway's last packet from the node and the newest stored sample"
        ),
    )
    via_mqtt: bool | None = Field(
        default=None, description="Whether the last packet came through MQTT; null if unknown"
    )
    battery_percent: int | None = Field(
        default=None, description="From the newest stored device telemetry; null on external power"
    )
    external_power: bool = False
    voltage: float | None = None
    battery_updated_at: datetime | None = Field(
        default=None, description="When the newest stored device telemetry was received"
    )
    battery_change: int | None = Field(
        default=None,
        description=(
            "Battery percent at the end of the window minus the start, external power "
            "excluded; null without at least two readings"
        ),
    )
    window_samples: int = Field(description="Samples stored within the window")
    window_lora: int = Field(description="Of those, received over radio")
    window_mqtt: int = Field(description="Of those, received through MQTT")
    traceroute_attempts: int = Field(
        description="Traceroutes sent to the node within the window, by any tool or job"
    )
    traceroute_received: int = Field(description="Of those, answered by the node")
    last_traceroute_at: datetime | None = Field(
        default=None, description="When the newest traceroute was sent, of any age"
    )
    last_traceroute_outcome: str | None = Field(
        default=None, description="received, failed or no_response"
    )


class WatchListResult(BaseModel):
    entries: list[WatchEntryItem]
    window_hours: int = Field(description="Period the window_* and battery_change figures cover")
    retention_days: int = Field(description="How long samples are kept")
    kinds: list[str] = Field(description="Packet types stored for these nodes")


class FieldSummary(BaseModel):
    field: str
    samples: int
    min: float
    max: float
    average: float
    first: float
    last: float
    change: float = Field(description="Last value minus first value")


class SeriesPoint(BaseModel):
    time: datetime = Field(description="Start of the interval")
    values: dict[str, float] = Field(
        description="Average of each requested field within the interval"
    )


class SampleItem(BaseModel):
    time: datetime
    kind: str
    variant: str | None = None
    snr: float | None = None
    rssi: int | None = None
    hops: int | None = Field(default=None, description="Hops taken; 0 means heard directly")
    via_mqtt: bool = False
    values: dict[str, Any] = Field(description="The packet's contents, by field name")


class WatchHistoryResult(BaseModel):
    gateway: str
    node: str
    name: str | None = None
    watched: bool = Field(description="Whether this node is currently on the watch list")
    since: datetime
    until: datetime
    total_samples: int = Field(description="Samples stored in this period, before any limit")
    interval_minutes: int | None = Field(
        default=None, description="Interval the series is grouped into"
    )
    series: list[SeriesPoint] = Field(default_factory=list)
    summary: list[FieldSummary] = Field(default_factory=list)
    missing_fields: list[str] = Field(
        default_factory=list, description="Requested fields with no numeric value in this period"
    )
    samples: list[SampleItem] = Field(
        default_factory=list, description="Raw samples, newest first; empty when fields were given"
    )
    truncated: bool = Field(
        default=False, description="More samples exist than were returned or aggregated"
    )
    note: str | None = None


class WatchService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        database: Database,
        runner: OperationRunner,
        watched: WatchSet,
        *,
        retention_days: int,
        heard: HeardTracker | None = None,
    ) -> None:
        self._heard = heard or HeardTracker()
        self._caller = caller
        self._statuses = statuses
        self._database = database
        self._runner = runner
        self._watched = watched
        self._retention_days = retention_days

    async def restore(self) -> None:
        """Load the stored watch list so the recorder knows what to keep."""
        self._watched.replace(await self._database.run(watched_nodes))
        logger.info("watching %d nodes", len(self._watched))

    async def forget_gateway(self, gateway_id: str) -> None:
        """Drop a removed gateway's list (W-6); its samples are left to expire."""
        removed = await self._database.run(lambda conn: delete_watch_entries(conn, gateway_id))
        self._watched.discard_gateway(gateway_id)
        if removed:
            logger.info("removed %d watch list entries of gateway %s", removed, gateway_id)

    async def add(
        self, gateway: str, node: str, *, label: str | None = None, principal: str | None = None
    ) -> OperationResult:
        resolved: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            num, name = await self._resolve(gateway, node)
            resolved["num"], resolved["name"] = num, name
            if (gateway, num) in self._watched:
                return OperationPlan(
                    summary=f"node {_node_id(num)} is already on the watch list of '{gateway}'"
                )
            return OperationPlan(
                summary=(
                    f"store what gateway '{gateway}' receives from {name or _node_id(num)} "
                    f"for {self._retention_days} days"
                ),
                changes=[
                    FieldChange(
                        path=f"watch_list.{gateway}.{_node_id(num)}",
                        current=None,
                        new={"label": label, "kinds": sorted(set(SAMPLE_KINDS.values()))},
                    )
                ],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            num = int(resolved["num"])
            entry = WatchEntry(
                gateway_id=gateway,
                node_num=num,
                node_id=_node_id(num),
                label=label,
                created_at=int(time.time()),
                principal=principal,
                long_name=resolved["name"],
            )
            await self._database.run(lambda conn: insert_watch_entry(conn, entry))
            self._watched.add(gateway, num)
            return {
                "node": _node_id(num),
                "name": resolved["name"],
                "note": "Only packets received from now on are stored.",
            }

        return await self._runner.run(
            action="watch_add",
            risk=Risk.WRITE,
            gateway=gateway,
            target=node,
            parameters={"node": node, "label": label},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            check_writable=False,
        )

    async def remove(
        self, gateway: str, node: str, *, principal: str | None = None
    ) -> OperationResult:
        resolved: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            num, _ = await self._resolve_stored(gateway, node)
            resolved["num"] = num
            if (gateway, num) not in self._watched:
                return OperationPlan(
                    summary=f"node {_node_id(num)} is not on the watch list of '{gateway}'"
                )
            return OperationPlan(
                summary=(
                    f"stop storing what gateway '{gateway}' receives from {_node_id(num)}; "
                    "samples already stored are kept until they expire"
                ),
                changes=[
                    FieldChange(path=f"watch_list.{gateway}.{_node_id(num)}", current={}, new=None)
                ],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any] | None:
            num = int(resolved["num"])
            await self._database.run(lambda conn: delete_watch_entry(conn, gateway, num))
            self._watched.discard(gateway, num)
            return None

        return await self._runner.run(
            action="watch_remove",
            risk=Risk.WRITE,
            gateway=gateway,
            target=node,
            parameters={"node": node},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            check_writable=False,
        )

    async def list_entries(
        self, gateway: str | None = None, *, since_hours: int = 24
    ) -> WatchListResult:
        if gateway is not None:
            lookup_status(self._statuses, gateway)
        stored = await self._database.run(lambda conn: list_watch_entries(conn, gateway_id=gateway))
        nodedbs = await self._nodedbs({entry.gateway_id for entry in stored})
        since = int(time.time()) - since_hours * 3600
        return WatchListResult(
            entries=[await self._entry_item(e, nodedbs.get(e.gateway_id), since) for e in stored],
            window_hours=since_hours,
            retention_days=self._retention_days,
            kinds=sorted(set(SAMPLE_KINDS.values())),
        )

    async def _entry_item(
        self,
        entry: WatchEntry,
        nodedb: tuple[dict[int, dict[str, Any]], int] | None,
        since: int,
    ) -> WatchEntryItem:
        stats = await self._database.run(
            lambda conn: watch_stats(conn, entry.gateway_id, entry.node_num, since)
        )
        traceroutes = await self._database.run(
            lambda conn: probe_stats(conn, entry.gateway_id, entry.node_num, "traceroute", since)
        )
        raw = None if nodedb is None else nodedb[0].get(entry.node_num)
        current = None
        if raw is not None and nodedb is not None:
            heard = self._heard.snapshot(entry.gateway_id).get(entry.node_num)
            current = node_detail(raw, nodedb[1], heard)

        name = entry.long_name
        if current is not None and current.long_name and current.long_name != entry.long_name:
            name = current.long_name
            await self._database.run(
                lambda conn: update_watch_name(conn, entry.gateway_id, entry.node_num, name)
            )

        # The stored sample times are this service's clock, the NodeDB's the gateway
        # node's; both are close enough to pick the newer.
        heard_times = [
            t for t in (_moment(entry.last_sample), current.last_heard if current else None) if t
        ]
        if stats.battery_level is not None:
            percent, external = battery_fields(stats.battery_level)
        elif current is not None:
            percent, external = current.battery_percent, current.external_power
        else:
            percent, external = None, False
        change = (
            stats.battery_last - stats.battery_first
            if stats.battery_readings >= 2
            and stats.battery_first is not None
            and stats.battery_last is not None
            else None
        )
        return WatchEntryItem(
            gateway=entry.gateway_id,
            node=entry.node_id,
            node_num=entry.node_num,
            name=name,
            label=entry.label,
            since=_moment(entry.created_at) or datetime.fromtimestamp(0, UTC),
            samples=entry.samples,
            first_sample=_moment(entry.first_sample),
            last_sample=_moment(entry.last_sample),
            nodedb_present=None if nodedb is None else current is not None,
            last_heard=max(heard_times, default=None),
            via_mqtt=current.via_mqtt if current is not None else None,
            battery_percent=percent,
            external_power=external,
            voltage=stats.voltage,
            battery_updated_at=_moment(stats.battery_time),
            battery_change=change,
            window_samples=stats.window_samples,
            window_lora=stats.window_lora,
            window_mqtt=stats.window_mqtt,
            traceroute_attempts=traceroutes.attempts,
            traceroute_received=traceroutes.received,
            last_traceroute_at=_moment(traceroutes.last_at),
            last_traceroute_outcome=traceroutes.last_outcome,
        )

    async def _nodedbs(
        self, gateways: set[str]
    ) -> dict[str, tuple[dict[int, dict[str, Any]], int]]:
        """Each reachable gateway's NodeDB by node number, with its own node number."""
        found: dict[str, tuple[dict[int, dict[str, Any]], int]] = {}
        for gateway in sorted(gateways):
            try:
                nodes, own_num = await call_gateway(self._caller, gateway, snapshot_nodes)
            except ToolFailure:
                continue
            found[gateway] = (
                {int(node["num"]): node for node in nodes.values() if "num" in node},
                own_num,
            )
        return found

    async def _resolve(self, gateway: str, ref: str) -> tuple[int, str | None]:
        """Node number and long name. A node id or number needs no NodeDB entry.

        Nodes can be watched before they have ever been heard, which is the
        point of watching a node that is about to be deployed.
        """
        lookup_status(self._statuses, gateway)
        explicit = _explicit_num(ref)
        nodes: dict[str, dict[str, Any]] = {}
        try:
            nodes, _ = await call_gateway(self._caller, gateway, snapshot_nodes)
        except ToolFailure:
            if explicit is None:
                raise
        num = explicit if explicit is not None else int(resolve_node(nodes, ref)["num"])
        name = next(
            (
                (node.get("user") or {}).get("longName")
                for node in nodes.values()
                if int(node.get("num", -1)) == num
            ),
            None,
        )
        return num, name

    async def history(
        self,
        gateway: str,
        node: str,
        *,
        fields: list[str] | None = None,
        kind: SampleKind | None = None,
        since_hours: int = 24,
        interval_minutes: int | None = None,
        limit: int = 200,
        now: int | None = None,
    ) -> WatchHistoryResult:
        num, name = await self._resolve_stored(gateway, node)
        until = now if now is not None else int(time.time())
        since = until - since_hours * 3600
        base = SampleQuery(gateway_id=gateway, node_num=num, kind=kind, since=since, until=until)
        total = await self._database.run(lambda conn: count_samples(conn, base))
        result = WatchHistoryResult(
            gateway=gateway,
            node=_node_id(num),
            name=name,
            watched=(gateway, num) in self._watched,
            since=_moment(since) or datetime.fromtimestamp(0, UTC),
            until=_moment(until) or datetime.fromtimestamp(0, UTC),
            total_samples=total,
        )
        if not result.watched and total == 0:
            result.note = (
                f"Node {_node_id(num)} is not on this gateway's watch list, so nothing is "
                "stored for it. Call watch_add to start storing what it sends."
            )
            return result

        if fields:
            wanted = [snake_case(field) for field in fields]
            rows = await self._database.run(
                lambda conn: query_samples(
                    conn, replace(base, limit=MAX_SCANNED_SAMPLES, newest_first=False)
                )
            )
            interval = interval_minutes or _interval_for(since, until)
            result.interval_minutes = interval
            result.series, result.summary = _series(rows, wanted, interval * 60)
            result.missing_fields = [
                field for field in wanted if field not in {s.field for s in result.summary}
            ]
            result.truncated = len(rows) >= MAX_SCANNED_SAMPLES
            return result

        rows = await self._database.run(
            lambda conn: query_samples(conn, replace(base, limit=limit))
        )
        result.samples = [
            SampleItem(
                time=_moment(row.time) or datetime.fromtimestamp(0, UTC),
                kind=row.kind,
                variant=row.variant,
                snr=row.rx_snr,
                rssi=row.rx_rssi,
                hops=row.hops,
                via_mqtt=row.via_mqtt,
                values=row.payload,
            )
            for row in rows
        ]
        result.truncated = total > len(rows)
        return result

    async def _resolve_stored(self, gateway: str, ref: str) -> tuple[int, str | None]:
        """Like _resolve, but a node that left the NodeDB can still be addressed."""
        explicit = _explicit_num(ref)
        if explicit is not None:
            lookup_status(self._statuses, gateway)
            names = await self._names({gateway})
            return explicit, names.get((gateway, explicit))
        try:
            return await self._resolve(gateway, ref)
        except ToolFailure as failure:
            if failure.code in {"node_not_found", "gateway_not_connected"}:
                raise ToolFailure(
                    failure.code,
                    failure.message,
                    hint="Pass the node id shown by watch_list, for example !a1b2c3d4.",
                ) from None
            raise

    async def _names(self, gateways: set[str]) -> dict[tuple[str, int], str | None]:
        names: dict[tuple[str, int], str | None] = {}
        for gateway in sorted(gateways):
            try:
                nodes, _ = await call_gateway(self._caller, gateway, snapshot_nodes)
            except ToolFailure:
                continue
            for node in nodes.values():
                if "num" in node:
                    names[(gateway, int(node["num"]))] = (node.get("user") or {}).get("longName")
        return names


def _interval_for(since: int, until: int) -> int:
    """Interval in minutes that fits the period into at most SERIES_POINTS points."""
    minutes = max(1, (until - since) // 60)
    return max(1, -(-minutes // SERIES_POINTS))


def _series(
    rows: list[SampleRecord], fields: list[str], bucket_seconds: int
) -> tuple[list[SeriesPoint], list[FieldSummary]]:
    """Group numeric values into intervals and summarise each field over all of them.

    Rows arrive oldest first. Only numeric values are usable: a field such as a
    routing error reason has no trend.
    """
    buckets: dict[int, dict[str, list[float]]] = {}
    overall: dict[str, list[float]] = {}
    for row in rows:
        start = row.time - row.time % bucket_seconds
        for field in fields:
            value = _numeric(row.payload.get(field))
            if value is None:
                continue
            buckets.setdefault(start, {}).setdefault(field, []).append(value)
            overall.setdefault(field, []).append(value)

    points = [
        SeriesPoint(
            time=datetime.fromtimestamp(start, UTC),
            values={
                field: round(sum(values) / len(values), 4)
                for field, values in sorted(items.items())
            },
        )
        for start, items in sorted(buckets.items())
    ]
    summaries = [
        FieldSummary(
            field=field,
            samples=len(values),
            min=min(values),
            max=max(values),
            average=round(sum(values) / len(values), 4),
            first=values[0],
            last=values[-1],
            change=round(values[-1] - values[0], 4),
        )
        for field, values in sorted(overall.items())
    ]
    return points[-MAX_SERIES_POINTS:], summaries


def _numeric(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value)


def _node_id(num: int) -> str:
    return f"!{num:08x}"


def _explicit_num(ref: str) -> int | None:
    """A !hex id, bare 8-digit hex or decimal node number, which needs no lookup."""
    text = ref.strip().removeprefix("!")
    if len(text) == 8:
        try:
            return int(text, 16)
        except ValueError:
            return None
    return int(text) if text.isdigit() else None


def _moment(value: int | None) -> datetime | None:
    return datetime.fromtimestamp(value, UTC) if value else None
