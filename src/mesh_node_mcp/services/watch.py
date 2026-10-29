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
from datetime import UTC, datetime
from typing import Any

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
from mesh_node_mcp.services.nodes import resolve_node, snake_case, snapshot_nodes
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    SampleRecord,
    WatchEntry,
    delete_watch_entries,
    delete_watch_entry,
    insert_sample,
    insert_watch_entry,
    list_watch_entries,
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

RECORDER_BUFFER = 1000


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
                except Exception:
                    logger.exception(
                        "failed to store a %s sample from %s", record.kind, record.gateway_id
                    )


def sample_from_packet(
    gateway_id: str, kind: str, packet: dict[str, Any], received_at: int
) -> SampleRecord | None:
    """Build a sample from a received packet, or None when it carries nothing.

    The time is when this service received the packet, not the packet's rxTime,
    for the same reason as messages: rxTime comes from the sending node's clock,
    which is often seconds off or never set.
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
    name: str | None = Field(default=None, description="Long name, when the node is in the NodeDB")
    label: str | None = Field(default=None, description="Note given when the node was added")
    since: datetime = Field(description="When the node was put on the list")
    samples: int = Field(description="Packets stored for this node")
    first_sample: datetime | None = None
    last_sample: datetime | None = None


class WatchListResult(BaseModel):
    entries: list[WatchEntryItem]
    retention_days: int = Field(description="How long samples are kept")
    kinds: list[str] = Field(description="Packet types stored for these nodes")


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
    ) -> None:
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
            num = await self._resolve_watched(gateway, node)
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

    async def list_entries(self, gateway: str | None = None) -> WatchListResult:
        if gateway is not None:
            lookup_status(self._statuses, gateway)
        stored = await self._database.run(lambda conn: list_watch_entries(conn, gateway_id=gateway))
        names = await self._names({entry.gateway_id for entry in stored})
        return WatchListResult(
            entries=[
                WatchEntryItem(
                    gateway=entry.gateway_id,
                    node=entry.node_id,
                    node_num=entry.node_num,
                    name=names.get((entry.gateway_id, entry.node_num)),
                    label=entry.label,
                    since=_moment(entry.created_at) or datetime.fromtimestamp(0, UTC),
                    samples=entry.samples,
                    first_sample=_moment(entry.first_sample),
                    last_sample=_moment(entry.last_sample),
                )
                for entry in stored
            ],
            retention_days=self._retention_days,
            kinds=sorted(set(SAMPLE_KINDS.values())),
        )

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

    async def _resolve_watched(self, gateway: str, ref: str) -> int:
        """Like _resolve, but a node that left the NodeDB can still be removed."""
        explicit = _explicit_num(ref)
        if explicit is not None:
            lookup_status(self._statuses, gateway)
            return explicit
        try:
            num, _ = await self._resolve(gateway, ref)
        except ToolFailure as failure:
            if failure.code in {"node_not_found", "gateway_not_connected"}:
                raise ToolFailure(
                    failure.code,
                    failure.message,
                    hint="Pass the node id shown by watch_list, for example !a1b2c3d4.",
                ) from None
            raise
        return num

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
