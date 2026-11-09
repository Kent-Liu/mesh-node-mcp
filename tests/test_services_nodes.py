from datetime import UTC, datetime

import anyio
import pytest

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.services.nodes import (
    HeardTracker,
    NodeBrief,
    NodeDetail,
    NodeService,
    resolve_node,
)
from tests.fakes import GATEWAY_NUM, NOW_EPOCH, DirectCaller, FakeInterface, build_nodes

NOW = datetime.fromtimestamp(NOW_EPOCH, UTC)


def full_rows(nodes: list[NodeDetail | NodeBrief]) -> list[NodeDetail]:
    rows = [n for n in nodes if isinstance(n, NodeDetail)]
    assert len(rows) == len(nodes)
    return rows


def service() -> NodeService:
    return NodeService(DirectCaller({"gw": FakeInterface()}))


def test_gateway_info() -> None:
    info = anyio.run(service().gateway_info, "gw")
    assert info.node.id == "!a1b2c3d4"
    assert info.node.firmware_version == "2.7.15.567b8ea"
    assert info.lora.region == "TW"
    assert info.lora.modem_preset == "MEDIUM_FAST"
    assert info.lora.hop_limit == 5
    assert info.device_metrics is not None
    assert info.device_metrics.external_power is True
    assert info.position is not None
    assert info.position.latitude == 25.03
    assert info.has_wifi is True
    assert info.can_shutdown is False
    assert info.reboot_count == 42
    assert info.nodedb_size == 4


def test_list_nodes_sorted_by_last_heard() -> None:
    async def scenario():
        return await service().list_nodes("gw", now=NOW, include_self=True, detail="full")

    result = anyio.run(scenario)
    assert [n.id for n in result.nodes] == ["!a1b2c3d4", "!0000a001", "!0000a002", "!0000a003"]
    assert result.total_matching == result.returned == 4
    gateway, relay, base, _ = full_rows(result.nodes)
    assert gateway.is_gateway and not relay.is_gateway
    assert relay.is_favorite and relay.hops_away == 0 and relay.snr == 6.25
    assert relay.role == "CLIENT"  # omitted in the NodeDB when it is the default
    assert base.role == "ROUTER"
    assert relay.last_heard == datetime.fromtimestamp(NOW_EPOCH - 300, UTC)


def list_with(iface: FakeInterface) -> dict[str, NodeDetail]:
    async def scenario():
        return await NodeService(DirectCaller({"gw": iface})).list_nodes(
            "gw", now=NOW, include_self=True, detail="full"
        )

    return {n.id: n for n in full_rows(anyio.run(scenario).nodes)}


def test_via_mqtt_comes_from_the_nodedb_until_a_packet_is_received() -> None:
    iface = FakeInterface()
    iface.nodes["!0000a002"]["viaMqtt"] = True
    nodes = list_with(iface)
    assert nodes["!0000a002"].via_mqtt is True
    assert nodes["!0000a001"].via_mqtt is False


def test_latest_packet_overrides_hops_away() -> None:
    iface = FakeInterface()
    iface.nodes["!0000a001"]["lastReceived"] = {"from": 0xA001, "hopStart": 3, "hopLimit": 1}
    # Converted packets omit zero fields: hop limit 0 means every hop was used.
    iface.nodes["!0000a002"]["lastReceived"] = {"from": 0xA002, "hopStart": 4}
    nodes = list_with(iface)
    assert nodes["!0000a001"].hops_away == 2
    assert nodes["!0000a002"].hops_away == 4


def test_latest_packet_overrides_via_mqtt() -> None:
    iface = FakeInterface()
    iface.nodes["!0000a001"]["lastReceived"] = {"from": 0xA001, "viaMqtt": True}
    # Converted packets omit false fields: this one did not come through MQTT.
    iface.nodes["!0000a002"]["viaMqtt"] = True
    iface.nodes["!0000a002"]["lastReceived"] = {"from": 0xA002}
    nodes = list_with(iface)
    assert nodes["!0000a001"].via_mqtt is True
    assert nodes["!0000a002"].via_mqtt is False


@pytest.mark.parametrize(
    "packet",
    [
        {"from": 0xA002, "hopLimit": 3},  # sender firmware too old to set hop_start
        {"from": 0xA002, "hopStart": 2, "hopLimit": 5},  # inconsistent header
    ],
)
def test_packet_without_usable_hop_count_keeps_nodedb_hops(packet: dict) -> None:
    iface = FakeInterface()
    iface.nodes["!0000a002"]["lastReceived"] = packet
    assert list_with(iface)["!0000a002"].hops_away == 2


def hear_unnamed(iface: FakeInterface, num: int, packet: dict) -> None:
    """Store a node the way the SDK does when its first packet is not a NodeInfo.

    The entry goes into nodesByNum only, with a made-up user.
    """
    node_id = f"!{num:08x}"
    iface.nodesByNum[num] = {
        "num": num,
        "user": {
            "id": node_id,
            "longName": f"Meshtastic {node_id[-4:]}",
            "shortName": node_id[-4:],
            "hwModel": "UNSET",
        },
        "lastReceived": packet,
        "lastHeard": packet.get("rxTime"),
        "snr": packet.get("rxSnr"),
    }


def test_nodes_heard_without_nodeinfo_are_listed() -> None:
    iface = FakeInterface()
    packet = {"from": 0xB001, "rxTime": NOW_EPOCH - 30, "rxSnr": 4.5, "hopStart": 3, "hopLimit": 2}
    hear_unnamed(iface, 0xB001, packet)
    result = anyio.run(
        lambda: NodeService(DirectCaller({"gw": iface})).list_nodes(
            "gw", now=NOW, include_self=True
        )
    )
    assert result.total_matching == 5
    node = next(n for n in result.nodes if n.id == "!0000b001")
    assert node.hops_away == 1 and node.snr == 4.5
    assert node.last_heard == datetime.fromtimestamp(NOW_EPOCH - 30, UTC)


def test_made_up_names_of_unnamed_nodes_are_dropped() -> None:
    iface = FakeInterface()
    hear_unnamed(iface, 0xB001, {"from": 0xB001})
    node = list_with(iface)["!0000b001"]
    assert node.long_name is None and node.short_name is None and node.hw_model is None


def test_unnamed_nodes_resolve_by_id() -> None:
    iface = FakeInterface()
    hear_unnamed(iface, 0xB001, {"from": 0xB001})
    service = NodeService(DirectCaller({"gw": iface}))
    snapshot = anyio.run(service.telemetry, "gw", "!0000b001")
    assert snapshot.node.num == 0xB001
    assert anyio.run(service.gateway_info, "gw").nodedb_size == 5


@pytest.mark.parametrize(
    ("kwargs", "expected_ids", "total"),
    [
        ({"favorites_only": True}, ["!0000a001"], 1),
        ({"heard_within_minutes": 60}, ["!a1b2c3d4", "!0000a001"], 2),
        ({"name_contains": "valley"}, ["!0000a002", "!0000a003"], 2),
        ({"name_contains": "a001"}, ["!0000a001"], 1),
        ({"limit": 2}, ["!a1b2c3d4", "!0000a001"], 4),
    ],
)
def test_list_nodes_filters(kwargs: dict, expected_ids: list[str], total: int) -> None:
    async def scenario():
        return await service().list_nodes("gw", now=NOW, include_self=True, **kwargs)

    result = anyio.run(scenario)
    assert [n.id for n in result.nodes] == expected_ids
    assert result.total_matching == total


def test_telemetry_snapshot_uses_snake_case() -> None:
    async def scenario():
        return await service().telemetry("gw", "RR1")

    snapshot = anyio.run(scenario)
    assert snapshot.node.id == "!0000a001"
    assert snapshot.device_metrics == {"battery_level": 87, "voltage": 4.05}
    assert snapshot.environment_metrics == {"temperature": 21.5, "relative_humidity": 64.0}
    assert snapshot.power_metrics is None


@pytest.mark.parametrize(
    "ref", ["!0000a001", "0000a001", "0000A001", str(0xA001), "Ridge Relay", "rr1"]
)
def test_resolve_node_accepts_many_forms(ref: str) -> None:
    assert resolve_node(build_nodes(GATEWAY_NUM), ref)["num"] == 0xA001


def test_resolve_node_ambiguous_name() -> None:
    with pytest.raises(ToolFailure) as info:
        resolve_node(build_nodes(GATEWAY_NUM), "valley base")
    assert info.value.code == "node_ambiguous"
    assert "!0000a002" in info.value.message and "!0000a003" in info.value.message


def test_resolve_node_not_found() -> None:
    with pytest.raises(ToolFailure) as info:
        resolve_node(build_nodes(GATEWAY_NUM), "!ffffffff")
    assert info.value.code == "node_not_found"


def test_snapshot_is_independent_of_live_nodedb() -> None:
    iface = FakeInterface()

    async def scenario():
        return await NodeService(DirectCaller({"gw": iface})).list_nodes("gw", now=NOW)

    result = anyio.run(scenario)
    iface.nodes["!0000a001"]["user"]["longName"] = "Renamed"
    assert any(n.long_name == "Ridge Relay" for n in result.nodes)


def heard_event(topic: str, packet: dict, gateway: str = "gw") -> MeshEvent:
    return MeshEvent(gateway, f"meshtastic.receive.{topic}", {"packet": packet})


def list_heard(iface: FakeInterface, tracker: HeardTracker) -> dict[str, NodeBrief]:
    async def scenario():
        return await NodeService(DirectCaller({"gw": iface}), tracker).list_nodes("gw", now=NOW)

    return {n.id: n for n in anyio.run(scenario).nodes}


def test_any_packet_refreshes_last_heard_and_signal() -> None:
    # The SDK updates lastHeard, snr and lastReceived only for text and NodeInfo.
    tracker = HeardTracker()
    packet = {
        "from": 0xA002,
        "rxTime": NOW_EPOCH - 10,
        "rxSnr": -7.5,
        "hopStart": 5,
        "hopLimit": 4,
        "viaMqtt": True,
    }
    tracker.on_event(heard_event("position", packet))
    node = list_heard(FakeInterface(), tracker)["!0000a002"]
    assert node.last_heard == datetime.fromtimestamp(NOW_EPOCH - 10, UTC)
    assert node.snr == -7.5 and node.hops_away == 1 and node.via_mqtt is True


def test_heard_packet_moves_node_up_the_list() -> None:
    tracker = HeardTracker()
    tracker.on_event(heard_event("telemetry", {"from": 0xA003, "rxTime": NOW_EPOCH + 5}))
    nodes = list(list_heard(FakeInterface(), tracker))
    assert nodes[0] == "!0000a003"


def test_packet_without_hop_count_or_snr_keeps_earlier_values() -> None:
    tracker = HeardTracker()
    first = {"from": 0xA002, "rxTime": NOW_EPOCH - 20, "rxSnr": 3.0, "hopStart": 3, "hopLimit": 3}
    tracker.on_event(heard_event("position", first))
    tracker.on_event(heard_event("telemetry", {"from": 0xA002, "rxTime": NOW_EPOCH - 10}))
    node = list_heard(FakeInterface(), tracker)["!0000a002"]
    assert node.last_heard == datetime.fromtimestamp(NOW_EPOCH - 10, UTC)
    assert node.hops_away == 0 and node.snr == 3.0


def test_packet_without_rx_time_uses_the_service_clock() -> None:
    tracker = HeardTracker(clock=lambda: NOW_EPOCH - 5)
    tracker.on_event(heard_event("position", {"from": 0xA003}))
    node = list_heard(FakeInterface(), tracker)["!0000a003"]
    assert node.last_heard == datetime.fromtimestamp(NOW_EPOCH - 5, UTC)


def test_newer_nodedb_entry_wins_over_older_tracked_packet() -> None:
    # After a reconnect the NodeDB carries what the node heard while the service was away.
    tracker = HeardTracker()
    tracker.on_event(heard_event("position", {"from": 0xA001, "rxTime": NOW_EPOCH - 3600}))
    relay = list_heard(FakeInterface(), tracker)["!0000a001"]
    assert relay.last_heard == datetime.fromtimestamp(NOW_EPOCH - 300, UTC)
    assert relay.snr == 6.25


def test_telemetry_snapshot_uses_tracked_packet() -> None:
    tracker = HeardTracker()
    tracker.on_event(heard_event("telemetry", {"from": 0xA001, "rxTime": NOW_EPOCH, "rxSnr": 1.5}))
    service = NodeService(DirectCaller({"gw": FakeInterface()}), tracker)
    snapshot = anyio.run(service.telemetry, "gw", "!0000a001")
    assert snapshot.node.snr == 1.5


def test_tracker_ignores_other_events_and_gateways() -> None:
    tracker = HeardTracker()
    tracker.on_event(MeshEvent("gw", "meshtastic.node.updated", {"packet": {"from": 0xA003}}))
    tracker.on_event(heard_event("position", {"from": 0xA003, "rxTime": NOW_EPOCH}, "other"))
    tracker.on_event(heard_event("position", {"rxTime": NOW_EPOCH}))
    assert list_heard(FakeInterface(), tracker)["!0000a003"].last_heard != NOW


def test_removed_gateway_is_forgotten() -> None:
    tracker = HeardTracker()
    tracker.on_event(heard_event("position", {"from": 0xA003, "rxTime": NOW_EPOCH}))
    anyio.run(tracker.forget_gateway, "gw")
    assert list_heard(FakeInterface(), tracker)["!0000a003"].last_heard != NOW


def test_tracker_keeps_the_most_recently_heard_nodes() -> None:
    tracker = HeardTracker(max_nodes=2)
    for num in (0xA001, 0xA002, 0xA003):
        tracker.on_event(heard_event("position", {"from": num, "rxTime": NOW_EPOCH}))
    tracker.on_event(heard_event("position", {"from": 0xA002, "rxTime": NOW_EPOCH}))
    tracker.on_event(heard_event("position", {"from": 0xB001, "rxTime": NOW_EPOCH}))
    assert set(tracker.snapshot("gw")) == {0xA002, 0xB001}


def listed(**kwargs):
    async def scenario():
        return await service().list_nodes("gw", now=NOW, **kwargs)

    return anyio.run(scenario)


def test_gateway_node_is_left_out_unless_asked_for() -> None:
    assert [n.id for n in listed().nodes] == ["!0000a001", "!0000a002", "!0000a003"]
    assert listed().total_matching == 3
    assert "!a1b2c3d4" in [n.id for n in listed(include_self=True).nodes]


def test_compact_rows_leave_out_position_and_hardware() -> None:
    row = listed().nodes[0].model_dump()
    assert {"position", "hw_model", "is_ignored", "num", "is_gateway"}.isdisjoint(row)
    assert row["id"] == "!0000a001" and row["battery_percent"] == 87


def test_full_rows_carry_everything() -> None:
    row = listed(detail="full", include_self=True).nodes[0].model_dump()
    assert row["position"]["latitude"] == 25.03
    assert row["hw_model"] == "SEEED_XIAO_S3" and row["is_gateway"] is True
    assert row["num"] == GATEWAY_NUM


def test_external_power_is_not_a_percentage() -> None:
    gateway = listed(include_self=True).nodes[0]
    assert gateway.battery_percent is None and gateway.external_power is True
    relay = next(n for n in listed().nodes if n.id == "!0000a001")
    assert relay.battery_percent == 87 and relay.external_power is False
    unknown = next(n for n in listed().nodes if n.id == "!0000a002")
    assert unknown.battery_percent is None and unknown.external_power is False


def test_gateway_info_reports_external_power_the_same_way() -> None:
    metrics = anyio.run(service().gateway_info, "gw").device_metrics
    assert metrics is not None
    assert metrics.battery_percent is None and metrics.external_power is True


def test_counts_describe_the_last_packet_path() -> None:
    iface = FakeInterface()
    iface.nodes["!0000a001"]["lastReceived"] = {"from": 0xA001, "viaMqtt": True}

    async def scenario():
        return await NodeService(DirectCaller({"gw": iface})).list_nodes("gw", now=NOW)

    counts = anyio.run(scenario).counts
    assert (counts.last_packet_radio, counts.last_packet_mqtt) == (2, 1)
    assert counts.window_lora_only is None  # no arrival index in this service


def test_filter_on_the_last_packet_path() -> None:
    iface = FakeInterface()
    iface.nodes["!0000a001"]["lastReceived"] = {"from": 0xA001, "viaMqtt": True}

    async def scenario(flag: bool):
        return await NodeService(DirectCaller({"gw": iface})).list_nodes(
            "gw", now=NOW, last_packet_via_mqtt=flag
        )

    assert [n.id for n in anyio.run(scenario, True).nodes] == ["!0000a001"]
    assert [n.id for n in anyio.run(scenario, False).nodes] == ["!0000a002", "!0000a003"]


def test_counts_cover_all_matches_not_just_the_returned_rows() -> None:
    result = listed(limit=1)
    assert result.returned == 1 and result.total_matching == 3
    assert result.counts.last_packet_radio == 3


def test_telemetry_reports_when_each_group_was_received() -> None:
    tracker = HeardTracker()
    telemetry = {"environmentMetrics": {"temperature": 22.0}}
    tracker.on_event(
        heard_event(
            "telemetry",
            {"from": 0xA001, "rxTime": NOW_EPOCH - 5, "decoded": {"telemetry": telemetry}},
        )
    )
    service = NodeService(DirectCaller({"gw": FakeInterface()}), tracker)
    snapshot = anyio.run(service.telemetry, "gw", "!0000a001")
    assert snapshot.updated_at == {
        "environment_metrics": datetime.fromtimestamp(NOW_EPOCH - 5, UTC)
    }


def test_telemetry_without_tracked_packets_has_no_times() -> None:
    snapshot = anyio.run(service().telemetry, "gw", "!0000a001")
    assert snapshot.updated_at == {}
