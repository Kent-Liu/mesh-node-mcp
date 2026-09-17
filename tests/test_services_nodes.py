from datetime import UTC, datetime

import anyio
import pytest

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.services.nodes import NodeService, resolve_node
from tests.fakes import GATEWAY_NUM, NOW_EPOCH, DirectCaller, FakeInterface, build_nodes

NOW = datetime.fromtimestamp(NOW_EPOCH, UTC)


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
    assert info.device_metrics.battery_level == 101
    assert info.position is not None
    assert info.position.latitude == 25.03
    assert info.has_wifi is True
    assert info.can_shutdown is False
    assert info.reboot_count == 42
    assert info.nodedb_size == 4


def test_list_nodes_sorted_by_last_heard() -> None:
    async def scenario():
        return await service().list_nodes("gw", now=NOW)

    result = anyio.run(scenario)
    assert [n.id for n in result.nodes] == ["!a1b2c3d4", "!0000a001", "!0000a002", "!0000a003"]
    assert result.total_matching == result.returned == 4
    gateway, relay, base, _ = result.nodes
    assert gateway.is_gateway and not relay.is_gateway
    assert relay.is_favorite and relay.hops_away == 0 and relay.snr == 6.25
    assert relay.role == "CLIENT"  # omitted in the NodeDB when it is the default
    assert base.role == "ROUTER"
    assert relay.last_heard == datetime.fromtimestamp(NOW_EPOCH - 300, UTC)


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
        return await service().list_nodes("gw", now=NOW, **kwargs)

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
