import base64
import time
from typing import Any

import anyio
import pytest
from meshtastic.protobuf import mesh_pb2, paxcount_pb2, portnums_pb2, telemetry_pb2

from mesh_node_mcp.config import RateLimitConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.gateway.models import ReadOnlyReason
from mesh_node_mcp.services.diagnostics import build_path
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import (
    GATEWAY_NUM,
    DirectCaller,
    FakeInterface,
    MessageFixture,
    connected_status,
    make_message_service,
)

RELAY = 0xA001
BASE = 0xA002
UNKNOWN = 0xFFFFFFFF


def fixture(iface: FakeInterface, **kwargs: Any) -> MessageFixture:
    reasons = kwargs.pop("read_only_reasons", None)
    return make_message_service(
        DirectCaller({"gw": iface}), [connected_status("gw", read_only_reasons=reasons)], **kwargs
    )


def reply(topic: str, request_id: int, from_num: int, **decoded: Any) -> MeshEvent:
    packet = {"from": from_num, "decoded": {"requestId": request_id, **decoded}}
    return MeshEvent("gw", f"meshtastic.receive.{topic}", {"packet": packet})


def respond_with(fx: MessageFixture, iface: FakeInterface, *events: Any) -> None:
    def on_send(packet_id: int, call: dict[str, Any]) -> None:
        for make in events:
            fx.acks.on_event(make(packet_id))

    iface.on_send = on_send


def run(coro_factory: Any) -> Any:
    async def scenario() -> Any:
        return await coro_factory()

    return anyio.run(scenario)


def test_telemetry_request_returns_metrics() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx,
        iface,
        lambda pid: reply("routing", pid, GATEWAY_NUM, routing={}),
        lambda pid: reply(
            "telemetry",
            pid,
            RELAY,
            telemetry={
                "time": 1,
                "environmentMetrics": {"temperature": 22.5, "barometricPressure": 1003.2},
                "raw": object(),
            },
        ),
    )

    result = run(
        lambda: fx.diagnostics.request_telemetry(
            "gw", "RR1", telemetry_type="environment", principal="desktop"
        )
    )

    call = iface.sent[0]
    assert call["destinationId"] == RELAY and call["wantResponse"] is True
    assert call["portNum"] == portnums_pb2.PortNum.TELEMETRY_APP
    request = call["data"]
    assert isinstance(request, telemetry_pb2.Telemetry)
    assert request.WhichOneof("variant") == "environment_metrics"

    assert result.outcome == "received"
    assert (result.node, result.node_name) == ("!0000a001", "Ridge Relay")
    assert result.metrics == {"temperature": 22.5, "barometric_pressure": 1003.2}
    result.model_dump_json()  # the SDK's protobuf object must not leak into the result

    entry = fx.database.run_sync(recent_audit)[0]
    assert (entry["action"], entry["outcome"], entry["principal"]) == (
        "telemetry_request",
        "success",
        "desktop",
    )


def test_telemetry_request_reports_routing_error() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx, iface, lambda pid: reply("routing", pid, RELAY, routing={"errorReason": "NO_RESPONSE"})
    )
    result = run(
        lambda: fx.diagnostics.request_telemetry("gw", "!0000a001", telemetry_type="power")
    )
    assert (result.outcome, result.error_reason, result.metrics) == ("failed", "NO_RESPONSE", None)
    assert fx.database.run_sync(recent_audit)[0]["outcome"] == "failure"


def test_telemetry_from_another_node_is_not_the_answer() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx, iface, lambda pid: reply("telemetry", pid, BASE, telemetry={"deviceMetrics": {}})
    )
    result = run(lambda: fx.diagnostics.request_telemetry("gw", "RR1", timeout_seconds=0.05))
    assert result.outcome == "no_response"


def test_request_uses_channel_the_node_was_heard_on() -> None:
    iface = FakeInterface()
    iface.nodes["!0000a002"]["channel"] = 3
    fx = fixture(iface)
    run(lambda: fx.diagnostics.request_telemetry("gw", "!0000a002", timeout_seconds=0.01))
    assert iface.sent[0]["channelIndex"] == 3


@pytest.mark.parametrize(
    ("node", "code"),
    [
        ("!a1b2c3d4", "invalid_argument"),
        ("nobody", "node_not_found"),
        ("Valley Base", "node_ambiguous"),
    ],
)
def test_invalid_targets_are_rejected_without_transmitting(node: str, code: str) -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    with pytest.raises(ToolFailure) as info:
        run(lambda: fx.diagnostics.traceroute("gw", node))
    assert info.value.code == code
    assert iface.sent == []
    assert fx.database.run_sync(recent_audit)[0]["outcome"] == "rejected"


def test_read_only_gateway_does_not_transmit() -> None:
    iface = FakeInterface()
    fx = fixture(iface, read_only_reasons=[ReadOnlyReason.GLOBAL])
    with pytest.raises(ToolFailure) as info:
        run(lambda: fx.diagnostics.request_telemetry("gw", "RR1"))
    assert info.value.code == "read_only" and iface.sent == []


def test_rate_limit_is_shared_with_messages() -> None:
    iface = FakeInterface()
    fx = fixture(iface, rate_limit=RateLimitConfig(burst=2, per_minute=1))
    run(lambda: fx.service.send("gw", "hi", wait_for_ack=False))
    run(lambda: fx.diagnostics.request_telemetry("gw", "RR1", timeout_seconds=0.01))
    with pytest.raises(ToolFailure) as info:
        run(lambda: fx.diagnostics.traceroute("gw", "RR1", timeout_seconds=0.01))
    assert info.value.code == "rate_limited"
    assert len(iface.sent) == 2


def test_traceroute_builds_both_directions() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx,
        iface,
        lambda pid: reply(
            "traceroute",
            pid,
            BASE,
            traceroute={
                "route": [RELAY],
                "snrTowards": [25, -34],
                "routeBack": [UNKNOWN],
                "snrBack": [-128, 18],
                "raw": object(),
            },
        ),
    )

    result = run(lambda: fx.diagnostics.traceroute("gw", "!0000a002"))

    call = iface.sent[0]
    assert call["portNum"] == portnums_pb2.PortNum.TRACEROUTE_APP
    assert call["hopLimit"] == 5  # the gateway's configured hop limit
    assert result.outcome == "received"
    assert [(h.node_id, h.name, h.snr_db) for h in result.towards] == [
        ("!a1b2c3d4", "Test Node", None),
        ("!0000a001", "Ridge Relay", 6.25),
        ("!0000a002", "Valley Base", -8.5),
    ]
    assert result.back is not None
    assert [(h.node_id, h.snr_db) for h in result.back] == [
        ("!0000a002", None),
        ("unknown", None),
        ("!a1b2c3d4", 4.5),
    ]
    assert fx.database.run_sync(recent_audit)[0]["action"] == "traceroute"


def test_traceroute_without_return_path() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx, iface, lambda pid: reply("traceroute", pid, RELAY, traceroute={"snrTowards": [40]})
    )
    result = run(lambda: fx.diagnostics.traceroute("gw", "RR1"))
    assert [(h.node_id, h.snr_db) for h in result.towards] == [
        ("!a1b2c3d4", None),
        ("!0000a001", 10.0),
    ]
    assert result.back is None


def test_build_path_tolerates_missing_snr() -> None:
    hops = build_path(1, [2, 3], 4, [8], {})
    assert [h.snr_db for h in hops] == [None, 2.0, None, None]


def _tool_schemas() -> dict[str, Any]:
    from mcp import Client

    from mesh_node_mcp.mcp.server import create_mcp_server
    from tests.fakes import make_services

    async def scenario() -> dict[str, Any]:
        async with Client(create_mcp_server(make_services())) as client:
            tools = (await client.list_tools()).tools
            return {tool.name: tool for tool in tools}

    return anyio.run(scenario)


@pytest.mark.parametrize(
    "name",
    [
        "telemetry_request",
        "traceroute",
        "nodeinfo_request",
        "position_request",
        "neighborinfo_request",
    ],
)
def test_request_tools_wait_about_35_seconds_by_default(name: str) -> None:
    # A reply that has not arrived after about 30 seconds practically never does.
    tool = _tool_schemas()[name]
    assert tool.input_schema["properties"]["timeout_seconds"]["default"] == 35
    assert "within 30 seconds" in " ".join((tool.description or "").split())


# --- user info, position and neighbor info requests -----------------------------

KEY_A = base64.b64encode(bytes(range(32))).decode()
KEY_B = base64.b64encode(bytes(range(1, 33))).decode()


def answer_user(fx: MessageFixture, iface: FakeInterface, user: dict[str, Any]) -> None:
    def on_send(packet_id: int, call: dict[str, Any]) -> None:
        # The SDK copies every NodeInfo into its NodeDB before publishing it.
        iface.nodesByNum[RELAY]["user"] = dict(user)
        fx.acks.on_event(reply("user", packet_id, RELAY, user={**user, "raw": object()}))

    iface.on_send = on_send


def test_nodeinfo_request_sends_the_gateways_own_user() -> None:
    iface = FakeInterface()
    iface.nodes[f"!{GATEWAY_NUM:08x}"]["user"]["publicKey"] = KEY_A
    fx = fixture(iface)
    answer_user(fx, iface, {"id": "!0000a001", "longName": "Ridge Relay", "publicKey": KEY_B})

    result = run(lambda: fx.diagnostics.request_nodeinfo("gw", "RR1", principal="desktop"))

    call = iface.sent[0]
    assert call["portNum"] == portnums_pb2.PortNum.NODEINFO_APP and call["wantResponse"]
    sent = call["data"]
    assert isinstance(sent, mesh_pb2.User)
    assert (sent.id, sent.long_name) == (f"!{GATEWAY_NUM:08x}", "Test Node")
    assert sent.public_key == base64.b64decode(KEY_A)
    assert result.outcome == "received"
    assert result.user is not None and result.user["long_name"] == "Ridge Relay"
    assert result.public_key_status == "new" and result.next_step is None
    result.model_dump_json()
    assert fx.database.run_sync(recent_audit)[0]["action"] == "nodeinfo_request"


def test_nodeinfo_request_flags_a_key_the_gateway_will_not_take() -> None:
    iface = FakeInterface()
    iface.nodes["!0000a001"]["user"]["publicKey"] = KEY_A
    stored = dict(iface.nodes["!0000a001"]["user"])
    fx = fixture(iface)
    answer_user(fx, iface, {"id": "!0000a001", "longName": "Renamed", "publicKey": KEY_B})

    result = run(lambda: fx.diagnostics.request_nodeinfo("gw", "RR1"))

    assert result.public_key_status == "differs"
    assert result.stored_public_key == KEY_A
    assert result.next_step is not None and "node_add" in result.next_step
    # The firmware dropped this NodeInfo, so the SDK copy goes back to what it keeps.
    assert iface.nodesByNum[RELAY]["user"] == stored


def test_nodeinfo_request_with_the_same_key() -> None:
    iface = FakeInterface()
    iface.nodes["!0000a001"]["user"]["publicKey"] = KEY_A
    fx = fixture(iface)
    answer_user(fx, iface, {"id": "!0000a001", "longName": "Renamed", "publicKey": KEY_A})

    result = run(lambda: fx.diagnostics.request_nodeinfo("gw", "RR1"))

    assert (result.public_key_status, result.stored_public_key) == ("same", None)
    assert iface.nodesByNum[RELAY]["user"]["longName"] == "Renamed"


def test_nodeinfo_request_skipped_by_the_node_is_no_response() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    result = run(lambda: fx.diagnostics.request_nodeinfo("gw", "RR1", timeout_seconds=0.01))
    assert (result.outcome, result.user, result.public_key_status) == ("no_response", None, None)


def test_nodeinfo_request_accepts_a_node_the_gateway_has_not_stored() -> None:
    iface = FakeInterface()
    fx = fixture(iface)

    result = run(lambda: fx.diagnostics.request_nodeinfo("gw", "!0badcafe", timeout_seconds=0.01))

    call = iface.sent[0]
    assert (call["destinationId"], call["channelIndex"]) == (0x0BADCAFE, 0)
    assert (result.node, result.outcome) == ("!0badcafe", "no_response")
    with pytest.raises(ToolFailure) as unknown_name:
        run(lambda: fx.diagnostics.request_nodeinfo("gw", "Nobody"))
    assert unknown_name.value.code == "node_not_found"
    with pytest.raises(ToolFailure):
        run(lambda: fx.diagnostics.request_telemetry("gw", "!0badcafe"))


def test_position_request_carries_only_the_time() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx,
        iface,
        lambda pid: reply(
            "position",
            pid,
            RELAY,
            position={
                "latitudeI": 250300000,
                "longitudeI": 1215600000,
                "latitude": 25.03,
                "longitude": 121.56,
                "altitude": 40,
                "time": 1_789_600_000,
                "precisionBits": 13,
                "raw": object(),
            },
        ),
    )

    result = run(lambda: fx.diagnostics.request_position("gw", "RR1"))

    call = iface.sent[0]
    assert call["portNum"] == portnums_pb2.PortNum.POSITION_APP
    assert call["priority"] == mesh_pb2.MeshPacket.Priority.BACKGROUND
    sent = call["data"]
    assert isinstance(sent, mesh_pb2.Position)
    assert [f.name for f, _ in sent.ListFields()] == ["time"]
    assert abs(sent.time - time.time()) < 5
    assert result.position == {
        "latitude": 25.03,
        "longitude": 121.56,
        "altitude": 40,
        "time": 1_789_600_000,
        "precision_bits": 13,
    }
    assert result.precision_bits == 13
    assert fx.database.run_sync(recent_audit)[0]["action"] == "position_request"


def test_neighborinfo_request_names_the_neighbors() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx,
        iface,
        lambda pid: reply(
            "neighborinfo",
            pid,
            BASE,
            neighborinfo={
                "nodeId": BASE,
                "nodeBroadcastIntervalSecs": 900,
                "neighbors": [{"nodeId": RELAY, "snr": 5.5}, {"nodeId": 0xC0FFEE, "snr": -3.0}],
            },
        ),
    )

    result = run(lambda: fx.diagnostics.request_neighborinfo("gw", "!0000a002"))

    call = iface.sent[0]
    assert call["portNum"] == portnums_pb2.PortNum.NEIGHBORINFO_APP and call["wantResponse"]
    assert result.broadcast_interval_seconds == 900
    assert result.neighbors is not None
    assert [(n.node_id, n.name, n.snr_db) for n in result.neighbors] == [
        ("!0000a001", "Ridge Relay", 5.5),
        ("!00c0ffee", None, -3.0),
    ]


def test_neighborinfo_request_to_a_node_without_the_module() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx, iface, lambda pid: reply("routing", pid, RELAY, routing={"errorReason": "NO_RESPONSE"})
    )
    result = run(lambda: fx.diagnostics.request_neighborinfo("gw", "RR1"))
    assert (result.outcome, result.error_reason, result.neighbors) == (
        "failed",
        "NO_RESPONSE",
        None,
    )


def test_health_telemetry_request() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx,
        iface,
        lambda pid: reply(
            "telemetry", pid, RELAY, telemetry={"healthMetrics": {"heartBpm": 61, "spO2": 98}}
        ),
    )
    result = run(lambda: fx.diagnostics.request_telemetry("gw", "RR1", telemetry_type="health"))
    assert iface.sent[0]["data"].WhichOneof("variant") == "health_metrics"
    assert result.metrics == {"heart_bpm": 61, "sp_o2": 98}


def test_pax_request_uses_the_paxcounter_port() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    respond_with(
        fx,
        iface,
        lambda pid: reply("paxcounter", pid, RELAY, paxcounter={"wifi": 12, "ble": 30}),
    )
    result = run(lambda: fx.diagnostics.request_telemetry("gw", "RR1", telemetry_type="pax"))
    call = iface.sent[0]
    assert call["portNum"] == portnums_pb2.PortNum.PAXCOUNTER_APP
    assert isinstance(call["data"], paxcount_pb2.Paxcount)
    assert (result.telemetry_type, result.metrics) == ("pax", {"wifi": 12, "ble": 30})


@pytest.mark.parametrize("method", ["request_nodeinfo", "request_position", "request_neighborinfo"])
def test_new_requests_follow_the_shared_rules(method: str) -> None:
    iface = FakeInterface()
    fx = fixture(iface, read_only_reasons=[ReadOnlyReason.GLOBAL])
    with pytest.raises(ToolFailure) as info:
        run(lambda: getattr(fx.diagnostics, method)("gw", "RR1"))
    assert info.value.code == "read_only" and iface.sent == []

    iface = FakeInterface()
    fx = fixture(iface, rate_limit=RateLimitConfig(burst=1, per_minute=1))
    run(lambda: fx.service.send("gw", "hi", wait_for_ack=False))
    with pytest.raises(ToolFailure) as info:
        run(lambda: getattr(fx.diagnostics, method)("gw", "RR1", timeout_seconds=0.01))
    assert info.value.code == "rate_limited" and len(iface.sent) == 1
