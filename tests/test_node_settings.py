import base64
from typing import Any

import anyio
import pytest
from mcp import Client
from meshtastic.protobuf import admin_pb2, config_pb2, portnums_pb2

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.admin import send_admin
from mesh_node_mcp.services.node_settings import OWNER_RESTART_WARNING, WRITABLE_CONFIG_SECTIONS
from mesh_node_mcp.services.operations import OperationStatus
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import (
    GATEWAY_NUM,
    WIFI_PSK,
    DirectCaller,
    FakeInterface,
    answer_admin,
    connected_status,
    make_fixture,
)


class Setup:
    def __init__(self, *, transport: str = "tcp", read_only: bool = False) -> None:
        self.iface = FakeInterface()
        status = connected_status("gw", read_only_reasons=["gateway_config"] if read_only else None)
        status = status.model_copy(update={"transport": transport})
        self.services, self.fixture = make_fixture(DirectCaller({"gw": self.iface}), [status])
        self.settings = self.services.settings

    def run(self, method: str, *args: Any, **kwargs: Any) -> Any:
        async def scenario() -> Any:
            return await getattr(self.settings, method)(*args, principal="desktop", **kwargs)

        return anyio.run(scenario)

    def audit(self) -> list[dict[str, Any]]:
        return self.fixture.database.run_sync(recent_audit)


# --- admin sender ---------------------------------------------------------------


def test_admin_message_goes_to_own_node_with_ack_and_response() -> None:
    iface = FakeInterface()
    packet_id, own = send_admin(iface, admin_pb2.AdminMessage(remove_fixed_position=True))
    call = iface.sent[0]
    assert own == GATEWAY_NUM and packet_id == 0x1000
    assert call["destinationId"] == GATEWAY_NUM
    assert call["portNum"] == portnums_pb2.PortNum.ADMIN_APP
    assert call["wantAck"] is True and call["wantResponse"] is True
    assert call["channelIndex"] == 0


def test_admin_uses_legacy_admin_channel_when_present() -> None:
    iface = FakeInterface()
    iface.localNode.channels[2].settings.name = "admin"

    send_admin(iface, admin_pb2.AdminMessage(remove_fixed_position=True))
    assert iface.sent[0]["channelIndex"] == 2


def test_rejected_command_is_reported_and_audited() -> None:
    s = Setup()
    answer_admin(s.iface, s.fixture.acks, error="NOT_AUTHORIZED")
    with pytest.raises(ToolFailure) as info:
        s.run("set_owner", "gw", long_name="New", short_name=None, is_unmessagable=None)
    assert info.value.code == "node_rejected" and "NOT_AUTHORIZED" in info.value.message
    assert s.audit()[0]["outcome"] == "rejected"
    # The in-memory copy is only updated after the node accepted the change.
    assert s.iface.getMyNodeInfo()["user"]["longName"] == "Test Node"  # type: ignore[index]


def test_missing_ack_is_not_a_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("mesh_node_mcp.services.admin.ACK_TIMEOUT_SECONDS", 0.05)
    s = Setup()
    answer_admin(s.iface, s.fixture.acks, silent=True)
    result = s.run("set_owner", "gw", long_name="New", short_name=None, is_unmessagable=None)
    assert result.status is OperationStatus.APPLIED
    assert result.detail == {"admin_messages_sent": 1, "admin_messages_acknowledged": 0}
    # The command is repeated once before giving up on a reply.
    assert len(s.iface.admin_messages) == 2


def test_command_lost_once_is_resent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("mesh_node_mcp.services.admin.ACK_TIMEOUT_SECONDS", 0.05)
    s = Setup()
    answer = s.iface.on_send
    calls: list[int] = []

    def lose_first(packet_id: int, call: dict[str, Any]) -> None:
        calls.append(packet_id)
        if len(calls) > 1 and answer is not None:
            answer(packet_id, call)

    s.iface.on_send = lose_first
    result = s.run("set_owner", "gw", long_name="New", short_name=None, is_unmessagable=None)
    assert result.detail == {"admin_messages_sent": 1, "admin_messages_acknowledged": 1}
    assert len(calls) == 2


# --- owner ----------------------------------------------------------------------


def test_set_owner_sends_only_given_names_and_updates_nodedb() -> None:
    s = Setup()
    result = s.run(
        "set_owner", "gw", long_name=" Base Camp ", short_name="BC", is_unmessagable=None
    )
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE
    assert [(c.path, c.current, c.new) for c in result.changes] == [
        ("owner.long_name", "Test Node", "Base Camp"),
        ("owner.short_name", "TN", "BC"),
    ]
    user = s.iface.admin_messages[0].set_owner
    assert (user.long_name, user.short_name, user.is_licensed) == ("Base Camp", "BC", False)
    assert not user.HasField("is_unmessagable")
    own = s.iface.getMyNodeInfo()["user"]  # type: ignore[index]
    assert (own["longName"], own["shortName"]) == ("Base Camp", "BC")
    assert result.detail == {"admin_messages_sent": 1, "admin_messages_acknowledged": 1}
    assert result.warnings == [OWNER_RESTART_WARNING]
    assert s.audit()[0]["outcome"] == "success"


def test_set_owner_keeps_licensed_mode() -> None:
    s = Setup()
    s.iface.getMyNodeInfo()["user"]["isLicensed"] = True  # type: ignore[index]
    s.run("set_owner", "gw", long_name="Ham Station", short_name=None, is_unmessagable=None)
    assert s.iface.admin_messages[0].set_owner.is_licensed is True


def test_set_owner_same_values_is_no_change() -> None:
    s = Setup()
    result = s.run("set_owner", "gw", long_name="Test Node", short_name="TN", is_unmessagable=None)
    assert result.status is OperationStatus.NO_CHANGE
    assert s.iface.sent == [] and s.audit() == []


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"long_name": None, "short_name": None, "is_unmessagable": None}, "at least one"),
        ({"long_name": "   ", "short_name": None, "is_unmessagable": None}, "empty"),
        ({"long_name": None, "short_name": "ABCDE", "is_unmessagable": None}, "at most 4"),
        ({"long_name": "x" * 40, "short_name": None, "is_unmessagable": None}, "at most 39"),
    ],
)
def test_set_owner_validation(kwargs: dict[str, Any], message: str) -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("set_owner", "gw", **kwargs)
    assert info.value.code == "invalid_argument" and message in info.value.message
    assert s.iface.sent == []
    assert s.audit()[0]["outcome"] == "rejected"


def test_short_name_limit_counts_utf8_bytes() -> None:
    s = Setup()
    s.run("set_owner", "gw", long_name=None, short_name="📡", is_unmessagable=None)
    with pytest.raises(ToolFailure):
        s.run("set_owner", "gw", long_name=None, short_name="📡📡", is_unmessagable=None)


def test_read_only_gateway_refuses_writes() -> None:
    s = Setup(read_only=True)
    with pytest.raises(ToolFailure) as info:
        s.run("set_owner", "gw", long_name="New", short_name=None, is_unmessagable=None)
    assert info.value.code == "read_only" and s.iface.sent == []


# --- config sections ------------------------------------------------------------


def test_plain_config_change_applies_without_confirmation() -> None:
    s = Setup()
    result = s.run("set_config", "gw", "lora", {"hop_limit": 3, "tx_power": 14})
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE
    assert [(c.path, c.current, c.new) for c in result.changes] == [("lora.hop_limit", 5, 3)]
    assert result.warnings
    sent = s.iface.admin_messages[0].set_config.lora
    # The whole section is sent, with untouched fields at their current values.
    assert (sent.hop_limit, sent.region, sent.tx_power) == (3, config_pb2.Config.LoRaConfig.TW, 14)
    assert s.iface.localNode.localConfig.lora.hop_limit == 3


def test_enum_names_and_camel_case_are_accepted() -> None:
    s = Setup()
    result = s.run(
        "set_config", "gw", "device", {"role": "ROUTER_LATE", "nodeInfoBroadcastSecs": 7200}
    )
    assert {c.path for c in result.changes} == {"device.role", "device.node_info_broadcast_secs"}
    assert s.iface.localNode.localConfig.device.role == config_pb2.Config.DeviceConfig.ROUTER_LATE


def test_radio_change_requires_confirmation_bound_to_the_preview() -> None:
    s = Setup()
    preview = s.run("set_config", "gw", "lora", {"modem_preset": "LONG_FAST", "hop_limit": 4})
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    assert preview.risk is Risk.DANGEROUS and "lora.modem_preset" in preview.summary
    assert s.iface.sent == []

    # The node changed in between: the approved preview no longer describes the change.
    s.iface.localNode.localConfig.lora.hop_limit = 6
    with pytest.raises(ToolFailure) as info:
        s.run(
            "set_config",
            "gw",
            "lora",
            {"modem_preset": "LONG_FAST", "hop_limit": 4},
            confirmation_code=preview.confirmation_code,
        )
    assert info.value.code == "confirmation_mismatch" and s.iface.sent == []

    preview = s.run("set_config", "gw", "lora", {"hop_limit": 4, "modem_preset": "LONG_FAST"})
    applied = s.run(
        "set_config",
        "gw",
        "lora",
        {"modem_preset": "LONG_FAST", "hop_limit": 4},
        confirmation_code=preview.confirmation_code,
    )
    assert applied.status is OperationStatus.APPLIED
    assert s.iface.localNode.localConfig.lora.modem_preset == config_pb2.Config.LoRaConfig.LONG_FAST


def test_config_already_matching_is_no_change() -> None:
    s = Setup()
    result = s.run("set_config", "gw", "lora", {"hop_limit": 5, "region": "TW"})
    assert result.status is OperationStatus.NO_CHANGE and "already" in result.summary
    assert s.iface.sent == []


def test_setting_a_dangerous_field_to_its_current_value_is_not_dangerous() -> None:
    s = Setup()
    result = s.run("set_config", "gw", "lora", {"region": "TW", "hop_limit": 2})
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE


def test_link_fields_depend_on_transport() -> None:
    tcp = Setup(transport="tcp")
    assert tcp.run("set_config", "gw", "network", {"wifi_enabled": False}).risk is Risk.DANGEROUS
    serial = Setup(transport="serial")
    serial.iface.localNode.localConfig.security.serial_enabled = True
    result = serial.run("set_config", "gw", "network", {"wifi_enabled": False})
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE
    assert serial.run("set_config", "gw", "security", {"serial_enabled": False}).risk is (
        Risk.DANGEROUS
    )


def test_admin_key_is_dangerous() -> None:
    s = Setup()
    key = base64.b64encode(bytes(range(200, 232))).decode()
    result = s.run("set_config", "gw", "security", {"admin_key": [key]})
    assert result.status is OperationStatus.CONFIRMATION_REQUIRED
    assert result.changes[0].new == [key]


def test_wifi_password_is_hidden_in_preview_and_audit() -> None:
    s = Setup()
    code = s.run("set_config", "gw", "network", {"wifi_psk": "new-secret-789"}).confirmation_code
    result = s.run(
        "set_config", "gw", "network", {"wifi_psk": "new-secret-789"}, confirmation_code=code
    )
    assert result.changes[0].current == REDACTED and result.changes[0].new == REDACTED
    assert "new-secret-789" not in result.model_dump_json()
    assert WIFI_PSK not in result.model_dump_json()
    entry = s.audit()[0]
    assert entry["outcome"] == "success" and "new-secret-789" not in str(entry)
    assert s.iface.admin_messages[0].set_config.network.wifi_psk == "new-secret-789"


@pytest.mark.parametrize(
    ("section", "values", "message"),
    [
        ("security", {"private_key": "AAAA"}, "security.private_key"),
        ("security", {"publicKey": "AAAA"}, "security.public_key"),
        ("mqtt", {"enabled": True}, "cannot be written"),
        ("lora", {}, "at least one"),
        ("lora", {"hop_limt": 3}, "no field named"),
        ("lora", {"region": "MARS"}, "Invalid enum value"),
    ],
)
def test_config_validation(section: str, values: dict[str, Any], message: str) -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("set_config", "gw", section, values)
    assert info.value.code == "invalid_argument" and message in info.value.message
    assert s.iface.sent == []


def test_tool_section_choices_match_service() -> None:
    services, _ = make_fixture(DirectCaller({"gw": FakeInterface()}))

    async def scenario() -> Any:
        async with Client(create_mcp_server(services)) as client:
            return (await client.list_tools()).tools

    tool = next(t for t in anyio.run(scenario) if t.name == "config_set")
    assert tool.input_schema["properties"]["section"]["enum"] == list(WRITABLE_CONFIG_SECTIONS)


# --- fixed position -------------------------------------------------------------


def test_set_fixed_position() -> None:
    s = Setup()
    result = s.run(
        "set_fixed_position", "gw", latitude=24.1234567, longitude=120.7654321, altitude=35
    )
    assert [c.path for c in result.changes] == [
        "position.latitude",
        "position.longitude",
        "position.altitude",
    ]
    position = s.iface.admin_messages[0].set_fixed_position
    assert (position.latitude_i, position.longitude_i, position.altitude) == (
        241234567,
        1207654321,
        35,
    )
    again = s.run(
        "set_fixed_position", "gw", latitude=24.1234567, longitude=120.7654321, altitude=35
    )
    assert again.status is OperationStatus.NO_CHANGE


def test_clear_fixed_position() -> None:
    s = Setup()
    result = s.run("clear_fixed_position", "gw")
    assert result.status is OperationStatus.APPLIED
    assert s.iface.admin_messages[0].remove_fixed_position is True
    assert s.run("clear_fixed_position", "gw").status is OperationStatus.NO_CHANGE


# --- favorites and ignored ------------------------------------------------------


def test_already_favorite_is_no_change() -> None:
    s = Setup()
    result = s.run("set_node_flag", "gw", "!0000a001", flag="favorite", value=True)
    assert result.status is OperationStatus.NO_CHANGE and s.iface.sent == []


def test_favorite_by_name_must_be_unambiguous() -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("set_node_flag", "gw", "Valley Base", flag="favorite", value=True)
    assert info.value.code == "node_ambiguous"


def test_unfavorite_and_ignore() -> None:
    s = Setup()
    result = s.run("set_node_flag", "gw", "RR1", flag="favorite", value=False)
    assert [(c.path, c.current, c.new) for c in result.changes] == [
        ("!0000a001.favorite", True, False)
    ]
    assert s.iface.admin_messages[0].remove_favorite_node == 0xA001
    assert s.iface.nodes["!0000a001"]["isFavorite"] is False

    s.run("set_node_flag", "gw", "!0000a002", flag="ignored", value=True)
    assert s.iface.admin_messages[1].set_ignored_node == 0xA002
    assert s.iface.nodes["!0000a002"]["isIgnored"] is True
    assert s.audit()[0]["action"] == "node_set_ignored"


def test_gateway_cannot_flag_itself() -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("set_node_flag", "gw", "Test Node", flag="ignored", value=True)
    assert info.value.code == "invalid_argument"


# --- removing and adding nodes -------------------------------------------------

KEY_A = base64.b64encode(bytes(range(1, 33))).decode()
KEY_B = base64.b64encode(bytes(range(101, 133))).decode()


def contact_link(contact: admin_pb2.SharedContact) -> str:
    # Same encoding as the SDK's Node.getContactURL.
    encoded = base64.urlsafe_b64encode(contact.SerializeToString()).decode().rstrip("=")
    return f"https://meshtastic.org/v/#{encoded}"


def test_remove_node_deletes_the_entry_everywhere() -> None:
    s = Setup()
    result = s.run("remove_node", "gw", "RR1")
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE
    assert [(c.path, c.current, c.new) for c in result.changes] == [
        ("!0000a001.in_nodedb", True, False)
    ]
    assert any("favorite" in w for w in result.warnings)
    assert s.iface.admin_messages[0].remove_by_nodenum == 0xA001
    assert "!0000a001" not in s.iface.nodes and 0xA001 not in s.iface.nodesByNum
    with pytest.raises(ToolFailure) as info:
        s.run("remove_node", "gw", "!0000a001")
    assert info.value.code == "node_not_found"
    assert s.audit()[-1]["action"] == "node_remove"


def test_gateway_cannot_remove_itself() -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("remove_node", "gw", "Test Node")
    assert info.value.code == "invalid_argument" and s.iface.sent == []


def test_removing_a_watched_node_keeps_it_on_the_watch_list() -> None:
    s = Setup()
    anyio.run(lambda: s.services.watch.add("gw", "!0000a002", principal="desktop"))
    result = s.run("remove_node", "gw", "!0000a002")
    assert any("watch list" in w for w in result.warnings)
    listed = anyio.run(lambda: s.services.watch.list_entries("gw"))
    assert [(e.node, e.name) for e in listed.entries] == [("!0000a002", "Valley Base")]


def test_add_unknown_node_with_key() -> None:
    s = Setup()
    result = s.run(
        "add_node",
        "gw",
        node_id="0000b001",
        long_name="Hill Top",
        short_name="HT",
        public_key=KEY_A,
        role="router",
    )
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE
    changes = {c.path: (c.current, c.new) for c in result.changes}
    assert changes["!0000b001.in_nodedb"] == (False, True)
    assert changes["!0000b001.public_key"] == (None, KEY_A)
    assert changes["!0000b001.favorite"] == (False, True)
    assert "!0000b001.ignored" not in changes
    assert any("favorite" in w for w in result.warnings)

    contact = s.iface.admin_messages[0].add_contact
    assert contact.node_num == 0xB001 and contact.user.id == "!0000b001"
    assert contact.user.role == config_pb2.Config.DeviceConfig.Role.ROUTER
    assert contact.user.public_key == bytes(range(1, 33))
    # The SDK copy shows the node at once, under its id and its number.
    entry = s.iface.nodes["!0000b001"]
    assert s.iface.nodesByNum[0xB001] is entry
    assert entry["user"]["longName"] == "Hill Top" and entry["isFavorite"] is True
    listed = anyio.run(lambda: s.services.nodes.list_nodes("gw", name_contains="Hill"))
    assert [n.id for n in listed.nodes] == ["!0000b001"]


def test_add_keeps_fields_the_caller_left_out() -> None:
    s = Setup()
    s.run("add_node", "gw", node_id="!0000a002", public_key=KEY_A)
    user = s.iface.admin_messages[0].add_contact.user
    # The firmware replaces the stored user as a whole.
    assert (user.long_name, user.short_name) == ("Valley Base", "VB")
    assert user.role == config_pb2.Config.DeviceConfig.Role.ROUTER


def test_add_without_new_values_is_no_change() -> None:
    s = Setup()
    result = s.run("add_node", "gw", node_id="!0000a001", short_name="RR1")
    assert result.status is OperationStatus.NO_CHANGE and s.iface.sent == []


def test_replacing_a_stored_key_needs_confirmation() -> None:
    s = Setup()
    s.iface.nodes["!0000a002"]["user"]["publicKey"] = KEY_A
    preview = s.run("add_node", "gw", node_id="!0000a002", public_key=KEY_B)
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    assert preview.risk is Risk.DANGEROUS and s.iface.sent == []
    assert any("node_remove" in w for w in preview.warnings)
    applied = s.run(
        "add_node",
        "gw",
        node_id="!0000a002",
        public_key=KEY_B,
        confirmation_code=preview.confirmation_code,
    )
    assert applied.status is OperationStatus.APPLIED
    assert s.iface.nodes["!0000a002"]["user"]["publicKey"] == KEY_B


def test_manually_verified_key_is_only_replaced_when_asked() -> None:
    s = Setup()
    entry = s.iface.nodes["!0000a002"]
    entry["user"]["publicKey"] = KEY_A
    entry["isKeyManuallyVerified"] = True
    with pytest.raises(ToolFailure) as info:
        s.run("add_node", "gw", node_id="!0000a002", public_key=KEY_B)
    assert info.value.code == "invalid_argument" and s.iface.sent == []
    # Names alone leave the verified key as it is.
    s.run("add_node", "gw", node_id="!0000a002", long_name="Valley Base 2")
    assert s.iface.admin_messages[0].add_contact.user.public_key == bytes(range(1, 33))
    preview = s.run("add_node", "gw", node_id="!0000a002", public_key=KEY_B, manually_verified=True)
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED


def test_add_from_contact_link() -> None:
    s = Setup()
    shared = admin_pb2.SharedContact(node_num=0xB002, manually_verified=True)
    shared.user.long_name, shared.user.short_name = "Harbor", "HB"
    shared.user.public_key = bytes(range(1, 33))
    link = contact_link(shared)
    result = s.run("add_node", "gw", contact_url=link)
    assert result.status is OperationStatus.APPLIED
    sent = s.iface.admin_messages[0].add_contact
    assert sent.node_num == 0xB002 and sent.manually_verified is True
    assert sent.user.long_name == "Harbor" and sent.user.id == "!0000b002"
    assert s.iface.nodes["!0000b002"]["isKeyManuallyVerified"] is True

    with pytest.raises(ToolFailure) as info:
        s.run("add_node", "gw", contact_url=link, long_name="Other")
    assert info.value.code == "invalid_argument"


@pytest.mark.parametrize(
    "arguments",
    [
        {},
        {"node_id": "!0000b003", "contact_url": "https://meshtastic.org/v/#AA"},
        {"contact_url": "https://meshtastic.org/e/#notacontact"},
        {"contact_url": "no link at all"},
        {"node_id": "Hill Top"},
        {"node_id": "!ffffffff"},
        {"node_id": "0"},
        {"node_id": f"!{GATEWAY_NUM:08x}"},
        {"node_id": "!0000b003", "short_name": "TOOLONG"},
        {"node_id": "!0000b003", "public_key": "c2hvcnQ="},
        {"node_id": "!0000b003", "role": "KING"},
        {"node_id": "!0000b003", "hw_model": "NOT_A_BOARD"},
        {"node_id": "!0000b003", "public_key": KEY_A, "ignored": True},
    ],
)
def test_add_rejects_bad_arguments(arguments: dict[str, Any]) -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("add_node", "gw", **arguments)
    assert info.value.code == "invalid_argument" and s.iface.sent == []


def test_add_as_ignored_drops_key_and_favorite() -> None:
    s = Setup()
    s.iface.nodes["!0000a001"]["user"]["publicKey"] = KEY_A
    result = s.run("add_node", "gw", node_id="!0000a001", ignored=True)
    changes = {c.path: (c.current, c.new) for c in result.changes}
    assert changes["!0000a001.ignored"] == (False, True)
    assert changes["!0000a001.favorite"] == (True, False)
    assert changes["!0000a001.public_key"] == (KEY_A, None)
    # Dropping a key is what node_set_ignored does too, so no confirmation.
    assert result.status is OperationStatus.APPLIED
    entry = s.iface.nodes["!0000a001"]
    assert entry["isIgnored"] is True and "publicKey" not in entry["user"]


def test_client_base_gateway_does_not_favorite_added_nodes() -> None:
    s = Setup()
    s.iface.localNode.localConfig.device.role = config_pb2.Config.DeviceConfig.Role.CLIENT_BASE
    result = s.run("add_node", "gw", node_id="!0000b004", long_name="Shed")
    assert "!0000b004.favorite" not in {c.path for c in result.changes}
    entry = s.iface.nodes["!0000b004"]
    assert "isFavorite" not in entry and entry["lastHeard"] > 0


# --- through MCP ----------------------------------------------------------------


def test_config_set_tool_two_step_flow() -> None:
    iface = FakeInterface()
    services, _ = make_fixture(DirectCaller({"gw": iface}))
    server = create_mcp_server(services)
    arguments = {"gateway": "gw", "section": "lora", "values": {"region": "US"}}

    async def scenario() -> tuple[Any, Any]:
        async with Client(server) as client:
            preview = await client.call_tool("config_set", arguments)
            code = preview.structured_content["confirmation_code"]
            applied = await client.call_tool("config_set", {**arguments, "confirmation_code": code})
            return preview, applied

    preview, applied = anyio.run(scenario)
    assert preview.is_error is False
    assert preview.structured_content["status"] == "confirmation_required"
    assert preview.structured_content["next_step"]
    assert applied.structured_content["status"] == "applied"
    assert iface.localNode.localConfig.lora.region == config_pb2.Config.LoRaConfig.US


def test_tool_errors_are_reported() -> None:
    services, _ = make_fixture(DirectCaller({"gw": FakeInterface()}))

    async def scenario() -> Any:
        async with Client(create_mcp_server(services)) as client:
            return await client.call_tool(
                "node_set_owner", {"gateway": "gw", "short_name": "TOOLONG"}
            )

    result = anyio.run(scenario)
    assert result.is_error is True
    assert "invalid_argument" in result.content[0].text


def test_node_add_tool_through_mcp() -> None:
    iface = FakeInterface()
    services, _ = make_fixture(DirectCaller({"gw": iface}))

    async def scenario() -> Any:
        async with Client(create_mcp_server(services)) as client:
            return await client.call_tool(
                "node_add", {"gateway": "gw", "node_id": "!0000b005", "long_name": "Pier"}
            )

    result = anyio.run(scenario)
    assert result.is_error is False
    assert result.structured_content["status"] == "applied"
    assert iface.nodes["!0000b005"]["user"]["longName"] == "Pier"
