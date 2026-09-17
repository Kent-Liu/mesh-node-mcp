import base64
from typing import Any

import anyio
import pytest
from mcp import Client
from meshtastic.protobuf import apponly_pb2, channel_pb2, config_pb2

from mesh_node_mcp.config import SafetyConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.channel_admin import (
    ChannelSettingsInput,
    build_channel_url,
    parse_channel_url,
    parse_psk,
)
from mesh_node_mcp.services.operations import OperationStatus
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import TEAM_PSK, DirectCaller, FakeInterface, make_fixture

DISABLED = channel_pb2.Channel.DISABLED
SECONDARY = channel_pb2.Channel.SECONDARY


class Setup:
    def __init__(self) -> None:
        self.iface = FakeInterface()
        self.services, self.fixture = make_fixture(DirectCaller({"gw": self.iface}))
        self.admin = self.services.channel_admin

    def run(self, method: str, *args: Any, **kwargs: Any) -> Any:
        async def scenario() -> Any:
            return await getattr(self.admin, method)(*args, principal="desktop", **kwargs)

        return anyio.run(scenario)

    @property
    def channels(self) -> list[Any]:
        return list(self.iface.localNode.channels)

    def written(self) -> list[int]:
        return [m.set_channel.index for m in self.iface.admin_messages if m.HasField("set_channel")]

    def audit(self) -> list[dict[str, Any]]:
        return self.fixture.database.run_sync(recent_audit)


def url_for(*settings: channel_pb2.ChannelSettings, lora: Any = None) -> str:
    channel_set = apponly_pb2.ChannelSet(settings=list(settings))
    if lora is not None:
        channel_set.lora_config.CopyFrom(lora)
    encoded = base64.urlsafe_b64encode(channel_set.SerializeToString()).decode().rstrip("=")
    return "https://meshtastic.org/e/#" + encoded


# --- keys -----------------------------------------------------------------------


def test_parse_psk() -> None:
    assert len(parse_psk("random")) == 32
    assert parse_psk("random") != parse_psk("random")
    assert parse_psk("default") == b"\x01"
    assert parse_psk("none") == b"\x00"
    key = bytes(range(16))
    assert parse_psk("base64:" + base64.b64encode(key).decode()) == key
    for bad in ("base64:!!!", "base64:" + base64.b64encode(bytes(10)).decode(), "secret"):
        with pytest.raises(ToolFailure):
            parse_psk(bad)


# --- add ------------------------------------------------------------------------


def test_add_channel_uses_first_free_slot_with_random_key() -> None:
    s = Setup()
    result = s.run("add_channel", "gw", ChannelSettingsInput(name="Ops", uplink_enabled=True))
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE
    changes = {c.path: (c.current, c.new) for c in result.changes}
    assert changes["channel[2].role"] == ("DISABLED", "SECONDARY")
    assert changes["channel[2].encryption"] == (None, "aes256")
    added = s.channels[2]
    assert added.role == SECONDARY and added.settings.name == "Ops"
    assert len(added.settings.psk) == 32 and added.settings.uplink_enabled
    assert s.written() == [2]
    assert added.settings.psk.hex() not in result.model_dump_json()


@pytest.mark.parametrize(
    ("name", "code"),
    [("Team", "invalid_argument"), ("x" * 12, "invalid_argument")],
)
def test_add_channel_validation(name: str, code: str) -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("add_channel", "gw", ChannelSettingsInput(name=name))
    assert info.value.code == code and s.iface.sent == []
    assert s.audit()[0]["outcome"] == "rejected"


def test_add_channel_when_full() -> None:
    s = Setup()
    for channel in s.channels[2:]:
        channel.role = SECONDARY
        channel.settings.name = f"c{channel.index}"
    with pytest.raises(ToolFailure) as info:
        s.run("add_channel", "gw", ChannelSettingsInput(name="Ops"))
    assert info.value.code == "no_free_channel"


# --- update ---------------------------------------------------------------------


def test_harmless_channel_change_applies_at_once() -> None:
    s = Setup()
    result = s.run(
        "update_channel",
        "gw",
        1,
        ChannelSettingsInput(muted=False, position_precision=0),
        confirmation_code=None,
    )
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE
    assert s.channels[1].settings.module_settings.is_muted is False
    assert s.written() == [1]


def test_key_change_needs_confirmation_and_hides_key() -> None:
    s = Setup()
    new_key = bytes(range(50, 82))
    settings = ChannelSettingsInput(psk="base64:" + base64.b64encode(new_key).decode())
    preview = s.run("update_channel", "gw", 1, settings, confirmation_code=None)
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    assert [(c.path, c.current, c.new) for c in preview.changes] == [
        ("channel[1].encryption", "aes256", "aes256 (different key)")
    ]
    assert s.iface.sent == []
    applied = s.run(
        "update_channel", "gw", 1, settings, confirmation_code=preview.confirmation_code
    )
    assert applied.status is OperationStatus.APPLIED
    assert bytes(s.channels[1].settings.psk) == new_key
    audit = str(s.audit())
    assert base64.b64encode(new_key).decode() not in audit
    assert base64.b64encode(TEAM_PSK).decode() not in audit


def test_rename_needs_confirmation() -> None:
    s = Setup()
    preview = s.run(
        "update_channel", "gw", 0, ChannelSettingsInput(name="Base"), confirmation_code=None
    )
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    assert preview.changes[0].path == "channel[0].name"


def test_update_unused_channel_is_refused() -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("update_channel", "gw", 5, ChannelSettingsInput(muted=True), confirmation_code=None)
    assert info.value.code == "channel_not_found"


# --- delete ---------------------------------------------------------------------


def test_delete_shifts_later_channels() -> None:
    s = Setup()
    s.channels[2].role = SECONDARY
    s.channels[2].settings.name = "Ops"
    s.channels[2].settings.psk = b"\x01"
    preview = s.run("delete_channel", "gw", 1, confirmation_code=None)
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    applied = s.run("delete_channel", "gw", 1, confirmation_code=preview.confirmation_code)
    assert applied.status is OperationStatus.APPLIED
    assert s.channels[1].settings.name == "Ops" and s.channels[2].role == DISABLED
    assert s.written() == [1, 2]
    messages = s.iface.admin_messages
    # Several writes are grouped so the node saves them together.
    assert messages[0].begin_edit_settings and messages[-1].commit_edit_settings


def test_primary_cannot_be_deleted() -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("delete_channel", "gw", 0, confirmation_code=None)
    assert info.value.code == "invalid_argument"


# --- URLs -----------------------------------------------------------------------


def test_url_round_trip() -> None:
    iface = FakeInterface()
    url, count = build_channel_url(iface, include_secondary=True)
    assert count == 2 and url.startswith("https://meshtastic.org/e/#")
    parsed = parse_channel_url(url)
    assert [s.name for s in parsed.settings] == ["", "Team"]
    assert bytes(parsed.settings[1].psk) == TEAM_PSK
    assert parsed.lora_config.region == config_pb2.Config.LoRaConfig.TW
    assert build_channel_url(iface, include_secondary=False)[1] == 1


@pytest.mark.parametrize(
    "url",
    ["https://example.org/#abc", "https://meshtastic.org/e/#%%%", "https://meshtastic.org/e/#"],
)
def test_bad_urls(url: str) -> None:
    with pytest.raises(ToolFailure) as info:
        parse_channel_url(url)
    assert info.value.code == "invalid_argument"


def test_import_add_only_adds_new_names() -> None:
    s = Setup()
    url = url_for(
        channel_pb2.ChannelSettings(name="", psk=b"\x01"),
        channel_pb2.ChannelSettings(name="Team", psk=b"\x01"),
        channel_pb2.ChannelSettings(name="Hikers", psk=bytes(range(16))),
    )
    result = s.run("import_url", "gw", url, "add", confirmation_code=None)
    assert result.status is OperationStatus.APPLIED and result.risk is Risk.WRITE
    assert "Team" in result.summary
    assert s.channels[2].settings.name == "Hikers" and bytes(s.channels[1].settings.psk) == TEAM_PSK
    assert s.written() == [2]


def test_import_replace_needs_confirmation_and_sets_radio() -> None:
    s = Setup()
    lora = config_pb2.Config.LoRaConfig(
        region=config_pb2.Config.LoRaConfig.TW,
        use_preset=True,
        modem_preset=config_pb2.Config.LoRaConfig.LONG_FAST,
        hop_limit=7,
    )
    url = url_for(channel_pb2.ChannelSettings(name="Club", psk=bytes(range(32))), lora=lora)
    preview = s.run("import_url", "gw", url, "replace", confirmation_code=None)
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    paths = [c.path for c in preview.changes]
    assert "channel[0].name" in paths and "channel[1].role" in paths
    assert "lora.modem_preset" in paths and "lora.hop_limit" not in paths
    assert preview.warnings

    applied = s.run("import_url", "gw", url, "replace", confirmation_code=preview.confirmation_code)
    assert applied.status is OperationStatus.APPLIED
    assert s.channels[0].settings.name == "Club" and s.channels[1].role == DISABLED
    local_lora = s.iface.localNode.localConfig.lora
    assert local_lora.modem_preset == config_pb2.Config.LoRaConfig.LONG_FAST
    assert local_lora.hop_limit == 5
    assert any(m.HasField("set_config") for m in s.iface.admin_messages)
    entry = s.audit()[0]
    assert url not in str(entry) and entry["outcome"] == "success"


def test_invalid_url_is_audited() -> None:
    s = Setup()
    with pytest.raises(ToolFailure):
        s.run("import_url", "gw", "https://meshtastic.org/e/#", "add", confirmation_code=None)
    assert s.audit()[0]["outcome"] == "rejected"


def test_export_url_tool_is_opt_in_and_audited() -> None:
    iface = FakeInterface()
    services, fixture = make_fixture(DirectCaller({"gw": iface}))
    server = create_mcp_server(services, SafetyConfig(expose_channel_keys=True))

    async def scenario() -> Any:
        async with Client(server) as client:
            return await client.call_tool("channel_url_export", {"gateway": "gw"})

    result = anyio.run(scenario)
    assert result.is_error is False
    assert result.structured_content["url"] == build_channel_url(iface, True)[0]
    entry = fixture.database.run_sync(recent_audit)[0]
    assert entry["action"] == "channel_url_export" and "meshtastic.org" not in str(entry)
