import base64
import json
from typing import Any

import anyio
import pytest
from meshtastic.protobuf import admin_pb2, channel_pb2, config_pb2

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.backups import (
    ALL_PARTS,
    KEY_CHANGE_WARNINGS,
    RADIO_WARNING,
    Snapshot,
    parse_node_num,
    select_parts,
)
from mesh_node_mcp.services.operations import OperationStatus
from mesh_node_mcp.services.security_keys import derive_public_key
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import (
    MQTT_PASSWORD,
    PRIVATE_KEY,
    TEAM_PSK,
    WIFI_PSK,
    DirectCaller,
    FakeInterface,
    connected_status,
    make_fixture,
)

RESET_KEY = bytes(range(90, 122))
_ModuleType = admin_pb2.AdminMessage.ModuleConfigType


class Setup:
    def __init__(self, *, read_only: bool = False, node_num: int | None = None) -> None:
        self.iface = FakeInterface() if node_num is None else FakeInterface(node_num=node_num)
        status = connected_status("gw", read_only_reasons=["gateway_config"] if read_only else None)
        self.services, self.fixture = make_fixture(DirectCaller({"gw": self.iface}), [status])
        self.backups = self.services.backups

    def run(self, method: str, *args: Any, **kwargs: Any) -> Any:
        async def scenario() -> Any:
            return await getattr(self.backups, method)(*args, **kwargs)

        return anyio.run(scenario)

    def backup(self, **kwargs: Any) -> Any:
        return self.run("create", "gw", principal="desktop", **kwargs)

    def restore(self, backup_id: int, **kwargs: Any) -> Any:
        return self.run("restore", "gw", backup_id, principal="desktop", **kwargs)

    def confirm_restore(self, backup_id: int, **kwargs: Any) -> Any:
        preview = self.restore(backup_id, **kwargs)
        assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
        return self.restore(backup_id, confirmation_code=preview.confirmation_code, **kwargs)

    def audit(self) -> list[dict[str, Any]]:
        return self.fixture.database.run_sync(recent_audit)

    def firmware_reset(self) -> None:
        """What a firmware update that resets settings does to the node."""
        node = self.iface.firmware
        node.config.lora.hop_limit = 3
        node.config.network.wifi_psk = ""
        node.config.security.private_key = RESET_KEY
        node.config.security.public_key = derive_public_key(RESET_KEY)
        node.module_config.mqtt.password = ""
        node.channels[1] = channel_pb2.Channel(index=1, role=channel_pb2.Channel.Role.DISABLED)
        node.owner.long_name = "Meshtastic 105c"
        node.canned_messages = ""


def admin_variants(iface: FakeInterface) -> list[str]:
    return [str(m.WhichOneof("payload_variant")) for m in iface.admin_messages]


def sent_writes(iface: FakeInterface) -> list[str]:
    return [v for v in admin_variants(iface) if not v.startswith("get_")]


# --- taking backups ---------------------------------------------------------------


def test_backup_reads_every_part_from_the_node_and_keeps_secrets_out_of_the_result() -> None:
    s = Setup()
    result = s.backup(note="before update")

    assert result.parts == list(ALL_PARTS)
    assert result.missing == []
    assert result.backup.node_id == "!a1b2c3d4" and result.backup.note == "before update"
    assert result.backup.firmware == "2.7.15.567b8ea"
    assert [(c.index, c.role, c.name) for c in result.channels] == [
        (0, "PRIMARY", ""),
        (1, "SECONDARY", "Team"),
    ]
    assert result.secrets_stored == [
        "config.security.private_key",
        "config.network.wifi_psk",
        "module_config.mqtt.password",
        "channel[1].psk",
    ]
    text = result.model_dump_json()
    for secret in (WIFI_PSK, MQTT_PASSWORD, base64.b64encode(PRIVATE_KEY).decode()):
        assert secret not in text
    # Reads only: nothing was written to the node.
    assert sent_writes(s.iface) == []


def test_backup_is_audited_without_contents() -> None:
    s = Setup()
    result = s.backup()
    entry = s.audit()[0]
    assert entry["action"] == "config_backup" and entry["outcome"] == "success"
    assert entry["detail"] == f"backup {result.backup.id}"
    assert WIFI_PSK not in json.dumps(entry)


def test_backup_reads_the_node_not_the_sdk_copy() -> None:
    s = Setup()
    # Changed on the node by another client since the service connected.
    s.iface.firmware.config.lora.hop_limit = 7
    backup_id = s.backup().backup.id

    stored = s.fixture.database.run_sync(
        lambda conn: conn.execute(
            "SELECT data FROM config_backups WHERE id = ?", (backup_id,)
        ).fetchone()["data"]
    )
    assert Snapshot.from_json(stored).config["lora"].hop_limit == 7  # type: ignore[attr-defined]


def test_parts_the_node_does_not_provide_are_listed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("mesh_node_mcp.services.backups.OPTIONAL_QUERY_SECONDS", 0.02)
    s = Setup()
    s.iface.firmware.canned_messages = None  # module left out of this build
    s.iface.firmware.ringtone = None
    s.iface.firmware.module_types -= {
        _ModuleType.STATUSMESSAGE_CONFIG,
        _ModuleType.TRAFFICMANAGEMENT_CONFIG,
        _ModuleType.TAK_CONFIG,
    }

    result = s.backup()
    assert result.missing == [
        "module_config.statusmessage",
        "module_config.traffic_management",
        "module_config.tak",
        "canned_messages",
        "ringtone",
    ]
    assert "module_config.mqtt" in result.parts and "ringtone" not in result.parts


def test_snapshot_round_trips_through_storage() -> None:
    s = Setup()

    async def scenario() -> Snapshot:
        return await s.backups.capture("gw", set(ALL_PARTS))

    snapshot = anyio.run(scenario)
    restored = Snapshot.from_json(snapshot.to_json())
    assert restored == snapshot


def test_list_is_newest_first_and_filters_by_node() -> None:
    s = Setup()
    first = s.backup(note="one").backup.id
    second = s.backup(note="two").backup.id

    listed = s.run("list_stored").backups
    assert [b.id for b in listed] == [second, first]
    assert s.run("list_stored", node="!a1b2c3d4").backups[0].id == second
    assert s.run("list_stored", node="!00000001").backups == []


@pytest.mark.parametrize(
    ("ref", "num"), [("!a1b2c3d4", 0xA1B2C3D4), ("a1b2c3d4", 0xA1B2C3D4), ("42", 42)]
)
def test_node_references_for_filters(ref: str, num: int) -> None:
    assert parse_node_num(ref) == num


def test_delete_removes_the_backup_and_is_audited() -> None:
    s = Setup()
    backup_id = s.backup().backup.id

    result = s.run("delete", backup_id, principal="desktop")
    assert result.status is OperationStatus.APPLIED
    assert s.run("list_stored").backups == []
    assert s.audit()[0]["action"] == "config_backup_delete"
    with pytest.raises(ToolFailure) as info:
        s.restore(backup_id)
    assert "no backup" in info.value.message


# --- restoring --------------------------------------------------------------------


def test_restore_right_after_backup_is_no_change() -> None:
    s = Setup()
    backup_id = s.backup().backup.id
    result = s.restore(backup_id)
    assert result.status is OperationStatus.NO_CHANGE
    assert sent_writes(s.iface) == []


def test_restore_after_a_firmware_reset_previews_without_secrets() -> None:
    s = Setup()
    backup_id = s.backup().backup.id
    s.firmware_reset()

    preview = s.restore(backup_id)

    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    assert preview.risk is Risk.DANGEROUS
    changes = {c.path: (c.current, c.new) for c in preview.changes}
    assert changes["config.lora.hop_limit"] == (3, 5)
    assert changes["config.security.private_key"] == (REDACTED, REDACTED)
    assert changes["config.network.wifi_psk"] == ("", REDACTED)
    assert changes["module_config.mqtt.password"] == ("", REDACTED)
    assert changes["owner.long_name"] == ("Meshtastic 105c", "Test Node")
    assert changes["channel[1].role"] == ("DISABLED", "SECONDARY")
    assert changes["canned_messages"] == ("", "On my way|Arrived")
    assert RADIO_WARNING in preview.warnings
    assert all(w in preview.warnings for w in KEY_CHANGE_WARNINGS)
    text = preview.model_dump_json()
    for secret in (WIFI_PSK, MQTT_PASSWORD, base64.b64encode(TEAM_PSK).decode()):
        assert secret not in text
    assert sent_writes(s.iface) == []


def test_restore_writes_only_what_differs_in_one_transaction_and_cli_order() -> None:
    s = Setup()
    backup_id = s.backup().backup.id
    s.firmware_reset()

    result = s.confirm_restore(backup_id)

    assert result.status is OperationStatus.APPLIED
    assert sent_writes(s.iface) == [
        "begin_edit_settings",
        "set_owner",
        "set_channel",
        "set_canned_message_module_messages",
        "set_config",  # network
        "set_config",  # lora
        "set_config",  # security
        "set_module_config",  # mqtt
        "commit_edit_settings",
    ]
    node = s.iface.firmware
    assert node.config.lora.hop_limit == 5
    assert node.config.network.wifi_psk == WIFI_PSK
    assert node.config.security.private_key == PRIVATE_KEY
    assert node.module_config.mqtt.password == MQTT_PASSWORD
    assert node.channels[1].settings.psk == TEAM_PSK
    assert node.owner.long_name == "Test Node"
    assert node.canned_messages == "On my way|Arrived"
    # The SDK copy follows, so queries reflect the restore before any reconnect.
    assert s.iface.localNode.localConfig.lora.hop_limit == 5
    assert s.iface.localNode.channels[1].settings.name == "Team"
    assert s.audit()[0]["action"] == "config_restore"


def test_restore_of_one_part_writes_only_that_part() -> None:
    s = Setup()
    backup_id = s.backup().backup.id
    s.firmware_reset()

    result = s.confirm_restore(backup_id, parts=["config.security"])

    assert {c.path for c in result.changes} == {
        "config.security.private_key",
        "config.security.public_key",
    }
    assert sent_writes(s.iface) == ["set_config"]
    assert s.iface.firmware.config.security.private_key == PRIVATE_KEY
    assert s.iface.firmware.config.lora.hop_limit == 3


def test_config_expands_to_all_its_sections() -> None:
    assert select_parts(["config"]) == {p for p in ALL_PARTS if p.startswith("config.")}
    with pytest.raises(ToolFailure) as info:
        select_parts(["keys"])
    assert "unknown part 'keys'" in info.value.message


def test_restore_is_refused_for_another_node() -> None:
    source = Setup()
    backup_id = source.backup().backup.id
    other = Setup(node_num=0x0000BEEF)
    # Separate databases: copy the backup row across.
    row = source.fixture.database.run_sync(
        lambda conn: dict(conn.execute("SELECT * FROM config_backups").fetchone())
    )
    other.fixture.database.run_sync(
        lambda conn: conn.execute(
            "INSERT INTO config_backups VALUES (:id, :created_at, :gateway_id, :node_num, "
            ":node_id, :long_name, :firmware, :note, :principal, :data)",
            row,
        )
    )

    with pytest.raises(ToolFailure) as info:
        other.restore(backup_id)
    assert "belongs to !a1b2c3d4" in info.value.message
    assert sent_writes(other.iface) == []


def test_confirmation_is_bound_to_the_node_state_at_preview() -> None:
    s = Setup()
    backup_id = s.backup().backup.id
    s.firmware_reset()
    preview = s.restore(backup_id)
    s.iface.firmware.config.lora.hop_limit = 4

    with pytest.raises(ToolFailure) as info:
        s.restore(backup_id, confirmation_code=preview.confirmation_code)
    assert info.value.code == "confirmation_mismatch"
    assert sent_writes(s.iface) == []


def test_sections_the_current_firmware_lacks_are_reported() -> None:
    s = Setup()
    backup_id = s.backup().backup.id
    s.iface.firmware.module_types.discard(_ModuleType.TAK_CONFIG)
    s.iface.firmware.config.lora.hop_limit = 3

    result = s.confirm_restore(backup_id)
    assert result.detail is not None and result.detail["not_restored"] == ["module_config.tak"]


def test_fixed_position_is_restored_or_removed() -> None:
    s = Setup()
    backup_id = s.backup().backup.id  # the fake gateway has a fixed position
    own = s.iface.getMyNodeInfo()
    s.iface.localNode.localConfig.position.fixed_position = False

    s.confirm_restore(backup_id, parts=["fixed_position"])
    sent = s.iface.admin_messages[-1]
    assert sent.WhichOneof("payload_variant") == "set_fixed_position"
    assert sent.set_fixed_position.latitude_i == 250300000
    assert own is not None and own["position"]["latitude"] == 25.03

    s2 = Setup()
    s2.iface.localNode.localConfig.position.fixed_position = False
    unfixed = s2.backup().backup.id
    s2.iface.localNode.localConfig.position.fixed_position = True
    s2.confirm_restore(unfixed, parts=["fixed_position"])
    assert s2.iface.admin_messages[-1].WhichOneof("payload_variant") == "remove_fixed_position"


def test_backup_works_on_read_only_gateways_but_restore_does_not() -> None:
    s = Setup(read_only=True)
    backup_id = s.backup().backup.id
    with pytest.raises(ToolFailure) as info:
        s.restore(backup_id)
    assert info.value.code == "read_only"


def test_restore_keys_follow_the_firmware_rules() -> None:
    s = Setup()
    s.iface.firmware.config.security.public_key = derive_public_key(PRIVATE_KEY)
    backup_id = s.backup().backup.id
    s.firmware_reset()

    s.confirm_restore(backup_id, parts=["config.security"])
    security = s.iface.firmware.config.security
    assert security.public_key == derive_public_key(PRIVATE_KEY)
    assert s.iface.localNode.localConfig.security.private_key == PRIVATE_KEY


def test_licensed_owner_flag_is_part_of_the_owner() -> None:
    s = Setup()
    backup_id = s.backup().backup.id
    s.iface.firmware.owner.is_licensed = True

    preview = s.restore(backup_id, parts=["owner"])
    assert [(c.path, c.current, c.new) for c in preview.changes] == [
        ("owner.is_licensed", True, False)
    ]


def test_enum_values_are_shown_by_name() -> None:
    s = Setup()
    backup_id = s.backup().backup.id
    s.iface.firmware.config.lora.region = config_pb2.Config.LoRaConfig.RegionCode.US

    preview = s.restore(backup_id, parts=["config.lora"])
    assert [(c.path, c.current, c.new) for c in preview.changes] == [
        ("config.lora.region", "US", "TW")
    ]
