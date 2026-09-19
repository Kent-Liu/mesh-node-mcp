import base64
import json
from typing import Any

import anyio
import pytest
from meshtastic.protobuf import config_pb2

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.operations import OperationStatus
from mesh_node_mcp.services.security_keys import decode_key, derive_public_key, encode_key
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import (
    PRIVATE_KEY,
    DirectCaller,
    FakeFirmware,
    FakeInterface,
    answer_admin,
    connected_status,
    make_fixture,
)

# RFC 7748 section 6.1, Alice's key pair.
RFC_PRIVATE = bytes.fromhex("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a")
RFC_PUBLIC = bytes.fromhex("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a")

RESTORED = bytes(range(1, 33))


class Setup:
    def __init__(self, *, read_only: bool = False) -> None:
        self.iface = FakeInterface()
        status = connected_status("gw", read_only_reasons=["gateway_config"] if read_only else None)
        self.services, self.fixture = make_fixture(DirectCaller({"gw": self.iface}), [status])

    def run(self, method: str, *args: Any, **kwargs: Any) -> Any:
        async def scenario() -> Any:
            return await getattr(self.services.keys, method)(*args, principal="desktop", **kwargs)

        return anyio.run(scenario)

    def confirm(self, method: str, *args: Any, **kwargs: Any) -> Any:
        preview = self.run(method, *args, **kwargs)
        assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
        return self.run(method, *args, confirmation_code=preview.confirmation_code, **kwargs)

    def audit(self) -> list[dict[str, Any]]:
        return self.fixture.database.run_sync(recent_audit)

    @property
    def sdk_security(self) -> config_pb2.Config.SecurityConfig:
        return self.iface.localNode.localConfig.security


def b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode()


def test_public_key_is_computed_as_x25519() -> None:
    assert derive_public_key(RFC_PRIVATE) == RFC_PUBLIC


@pytest.mark.parametrize("text", [b64(RESTORED), "base64:" + b64(RESTORED), f"  {b64(RESTORED)}\n"])
def test_keys_are_read_as_base64_with_optional_cli_prefix(text: str) -> None:
    assert decode_key(text, "private_key") == RESTORED


@pytest.mark.parametrize(
    ("text", "message"),
    [("not base64!", "not valid base64"), (b64(bytes(16)), "16 bytes")],
)
def test_malformed_keys_are_refused(text: str, message: str) -> None:
    with pytest.raises(ToolFailure) as info:
        decode_key(text, "private_key")
    assert info.value.code == "invalid_argument" and message in info.value.message


def test_set_keys_previews_without_sending_and_hides_the_private_key() -> None:
    s = Setup()
    preview = s.run("set_keys", "gw", b64(RESTORED))

    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    assert preview.risk is Risk.DANGEROUS
    changes = {c.path: (c.current, c.new) for c in preview.changes}
    assert changes["security.private_key"] == (REDACTED, REDACTED)
    assert changes["security.public_key"][1] == encode_key(derive_public_key(RESTORED))
    assert any("direct messages" in w for w in preview.warnings)
    assert s.iface.sent == []
    assert b64(RESTORED) not in preview.model_dump_json()


def test_set_keys_restores_the_pair_and_reports_the_node_public_key() -> None:
    s = Setup()
    expected = derive_public_key(RESTORED)

    result = s.confirm("set_keys", "gw", b64(RESTORED))

    assert result.status is OperationStatus.APPLIED
    sent = s.iface.admin_messages[0].set_config.security
    assert sent.private_key == RESTORED and sent.public_key == expected
    # Other security settings travel unchanged with the section.
    assert sent.serial_enabled == s.iface.firmware.config.security.serial_enabled
    assert s.iface.firmware.config.security.private_key == RESTORED
    assert result.detail is not None and result.detail["public_key"] == encode_key(expected)
    assert "note" not in result.detail
    # The SDK copy follows the node, so config_get shows the restored key at once.
    assert s.sdk_security.public_key == expected
    assert s.iface.getMyNodeInfo()["user"]["publicKey"] == encode_key(expected)  # type: ignore[index]
    assert b64(RESTORED) not in result.model_dump_json()


def test_private_key_never_reaches_the_audit_log() -> None:
    s = Setup()
    s.confirm("set_keys", "gw", b64(RESTORED))

    entry = s.audit()[0]
    assert entry["action"] == "security_set_keys" and entry["outcome"] == "success"
    assert b64(RESTORED) not in json.dumps(entry)
    assert json.loads(entry["parameters"])["private_key"] == REDACTED


def test_matching_public_key_is_accepted_and_a_wrong_one_refused() -> None:
    s = Setup()
    right = b64(derive_public_key(RESTORED))
    assert s.run("set_keys", "gw", b64(RESTORED), public_key=right).status is (
        OperationStatus.CONFIRMATION_REQUIRED
    )

    with pytest.raises(ToolFailure) as info:
        s.run("set_keys", "gw", b64(RESTORED), public_key=b64(bytes(range(32, 64))))
    assert info.value.code == "invalid_argument" and "does not belong" in info.value.message
    assert s.iface.sent == []


def test_setting_the_current_pair_is_no_change() -> None:
    s = Setup()
    s.sdk_security.public_key = derive_public_key(PRIVATE_KEY)

    result = s.run("set_keys", "gw", b64(PRIVATE_KEY))
    assert result.status is OperationStatus.NO_CHANGE and s.iface.sent == []


def test_all_zero_private_key_is_refused() -> None:
    with pytest.raises(ToolFailure) as info:
        Setup().run("set_keys", "gw", b64(bytes(32)))
    assert "all zeros" in info.value.message


def test_regenerate_asks_the_node_for_a_new_pair() -> None:
    s = Setup()
    preview = s.run("regenerate", "gw")
    assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
    assert {c.path for c in preview.changes} == {"security.private_key", "security.public_key"}
    assert s.iface.sent == []

    result = s.run("regenerate", "gw", confirmation_code=preview.confirmation_code)

    sent = s.iface.admin_messages[0].set_config.security
    assert sent.private_key == b"" and sent.public_key == b""
    generated = derive_public_key(FakeFirmware.GENERATED_PRIVATE_KEY)
    assert result.detail is not None and result.detail["public_key"] == encode_key(generated)
    assert s.sdk_security.public_key == generated


@pytest.mark.parametrize("case", ["licensed", "region_unset"])
def test_regenerate_is_refused_where_the_firmware_does_not_generate(case: str) -> None:
    s = Setup()
    if case == "licensed":
        s.iface.getMyNodeInfo()["user"]["isLicensed"] = True  # type: ignore[index]
    else:
        s.iface.localNode.localConfig.lora.region = config_pb2.Config.LoRaConfig.RegionCode.UNSET

    with pytest.raises(ToolFailure) as info:
        s.run("regenerate", "gw")
    assert info.value.code == "invalid_argument"
    assert s.iface.sent == []


def test_unanswered_key_query_is_reported_not_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("mesh_node_mcp.services.admin.ACK_TIMEOUT_SECONDS", 0.02)
    s = Setup()
    preview = s.run("set_keys", "gw", b64(RESTORED))
    answer_admin(s.iface, s.fixture.acks, silent=True)

    result = s.run("set_keys", "gw", b64(RESTORED), confirmation_code=preview.confirmation_code)

    assert result.status is OperationStatus.APPLIED
    assert result.detail is not None and result.detail["public_key"] is None
    assert "config_get" in result.detail["note"]


def test_read_only_gateway_refuses_key_changes() -> None:
    s = Setup(read_only=True)
    with pytest.raises(ToolFailure) as info:
        s.run("regenerate", "gw")
    assert info.value.code == "read_only"


def test_config_set_points_to_the_key_tools() -> None:
    s = Setup()

    async def scenario() -> Any:
        return await s.services.settings.set_config(
            "gw", "security", {"private_key": b64(RESTORED)}, principal="desktop"
        )

    with pytest.raises(ToolFailure) as info:
        anyio.run(scenario)
    assert "security_set_keys" in (info.value.hint or "")
