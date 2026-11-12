import time
from typing import Any

import anyio
import pytest

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.models import ReadOnlyReason
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.services.device_actions import format_ipv4
from mesh_node_mcp.services.operations import OperationStatus
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import DirectCaller, FakeInterface, connected_status, make_fixture


class Setup:
    def __init__(self, transport: str = "tcp") -> None:
        self.iface = FakeInterface()
        status = connected_status("gw").model_copy(update={"transport": transport})
        self.services, self.fixture = make_fixture(DirectCaller({"gw": self.iface}), [status])

    def run(self, method: str, **kwargs: Any) -> Any:
        async def scenario() -> Any:
            return await getattr(self.services.device, method)("gw", principal="desktop", **kwargs)

        return anyio.run(scenario)

    def confirm(self, method: str, **kwargs: Any) -> Any:
        preview = self.run(method, confirmation_code=None, **kwargs)
        assert preview.status is OperationStatus.CONFIRMATION_REQUIRED
        assert self.iface.sent == []
        return self.run(method, confirmation_code=preview.confirmation_code, **kwargs)


def test_reboot_needs_confirmation() -> None:
    s = Setup()
    result = s.confirm("reboot", delay_seconds=7)
    assert result.status is OperationStatus.APPLIED and result.changes == []
    assert s.iface.admin_messages[0].reboot_seconds == 7
    assert s.fixture.database.run_sync(recent_audit)[0]["action"] == "device_reboot"


def test_confirmation_is_bound_to_delay() -> None:
    s = Setup()
    code = s.run("reboot", delay_seconds=5, confirmation_code=None).confirmation_code
    with pytest.raises(ToolFailure) as info:
        s.run("reboot", delay_seconds=0, confirmation_code=code)
    assert info.value.code == "confirmation_mismatch" and s.iface.sent == []


def test_shutdown() -> None:
    s = Setup()
    s.iface.metadata.canShutdown = True
    s.confirm("shutdown", delay_seconds=3)
    assert s.iface.admin_messages[0].shutdown_seconds == 3


def test_shutdown_refused_when_hardware_cannot_power_off() -> None:
    s = Setup()
    with pytest.raises(ToolFailure) as info:
        s.run("shutdown", delay_seconds=3, confirmation_code=None)
    assert info.value.code == "unsupported"


@pytest.mark.parametrize(
    ("scope", "field"), [("config", "factory_reset_config"), ("full", "factory_reset_device")]
)
def test_factory_reset_scopes(scope: str, field: str) -> None:
    s = Setup()
    s.confirm("factory_reset", scope=scope)
    assert getattr(s.iface.admin_messages[0], field) == 1


def test_factory_reset_preview_warns_about_wifi_on_tcp_only() -> None:
    tcp = Setup("tcp").run("factory_reset", scope="config", confirmation_code=None)
    serial = Setup("serial").run("factory_reset", scope="full", confirmation_code=None)
    assert "Wi-Fi" in tcp.summary and "Wi-Fi" not in serial.summary
    assert "key pair" in serial.summary and "key pair" not in tcp.summary


def test_nodedb_reset() -> None:
    s = Setup()
    s.confirm("reset_nodedb")
    assert s.iface.admin_messages[0].nodedb_reset is True


def test_set_time_sends_the_service_clock_without_confirmation() -> None:
    s = Setup()
    before = int(time.time())
    result = s.run("set_time")
    assert result.status is OperationStatus.APPLIED and result.risk == "write"
    sent = s.iface.admin_messages[0].set_time_only
    assert before <= sent <= int(time.time())
    assert s.iface.firmware.clock_set_to == sent
    assert any("30 minutes" in w for w in result.warnings)
    assert result.detail == {"admin_messages_sent": 1, "admin_messages_acknowledged": 1}
    assert s.fixture.database.run_sync(recent_audit)[0]["action"] == "node_set_time"


def test_set_time_is_refused_on_read_only_gateways() -> None:
    iface = FakeInterface()
    status = connected_status("gw", read_only_reasons=[ReadOnlyReason.GATEWAY_CONFIG])
    services, _ = make_fixture(DirectCaller({"gw": iface}), [status])
    with pytest.raises(ToolFailure) as info:
        anyio.run(lambda: services.device.set_time("gw", principal=None))
    assert info.value.code == "read_only" and iface.sent == []


def test_connection_status_lists_interfaces_with_the_pin_hidden() -> None:
    s = Setup()
    result = anyio.run(lambda: s.services.device.connection_status("gw"))
    assert sorted(result.interfaces) == ["bluetooth", "serial", "wifi"]
    wifi = result.interfaces["wifi"]
    assert wifi["status"]["ip_address"] == "192.168.1.30"
    assert (wifi["ssid"], wifi["rssi"], wifi["status"]["is_mqtt_connected"]) == (
        "field-net",
        -61,
        True,
    )
    assert result.interfaces["bluetooth"]["pin"] == REDACTED
    assert result.redacted_fields == ["connection.bluetooth.pin"]
    assert result.node is None
    assert s.iface.admin_messages[0].get_device_connection_status_request is True


def test_unset_address_is_null() -> None:
    assert format_ipv4(0) is None
    assert format_ipv4(0x0100000A) == "10.0.0.1"
