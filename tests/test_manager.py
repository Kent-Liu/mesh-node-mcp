from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import anyio
import pytest

from mesh_node_mcp.config import AppConfig, TcpGatewayConfig
from mesh_node_mcp.gateway.connection import GatewayConnectError
from mesh_node_mcp.gateway.manager import GatewayManager, GatewayNotFoundError
from mesh_node_mcp.gateway.models import ConnectionState, ReadOnlyReason, StopReason
from tests.fakes import FakeFactory, FakeInterface


def make_config(**overrides: Any) -> AppConfig:
    data: dict[str, Any] = {
        "auth": {"tokens": [{"name": "t", "value_env": "T"}]},
        "gateways": [
            {"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"},
            {"id": "usb-gw", "transport": "serial", "device": "/dev/ttyUSB0"},
        ],
    }
    data.update(overrides)
    return AppConfig.model_validate(data)


async def wait_until(predicate: Callable[[], bool], timeout: float = 3.0) -> None:
    with anyio.fail_after(timeout):
        while not predicate():
            await anyio.sleep(0.01)


def run_manager(manager: GatewayManager, body: Callable[[GatewayManager], Awaitable[None]]) -> None:
    async def scenario() -> None:
        async with anyio.create_task_group() as tg:
            tg.start_soon(manager.run)
            await body(manager)
            tg.cancel_scope.cancel()

    anyio.run(scenario)


def state_of(manager: GatewayManager, gateway_id: str) -> ConnectionState:
    return manager.get_status(gateway_id).state


def test_status_is_available_before_run() -> None:
    manager = GatewayManager(make_config(), interface_factory=FakeFactory())
    assert [s.state for s in manager.list_status()] == [
        ConnectionState.DISCONNECTED,
        ConnectionState.DISCONNECTED,
    ]
    with pytest.raises(GatewayNotFoundError):
        manager.get_status("missing")


def test_connects_and_reports_identity() -> None:
    factory = FakeFactory(
        outcomes={
            "tcp-gw": [FakeInterface(node_num=0x1111)],
            "usb-gw": [FakeInterface(node_num=0x2222)],
        }
    )
    manager = GatewayManager(make_config(), interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: all(s.state == "connected" for s in m.list_status()))
        tcp = m.get_status("tcp-gw")
        assert tcp.address == "192.0.2.10:4403"
        assert tcp.source == "config"
        assert tcp.node is not None
        assert tcp.node.id == "!00001111"
        assert tcp.node.firmware_version == "2.7.15.567b8ea"
        assert tcp.read_only is False
        assert tcp.connected_since is not None
        assert m.get_status("usb-gw").address == "/dev/ttyUSB0"

    run_manager(manager, body)
    # Shutdown closes every interface on its gateway's worker thread.
    assert all(iface.closed for _, iface in factory.opened)
    assert {iface.close_thread for _, iface in factory.opened} == {
        "gateway-tcp-gw",
        "gateway-usb-gw",
    }
    assert {s.state for s in manager.list_status()} == {ConnectionState.STOPPED}


def test_old_or_unknown_firmware_is_read_only() -> None:
    factory = FakeFactory(
        outcomes={
            "tcp-gw": [FakeInterface(node_num=1, firmware="2.6.11.60ec05e")],
            "usb-gw": [FakeInterface(node_num=2, firmware="")],
        }
    )
    manager = GatewayManager(make_config(), interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: all(s.state == "connected" for s in m.list_status()))
        assert m.get_status("tcp-gw").read_only_reasons == [ReadOnlyReason.FIRMWARE_UNSUPPORTED]
        assert m.get_status("usb-gw").read_only_reasons == [ReadOnlyReason.FIRMWARE_UNKNOWN]

    run_manager(manager, body)


def test_configured_read_only_reasons() -> None:
    config = make_config(
        safety={"read_only": True},
        gateways=[{"id": "gw", "transport": "tcp", "host": "192.0.2.1", "read_only": True}],
    )
    manager = GatewayManager(config, interface_factory=FakeFactory())
    status = manager.get_status("gw")
    assert status.read_only is True
    assert status.read_only_reasons == [ReadOnlyReason.GLOBAL, ReadOnlyReason.GATEWAY_CONFIG]


def test_retries_after_connect_failure() -> None:
    factory = FakeFactory(
        outcomes={
            "tcp-gw": [
                GatewayConnectError("cannot reach 192.0.2.10:4403: TimeoutError"),
                GatewayConnectError("cannot reach 192.0.2.10:4403: TimeoutError"),
                FakeInterface(node_num=0x1111),
            ],
        }
    )
    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    delays: list[int] = []

    def backoff(attempt: int) -> float:
        delays.append(attempt)
        return 0.01

    manager = GatewayManager(config, interface_factory=factory, backoff=backoff)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        assert m.get_status("tcp-gw").last_error is None

    run_manager(manager, body)
    assert factory.calls["tcp-gw"] == 3
    assert delays == [0, 1]


def test_failure_is_visible_while_waiting_to_retry() -> None:
    factory = FakeFactory(outcomes={"tcp-gw": [GatewayConnectError("cannot reach host")]})
    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 30)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: m.get_status("tcp-gw").next_retry_at is not None)
        status = m.get_status("tcp-gw")
        assert status.state == ConnectionState.DISCONNECTED
        assert status.last_error == "cannot reach host"

    run_manager(manager, body)


def test_reconnects_with_new_interface_after_loss() -> None:
    first, second = FakeInterface(node_num=0x1111), FakeInterface(node_num=0x1111)
    factory = FakeFactory(outcomes={"tcp-gw": [first, second]})
    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        first.drop()
        await wait_until(lambda: factory.calls["tcp-gw"] == 2)
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        assert first.closed

    run_manager(manager, body)


def test_close_event_does_not_trigger_reconnect() -> None:
    factory = FakeFactory()
    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        await anyio.sleep(0.1)

    run_manager(manager, body)
    assert factory.calls["tcp-gw"] == 1


def test_same_node_on_two_gateways_is_rejected() -> None:
    factory = FakeFactory(
        outcomes={
            "tcp-gw": [FakeInterface(node_num=0xABCD)],
            "usb-gw": [FakeInterface(node_num=0xABCD)],
        }
    )
    manager = GatewayManager(make_config(), interface_factory=factory, backoff=lambda a: 30)

    async def body(m: GatewayManager) -> None:
        await wait_until(
            lambda: (
                any(s.state == "connected" for s in m.list_status())
                and any(s.last_error for s in m.list_status())
            )
        )
        connected = [s for s in m.list_status() if s.state == ConnectionState.CONNECTED]
        rejected = [s for s in m.list_status() if s.last_error]
        assert len(connected) == 1
        assert rejected[0].last_error == (
            f"node !0000abcd is already connected as gateway '{connected[0].id}'"
        )

    run_manager(manager, body)
    assert all(iface.closed for _, iface in factory.opened)


def test_stuck_open_replaces_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    import mesh_node_mcp.gateway.manager as manager_module

    monkeypatch.setattr(manager_module, "OPEN_TIMEOUT_SECONDS", 0.1)
    release = threading.Event()
    attempts: list[str] = []

    def factory(endpoint: Any) -> FakeInterface:
        attempts.append(threading.current_thread().name)
        if len(attempts) == 1:
            release.wait()
        return FakeInterface()

    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)

    try:
        run_manager(manager, body)
    finally:
        release.set()
    assert len(attempts) == 2


def test_default_backoff_bounds() -> None:
    from mesh_node_mcp.gateway.manager import exponential_backoff

    for _ in range(50):
        assert 2.0 <= exponential_backoff(0) <= 4.8
        assert 48.0 <= exponential_backoff(10) <= 72.0


def test_call_runs_on_worker_and_rejects_unavailable_gateways() -> None:
    import threading

    from mesh_node_mcp.gateway.manager import GatewayNotConnectedError

    factory = FakeFactory(outcomes={"usb-gw": [GatewayConnectError("cannot open /dev/ttyUSB0")]})
    manager = GatewayManager(make_config(), interface_factory=factory, backoff=lambda a: 30)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        await wait_until(lambda: m.get_status("usb-gw").last_error is not None)

        def read(iface: Any) -> tuple[int, str]:
            return int(iface.myInfo.my_node_num), threading.current_thread().name

        assert await m.call("tcp-gw", read, timeout_seconds=5) == (0xA1B2C3D4, "gateway-tcp-gw")
        with pytest.raises(GatewayNotConnectedError) as info:
            await m.call("usb-gw", read, timeout_seconds=5)
        assert info.value.last_error == "cannot open /dev/ttyUSB0"
        with pytest.raises(GatewayNotFoundError):
            await m.call("missing", read, timeout_seconds=5)

    run_manager(manager, body)


def test_call_timeout_triggers_reconnect() -> None:
    import threading

    from mesh_node_mcp.gateway.worker import WorkerTimeoutError

    release = threading.Event()
    factory = FakeFactory()
    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        with pytest.raises(WorkerTimeoutError):
            await m.call("tcp-gw", lambda iface: release.wait(), timeout_seconds=0.1)
        await wait_until(lambda: factory.calls["tcp-gw"] == 2)
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)

    try:
        run_manager(manager, body)
    finally:
        release.set()


def test_stop_closes_the_connection_and_start_reconnects() -> None:
    first, second = FakeInterface(node_num=0x1111), FakeInterface(node_num=0x1111)
    factory = FakeFactory(outcomes={"tcp-gw": [first, second]})
    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        assert await m.stop_gateway("tcp-gw") is True
        status = m.get_status("tcp-gw")
        assert status.state == ConnectionState.STOPPED
        assert status.stopped_reason is StopReason.MANUAL
        assert status.stopped_since is not None
        assert first.closed
        # Stopped means stopped: nothing reconnects on its own.
        await anyio.sleep(0.1)
        assert factory.calls["tcp-gw"] == 1
        assert await m.stop_gateway("tcp-gw") is False

        assert m.start_gateway("tcp-gw") is True
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        assert factory.calls["tcp-gw"] == 2
        assert m.get_status("tcp-gw").stopped_reason is None
        assert m.start_gateway("tcp-gw") is False

    run_manager(manager, body)


def test_stop_takes_effect_while_waiting_to_retry() -> None:
    factory = FakeFactory(outcomes={"tcp-gw": [GatewayConnectError("cannot reach host")]})
    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 30)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: m.get_status("tcp-gw").next_retry_at is not None)
        with anyio.fail_after(1):
            await m.stop_gateway("tcp-gw")
        status = m.get_status("tcp-gw")
        assert status.state == ConnectionState.STOPPED
        assert status.next_retry_at is None

    run_manager(manager, body)


def test_restore_of_a_stop_prevents_the_first_connection() -> None:
    factory = FakeFactory()
    config = make_config(gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10"}])
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 0.01)
    stopped_at = datetime(2026, 10, 1, tzinfo=UTC)
    manager.mark_stopped("tcp-gw", at=stopped_at)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.STOPPED)
        assert m.get_status("tcp-gw").stopped_since == stopped_at
        await anyio.sleep(0.05)
        assert factory.calls.get("tcp-gw") is None
        m.start_gateway("tcp-gw")
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)

    run_manager(manager, body)


def test_restart_policy_no_stays_down_after_a_drop() -> None:
    first = FakeInterface(node_num=0x1111)
    factory = FakeFactory(outcomes={"tcp-gw": [first, FakeInterface(node_num=0x1111)]})
    config = make_config(
        gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10", "restart": "no"}]
    )
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)
        first.drop()
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.STOPPED)
        status = m.get_status("tcp-gw")
        assert status.restart == "no"
        assert status.stopped_reason is StopReason.POLICY
        assert status.last_error == "connection lost"
        await anyio.sleep(0.1)
        assert factory.calls["tcp-gw"] == 1
        # A manual start overrides the policy until the next drop.
        m.start_gateway("tcp-gw")
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.CONNECTED)

    run_manager(manager, body)


def test_restart_policy_no_stays_down_after_a_failed_attempt() -> None:
    factory = FakeFactory(outcomes={"tcp-gw": [GatewayConnectError("cannot reach host")]})
    config = make_config(
        gateways=[{"id": "tcp-gw", "transport": "tcp", "host": "192.0.2.10", "restart": "no"}]
    )
    manager = GatewayManager(config, interface_factory=factory, backoff=lambda a: 0.01)

    async def body(m: GatewayManager) -> None:
        await wait_until(lambda: state_of(m, "tcp-gw") == ConnectionState.STOPPED)
        assert m.get_status("tcp-gw").last_error == "cannot reach host"
        await anyio.sleep(0.05)
        assert factory.calls["tcp-gw"] == 1

    run_manager(manager, body)


def test_stopped_gateway_can_still_be_removed() -> None:
    factory = FakeFactory(outcomes={"late": [FakeInterface(node_num=0x3333)]})
    manager = GatewayManager(make_config(gateways=[]), interface_factory=factory)

    async def body(m: GatewayManager) -> None:
        m.add_gateway(TcpGatewayConfig(id="late", transport="tcp", host="192.0.2.40"))
        await wait_until(lambda: state_of(m, "late") == ConnectionState.CONNECTED)
        await m.stop_gateway("late")
        with anyio.fail_after(2):
            await m.remove_gateway("late")
        with pytest.raises(GatewayNotFoundError):
            m.get_status("late")

    run_manager(manager, body)


def test_manager_without_configured_gateways_supervises_added_ones() -> None:
    factory = FakeFactory(outcomes={"late": [FakeInterface(node_num=0x3333)]})
    manager = GatewayManager(make_config(gateways=[]), interface_factory=factory)

    async def body(m: GatewayManager) -> None:
        await anyio.sleep(0.05)
        m.add_gateway(TcpGatewayConfig(id="late", transport="tcp", host="192.0.2.40"))
        await wait_until(lambda: state_of(m, "late") == ConnectionState.CONNECTED)

    run_manager(manager, body)
