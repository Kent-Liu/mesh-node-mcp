import threading
from collections.abc import Awaitable, Callable
from typing import Any

import anyio
import pytest

from mesh_node_mcp.config import TcpGatewayConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import GatewayConnectError
from mesh_node_mcp.gateway.manager import (
    GatewayConflictError,
    GatewayManager,
    GatewayNotFoundError,
    GatewayNotRemovableError,
)
from mesh_node_mcp.gateway.models import ConnectionState, StopReason
from mesh_node_mcp.safety.confirmation import ConfirmationStore
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.gateway_admin import GatewayAdminService
from mesh_node_mcp.services.operations import OperationRunner, OperationStatus
from mesh_node_mcp.storage.database import IN_MEMORY, Database
from mesh_node_mcp.storage.repositories import (
    list_gateway_stops,
    list_gateways,
    recent_audit,
)
from tests.fakes import FakeFactory, FakeInterface, minimal_config

CONFIG_GATEWAY = {"id": "fixed", "transport": "tcp", "host": "192.0.2.10"}


async def wait_until(predicate: Callable[[], bool], timeout: float = 3.0) -> None:
    with anyio.fail_after(timeout):
        while not predicate():
            await anyio.sleep(0.01)


class Setup:
    def __init__(self, factory: FakeFactory | None = None, database: Database | None = None):
        self.factory = factory or FakeFactory()
        self.manager = GatewayManager(
            minimal_config(gateways=[CONFIG_GATEWAY]),
            interface_factory=self.factory,
            backoff=lambda attempt: 0.05,
        )
        if database is None:
            database = Database(IN_MEMORY)
            database.open()
        self.database = database
        runner = OperationRunner(self.manager, ConfirmationStore(120), AuditLog(database))
        self.service = GatewayAdminService(self.manager, database, runner)

    def run(self, body: Callable[["Setup"], Awaitable[None]]) -> None:
        async def scenario() -> None:
            async with anyio.create_task_group() as tg:
                tg.start_soon(self.manager.run)
                await body(self)
                tg.cancel_scope.cancel()

        anyio.run(scenario)

    def stored(self) -> list[dict[str, Any]]:
        return self.database.run_sync(list_gateways)

    def stops(self) -> list[str]:
        return sorted(self.database.run_sync(list_gateway_stops))


TCP_ENTRY = {"id": "field-1", "transport": "tcp", "host": "192.0.2.20", "read_only": False}


def test_add_connects_persists_and_reports_status() -> None:
    s = Setup(FakeFactory(outcomes={"field-1": [FakeInterface(node_num=0x5555)]}))

    async def body(s: Setup) -> None:
        result = await s.service.add(dict(TCP_ENTRY), wait_seconds=3, principal="desktop")
        assert result.status is OperationStatus.APPLIED
        status = result.detail["gateway_status"]  # type: ignore[index]
        assert status["state"] == "connected" and status["source"] == "dynamic"
        assert status["address"] == "192.0.2.20:4403"
        assert s.manager.get_status("field-1").node.id == "!00005555"  # type: ignore[union-attr]

    s.run(body)
    assert s.stored() == [{**TCP_ENTRY, "port": 4403, "restart": "unless-stopped"}]
    assert s.database.run_sync(recent_audit)[0]["action"] == "gateway_add"


def test_unreachable_gateway_is_still_added() -> None:
    s = Setup(FakeFactory(outcomes={"field-1": [GatewayConnectError("no route to host")] * 50}))

    async def body(s: Setup) -> None:
        result = await s.service.add(dict(TCP_ENTRY), wait_seconds=3, principal=None)
        status = result.detail["gateway_status"]  # type: ignore[index]
        assert status["state"] != "connected" and "no route" in status["last_error"]

    s.run(body)
    assert [g["id"] for g in s.stored()] == ["field-1"]


@pytest.mark.parametrize(
    ("entry", "code"),
    [
        ({"id": "fixed", "transport": "serial", "device": "/dev/ttyACM0"}, "gateway_conflict"),
        ({"id": "other", "transport": "tcp", "host": "192.0.2.10"}, "gateway_conflict"),
        ({"id": "Bad Id", "transport": "tcp", "host": "192.0.2.30"}, "invalid_argument"),
        ({"id": "no-host", "transport": "tcp"}, "invalid_argument"),
        ({"id": "mixed", "transport": "tcp", "host": "h", "device": "/dev/x"}, "invalid_argument"),
    ],
)
def test_add_validation(entry: dict[str, Any], code: str) -> None:
    s = Setup()

    async def body(s: Setup) -> None:
        with pytest.raises(ToolFailure) as info:
            await s.service.add(entry, wait_seconds=0, principal=None)
        assert info.value.code == code

    s.run(body)
    assert s.stored() == []
    assert s.database.run_sync(recent_audit)[0]["outcome"] == "rejected"


def test_remove_dynamic_gateway_closes_it() -> None:
    iface = FakeInterface(node_num=0x5555)
    s = Setup(FakeFactory(outcomes={"field-1": [iface]}))

    async def body(s: Setup) -> None:
        await s.service.add(dict(TCP_ENTRY), wait_seconds=3, principal=None)
        result = await s.service.remove("field-1", principal=None)
        assert result.status is OperationStatus.APPLIED
        with pytest.raises(GatewayNotFoundError):
            s.manager.get_status("field-1")
        assert iface.closed
        # The id can be reused afterwards.
        s.manager.check_new_gateway(TcpGatewayConfig.model_validate(TCP_ENTRY))

    s.run(body)
    assert s.stored() == []


def test_config_gateway_cannot_be_removed() -> None:
    s = Setup()

    async def body(s: Setup) -> None:
        with pytest.raises(ToolFailure) as info:
            await s.service.remove("fixed", principal=None)
        assert info.value.code == "gateway_not_removable"
        with pytest.raises(GatewayNotRemovableError):
            await s.manager.remove_gateway("fixed")

    s.run(body)


def test_remove_while_connecting_does_not_leave_a_connection_open() -> None:
    opened: list[FakeInterface] = []
    blocker = threading.Event()

    def slow_factory(endpoint: Any) -> FakeInterface:
        blocker.wait(2)
        iface = FakeInterface(node_num=0x7777)
        opened.append(iface)
        return iface

    manager = GatewayManager(minimal_config(), interface_factory=slow_factory)

    async def scenario() -> None:
        async with anyio.create_task_group() as tg:
            tg.start_soon(manager.run)
            await anyio.sleep(0.05)
            manager.add_gateway(TcpGatewayConfig.model_validate(TCP_ENTRY))
            await wait_until(lambda: manager.get_status("field-1").state == "connecting")
            removal = anyio.Event()

            async def remove() -> None:
                await manager.remove_gateway("field-1")
                removal.set()

            tg.start_soon(remove)
            await removal.wait()
            blocker.set()
            await wait_until(lambda: bool(opened))
            await wait_until(lambda: opened[0].closed)
            tg.cancel_scope.cancel()

    anyio.run(scenario)


def test_restore_registers_stored_gateways_and_skips_conflicts() -> None:
    database = Database(IN_MEMORY)
    database.open()
    first = Setup(database=database)

    async def add(s: Setup) -> None:
        await s.service.add(dict(TCP_ENTRY), wait_seconds=0, principal=None)
        await s.service.add(
            {"id": "usb", "transport": "serial", "device": "/dev/ttyUSB9", "read_only": True},
            wait_seconds=0,
            principal=None,
        )

    first.run(add)

    # After a restart the configuration file now also uses 192.0.2.20.
    second = Setup(database=database)
    second.manager.add_gateway(
        TcpGatewayConfig(id="renamed", transport="tcp", host="192.0.2.20"), source="config"
    )
    anyio.run(second.service.restore)
    ids = {s.id: s for s in second.manager.list_status()}
    assert set(ids) == {"fixed", "renamed", "usb"}
    assert ids["usb"].read_only is True and ids["usb"].source == "dynamic"
    assert ids["usb"].state is ConnectionState.DISCONNECTED


def test_manager_rejects_duplicates() -> None:
    manager = GatewayManager(minimal_config(gateways=[CONFIG_GATEWAY]))
    with pytest.raises(GatewayConflictError, match="already in use"):
        manager.add_gateway(TcpGatewayConfig(id="fixed", transport="tcp", host="192.0.2.99"))
    with pytest.raises(GatewayConflictError, match="already used by gateway 'fixed'"):
        manager.add_gateway(TcpGatewayConfig(id="x", transport="tcp", host="192.0.2.10"))


def test_stop_persists_the_state_and_start_clears_it() -> None:
    s = Setup(FakeFactory(outcomes={"fixed": [FakeInterface(), FakeInterface()]}))

    async def body(s: Setup) -> None:
        await wait_until(lambda: s.manager.get_status("fixed").state is ConnectionState.CONNECTED)
        result = await s.service.stop("fixed", principal="desktop")
        assert result.status is OperationStatus.APPLIED
        assert s.stops() == ["fixed"]
        status = result.detail["gateway_status"]  # type: ignore[index]
        assert status["state"] == "stopped" and status["stopped_reason"] == "manual"

        # Stopping again changes nothing and is not audited a second time.
        again = await s.service.stop("fixed", principal="desktop")
        assert again.status is OperationStatus.NO_CHANGE

        started = await s.service.start("fixed", wait_seconds=3, principal="desktop")
        assert started.status is OperationStatus.APPLIED
        assert started.detail["gateway_status"]["state"] == "connected"  # type: ignore[index]
        assert s.stops() == []
        assert (await s.service.start("fixed", wait_seconds=0, principal=None)).status is (
            OperationStatus.NO_CHANGE
        )

    s.run(body)
    actions = [row["action"] for row in s.database.run_sync(recent_audit)]
    assert actions.count("gateway_stop") == 1
    assert actions.count("gateway_start") == 1


def test_a_stop_survives_a_restart_and_keeps_the_node_free() -> None:
    database = Database(IN_MEMORY)
    database.open()
    first = Setup(FakeFactory(outcomes={"fixed": [FakeInterface()]}), database=database)

    async def stop(s: Setup) -> None:
        await wait_until(lambda: s.manager.get_status("fixed").state is ConnectionState.CONNECTED)
        await s.service.stop("fixed", principal=None)

    first.run(stop)

    second = Setup(database=database)
    anyio.run(second.service.restore)

    async def body(s: Setup) -> None:
        await anyio.sleep(0.1)
        status = s.manager.get_status("fixed")
        assert status.state is ConnectionState.STOPPED
        assert status.stopped_reason is StopReason.MANUAL
        assert s.factory.calls == {}

    second.run(body)


def test_removing_a_gateway_forgets_its_stop() -> None:
    s = Setup()

    async def body(s: Setup) -> None:
        await s.service.add(dict(TCP_ENTRY), wait_seconds=0, principal=None)
        await s.service.stop("field-1", principal=None)
        assert s.stops() == ["field-1"]
        await s.service.remove("field-1", principal=None)
        assert s.stops() == []

    s.run(body)


def test_stopping_an_unknown_gateway_is_reported() -> None:
    s = Setup()

    async def body(s: Setup) -> None:
        with pytest.raises(ToolFailure) as info:
            await s.service.stop("nope", principal=None)
        assert info.value.code == "gateway_not_found"

    s.run(body)
